//! Inbound memory bell evaluation.
//!
//! Evaluates incoming directed messages against a configured memory-mcp
//! provider. In shadow mode, results are logged without affecting delivery.
//! In live mode, admitted bells are rendered into compact metadata and
//! injected into the notification event.

use crate::{
    config::{BellProviderConfig, BellRingsConfig, BellTrigger},
    core::BellStatus,
    discord::events::{MessageEvent, NotificationEvent},
};
use futures_util::future::join_all;
use rmcp::{
    ServiceExt,
    model::{CallToolRequestParams, ClientConfig},
    service::{ClientInitializeError, RoleClient, RunningService},
    transport::{
        StreamableHttpClientTransport,
        streamable_http_client::{StreamableHttpClient, StreamableHttpError},
    },
};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use std::{future::Future, pin::Pin, sync::Arc, time::Duration};
use tokio::sync::Mutex;

/// One admitted memory hit, with provenance preserved for later rendering and feedback slices.
#[derive(Debug, Clone, PartialEq)]
pub struct Bell {
    pub provider_url: String,
    pub provider_alias: String,
    pub scope: String,
    pub recall_id: String,
    pub memory_id: String,
    pub memory_name: String,
    pub timbre: BellTimbre,
    pub distance: f64,
    pub loudness: u8,
    pub provider_rank: usize,
}

/// Match type / "timbre" of a bell.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BellTimbre {
    /// Semantic similarity match.
    Semantic,
    /// Lexical/BM25 match.
    Lexical,
    /// Both semantic and lexical matched.
    Both,
}

impl BellTimbre {
    pub fn code(self) -> char {
        match self {
            BellTimbre::Semantic => 's',
            BellTimbre::Lexical => 'l',
            BellTimbre::Both => 'b',
        }
    }
}

#[derive(Debug, Clone)]
pub struct RecallRequest {
    pub query: String,
    pub scope: String,
    pub limit: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BellProviderError {
    TimedOut,
    Transport,
    MalformedResponse,
}

/// Limit on one provider handshake, counted from when it starts.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// Provider seam: memory-mcp in production, mocks in behavior tests.
pub trait BellProvider: Send + Sync {
    /// Opens or reuses the provider session.
    fn connect(&self) -> Pin<Box<dyn Future<Output = Result<(), BellProviderError>> + Send + '_>>;
    fn recall(
        &self,
        request: RecallRequest,
    ) -> Pin<Box<dyn Future<Output = Result<Value, BellProviderError>> + Send + '_>>;
}

/// Gives [`handshake_failure`] the error type of the transport's HTTP client,
/// which belongs to rmcp's own version of reqwest.
fn failure_text<C: StreamableHttpClient>(
    _: &StreamableHttpClientTransport<C>,
) -> fn(&ClientInitializeError) -> String {
    handshake_failure::<C::Error>
}

/// Says why a handshake failed, without the address and without any text from
/// the server, which can repeat the address (#1135).
fn handshake_failure<E>(error: &ClientInitializeError) -> String
where
    E: std::error::Error + Send + Sync + 'static,
{
    let error = match error {
        ClientInitializeError::TransportError { error, .. } => &error.error,
        ClientInitializeError::JsonRpcError(error) => {
            return format!("JSON-RPC error {}", error.code.0);
        }
        ClientInitializeError::ConnectionClosed(_) => return "connection closed".to_owned(),
        ClientInitializeError::LegacyFallbackFailed { fallback, .. } => {
            return handshake_failure::<E>(fallback);
        }
        _ => return "unexpected answer to the handshake".to_owned(),
    };
    match error.downcast_ref::<StreamableHttpError<E>>() {
        Some(StreamableHttpError::Client(error)) => request_failure(error),
        Some(StreamableHttpError::HttpStatus(error)) => format!("HTTP {}", error.status),
        // rmcp writes this as "HTTP 404 Not Found: " and the server's answer.
        Some(StreamableHttpError::UnexpectedServerResponse(text)) => text
            .strip_prefix("HTTP ")
            .and_then(|rest| rest.get(..3))
            .filter(|status| status.bytes().all(|byte| byte.is_ascii_digit()))
            .map_or_else(
                || "unexpected answer".to_owned(),
                |status| format!("HTTP {status}"),
            ),
        Some(StreamableHttpError::AuthRequired(_)) => "authorization required".to_owned(),
        Some(StreamableHttpError::InsufficientScope(_)) => "insufficient scope".to_owned(),
        _ => "transport error".to_owned(),
    }
}

/// The innermost cause, such as "Connection refused". The HTTP client's own
/// text names the address, so that is never used.
fn request_failure(error: &dyn std::error::Error) -> String {
    let mut cause = error.source();
    while let Some(inner) = cause.and_then(|error| error.source()) {
        cause = Some(inner);
    }
    cause.map_or_else(|| "request failed".to_owned(), ToString::to_string)
}

/// Persistent, lazily initialized memory-mcp client.
///
/// rmcp owns the stateful Streamable HTTP session, including SSE and session
/// headers. A failed session is discarded so the next message reconnects;
/// initialization is never repeated per successful message.
struct MemoryMcpProvider {
    endpoint: String,
    /// Names the provider in logs. The endpoint's query can hold a key.
    alias: String,
    client: Arc<Mutex<Option<RunningService<RoleClient, ClientConfig>>>>,
}

impl MemoryMcpProvider {
    fn new(endpoint: String, alias: String) -> Self {
        Self {
            endpoint,
            alias,
            client: Arc::new(Mutex::new(None)),
        }
    }

    /// Ensures the client is connected.
    ///
    /// The handshake runs in its own task, so it continues for up to
    /// `CONNECT_TIMEOUT` when the caller stops waiting at its message deadline.
    /// Otherwise a provider slower than that deadline would never connect. The
    /// task holds the client lock, so only one handshake runs at a time.
    async fn ensure_connected(&self) -> Result<(), BellProviderError> {
        let mut client = Arc::clone(&self.client).lock_owned().await;
        if client.as_ref().is_some_and(|session| !session.is_closed()) {
            return Ok(());
        }
        let endpoint = self.endpoint.clone();
        let alias = self.alias.clone();
        let handshake = tokio::spawn(async move {
            let transport = StreamableHttpClientTransport::from_uri(endpoint);
            let failure_text = failure_text(&transport);
            let connecting = ClientConfig::default().serve(transport);
            match tokio::time::timeout(CONNECT_TIMEOUT, connecting).await {
                Ok(Ok(connected)) => {
                    *client = Some(connected);
                    Ok(())
                }
                Ok(Err(e)) => {
                    let error = failure_text(&e);
                    tracing::warn!(provider = %alias, %error, "bell provider cold-start failed");
                    Err(BellProviderError::Transport)
                }
                Err(_) => {
                    tracing::warn!(
                        provider = %alias,
                        "bell provider connection timed out after {}s",
                        CONNECT_TIMEOUT.as_secs()
                    );
                    Err(BellProviderError::TimedOut)
                }
            }
        });
        handshake.await.map_err(|_| BellProviderError::Transport)?
    }

    async fn recall_inner(&self, request: RecallRequest) -> Result<Value, BellProviderError> {
        let mut client = self.client.lock().await;
        // At this point the client should already be connected via
        // ensure_connected(). If not (race or prior failure), skip.
        if client.as_ref().is_none_or(RunningService::is_closed) {
            return Err(BellProviderError::Transport);
        }

        let arguments = json!({
            "query": request.query,
            "scope": request.scope,
            "limit": request.limit,
        });
        let arguments = serde_json::from_value::<Map<String, Value>>(arguments)
            .map_err(|_| BellProviderError::MalformedResponse)?;
        let result = match client
            .as_ref()
            .ok_or(BellProviderError::Transport)?
            .call_tool(CallToolRequestParams::new("recall").with_arguments(arguments))
            .await
        {
            Ok(result) if result.is_error != Some(true) => result,
            Ok(_) => {
                // Tool-call error — session is fine, tool returned an error.
                return Err(BellProviderError::MalformedResponse);
            }
            Err(_) => {
                // Transport/session error — tear down so next call reconnects.
                *client = None;
                return Err(BellProviderError::Transport);
            }
        };

        let text = result
            .content
            .iter()
            .find_map(|content| content.as_text().map(|text| text.text.as_str()))
            .ok_or(BellProviderError::MalformedResponse)?;
        serde_json::from_str(text).map_err(|_| BellProviderError::MalformedResponse)
    }
}

impl BellProvider for MemoryMcpProvider {
    fn connect(&self) -> Pin<Box<dyn Future<Output = Result<(), BellProviderError>> + Send + '_>> {
        Box::pin(self.ensure_connected())
    }

    fn recall(
        &self,
        request: RecallRequest,
    ) -> Pin<Box<dyn Future<Output = Result<Value, BellProviderError>> + Send + '_>> {
        Box::pin(self.recall_inner(request))
    }
}

// Pre-warming was stripped in favor of lazy-init. See commit 76ac05c for the
// WarmState machine if pre-warming is needed later.

/// Cache key for provider sessions. Two config entries with the same URL but
/// different scopes get independent sessions so fan-out is genuinely concurrent.
/// The alias is part of the key so that a renamed provider is logged by its
/// current name.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ProviderKey {
    endpoint: String,
    scope: String,
    alias: String,
}

impl ProviderKey {
    fn of(provider: &BellProviderConfig) -> Self {
        Self {
            endpoint: provider.url.as_str().to_owned(),
            scope: provider.scope.as_str().to_owned(),
            alias: provider.alias().to_owned(),
        }
    }
}

struct ProviderSlot {
    key: ProviderKey,
    provider: Arc<dyn BellProvider>,
}

/// Render admitted bells into the compact wire format with full provenance.
///
/// Format: `"3s scope-b/person-example@personal d=0.12 id=a rid=r_test;1l shared/foo@cc d=-1.00 id=b rid=r_test2"`
/// — `{loudness}{timbre} {scope}/{name}@{provider_alias} d={distance} id={memory_id} rid={recall_id}`.
/// The distance has at most three decimals. Each provider's `rid` is printed on
/// its first hit only; a later hit without one has the `rid` of that alias.
pub fn render_bells(bells: &[Bell]) -> String {
    let mut printed = std::collections::HashSet::new();
    bells
        .iter()
        .map(|bell| {
            let mut hit = format!(
                "{}{} {}/{}@{} d={} id={}",
                bell.loudness,
                bell.timbre.code(),
                bell.scope,
                bell.memory_name,
                bell.provider_alias,
                (bell.distance * 1000.0).round() / 1000.0,
                bell.memory_id,
            );
            if printed.insert((&bell.provider_alias, &bell.recall_id)) {
                hit.push_str(" rid=");
                hit.push_str(&bell.recall_id);
            }
            hit
        })
        .collect::<Vec<_>>()
        .join(";")
}

/// Owns reconnectable providers used by the inbound delivery loop.
pub struct BellEvaluator {
    providers: Mutex<Vec<ProviderSlot>>,
}

impl Default for BellEvaluator {
    fn default() -> Self {
        Self {
            providers: Mutex::new(Vec::new()),
        }
    }
}

impl BellEvaluator {
    pub fn new() -> Self {
        Self::default()
    }

    /// Evaluates one event and returns bells (if any) alongside it plus retrieval status.
    /// An ineligible event makes no provider call and has no status.
    pub async fn evaluate(
        &self,
        event: NotificationEvent,
        config: &BellRingsConfig,
    ) -> (NotificationEvent, Vec<Bell>, Option<BellStatus>) {
        let Some(ready) = self.prepare(&event, config).await else {
            return (event, Vec::new(), None);
        };
        let (bells, status) = ready.ring(config).await;
        (event, bells, Some(status))
    }

    /// Brings the sessions in line with `config` and picks those for `event`.
    /// Makes no provider call, so it can run in the order of the events, and a
    /// ring that starts later changes no session (#249). `None` if no bell rings.
    pub(crate) async fn prepare(
        &self,
        event: &NotificationEvent,
        config: &BellRingsConfig,
    ) -> Option<ReadyBells> {
        self.evict_unwanted(config).await;
        let NotificationEvent::Message(message) = event else {
            return None;
        };
        if config.providers.is_empty() || !should_ring(config, message) {
            return None;
        }
        Some(ReadyBells {
            message: message.clone(),
            providers: self.providers_for(config).await,
        })
    }

    /// Drops the sessions of providers the config no longer uses. While bells
    /// are off it uses none. Runs on every event, before anything decides that
    /// this one rings no bell (#249).
    async fn evict_unwanted(&self, config: &BellRingsConfig) {
        self.providers.lock().await.retain(|slot| {
            config.enabled
                && config
                    .providers
                    .iter()
                    .any(|provider| ProviderKey::of(provider) == slot.key)
        });
    }

    async fn providers_for(
        &self,
        config: &BellRingsConfig,
    ) -> Vec<(BellProviderConfig, Arc<dyn BellProvider>)> {
        let mut slots = self.providers.lock().await;
        let mut result = Vec::with_capacity(config.providers.len());
        for provider_config in &config.providers {
            let key = ProviderKey::of(provider_config);
            let existing = slots.iter().position(|s| s.key == key);
            let provider = if let Some(idx) = existing {
                slots[idx].provider.clone()
            } else {
                let provider: Arc<dyn BellProvider> = Arc::new(MemoryMcpProvider::new(
                    key.endpoint.clone(),
                    key.alias.clone(),
                ));
                slots.push(ProviderSlot {
                    key,
                    provider: provider.clone(),
                });
                provider
            };
            result.push((provider_config.clone(), provider));
        }
        result
    }
}

/// A message whose providers are picked, and not asked yet.
pub(crate) struct ReadyBells {
    message: MessageEvent,
    providers: Vec<(BellProviderConfig, Arc<dyn BellProvider>)>,
}

impl ReadyBells {
    pub(crate) async fn ring(&self, config: &BellRingsConfig) -> (Vec<Bell>, BellStatus) {
        evaluate_multi_provider(&self.message, config, &self.providers).await
    }
}

/// Whether bells ring for `message`: enabled, and directed unless the
/// channel's trigger is `all`.
fn should_ring(config: &BellRingsConfig, message: &MessageEvent) -> bool {
    config.enabled
        && match config.trigger_for_channel(&message.chat_id.get().to_string()) {
            BellTrigger::Directed => message.targeting.is_directed(),
            BellTrigger::All => true,
        }
}

/// Fans recall out to every provider concurrently and merges the results.
///
/// Each provider connects and recalls within one `deadline_ms`. A provider that
/// fails or times out is skipped for this message and reported in the status.
async fn evaluate_multi_provider(
    message: &MessageEvent,
    config: &BellRingsConfig,
    providers: &[(BellProviderConfig, Arc<dyn BellProvider>)],
) -> (Vec<Bell>, BellStatus) {
    let deadline = Duration::from_millis(config.deadline_ms);
    let results = join_all(
        providers
            .iter()
            .map(|(provider_config, provider)| async move {
                tokio::time::timeout(deadline, async {
                    provider.connect().await?;
                    let request = RecallRequest {
                        query: message.content.clone(),
                        scope: provider_config.scope.as_str().to_owned(),
                        limit: config.max_bells,
                    };
                    let response = provider.recall(request).await?;
                    parse_bells(response, provider_config, config.max_semantic_distance)
                        .map_err(|()| BellProviderError::MalformedResponse)
                })
                .await
                .unwrap_or(Err(BellProviderError::TimedOut))
            }),
    )
    .await;

    let mut bells = Vec::new();
    let mut any_ok = false;
    let mut any_timeout = false;
    let mut any_error = false;
    for result in results {
        match result {
            Ok(admitted) => {
                any_ok = true;
                bells.extend(admitted);
            }
            Err(BellProviderError::TimedOut) => any_timeout = true,
            Err(BellProviderError::Transport | BellProviderError::MalformedResponse) => {
                any_error = true;
            }
        }
    }

    // Loudest first, then nearest, so lexical bells (loudness 1, synthetic
    // distance 0.0) never displace louder semantic hits when truncating.
    bells.sort_by(|left, right| {
        right
            .loudness
            .cmp(&left.loudness)
            .then_with(|| left.distance.total_cmp(&right.distance))
            .then_with(|| left.memory_name.cmp(&right.memory_name))
            .then_with(|| left.memory_id.cmp(&right.memory_id))
    });
    bells.truncate(config.max_bells);

    let status = match (any_ok, any_timeout, any_error) {
        (true, true, _) => BellStatus::PartialTimeout,
        (true, false, true) => BellStatus::PartialError,
        (_, false, false) => BellStatus::Ok,
        (false, true, _) => BellStatus::Timeout,
        (false, false, true) => BellStatus::Error,
    };
    if status == BellStatus::Ok {
        tracing::info!(
            status = status.as_str(),
            bell_count = bells.len(),
            "bell evaluation completed"
        );
    } else {
        tracing::warn!(
            status = status.as_str(),
            bell_count = bells.len(),
            "bell evaluation degraded"
        );
    }
    (bells, status)
}

#[derive(Deserialize)]
struct RecallHit {
    id: String,
    name: String,
    scope: String,
    distance: f64,
    #[serde(default)]
    match_type: Option<String>,
}

#[derive(Deserialize)]
struct RecallEnvelope {
    recall_id: String,
    results: Vec<RecallHit>,
}

fn parse_bells(
    response: Value,
    provider: &BellProviderConfig,
    max_distance: f64,
) -> Result<Vec<Bell>, ()> {
    let envelope: RecallEnvelope = serde_json::from_value(response).map_err(|_| ())?;
    if envelope.recall_id.is_empty() {
        return Err(());
    }
    let mut bells = Vec::new();
    for (provider_rank, hit) in envelope.results.into_iter().enumerate() {
        // memory-mcp's explicit project scope intentionally includes its
        // sub-scopes and its global overlay. Any other returned scope violates
        // the pre-call authorization boundary and makes the whole response
        // unusable.
        if !in_scope(&hit.scope, provider.scope.as_str()) && hit.scope != "global" {
            return Err(());
        }
        let (timbre, effective_loudness) = match hit.match_type.as_deref().unwrap_or("semantic") {
            "semantic" => {
                if !admitted(hit.distance, max_distance) {
                    continue;
                }
                (BellTimbre::Semantic, loudness(hit.distance, max_distance))
            }
            "both" => {
                if !admitted(hit.distance, max_distance) {
                    continue;
                }
                let semantic_loudness = loudness(hit.distance, max_distance);
                // Both = semantic + lexical(1), capped at 3.
                (BellTimbre::Both, (semantic_loudness + 1).min(3))
            }
            "lexical" => {
                // Lexical-only: distance -1.0 is a sentinel, not strength.
                // Flat loudness 1 per spec.
                (BellTimbre::Lexical, 1)
            }
            _ => return Err(()),
        };
        bells.push(Bell {
            provider_url: provider.url.as_str().to_owned(),
            provider_alias: provider.alias().to_owned(),
            scope: hit.scope,
            recall_id: envelope.recall_id.clone(),
            memory_id: hit.id,
            memory_name: hit.name,
            timbre,
            distance: if timbre == BellTimbre::Lexical {
                0.0
            } else {
                hit.distance
            },
            loudness: effective_loudness,
            provider_rank,
        });
    }
    Ok(bells)
}

/// Whether `scope` is `requested` or one of its sub-scopes (`requested/...`).
fn in_scope(scope: &str, requested: &str) -> bool {
    scope
        .strip_prefix(requested)
        .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
}

/// Whether a semantic distance is within the admission bound.
fn admitted(distance: f64, max_distance: f64) -> bool {
    distance.is_finite() && distance >= 0.0 && distance <= max_distance
}

fn loudness(distance: f64, max_distance: f64) -> u8 {
    if max_distance == 0.0 || distance <= max_distance / 3.0 {
        3
    } else if distance <= (2.0 * max_distance) / 3.0 {
        2
    } else {
        1
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        config::{BellMode, BellProviderConfig, BellProviderUrl, BellScope, Config, LoadedConfig},
        discord::events::MessageTargeting,
        gate::MentionKind,
        harness::test_support::FixtureNotification,
        timestamp::Timestamp,
    };
    use serenity::model::id::{ChannelId, MessageId, UserId};
    use std::sync::{
        Mutex as StdMutex,
        atomic::{AtomicUsize, Ordering},
        mpsc as std_mpsc,
    };
    use tokio::sync::{mpsc, oneshot};

    struct MockProvider {
        calls: AtomicUsize,
        requests: StdMutex<Vec<RecallRequest>>,
        response: MockResponse,
    }

    enum MockResponse {
        Value(Value),
        Error,
        Pending,
    }

    impl MockProvider {
        fn value(value: Value) -> Self {
            Self {
                calls: AtomicUsize::new(0),
                requests: StdMutex::new(Vec::new()),
                response: MockResponse::Value(value),
            }
        }
    }

    impl BellProvider for MockProvider {
        fn connect(
            &self,
        ) -> Pin<Box<dyn Future<Output = Result<(), BellProviderError>> + Send + '_>> {
            Box::pin(async { Ok(()) })
        }

        fn recall(
            &self,
            request: RecallRequest,
        ) -> Pin<Box<dyn Future<Output = Result<Value, BellProviderError>> + Send + '_>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.requests.lock().unwrap().push(request);
            Box::pin(async move {
                match &self.response {
                    MockResponse::Value(value) => Ok(value.clone()),
                    MockResponse::Error => Err(BellProviderError::Transport),
                    MockResponse::Pending => std::future::pending().await,
                }
            })
        }
    }

    /// A provider whose connect and recall each take a set time.
    struct SlowProvider {
        connect: Duration,
        recall: Duration,
    }

    impl BellProvider for SlowProvider {
        fn connect(
            &self,
        ) -> Pin<Box<dyn Future<Output = Result<(), BellProviderError>> + Send + '_>> {
            Box::pin(async {
                tokio::time::sleep(self.connect).await;
                Ok(())
            })
        }

        fn recall(
            &self,
            _request: RecallRequest,
        ) -> Pin<Box<dyn Future<Output = Result<Value, BellProviderError>> + Send + '_>> {
            Box::pin(async {
                tokio::time::sleep(self.recall).await;
                Ok(envelope(vec![hit("a", "found", 0.1, "semantic")]))
            })
        }
    }

    fn config() -> BellRingsConfig {
        BellRingsConfig {
            enabled: true,
            mode: crate::config::BellMode::Live,
            providers: vec![BellProviderConfig {
                url: BellProviderUrl::parse("http://memory.example/mcp").unwrap(),
                scope: BellScope::parse("scope-a").unwrap(),
                alias: None,
            }],
            trigger: crate::config::BellTrigger::Directed,
            channel_overrides: vec![],
            max_semantic_distance: 0.3,
            max_bells: 3,
            deadline_ms: 300,
        }
    }

    fn message(targeting: MessageTargeting) -> MessageEvent {
        MessageEvent {
            chat_id: ChannelId::new(1),
            message_id: MessageId::new(2),
            user: "user".to_owned(),
            user_id: UserId::new(3),
            author_kind: crate::attention::types::SourceAuthorKind::DirectHuman,
            content: "query text".to_owned(),
            targeting,
            timestamp: Timestamp::parse("2026-01-01T00:00:00Z").unwrap(),
            attachments: vec![],
            embeds: Default::default(),
            is_voice_message: false,
            thread_parent_id: None,
            thread_starter_message_id: None,
            reply_to_message_id: None,
            reply_to_user_id: None,
            reply_to_user: None,
            reply_to_content_preview: None,
            bells: None,
            bells_status: None,
            forwarded: None,
        }
    }

    /// Drives the production fan-out with one mock provider.
    async fn ring<P: BellProvider + 'static>(
        provider: &Arc<P>,
        config: &BellRingsConfig,
        targeting: MessageTargeting,
    ) -> (Vec<Bell>, BellStatus) {
        let providers: Vec<(BellProviderConfig, Arc<dyn BellProvider>)> =
            vec![(config.providers[0].clone(), provider.clone())];
        evaluate_multi_provider(&message(targeting), config, &providers).await
    }

    /// A config whose one provider is the `spawn_memory_mcp` fixture at `url`.
    fn fixture_config(url: String) -> BellRingsConfig {
        let mut config = config();
        config.providers[0].url = BellProviderUrl::parse(url).unwrap();
        config.deadline_ms = 2_000;
        config
    }

    fn hit(id: &str, name: &str, distance: f64, match_type: &str) -> Value {
        json!({
            "id": id,
            "name": name,
            "scope": "scope-a",
            "distance": distance,
            "match_type": match_type,
        })
    }

    fn envelope(results: Vec<Value>) -> Value {
        json!({ "recall_id": "r_test", "results": results, "count": results.len() })
    }

    #[tokio::test]
    async fn directed_enabled_calls_one_provider_with_exact_scope() {
        let provider = Arc::new(MockProvider::value(envelope(vec![])));
        let outcome = ring(
            &provider,
            &config(),
            MessageTargeting::GuildDirected(MentionKind::DirectMention),
        )
        .await;
        assert_eq!(outcome, (vec![], BellStatus::Ok));
        assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
        let requests = provider.requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].scope, "scope-a");
        assert_eq!(requests[0].limit, 3);
    }

    /// TC-07: embed text neither rings an ambient message nor joins the recall query.
    #[tokio::test]
    async fn recall_query_never_includes_embed_text() {
        let mut event = message(MessageTargeting::DirectMessage);
        event.embeds = crate::discord::events::RichEmbeds::from_discord(
            &serde_json::from_value::<Vec<serenity::model::channel::Embed>>(json!([
                {"type": "rich", "title": "embed-only words"}
            ]))
            .unwrap(),
        );
        assert_eq!(event.embeds.len(), 1);
        let mut ambient = event.clone();
        ambient.targeting = MessageTargeting::Ambient;
        let (url, calls) = spawn_memory_mcp(envelope(vec![])).await;
        let (_, bells, status) = BellEvaluator::default()
            .evaluate(NotificationEvent::Message(ambient), &fixture_config(url))
            .await;
        assert!(bells.is_empty());
        assert_eq!(status, None);
        assert!(calls.lock().unwrap().is_empty());

        let provider = Arc::new(MockProvider::value(envelope(vec![])));
        let config = config();
        let providers: Vec<(BellProviderConfig, Arc<dyn BellProvider>)> =
            vec![(config.providers[0].clone(), provider.clone())];
        evaluate_multi_provider(&event, &config, &providers).await;
        let requests = provider.requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].query, "query text");
    }

    #[tokio::test]
    async fn disabled_undirected_and_missing_provider_make_zero_calls() {
        let (url, calls) = spawn_memory_mcp(envelope(vec![])).await;
        let evaluator = BellEvaluator::default();
        let mut disabled = fixture_config(url.clone());
        disabled.enabled = false;
        let mut missing = fixture_config(url.clone());
        missing.providers = vec![];
        for (config, targeting) in [
            (disabled, MessageTargeting::DirectMessage),
            (fixture_config(url), MessageTargeting::Ambient),
            (missing, MessageTargeting::DirectMessage),
        ] {
            let event = NotificationEvent::Message(message(targeting));
            let (_, bells, status) = evaluator.evaluate(event, &config).await;
            assert!(bells.is_empty());
            assert_eq!(status, None);
        }
        assert!(calls.lock().unwrap().is_empty());
    }

    #[test]
    fn all_scope_is_rejected_at_config_boundary() {
        let parsed = toml::from_str::<Config>(
            "[bell_rings]\nenabled=true\n[bell_rings.provider]\nurl='http://memory/mcp'\nscope='all'",
        );
        assert!(parsed.is_err());
        let parsed = toml::from_str::<Config>(
            "[bell_rings]\nenabled=true\n[[bell_rings.providers]]\nurl='http://memory/mcp'\nscope='all'",
        );
        assert!(parsed.is_err());
    }

    #[test]
    fn bell_config_defaults_and_invalid_boundaries_are_non_vacuous() {
        let defaults = toml::from_str::<Config>("[bell_rings]").unwrap();
        assert!(!defaults.bell_rings.enabled);
        assert_eq!(defaults.bell_rings.max_semantic_distance, 0.3);
        assert_eq!(defaults.bell_rings.max_bells, 3);
        assert_eq!(defaults.bell_rings.deadline_ms, 300);
        assert_eq!(
            defaults.bell_rings.trigger,
            crate::config::BellTrigger::Directed
        );

        for invalid in [
            "[bell_rings]\nmax_semantic_distance=nan",
            "[bell_rings]\nmax_semantic_distance=2.1",
            "[bell_rings]\nmax_bells=0",
            "[bell_rings]\nmax_bells=101",
            "[bell_rings]\ndeadline_ms=0",
            "[bell_rings]\ndeadline_ms=2001",
            "[bell_rings]\nenabled=true",
            "[bell_rings.provider]\nurl='file:///tmp/memory'\nscope='scope-a'",
            "[bell_rings.provider]\nurl='https://user:pass@memory/mcp'\nscope='scope-a'",
        ] {
            assert!(toml::from_str::<Config>(invalid).is_err(), "{invalid}");
        }
    }

    #[tokio::test]
    async fn loudness_tiers_and_timbre_mapping() {
        let provider = Arc::new(MockProvider::value(envelope(vec![
            hit("a", "loud", 0.05, "semantic"),
            hit("b", "middle", 0.15, "both"),
            hit("c", "quiet", 0.28, "semantic"),
            hit("d", "lexical-hit", -1.0, "lexical"),
            hit("e", "far", 0.31, "semantic"),
        ])));
        let (bells, status) = ring(&provider, &config(), MessageTargeting::DirectMessage).await;
        assert_eq!(status, BellStatus::Ok);
        // max_bells=3, sorted by loudness descending then distance ascending.
        // semantic(a)=3 dist=0.05, both(b)=3 dist=0.15, lexical(d)=1 dist=0.0
        assert_eq!(
            bells
                .iter()
                .map(|bell| (bell.loudness, bell.timbre))
                .collect::<Vec<_>>(),
            vec![
                (3, BellTimbre::Semantic),
                (3, BellTimbre::Both),
                (1, BellTimbre::Lexical),
            ]
        );
        assert!(bells.iter().all(|bell| bell.recall_id == "r_test"));
    }

    #[test]
    fn a_response_may_hold_sub_scopes_but_no_other_scope() {
        let provider = &config().providers[0];
        let parse = |scope: &str| {
            let mut other = hit("b", "other", 0.1, "semantic");
            other["scope"] = json!(scope);
            let own = hit("a", "own", 0.1, "semantic");
            parse_bells(envelope(vec![own, other]), provider, 0.6)
        };
        for scope in ["scope-a", "scope-a/persona", "scope-a/x/y", "global"] {
            let bells = parse(scope).unwrap();
            assert_eq!(bells.len(), 2, "{scope}");
            assert_eq!(bells[1].scope, scope);
        }
        for scope in [
            "scope-ab",
            "scope-a-b/x",
            "scope",
            "other/scope-a",
            "global/x",
            "",
        ] {
            assert!(parse(scope).is_err(), "{scope:?}");
        }
    }

    #[tokio::test]
    async fn timeout_error_and_malformed_fail_open() {
        for response in [
            MockResponse::Error,
            MockResponse::Value(json!({ "not": "recall" })),
            MockResponse::Value(json!({
                "recall_id": "r_cross_scope",
                "results": [{
                    "id": "x",
                    "name": "cross-scope",
                    "scope": "someone-else",
                    "distance": 0.01,
                    "match_type": "semantic"
                }]
            })),
            MockResponse::Value(envelope(vec![hit("x", "unknown", 0.01, "mystery")])),
        ] {
            let provider = Arc::new(MockProvider {
                calls: AtomicUsize::new(0),
                requests: StdMutex::new(Vec::new()),
                response,
            });
            let outcome = ring(&provider, &config(), MessageTargeting::DirectMessage).await;
            assert_eq!(outcome, (vec![], BellStatus::Error));
            assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
        }

        let provider = Arc::new(MockProvider {
            calls: AtomicUsize::new(0),
            requests: StdMutex::new(Vec::new()),
            response: MockResponse::Pending,
        });
        let mut short = config();
        short.deadline_ms = 1;
        let outcome = ring(&provider, &short, MessageTargeting::DirectMessage).await;
        assert_eq!(outcome, (vec![], BellStatus::Timeout));
        assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn evaluate_returns_bells_without_injecting_metadata() {
        let (url, calls) =
            spawn_memory_mcp(envelope(vec![hit("a", "memory-name", 0.1, "semantic")])).await;
        let original = NotificationEvent::Message(message(MessageTargeting::DirectMessage));
        let before = original.clone().fixture_notification();
        let (observed, bells, status) = BellEvaluator::default()
            .evaluate(original, &fixture_config(url))
            .await;
        assert_eq!(observed.fixture_notification(), before);
        assert_eq!(status, Some(BellStatus::Ok));
        assert_eq!(bells.len(), 1);
        assert_eq!(bells[0].memory_name, "memory-name");
        assert_eq!(calls.lock().unwrap().len(), 1);
    }

    #[test]
    fn render_bells_produces_compact_format_with_provenance() {
        let bells = vec![
            Bell {
                provider_url: "http://memory/mcp".to_owned(),
                provider_alias: "personal".to_owned(),
                scope: "scope-b".to_owned(),
                recall_id: "r_test".to_owned(),
                memory_id: "a".to_owned(),
                memory_name: "person-example".to_owned(),
                timbre: BellTimbre::Semantic,
                distance: 0.12,
                loudness: 3,
                provider_rank: 0,
            },
            Bell {
                provider_url: "http://cc/mcp".to_owned(),
                provider_alias: "cc".to_owned(),
                scope: "shared".to_owned(),
                recall_id: "r_test2".to_owned(),
                memory_id: "b".to_owned(),
                memory_name: "construct-cosmology".to_owned(),
                timbre: BellTimbre::Both,
                distance: 0.25,
                loudness: 2,
                provider_rank: 0,
            },
        ];
        assert_eq!(
            render_bells(&bells),
            "3s scope-b/person-example@personal d=0.12 id=a rid=r_test;2b shared/construct-cosmology@cc d=0.25 id=b rid=r_test2"
        );
    }

    #[tokio::test]
    async fn max_bells_truncation_is_deterministic() {
        let provider = Arc::new(MockProvider::value(envelope(vec![
            hit("c", "same", 0.1, "semantic"),
            hit("b", "same", 0.1, "semantic"),
            hit("a", "first", 0.05, "semantic"),
        ])));
        let mut limited = config();
        limited.max_bells = 2;
        let (bells, _) = ring(&provider, &limited, MessageTargeting::DirectMessage).await;
        assert_eq!(
            bells
                .iter()
                .map(|bell| bell.memory_id.as_str())
                .collect::<Vec<_>>(),
            vec!["a", "b"]
        );
    }

    #[tokio::test]
    async fn lexical_bell_does_not_displace_louder_semantic_on_truncation() {
        let provider = Arc::new(MockProvider::value(envelope(vec![
            hit("semantic-hit", "loud-semantic", 0.05, "semantic"),
            hit("lexical-hit", "quiet-lexical", -1.0, "lexical"),
        ])));
        let mut limited = config();
        limited.max_bells = 1;
        let (bells, _) = ring(&provider, &limited, MessageTargeting::DirectMessage).await;
        assert_eq!(bells.len(), 1);
        assert_eq!(bells[0].memory_id, "semantic-hit");
        assert_eq!(bells[0].loudness, 3);
        assert_eq!(bells[0].timbre, BellTimbre::Semantic);
    }

    #[tokio::test]
    async fn all_trigger_rings_on_ambient_messages() {
        let (url, calls) =
            spawn_memory_mcp(envelope(vec![hit("a", "found", 0.1, "semantic")])).await;
        let mut all_config = fixture_config(url);
        all_config.trigger = crate::config::BellTrigger::All;
        let event = NotificationEvent::Message(message(MessageTargeting::Ambient));
        let (_, bells, status) = BellEvaluator::default().evaluate(event, &all_config).await;
        assert_eq!(status, Some(BellStatus::Ok));
        assert_eq!(bells.len(), 1);
        assert_eq!(calls.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn channel_override_trigger_takes_precedence() {
        let (url, calls) =
            spawn_memory_mcp(envelope(vec![hit("a", "found", 0.1, "semantic")])).await;
        let mut override_config = fixture_config(url);
        override_config.trigger = crate::config::BellTrigger::Directed;
        override_config.channel_overrides = vec![crate::config::BellChannelOverride {
            channel_id: "1".to_owned(),
            trigger: crate::config::BellTrigger::All,
        }];
        let event = NotificationEvent::Message(message(MessageTargeting::Ambient));
        let (_, bells, _) = BellEvaluator::default()
            .evaluate(event, &override_config)
            .await;
        assert_eq!(bells.len(), 1, "channel 1 has All trigger override");
        assert_eq!(calls.lock().unwrap().len(), 1);
    }

    #[test]
    fn zero_channel_id_is_rejected() {
        let parsed = toml::from_str::<Config>(
            "[bell_rings]\nenabled=true\ntrigger='all'\n\
            [bell_rings.provider]\nurl='http://memory/mcp'\nscope='scope-a'\n\
            [[bell_rings.channel_overrides]]\nchannel_id='0'\ntrigger='directed'",
        );
        assert!(parsed.is_err(), "channel_id=0 must be rejected");
    }

    #[tokio::test]
    async fn global_all_with_directed_channel_override_skips_ambient() {
        let (url, calls) =
            spawn_memory_mcp(envelope(vec![hit("a", "found", 0.1, "semantic")])).await;
        let mut override_config = fixture_config(url);
        override_config.trigger = crate::config::BellTrigger::All;
        override_config.channel_overrides = vec![crate::config::BellChannelOverride {
            channel_id: "1".to_owned(),
            trigger: crate::config::BellTrigger::Directed,
        }];
        let event = NotificationEvent::Message(message(MessageTargeting::Ambient));
        let (_, bells, status) = BellEvaluator::default()
            .evaluate(event, &override_config)
            .await;
        assert!(bells.is_empty());
        assert_eq!(
            status, None,
            "channel 1 overrides to directed, ambient should be skipped"
        );
        assert!(calls.lock().unwrap().is_empty());
    }

    #[test]
    fn duplicate_provider_aliases_are_rejected() {
        let parsed = toml::from_str::<Config>(
            "[bell_rings]\nenabled=true\n\
            [[bell_rings.providers]]\nurl='http://personal/mcp'\nscope='scope-b'\nalias='same'\n\
            [[bell_rings.providers]]\nurl='http://shared/mcp'\nscope='shared'\nalias='same'",
        );
        assert!(parsed.is_err(), "duplicate aliases must be rejected");
    }

    #[test]
    fn whitespace_only_alias_is_rejected() {
        let parsed = toml::from_str::<Config>(
            "[bell_rings]\nenabled=true\n\
            [[bell_rings.providers]]\nurl='http://personal/mcp'\nscope='scope-b'\nalias='   '",
        );
        assert!(parsed.is_err(), "whitespace-only alias must be rejected");
    }

    #[test]
    fn case_insensitive_alias_collision_is_rejected() {
        let parsed = toml::from_str::<Config>(
            "[bell_rings]\nenabled=true\n\
            [[bell_rings.providers]]\nurl='http://personal/mcp'\nscope='scope-b'\nalias='cc'\n\
            [[bell_rings.providers]]\nurl='http://shared/mcp'\nscope='shared'\nalias=' CC '",
        );
        assert!(
            parsed.is_err(),
            "case-insensitive alias collision must be rejected"
        );
    }

    #[test]
    fn alias_whitespace_is_trimmed_at_parse_time() {
        let cfg: Config = toml::from_str(
            "[bell_rings]\nenabled=true\n\
            [[bell_rings.providers]]\nurl='http://personal/mcp'\nscope='scope-b'\nalias='  personal  '",
        )
        .unwrap();
        assert_eq!(
            cfg.bell_rings.providers[0].alias(),
            "personal",
            "alias whitespace should be trimmed"
        );
    }

    #[test]
    fn render_bells_prints_each_provider_rid_once_and_rounds_distance() {
        let hit = |alias: &str, id: &str, distance: f64| Bell {
            provider_url: "http://localhost/mcp".to_owned(),
            provider_alias: alias.to_owned(),
            scope: "s".to_owned(),
            recall_id: format!("r_{alias}"),
            memory_id: id.to_owned(),
            memory_name: "m".to_owned(),
            timbre: BellTimbre::Semantic,
            distance,
            loudness: 1,
            provider_rank: 0,
        };
        let bells = [
            hit("one", "a", 0.123_456_789),
            hit("two", "b", 0.5),
            hit("one", "c", 0.25),
        ];
        assert_eq!(
            render_bells(&bells),
            "1s s/m@one d=0.123 id=a rid=r_one;1s s/m@two d=0.5 id=b rid=r_two;1s s/m@one d=0.25 id=c"
        );
    }

    #[test]
    fn render_bells_preserves_distance_precision() {
        let bells = vec![Bell {
            loudness: 1,
            timbre: BellTimbre::Semantic,
            scope: "scope-b".to_owned(),
            memory_name: "test".to_owned(),
            provider_alias: "personal".to_owned(),
            provider_url: "http://localhost/mcp".to_owned(),
            provider_rank: 0,
            distance: 0.004,
            memory_id: "a".to_owned(),
            recall_id: "r_1".to_owned(),
        }];
        let rendered = render_bells(&bells);
        assert!(
            rendered.contains("d=0.004"),
            "distance 0.004 must not be rounded to 0.00, got: {rendered}"
        );
    }

    #[test]
    fn legacy_singular_provider_config_still_works() {
        let cfg: Config = toml::from_str(
            "[bell_rings]\nenabled=true\n[bell_rings.provider]\nurl='http://memory/mcp'\nscope='scope-a'",
        )
        .unwrap();
        assert_eq!(cfg.bell_rings.providers.len(), 1);
        assert_eq!(cfg.bell_rings.providers[0].scope.as_str(), "scope-a");
    }

    #[test]
    fn multi_provider_config_works() {
        let cfg: Config = toml::from_str(
            "[bell_rings]\nenabled=true\n\
            [[bell_rings.providers]]\nurl='http://personal/mcp'\nscope='scope-b'\n\
            [[bell_rings.providers]]\nurl='http://shared/mcp'\nscope='shared'",
        )
        .unwrap();
        assert_eq!(cfg.bell_rings.providers.len(), 2);
        assert_eq!(cfg.bell_rings.providers[0].scope.as_str(), "scope-b");
        assert_eq!(cfg.bell_rings.providers[1].scope.as_str(), "shared");
    }

    #[test]
    fn trigger_all_config_parses() {
        let cfg: Config = toml::from_str(
            "[bell_rings]\nenabled=true\ntrigger='all'\n\
            [bell_rings.provider]\nurl='http://memory/mcp'\nscope='scope-a'",
        )
        .unwrap();
        assert_eq!(cfg.bell_rings.trigger, crate::config::BellTrigger::All);
    }

    #[tokio::test(start_paused = true)]
    async fn hung_connect_ends_at_the_total_deadline() {
        let provider = Arc::new(SlowProvider {
            connect: Duration::from_secs(3_600),
            recall: Duration::ZERO,
        });
        let start = tokio::time::Instant::now();
        let outcome = ring(&provider, &config(), MessageTargeting::DirectMessage).await;
        let elapsed = start.elapsed();
        assert_eq!(outcome, (vec![], BellStatus::Timeout));
        assert!(
            elapsed < Duration::from_secs(1),
            "a 300 ms deadline must bound the connect, took {elapsed:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn connect_and_recall_share_one_deadline() {
        let provider = Arc::new(SlowProvider {
            connect: Duration::from_millis(200),
            recall: Duration::from_millis(200),
        });
        let outcome = ring(&provider, &config(), MessageTargeting::DirectMessage).await;
        assert_eq!(outcome, (vec![], BellStatus::Timeout));
    }

    /// Evaluates one message while `clock` moves time by the 300 ms deadline.
    async fn ring_until_deadline(
        evaluator: &BellEvaluator,
        config: &BellRingsConfig,
        clock: impl Future<Output = ()>,
    ) {
        let event = NotificationEvent::Message(message(MessageTargeting::DirectMessage));
        let start = tokio::time::Instant::now();
        let ((_, bells, status), ()) = tokio::join!(evaluator.evaluate(event, config), clock);
        assert_eq!((bells, status), (vec![], Some(BellStatus::Timeout)));
        assert_eq!(start.elapsed(), Duration::from_millis(300));
    }

    #[tokio::test(start_paused = true)]
    async fn slow_provider_reconnects_under_steady_traffic_after_a_hang() {
        // A running blocking task stops tokio from auto-advancing the clock
        // while the sockets are busy, so only `advance` moves time. The limit
        // makes a regression fail instead of waiting forever.
        let (_frozen, thaw) = std_mpsc::channel::<()>();
        tokio::task::spawn_blocking(move || thaw.recv_timeout(Duration::from_secs(30)));

        let step = Duration::from_millis(300);
        let (handshake_tx, mut handshakes) = mpsc::unbounded_channel();
        let recalled = envelope(vec![hit("a", "found", 0.1, "semantic")]);
        let (url, _) = spawn_gated_memory_mcp(recalled, Some(handshake_tx)).await;
        let mut config = fixture_config(url);
        config.deadline_ms = 300;
        let evaluator = BellEvaluator::default();

        // The first handshake starts at 0 s and hangs until its 5 s limit.
        let mut hung = None;
        ring_until_deadline(&evaluator, &config, async {
            hung = handshakes.recv().await;
            tokio::time::advance(step).await;
        })
        .await;
        assert!(hung.is_some());
        for _ in 0..15 {
            ring_until_deadline(&evaluator, &config, tokio::time::advance(step)).await;
        }

        // The message that waits from 4.8 s to 5.1 s starts the second one.
        let mut slow = None;
        ring_until_deadline(&evaluator, &config, async {
            tokio::time::advance(Duration::from_millis(250)).await;
            slow = handshakes.recv().await;
            tokio::time::advance(Duration::from_millis(50)).await;
        })
        .await;

        // It stays the only one for 3 s of further messages, then succeeds.
        for _ in 0..10 {
            ring_until_deadline(&evaluator, &config, tokio::time::advance(step)).await;
        }
        assert!(handshakes.try_recv().is_err());
        slow.unwrap().send(()).unwrap();

        let event = NotificationEvent::Message(message(MessageTargeting::DirectMessage));
        let (_, bells, status) = evaluator.evaluate(event, &config).await;
        assert_eq!(status, Some(BellStatus::Ok));
        assert_eq!(bells.len(), 1);
        assert_eq!(bells[0].memory_name, "found");
    }

    #[tokio::test]
    async fn multi_provider_hanging_connect_is_bounded() {
        // A provider pointing at a listener that never completes the MCP
        // handshake must not stall the inbound loop. The 300 ms deadline
        // should fire and the provider should be skipped.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        // Accept but never send data — simulates a hanging handshake.
        tokio::spawn(async move {
            loop {
                let (_socket, _) = listener.accept().await.unwrap();
                tokio::time::sleep(Duration::from_secs(600)).await;
            }
        });

        let registry = BellEvaluator::default();
        let cfg = BellRingsConfig {
            enabled: true,
            mode: crate::config::BellMode::Live,
            providers: vec![BellProviderConfig {
                url: BellProviderUrl::parse(format!("http://{addr}/mcp")).unwrap(),
                scope: BellScope::parse("test").unwrap(),
                alias: None,
            }],
            trigger: crate::config::BellTrigger::Directed,
            channel_overrides: vec![],
            max_semantic_distance: 0.3,
            max_bells: 3,
            deadline_ms: 300,
        };
        let providers = registry.providers_for(&cfg).await;
        let event = message(MessageTargeting::GuildDirected(MentionKind::DirectMention));

        let start = tokio::time::Instant::now();
        let (bells, status) = evaluate_multi_provider(&event, &cfg, &providers).await;
        let elapsed = start.elapsed();

        assert!(
            elapsed < Duration::from_secs(5),
            "hanging connect must be bounded, took {:?}",
            elapsed
        );
        assert!(
            bells.is_empty(),
            "no bells from a provider that never connected"
        );
        assert_eq!(
            status,
            BellStatus::Timeout,
            "hanging provider (timeout, not error) should produce Timeout, got {status:?}"
        );
    }

    /// Minimal Streamable HTTP MCP endpoint that answers with plain JSON
    /// responses and records every `tools/call` request it receives.
    async fn spawn_memory_mcp(recall_result: Value) -> (String, Arc<StdMutex<Vec<Value>>>) {
        spawn_gated_memory_mcp(recall_result, None).await
    }

    /// Like `spawn_memory_mcp`, but with `handshakes` each `initialize` sends
    /// a sender there and is answered only after that sender is used.
    async fn spawn_gated_memory_mcp(
        recall_result: Value,
        handshakes: Option<mpsc::UnboundedSender<oneshot::Sender<()>>>,
    ) -> (String, Arc<StdMutex<Vec<Value>>>) {
        use axum::{Json, Router, http::StatusCode, response::IntoResponse, routing::post};

        let calls = Arc::new(StdMutex::new(Vec::new()));
        let seen = Arc::clone(&calls);
        let handler = move |Json(request): Json<Value>| {
            let seen = Arc::clone(&seen);
            let recall_result = recall_result.clone();
            let handshakes = handshakes.clone();
            async move {
                let Some(id) = request.get("id").cloned() else {
                    return StatusCode::ACCEPTED.into_response();
                };
                if request["method"] == "initialize"
                    && let Some(handshakes) = handshakes
                {
                    let (answer, answered) = oneshot::channel();
                    handshakes.send(answer).unwrap();
                    answered.await.unwrap();
                }
                let result = match request["method"].as_str() {
                    Some("initialize") => json!({
                        "protocolVersion": request["params"]["protocolVersion"],
                        "capabilities": { "tools": {} },
                        "serverInfo": { "name": "memory-mcp-fixture", "version": "0" },
                    }),
                    Some("tools/call") => {
                        seen.lock().unwrap().push(request["params"].clone());
                        json!({
                            "content": [{ "type": "text", "text": recall_result.to_string() }],
                            "isError": false,
                        })
                    }
                    _ => return StatusCode::NOT_FOUND.into_response(),
                };
                Json(json!({ "jsonrpc": "2.0", "id": id, "result": result })).into_response()
            }
        };
        let app = Router::new().route(
            "/mcp",
            post(handler).get(|| async { StatusCode::METHOD_NOT_ALLOWED }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (format!("http://{addr}/mcp"), calls)
    }

    #[tokio::test]
    async fn multi_provider_recalls_over_streamable_http() {
        let mut memory = hit("m_1", "bridge notes", 0.1, "semantic");
        memory["scope"] = json!("fixture-scope");
        let (url, calls) = spawn_memory_mcp(envelope(vec![memory])).await;
        let registry = BellEvaluator::default();
        let cfg = BellRingsConfig {
            providers: vec![BellProviderConfig {
                url: BellProviderUrl::parse(url).unwrap(),
                scope: BellScope::parse("fixture-scope").unwrap(),
                alias: None,
            }],
            deadline_ms: 5_000,
            ..config()
        };
        let providers = registry.providers_for(&cfg).await;
        let event = message(MessageTargeting::GuildDirected(MentionKind::DirectMention));

        let (bells, status) = evaluate_multi_provider(&event, &cfg, &providers).await;

        assert_eq!(status, BellStatus::Ok);
        let names: Vec<_> = bells.iter().map(|bell| bell.memory_name.as_str()).collect();
        assert_eq!(names, ["bridge notes"]);
        let calls = calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0]["name"], "recall");
        assert_eq!(
            calls[0]["arguments"],
            json!({ "query": "query text", "scope": "fixture-scope", "limit": cfg.max_bells })
        );
    }

    #[tokio::test]
    async fn connection_warnings_name_the_provider_and_not_its_address() {
        #[derive(Clone, Default)]
        struct Log(Arc<StdMutex<Vec<u8>>>);
        impl std::io::Write for Log {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(bytes);
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        let log = Log::default();
        let writer = log.clone();
        // While only one subscriber exists, tracing asks the thread that logs a
        // line first whether anyone wants it, and keeps the answer for all. A
        // test beside this one, with no subscriber, would say no. With a second
        // one alive, tracing asks them all.
        let _second = tracing::Dispatch::new(tracing_subscriber::registry());
        let subscriber = tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish();
        // The handshake runs in a spawned task, which this runtime polls on
        // the same thread.
        let _guard = tracing::subscriber::set_default(subscriber);

        let refused = MemoryMcpProvider::new(
            "http://127.0.0.1:1/mcp?key=query-canary".to_owned(),
            "personal".to_owned(),
        );
        assert_eq!(
            refused.ensure_connected().await,
            Err(BellProviderError::Transport)
        );

        // Repeats the request line in its answer, as some servers do.
        let app = axum::Router::new().fallback(|| async {
            (
                axum::http::StatusCode::NOT_FOUND,
                "Cannot POST /mcp?key=query-canary",
            )
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let echoing = MemoryMcpProvider::new(
            format!("http://{address}/mcp?key=query-canary"),
            "echoing".to_owned(),
        );
        assert_eq!(
            echoing.ensure_connected().await,
            Err(BellProviderError::Transport)
        );

        // Accepts the connection and never answers it.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let hanging = MemoryMcpProvider::new(
            format!(
                "http://{}/mcp?key=query-canary",
                listener.local_addr().unwrap()
            ),
            "shared".to_owned(),
        );
        tokio::time::pause();
        assert_eq!(
            hanging.ensure_connected().await,
            Err(BellProviderError::TimedOut)
        );

        let log = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
        // rmcp logs under its own target, which Dione's default filter leaves out.
        let warnings: Vec<&str> = log
            .lines()
            .filter(|line| line.contains("bell provider"))
            .collect();
        assert_eq!(warnings.len(), 3, "{log}");
        assert!(warnings[0].contains("provider=personal"), "{log}");
        assert!(warnings[0].contains("Connection refused"), "{log}");
        assert!(warnings[1].contains("provider=echoing"), "{log}");
        assert!(warnings[1].contains("HTTP 404"), "{log}");
        assert!(warnings[2].contains("provider=shared"), "{log}");
        for warning in warnings {
            assert!(!warning.contains("query-canary"), "{warning}");
            assert!(!warning.contains("://"), "{warning}");
        }
    }

    #[tokio::test]
    async fn multi_provider_connect_error_reports_error_not_timeout() {
        // A provider pointing at a refused port produces Error, not Timeout.
        let registry = BellEvaluator::default();
        let cfg = BellRingsConfig {
            enabled: true,
            mode: crate::config::BellMode::Live,
            providers: vec![BellProviderConfig {
                url: BellProviderUrl::parse("http://127.0.0.1:1/mcp").unwrap(),
                scope: BellScope::parse("test").unwrap(),
                alias: None,
            }],
            trigger: crate::config::BellTrigger::Directed,
            channel_overrides: vec![],
            max_semantic_distance: 0.3,
            max_bells: 3,
            deadline_ms: 2_000,
        };
        let providers = registry.providers_for(&cfg).await;
        let event = message(MessageTargeting::GuildDirected(MentionKind::DirectMention));

        let (bells, status) = evaluate_multi_provider(&event, &cfg, &providers).await;

        assert!(bells.is_empty(), "no bells from a refused connection");
        assert_eq!(
            status,
            BellStatus::Error,
            "immediate connection failure should produce Error, got {status:?}"
        );
    }

    #[tokio::test]
    async fn a_provider_that_was_off_or_removed_starts_a_new_session() {
        let turn_off: fn(&mut BellRingsConfig) = |config| config.enabled = false;
        let remove: fn(&mut BellRingsConfig) = |config| config.providers.clear();
        for (name, change) in [("off", turn_off), ("removed", remove)] {
            let (handshake_tx, mut handshakes) = mpsc::unbounded_channel::<oneshot::Sender<()>>();
            let started = Arc::new(AtomicUsize::new(0));
            let counter = started.clone();
            tokio::spawn(async move {
                while let Some(answer) = handshakes.recv().await {
                    counter.fetch_add(1, Ordering::SeqCst);
                    let _ = answer.send(());
                }
            });
            let recalled = envelope(vec![hit("a", "found", 0.1, "semantic")]);
            let (url, _) = spawn_gated_memory_mcp(recalled, Some(handshake_tx)).await;
            let on = fixture_config(url);
            let mut changed = on.clone();
            change(&mut changed);

            let evaluator = BellEvaluator::default();
            for (config, status, sessions) in [
                (&on, Some(BellStatus::Ok), 1),
                (&on, Some(BellStatus::Ok), 1),
                (&changed, None, 1),
                (&on, Some(BellStatus::Ok), 2),
            ] {
                let event = NotificationEvent::Message(message(MessageTargeting::DirectMessage));
                assert_eq!(evaluator.evaluate(event, config).await.2, status, "{name}");
                assert_eq!(started.load(Ordering::SeqCst), sessions, "{name}");
            }
        }
    }

    /// Shadow rings its bells in the background. The sessions must still follow
    /// the events in order (#249).
    #[tokio::test]
    async fn bells_off_in_shadow_mode_end_the_session_before_the_next_event() {
        let (handshake_tx, mut handshakes) = mpsc::unbounded_channel::<oneshot::Sender<()>>();
        let started = Arc::new(AtomicUsize::new(0));
        let counter = started.clone();
        tokio::spawn(async move {
            while let Some(answer) = handshakes.recv().await {
                counter.fetch_add(1, Ordering::SeqCst);
                let _ = answer.send(());
            }
        });
        let recalled = envelope(vec![hit("a", "found", 0.1, "semantic")]);
        let (url, _) = spawn_gated_memory_mcp(recalled, Some(handshake_tx)).await;
        let evaluator = Arc::new(BellEvaluator::default());
        for (mode, enabled, status, sessions) in [
            (BellMode::Live, true, Some(BellStatus::Ok), 1),
            (BellMode::Shadow, false, None, 1),
            (BellMode::Live, true, Some(BellStatus::Ok), 2),
        ] {
            let mut raw = Config {
                bell_rings: fixture_config(url.clone()),
                ..Config::default()
            };
            raw.bell_rings.mode = mode;
            raw.bell_rings.enabled = enabled;
            let config = LoadedConfig::from_raw(raw);
            let event = NotificationEvent::Message(message(MessageTargeting::DirectMessage));
            let NotificationEvent::Message(rung) =
                crate::mcp::server::prepare_bells(event, &config, &evaluator).await
            else {
                unreachable!()
            };
            assert_eq!(rung.bells_status, status);
            assert_eq!(started.load(Ordering::SeqCst), sessions);
        }
    }

    #[tokio::test]
    async fn providers_that_differ_only_in_alias_connect_at_the_same_time() {
        let (handshake_tx, mut handshakes) = mpsc::unbounded_channel();
        let recalled = envelope(vec![hit("a", "found", 0.1, "semantic")]);
        let (url, _) = spawn_gated_memory_mcp(recalled, Some(handshake_tx)).await;
        let mut config = fixture_config(url);
        config.deadline_ms = 10_000;
        let mut other = config.providers[0].clone();
        other.alias = Some("other".to_owned());
        config.providers.push(other);

        let evaluator = BellEvaluator::default();
        let event = NotificationEvent::Message(message(MessageTargeting::DirectMessage));
        // Neither handshake is answered until both have started.
        let answer_both = async {
            let first: oneshot::Sender<()> = handshakes.recv().await.unwrap();
            let second = tokio::time::timeout(Duration::from_secs(5), handshakes.recv())
                .await
                .expect("the second provider doesn't wait for the first")
                .unwrap();
            first.send(()).unwrap();
            second.send(()).unwrap();
        };
        let ((_, bells, status), ()) =
            tokio::join!(evaluator.evaluate(event, &config), answer_both);

        assert_eq!(status, Some(BellStatus::Ok));
        let mut aliases: Vec<_> = bells
            .iter()
            .map(|bell| bell.provider_alias.as_str())
            .collect();
        aliases.sort_unstable();
        assert_eq!(aliases, ["other", "scope-a"]);
    }

    #[tokio::test]
    async fn multi_provider_mixed_ready_and_error_reports_partial_error() {
        // One provider answers and one refuses the connection.
        let recalled = envelope(vec![hit("a", "found", 0.1, "semantic")]);
        let (url, _) = spawn_memory_mcp(recalled).await;
        let mut cfg = fixture_config(url);
        cfg.providers.push(BellProviderConfig {
            url: BellProviderUrl::parse("http://127.0.0.1:1/mcp").unwrap(),
            scope: BellScope::parse("error-scope").unwrap(),
            alias: None,
        });
        let providers = BellEvaluator::default().providers_for(&cfg).await;
        let event = message(MessageTargeting::GuildDirected(MentionKind::DirectMention));

        let (bells, status) = evaluate_multi_provider(&event, &cfg, &providers).await;

        assert_eq!(bells.len(), 1);
        assert_eq!(status, BellStatus::PartialError);
    }
}
