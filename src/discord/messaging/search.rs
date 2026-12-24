//! Guild search requests, Discord execution, and authorized message observations.
use crate::{
    config::LoadedConfig,
    discord::{
        ids::Snowflake,
        messaging::{
            MessagingCtx,
            queries::{MessageView, ObservationError, check_forwards},
            search_scope::{ScopeError, SearchScope},
        },
        search_wire::{deserialize_channel_ids, deserialize_timestamp, deserialize_user_ids},
    },
    state::SharedState,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use serenity::model::{
    channel::Message,
    id::{ChannelId, GuildId, MessageId, UserId},
};
use std::collections::BTreeMap;
use thiserror::Error;

/// A rejected search input, before HTTP execution.
#[derive(Debug, Error)]
#[error("{kind}")]
pub(crate) struct SearchPreparationError {
    #[source]
    kind: SearchPreparationErrorKind,
}

/// Exhaustive reasons a search request cannot be prepared.
#[derive(Debug, Error)]
pub(crate) enum SearchPreparationErrorKind {
    #[error(
        "at least one search filter is required (content, author_id, mentions, has, before, after, or channel_id)"
    )]
    NoFilters,
    #[error("invalid date '{0}': expected YYYY-MM-DD")]
    InvalidDate(String),
    #[error("search limit must be 1..=25, got {0}")]
    InvalidLimit(u64),
    #[error("search offset must be 0..=9975, got {0}")]
    InvalidOffset(u64),
}

impl From<SearchPreparationErrorKind> for SearchPreparationError {
    fn from(kind: SearchPreparationErrorKind) -> Self {
        Self { kind }
    }
}

/// Search result limit, validated to Discord's 1..=25 range. Default: 25.
#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(try_from = "u64")]
pub(crate) struct SearchLimit(u8);

impl SearchLimit {
    pub(crate) fn get(self) -> u8 {
        self.0
    }
}

impl Default for SearchLimit {
    fn default() -> Self {
        Self(25)
    }
}

impl TryFrom<u64> for SearchLimit {
    type Error = SearchPreparationError;

    fn try_from(v: u64) -> Result<Self, Self::Error> {
        if !(1..=25).contains(&v) {
            return Err(SearchPreparationErrorKind::InvalidLimit(v).into());
        }
        u8::try_from(v)
            .map(Self)
            .map_err(|_| SearchPreparationErrorKind::InvalidLimit(v).into())
    }
}

/// Search result offset, validated to 0..=9975. Default: 0.
#[derive(Debug, Clone, Copy, Default, Deserialize)]
#[serde(try_from = "u64")]
pub(crate) struct SearchOffset(u16);

impl SearchOffset {
    pub(crate) fn get(self) -> u16 {
        self.0
    }
}

impl TryFrom<u64> for SearchOffset {
    type Error = SearchPreparationError;

    fn try_from(v: u64) -> Result<Self, Self::Error> {
        if v > 9975 {
            return Err(SearchPreparationErrorKind::InvalidOffset(v).into());
        }
        u16::try_from(v)
            .map(Self)
            .map_err(|_| SearchPreparationErrorKind::InvalidOffset(v).into())
    }
}

/// A message identity or calendar date used as a search bound.
#[derive(Debug, Clone)]
pub(crate) enum SearchTimestamp {
    MessageId(MessageId),
    Date(chrono::NaiveDate),
}

impl SearchTimestamp {
    /// Date bounds preserve epoch zero and the existing wrapping snowflake conversion.
    pub(crate) fn to_query_param(&self) -> Result<String, SearchPreparationError> {
        match self {
            Self::MessageId(id) => Ok(id.to_string()),
            Self::Date(nd) => {
                let dt = nd
                    .and_hms_opt(0, 0, 0)
                    .ok_or_else(|| SearchPreparationErrorKind::InvalidDate(nd.to_string()))?;
                let ms = dt.and_utc().timestamp_millis();
                let discord_ms = ms - DISCORD_EPOCH_MS;
                let discord_ms = u64::try_from(discord_ms).map_err(|_| {
                    SearchPreparationErrorKind::InvalidDate(format!(
                        "{nd}: date is before Discord epoch (2015-01-01)"
                    ))
                })?;
                Ok(discord_ms.wrapping_shl(22).to_string())
            }
        }
    }
}

/// Attachment type filter for search.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum SearchHas {
    Link,
    Embed,
    File,
    Video,
    Image,
    Sound,
    Sticker,
}

/// Sort field for search results.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum SortBy {
    Timestamp,
    Relevance,
}

/// Sort direction for search results.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum SortOrder {
    Asc,
    Desc,
}

const DISCORD_EPOCH_MS: i64 = 1_420_070_400_000;

/// Owner search arguments, as the `search_messages` tool accepts them.
#[derive(Debug, Deserialize)]
pub(crate) struct SearchArguments {
    #[serde(default)]
    pub(crate) content: Option<String>,
    #[serde(
        default,
        rename = "author_id",
        deserialize_with = "deserialize_user_ids"
    )]
    pub(crate) author_ids: Vec<UserId>,
    #[serde(default, deserialize_with = "deserialize_user_ids")]
    pub(crate) mentions: Vec<UserId>,
    #[serde(default)]
    pub(crate) has: Vec<SearchHas>,
    /// Snowflake ID or ISO 8601 date (YYYY-MM-DD). Converted to `max_id`.
    #[serde(default, deserialize_with = "deserialize_timestamp")]
    pub(crate) before: Option<SearchTimestamp>,
    /// Snowflake ID or ISO 8601 date (YYYY-MM-DD). Converted to `min_id`.
    #[serde(default, deserialize_with = "deserialize_timestamp")]
    pub(crate) after: Option<SearchTimestamp>,
    #[serde(
        default,
        rename = "channel_id",
        deserialize_with = "deserialize_channel_ids"
    )]
    pub(crate) channel_ids: Vec<ChannelId>,
    #[serde(default)]
    pub(crate) pinned: Option<bool>,
    #[serde(default)]
    pub(crate) sort_by: Option<SortBy>,
    #[serde(default)]
    pub(crate) sort_order: Option<SortOrder>,
    #[serde(default)]
    pub(crate) limit: Option<SearchLimit>,
    #[serde(default)]
    pub(crate) offset: Option<SearchOffset>,
}

impl SearchArguments {
    fn has_any_filter(&self) -> bool {
        self.content.is_some()
            || !self.author_ids.is_empty()
            || !self.mentions.is_empty()
            || !self.has.is_empty()
            || self.before.is_some()
            || self.after.is_some()
            || !self.channel_ids.is_empty()
            || self.pinned.is_some()
    }
}

/// Serde's name for a unit variant: the same name `Deserialize` accepts.
fn wire_name(value: impl Serialize) -> String {
    serde_json::to_value(value)
        .ok()
        .and_then(|name| name.as_str().map(str::to_owned))
        .unwrap_or_default()
}

/// A guild search with a filter and prepared bounds. It isn't limited to
/// readable channels until a [`SearchScope`] is added.
#[derive(Debug)]
pub(crate) struct SearchRequest {
    guild: GuildId,
    /// The channels the caller named. Empty means every readable one.
    channels: Vec<ChannelId>,
    query: Vec<(&'static str, String)>,
    limit: SearchLimit,
    offset: SearchOffset,
}

impl SearchRequest {
    /// Refuses arguments without a filter, then encodes the Discord query.
    pub(crate) fn new(
        guild: GuildId,
        arguments: SearchArguments,
    ) -> Result<Self, SearchPreparationError> {
        if !arguments.has_any_filter() {
            return Err(SearchPreparationErrorKind::NoFilters.into());
        }
        let mut query: Vec<(&'static str, String)> = Vec::new();

        if let Some(content) = arguments.content {
            query.push(("content", content));
        }
        for id in &arguments.author_ids {
            query.push(("author_id", id.get().to_string()));
        }
        for id in &arguments.mentions {
            query.push(("mentions", id.get().to_string()));
        }
        for h in &arguments.has {
            query.push(("has", wire_name(h)));
        }
        if let Some(ref before) = arguments.before {
            query.push(("max_id", before.to_query_param()?));
        }
        if let Some(ref after) = arguments.after {
            query.push(("min_id", after.to_query_param()?));
        }
        if let Some(pinned) = arguments.pinned {
            query.push(("pinned", pinned.to_string()));
        }
        if let Some(sort_by) = arguments.sort_by {
            query.push(("sort_by", wire_name(sort_by)));
        }
        if let Some(sort_order) = arguments.sort_order {
            query.push(("sort_order", wire_name(sort_order)));
        }

        let limit = arguments.limit.unwrap_or_default();
        query.push(("limit", limit.get().to_string()));

        let offset = arguments.offset.unwrap_or_default();
        if offset.get() > 0 {
            query.push(("offset", offset.get().to_string()));
        }

        Ok(Self {
            guild,
            channels: arguments.channel_ids,
            query,
            limit,
            offset,
        })
    }
}

/// An authorized message observation and its originating channel.
#[derive(Debug)]
pub(crate) struct SearchHit {
    channel: ChannelId,
    message: MessageView,
}

impl SearchHit {
    fn from_discord(config: &LoadedConfig, message: &Message) -> Result<Self, ObservationError> {
        Ok(Self {
            channel: message.channel_id,
            message: MessageView::from_discord(
                config,
                message,
                crate::core::context::ObservationOrigin::Search,
            )?,
        })
    }
    pub(crate) fn channel(&self) -> ChannelId {
        self.channel
    }
    pub(crate) fn message(&self) -> &MessageView {
        &self.message
    }
}

/// Ordered hits and continuation. Both count only messages the search covers.
#[derive(Debug)]
pub(crate) struct SearchPage {
    messages: Vec<SearchHit>,
    offset: SearchOffset,
    has_more: bool,
    not_searched: Vec<ChannelId>,
}

impl SearchPage {
    fn new(
        messages: Vec<SearchHit>,
        offset: SearchOffset,
        covered: usize,
        limit: SearchLimit,
    ) -> Self {
        Self {
            messages,
            offset,
            has_more: covered >= usize::from(limit.get()),
            not_searched: Vec::new(),
        }
    }
    pub(crate) fn messages(&self) -> &[SearchHit] {
        &self.messages
    }
    pub(crate) fn offset(&self) -> SearchOffset {
        self.offset
    }
    pub(crate) fn has_more(&self) -> bool {
        self.has_more
    }
    /// Configured channels the answer may lack.
    pub(crate) fn not_searched(&self) -> &[ChannelId] {
        &self.not_searched
    }
}

/// An execution failure retaining its guild and underlying cause.
#[derive(Debug, Error)]
#[error("search in guild {guild} failed: {kind}")]
pub(crate) struct SearchError {
    guild: GuildId,
    #[source]
    kind: SearchErrorKind,
}

impl SearchError {
    pub(crate) fn kind(&self) -> &SearchErrorKind {
        &self.kind
    }
}

/// Refusals before a search, and transport, status, and decoding failures from
/// an attempted one.
#[derive(Debug, Error)]
pub(crate) enum SearchErrorKind {
    #[error(transparent)]
    Scope(#[from] ScopeError),
    #[error(transparent)]
    Observation(#[from] ObservationError),
    #[error("HTTP request failed: {0}")]
    Request(#[source] reqwest::Error),
    #[error("rate limited by Discord, retry after {}s", retry_after_text(.retry_after))]
    RateLimited { retry_after: Option<String> },
    #[error("Discord API error {status}: {body}")]
    Api {
        status: reqwest::StatusCode,
        body: String,
    },
    #[error("failed to read response: {0}")]
    Read(#[source] reqwest::Error),
    #[error("failed to parse response: {0}")]
    Parse(#[source] serde_json::Error),
}

/// The `Retry-After` header text, or `unknown` when Discord sent none or it is not text.
pub(crate) fn retry_after_text(retry_after: &Option<String>) -> &str {
    retry_after.as_deref().unwrap_or("unknown")
}

/// Discord search endpoint; production always uses the fixed Discord API base.
pub(crate) struct SearchTransport {
    api_base: String,
}
impl Default for SearchTransport {
    fn default() -> Self {
        Self {
            api_base: "https://discord.com/api/v10".to_owned(),
        }
    }
}
impl SearchTransport {
    #[cfg(test)]
    /// Uses a local HTTP fixture endpoint.
    pub(crate) fn local(api_base: String) -> Self {
        Self { api_base }
    }

    /// Executes a prepared search over the channels the seat may read.
    pub(crate) async fn search_messages(
        &self,
        ctx: &MessagingCtx,
        request: SearchRequest,
    ) -> Result<SearchPage, SearchError> {
        let scope = SearchScope::resolve(ctx, request.guild, &request.channels)
            .await
            .map_err(|refusal| SearchError {
                guild: request.guild,
                kind: refusal.into(),
            })?;
        let url = format!(
            "{}/guilds/{}/messages/search",
            self.api_base,
            request.guild.get()
        );
        let http = reqwest::Client::builder()
            .use_rustls_tls()
            .build()
            .map_err(|source| SearchError {
                guild: request.guild,
                kind: SearchErrorKind::Request(source),
            })?
            .get(&url)
            .header("Authorization", ctx.http.token());
        execute_search(ctx, request, &scope, http).await
    }
}

async fn execute_search(
    ctx: &MessagingCtx,
    request: SearchRequest,
    scope: &SearchScope,
    http: reqwest::RequestBuilder,
) -> Result<SearchPage, SearchError> {
    let error = |kind| SearchError {
        guild: request.guild,
        kind,
    };
    let response = http
        .query(&request.query)
        .query(&scope.query())
        .send()
        .await
        .map_err(|source| error(SearchErrorKind::Request(source)))?;
    if response.status() == reqwest::StatusCode::TOO_MANY_REQUESTS {
        let retry_after = response
            .headers()
            .get("retry-after")
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        return Err(error(SearchErrorKind::RateLimited { retry_after }));
    }
    if !response.status().is_success() {
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        return Err(error(SearchErrorKind::Api { status, body }));
    }
    let text = response
        .text()
        .await
        .map_err(|source| error(SearchErrorKind::Read(source)))?;
    let body: Value =
        serde_json::from_str(&text).map_err(|source| error(SearchErrorKind::Parse(source)))?;
    let covered = covered_messages(scope, &*ctx.state.read().await, &body);
    let mut messages = parse_hits(&ctx.config, &covered)
        .map_err(|source| error(SearchErrorKind::Observation(source)))?;
    check_forwards(
        ctx,
        messages.iter_mut().map(|hit| &mut hit.message).collect(),
    )
    .await;
    let mut page = SearchPage::new(messages, request.offset, covered.len(), request.limit);
    page.not_searched = scope.not_searched().to_vec();
    Ok(page)
}

/// The first message of each result in a channel the scope covers.
///
/// The scope is in the query already. This check keeps the answer free of
/// other channels even if Discord reads that filter differently than expected.
fn covered_messages<'a>(
    scope: &SearchScope,
    state: &SharedState,
    body: &'a Value,
) -> Vec<&'a Value> {
    let entries = |key: &str| body[key].as_array().into_iter().flatten();
    let returned_parents: BTreeMap<ChannelId, ChannelId> = entries("threads")
        .filter_map(|thread| {
            Some((
                wire_channel(&thread["id"])?,
                wire_channel(&thread["parent_id"])?,
            ))
        })
        .collect();
    let parent = |channel: ChannelId| {
        returned_parents.get(&channel).copied().or_else(|| {
            let parent = state
                .thread_parents
                .get(&channel.get())
                .copied()
                .flatten()?;
            Snowflake::new(parent).map(Snowflake::channel)
        })
    };
    entries("messages")
        .filter_map(|group| group.as_array()?.first())
        .filter(|message| {
            wire_channel(&message["channel_id"])
                .is_some_and(|channel| scope.covers(channel, parent(channel)))
        })
        .collect()
}

/// A channel ID as Discord writes it, or as a number.
fn wire_channel(id: &Value) -> Option<ChannelId> {
    let id = id.as_u64().or_else(|| id.as_str()?.parse().ok())?;
    Snowflake::new(id).map(Snowflake::channel)
}

/// Skips a message that can't be read, with a warning.
fn parse_hits(
    config: &LoadedConfig,
    messages: &[&Value],
) -> Result<Vec<SearchHit>, ObservationError> {
    let mut hits = Vec::new();
    for &message in messages {
        match Message::deserialize(message) {
            Ok(message) => hits.push(SearchHit::from_discord(config, &message)?),
            Err(error) => tracing::warn!(
                %error,
                channel_id = %message["channel_id"],
                "failed to deserialize search result message, skipping"
            ),
        }
    }
    Ok(hits)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        config::{ChannelConfig, Config},
        discord::search_wire,
        ingress_ledger::IngressLedger,
        no_rly::consent::ConsentGate,
        state::new_state,
    };
    use serde_json::json;
    use std::{sync::Arc, time::Duration};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
        sync::oneshot,
        task::JoinHandle,
    };

    struct SearchHttpFixture {
        request: reqwest::RequestBuilder,
        received: oneshot::Receiver<String>,
        respond: oneshot::Sender<Vec<u8>>,
        server: JoinHandle<()>,
    }

    impl SearchHttpFixture {
        async fn new() -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let (captured, received) = oneshot::channel();
            let (respond, response) = oneshot::channel::<Vec<u8>>();
            let server = tokio::spawn(async move {
                tokio::time::timeout(Duration::from_secs(10), async move {
                    let (mut stream, _) = listener.accept().await.unwrap();
                    let mut request = Vec::new();
                    let mut buffer = [0; 1024];
                    while !request.windows(4).any(|part| part == b"\r\n\r\n") {
                        let read = stream.read(&mut buffer).await.unwrap();
                        assert_ne!(read, 0, "request ended before its headers");
                        request.extend_from_slice(&buffer[..read]);
                    }
                    captured.send(String::from_utf8(request).unwrap()).unwrap();
                    stream.write_all(&response.await.unwrap()).await.unwrap();
                    stream.shutdown().await.unwrap();
                })
                .await
                .expect("local search exchange timed out");
            });
            Self {
                request: reqwest::Client::new()
                    .get(format!("http://{address}/guilds/7/messages/search"))
                    .header("Authorization", "Bot fake"),
                received,
                respond,
                server,
            }
        }
    }

    fn search_context() -> MessagingCtx {
        let mut config = Config::default();
        config.channels.push(ChannelConfig {
            id: "42".into(),
            ..Default::default()
        });
        MessagingCtx::new(
            Arc::new(serenity::http::Http::new("fake")),
            new_state(),
            Arc::new(LoadedConfig::from_raw(config)),
            "/tmp".into(),
            Arc::new(ConsentGate::new(camino::Utf8Path::new("/tmp"))),
            Arc::new(IngressLedger::new()),
        )
    }

    fn http_response(status: &str, headers: &[u8], body: &str) -> Vec<u8> {
        let mut response = format!(
            "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n",
            body.len()
        )
        .into_bytes();
        response.extend_from_slice(headers);
        response.extend_from_slice(b"\r\n");
        response.extend_from_slice(body.as_bytes());
        response
    }

    async fn search_exchange(arguments: Value, response: Vec<u8>) -> (Value, String) {
        let fixture = SearchHttpFixture::new().await;
        fixture.respond.send(response).unwrap();
        let result = execute_search(
            &search_context(),
            search_wire::parse_request(GuildId::new(7), &arguments).unwrap(),
            &SearchScope::of(&[42]),
            fixture.request,
        )
        .await;
        let received = fixture.received.await.unwrap();
        fixture.server.await.unwrap();
        (search_wire::result(result), received)
    }

    /// The hits of a search that covers channel 42.
    fn filtered_wire(state: &SharedState, raw: &[Value]) -> Vec<Value> {
        let body = json!({"messages": raw});
        let covered = covered_messages(&SearchScope::of(&[42]), state, &body);
        let page = SearchPage::new(
            parse_hits(&LoadedConfig::from_raw(Config::default()), &covered).unwrap(),
            SearchOffset::default(),
            covered.len(),
            SearchLimit::default(),
        );
        search_wire::result(Ok(page))["messages"]
            .as_array()
            .unwrap()
            .clone()
    }
    #[test]
    fn search_observation_conversion_error_is_visible_instead_of_a_hit() {
        let mut message: Message = serde_json::from_value(wire_search_message("7", "42")).unwrap();
        let config = LoadedConfig::from_raw(Config::default());
        assert_eq!(
            SearchHit::from_discord(&config, &message)
                .unwrap()
                .message()
                .id(),
            MessageId::new(7)
        );
        message.timestamp =
            serenity::model::Timestamp::from_unix_timestamp(-62_167_219_201).unwrap();
        let source = SearchHit::from_discord(&config, &message).unwrap_err();
        let error = SearchError {
            guild: GuildId::new(7),
            kind: SearchErrorKind::Observation(source),
        };
        assert_eq!(
            search_wire::result(Err(error)),
            json!({"error":"invalid Discord observation for channel 42, message 7: timestamp cannot be formatted as RFC 3339"})
        );
    }

    #[tokio::test]
    async fn search_contract_pagination_order_duplicates_and_first_member() {
        let mut numeric_channel = wire_search_message("40", "42");
        numeric_channel["channel_id"] = json!(42);
        let response = json!({"total_results": 900, "messages": [
            [wire_search_message("30", "42"), wire_search_message("31", "42")],
            [wire_search_message("20", "99")],
            [],
            {"channel_id":"42"},
            [{"channel_id":"42", "id":"invalid"}],
            [numeric_channel],
            [wire_search_message("10", "42")],
            [wire_search_message("30", "42")]
        ]});
        let (actual, request) = search_exchange(
            json!({"content":"x", "limit":5, "offset":16}),
            http_response("200 OK", b"", &response.to_string()),
        )
        .await;
        assert_eq!(
            actual,
            json!({"messages":[
            {"id":"30","author":"test","author_id":"1","content":"test message",
             "timestamp":"2024-01-01T00:00:00+00:00","attachments":[],"channel_id":"42"},
            {"id":"40","author":"test","author_id":"1","content":"test message",
             "timestamp":"2024-01-01T00:00:00+00:00","attachments":[],"channel_id":"42"},
            {"id":"10","author":"test","author_id":"1","content":"test message",
             "timestamp":"2024-01-01T00:00:00+00:00","attachments":[],"channel_id":"42"},
            {"id":"30","author":"test","author_id":"1","content":"test message",
             "timestamp":"2024-01-01T00:00:00+00:00","attachments":[],"channel_id":"42"}
        ],"count":4,"offset":16,"has_more":true})
        );
        assert_eq!(
            request.lines().next(),
            Some(
                "GET /guilds/7/messages/search?content=x&limit=5&offset=16&channel_id=42 HTTP/1.1"
            )
        );
    }

    #[tokio::test]
    async fn search_contract_missing_and_nonarray_messages_are_empty_pages() {
        for body in ["{}", r#"{"messages":null}"#, r#"{"messages":{}}"#] {
            let (actual, _) = search_exchange(
                json!({"content":"x", "offset":9}),
                http_response("200 OK", b"", body),
            )
            .await;
            assert_eq!(
                actual,
                json!({"messages":[],"count":0,"offset":9,"has_more":false})
            );
        }
        let (actual, _) = search_exchange(
            json!({"pinned":false}),
            http_response(
                "200 OK",
                b"",
                &json!({"messages":[[wire_search_message("1", "42")]]}).to_string(),
            ),
        )
        .await;
        assert_eq!(
            actual,
            json!({"messages":[
            {"id":"1","author":"test","author_id":"1","content":"test message",
             "timestamp":"2024-01-01T00:00:00+00:00","attachments":[],"channel_id":"42"}
        ],"count":1,"offset":0,"has_more":false})
        );
    }

    /// #477: a word used only in a channel the seat can't read must look the
    /// same as a word nobody used, `has_more` included.
    #[tokio::test]
    async fn a_hit_in_a_hidden_channel_answers_like_no_hit() {
        let answer = async |messages: Value| {
            let body = json!({"total_results": 1, "messages": messages,
                "threads": [{"id": "78", "parent_id": "99"}]});
            search_exchange(
                json!({"content":"word", "limit":1}),
                http_response("200 OK", b"", &body.to_string()),
            )
            .await
            .0
        };
        let nothing = answer(json!([])).await;
        assert_eq!(
            nothing,
            json!({"messages":[],"count":0,"offset":0,"has_more":false})
        );
        for hidden in ["99", "78"] {
            assert_eq!(
                answer(json!([[wire_search_message("1", hidden)]])).await,
                nothing,
                "hit in {hidden}"
            );
        }
    }

    /// Discord names the parent of each thread it returns, so a thread Dione
    /// hasn't seen counts as part of its channel.
    #[tokio::test]
    async fn a_hit_in_an_unseen_thread_of_a_searched_channel_is_returned() {
        let body = json!({"messages": [[wire_search_message("1", "77")]],
            "threads": [{"id": "77", "parent_id": "42"}]});
        let (actual, _) = search_exchange(
            json!({"content":"word", "limit":1}),
            http_response("200 OK", b"", &body.to_string()),
        )
        .await;
        assert_eq!(actual["messages"][0]["channel_id"], "77", "{actual}");
        assert_eq!(actual["has_more"], true);
    }

    #[tokio::test]
    async fn search_contract_rate_limit_preserves_raw_header_or_unknown() {
        for (header, expected) in [
            (
                b"Retry-After: next Tuesday\r\n".as_slice(),
                json!({"error":"rate limited by Discord, retry after next Tuesdays","retry_after":"next Tuesday"}),
            ),
            (
                b"".as_slice(),
                json!({"error":"rate limited by Discord, retry after unknowns","retry_after":"unknown"}),
            ),
            (
                b"Retry-After: \xff\r\n".as_slice(),
                json!({"error":"rate limited by Discord, retry after unknowns","retry_after":"unknown"}),
            ),
        ] {
            let (actual, _) = search_exchange(
                json!({"content":"x"}),
                http_response("429 Too Many Requests", header, "not JSON"),
            )
            .await;
            assert_eq!(actual, expected);
        }
    }

    #[tokio::test]
    async fn search_contract_status_body_and_json_failures() {
        for (response, expected) in [
            (http_response("403 Forbidden", b"", "raw denied body"), json!({"error":"Discord API error 403 Forbidden: raw denied body"})),
            (b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 100\r\nConnection: close\r\n\r\nshort".to_vec(), json!({"error":"Discord API error 500 Internal Server Error: "})),
            (http_response("200 OK", b"", "{"), json!({"error":"failed to parse response: EOF while parsing an object at line 1 column 1"})),
        ] {
            let (actual, _) = search_exchange(json!({"content":"x"}), response).await;
            assert_eq!(actual, expected);
        }
    }

    #[tokio::test]
    async fn search_contract_body_read_and_transport_error_prefixes() {
        let (actual, _) = search_exchange(
            json!({"content":"x"}),
            b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\nConnection: close\r\n\r\nshort".to_vec(),
        )
        .await;
        assert_eq!(actual.as_object().unwrap().len(), 1);
        assert!(
            actual["error"]
                .as_str()
                .unwrap()
                .starts_with("failed to read response: "),
            "{actual}"
        );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        let actual = execute_search(
            &search_context(),
            search_wire::parse_request(GuildId::new(7), &json!({"content":"x"})).unwrap(),
            &SearchScope::of(&[42]),
            reqwest::Client::new().get(format!("http://{address}/search")),
        )
        .await;
        let actual = search_wire::result(actual);
        assert_eq!(actual.as_object().unwrap().len(), 1);
        assert!(
            actual["error"]
                .as_str()
                .unwrap()
                .starts_with("HTTP request failed: "),
            "{actual}"
        );
    }

    #[tokio::test]
    async fn search_contract_query_preserves_order_repeats_and_empty_filters() {
        let (actual, request) = search_exchange(
            json!({
                "content":"", "author_id":["3",2,"3"], "mentions":["5","5"],
                "has":["image","link","image"], "before":"2015-01-01", "after":"1",
                "channel_id":["42","42"], "pinned":false, "sort_by":"timestamp",
                "sort_order":"asc", "limit":2, "offset":4, "ignored":true
            }),
            http_response("200 OK", b"", "{}"),
        )
        .await;
        assert_eq!(
            request.lines().next(),
            Some(
                "GET /guilds/7/messages/search?content=&author_id=3&author_id=2&author_id=3&mentions=5&mentions=5&has=image&has=link&has=image&max_id=0&min_id=1&pinned=false&sort_by=timestamp&sort_order=asc&limit=2&offset=4&channel_id=42 HTTP/1.1"
            )
        );
        assert!(
            request
                .lines()
                .any(|line| line.eq_ignore_ascii_case("authorization: Bot fake"))
        );
        assert_eq!(
            actual,
            json!({"messages":[],"count":0,"offset":4,"has_more":false})
        );
        let (actual, request) = search_exchange(json!({"content":"", "author_id":null, "mentions":null, "channel_id":null, "limit":null,"offset":null}), http_response("200 OK", b"", "{}")).await;
        assert_eq!(
            request.lines().next(),
            Some("GET /guilds/7/messages/search?content=&limit=25&channel_id=42 HTTP/1.1")
        );
        assert_eq!(
            actual,
            json!({"messages":[],"count":0,"offset":0,"has_more":false})
        );
    }

    #[tokio::test]
    async fn search_contract_future_date_keeps_wrapping_query_bound() {
        let (actual, request) = search_exchange(
            json!({"before":"2500-01-01", "after":"2015-01-01", "offset":0}),
            http_response("200 OK", b"", "{}"),
        )
        .await;
        assert_eq!(
            request.lines().next(),
            Some(
                "GET /guilds/7/messages/search?max_id=8854241454852145152&min_id=0&limit=25&channel_id=42 HTTP/1.1"
            )
        );
        assert_eq!(
            actual,
            json!({"messages":[],"count":0,"offset":0,"has_more":false})
        );
    }

    #[test]
    fn search_limit_default_is_25() {
        assert_eq!(SearchLimit::default().get(), 25);
    }

    #[test]
    fn search_limit_accepts_valid_range() {
        for v in 1..=25 {
            let limit = SearchLimit::try_from(v).unwrap();
            assert_eq!(limit.get(), u8::try_from(v).unwrap());
        }
    }

    #[test]
    fn search_limit_rejects_zero() {
        assert!(SearchLimit::try_from(0u64).is_err());
    }

    #[test]
    fn search_limit_rejects_over_25() {
        assert!(SearchLimit::try_from(26u64).is_err());
        assert!(SearchLimit::try_from(100u64).is_err());
    }

    #[test]
    fn search_limit_deserializes_from_json() {
        let v: SearchLimit = serde_json::from_value(json!(10)).unwrap();
        assert_eq!(v.get(), 10);
    }

    #[test]
    fn search_limit_rejects_invalid_json() {
        let result: Result<SearchLimit, _> = serde_json::from_value(json!(0));
        assert!(result.is_err());
        let result: Result<SearchLimit, _> = serde_json::from_value(json!(26));
        assert!(result.is_err());
    }

    #[test]
    fn search_offset_default_is_0() {
        assert_eq!(SearchOffset::default().get(), 0);
    }

    #[test]
    fn search_offset_accepts_valid_range() {
        assert_eq!(SearchOffset::try_from(0u64).unwrap().get(), 0);
        assert_eq!(SearchOffset::try_from(100u64).unwrap().get(), 100);
        assert_eq!(SearchOffset::try_from(9975u64).unwrap().get(), 9975);
    }

    #[test]
    fn search_offset_rejects_over_9975() {
        assert!(SearchOffset::try_from(9976u64).is_err());
        assert!(SearchOffset::try_from(10000u64).is_err());
    }

    #[test]
    fn search_offset_deserializes_from_json() {
        let v: SearchOffset = serde_json::from_value(json!(500)).unwrap();
        assert_eq!(v.get(), 500);
    }

    #[test]
    fn search_timestamp_date_to_snowflake() {
        let ts = SearchTimestamp::Date(chrono::NaiveDate::from_ymd_opt(2024, 1, 15).unwrap());
        let param = ts.to_query_param().unwrap();
        assert_eq!(param, "1196242344345600000");
    }

    #[test]
    fn search_timestamp_discord_epoch() {
        let ts = SearchTimestamp::Date(chrono::NaiveDate::from_ymd_opt(2015, 1, 1).unwrap());
        let param = ts.to_query_param().unwrap();
        assert_eq!(param, "0");
    }

    #[test]
    fn search_timestamp_before_epoch_is_error() {
        let ts = SearchTimestamp::Date(chrono::NaiveDate::from_ymd_opt(2014, 12, 31).unwrap());
        assert!(ts.to_query_param().is_err());
    }

    #[test]
    fn search_timestamp_message_id_passthrough() {
        let ts = SearchTimestamp::MessageId(MessageId::new(123456789));
        assert_eq!(ts.to_query_param().unwrap(), "123456789");
    }

    #[test]
    fn filter_results_omits_unconfigured_channels() {
        let configured_msg = json!({
            "id": "1",
            "type": 0,
            "channel_id": "42",
            "author": {
                "id": "1", "username": "test", "global_name": null,
                "avatar": null, "discriminator": "0", "public_flags": 0
            },
            "content": "hello",
            "timestamp": "2024-01-01T00:00:00.000000+00:00",
            "edited_timestamp": null,
            "tts": false,
            "mention_everyone": false,
            "mentions": [],
            "mention_roles": [],
            "attachments": [],
            "embeds": [],
            "pinned": false
        });

        let unconfigured_msg = json!({
            "id": "2",
            "type": 0,
            "channel_id": "999",
            "author": {
                "id": "1", "username": "test", "global_name": null,
                "avatar": null, "discriminator": "0", "public_flags": 0
            },
            "content": "secret",
            "timestamp": "2024-01-01T00:00:00.000000+00:00",
            "edited_timestamp": null,
            "tts": false,
            "mention_everyone": false,
            "mentions": [],
            "mention_roles": [],
            "attachments": [],
            "embeds": [],
            "pinned": false
        });
        let raw_messages = vec![json!([configured_msg]), json!([unconfigured_msg])];

        let state = SharedState::new();

        let results = filtered_wire(&state, &raw_messages);

        assert_eq!(
            results.len(),
            1,
            "only the configured channel's message should survive"
        );
        assert_eq!(results[0]["channel_id"], "42");
    }

    #[test]
    fn filter_results_passes_thread_of_configured_channel() {
        let thread_msg = wire_search_message("100", "77");

        let raw_messages = vec![json!([thread_msg])];
        let mut state = SharedState::new();
        state.thread_parents.insert(77, Some(42));

        let results = filtered_wire(&state, &raw_messages);

        assert_eq!(results.len(), 1, "thread of configured channel should pass");
    }

    fn wire_search_message(msg_id: &str, channel_id: &str) -> Value {
        json!({
            "id": msg_id,
            "type": 0,
            "channel_id": channel_id,
            "author": {
                "id": "1", "username": "test", "global_name": null,
                "avatar": null, "discriminator": "0", "public_flags": 0
            },
            "content": "test message",
            "timestamp": "2024-01-01T00:00:00.000000+00:00",
            "edited_timestamp": null,
            "tts": false,
            "mention_everyone": false,
            "mentions": [],
            "mention_roles": [],
            "attachments": [],
            "embeds": [],
            "pinned": false
        })
    }

    #[test]
    fn query_contract_filter_results_preserves_complete_payloads_and_transport_order() {
        let raw_messages = vec![
            json!([
                wire_search_message("30", "42"),
                wire_search_message("31", "42")
            ]),
            json!([wire_search_message("20", "99")]),
            json!([]),
            json!({"channel_id":"42"}),
            json!([{"channel_id":"42","id":"invalid"}]),
            json!([wire_search_message("10", "42")]),
        ];
        let state = SharedState::new();
        let results = filtered_wire(&state, &raw_messages);
        assert_eq!(
            results,
            vec![
                json!({"id":"30","author":"test","author_id":"1","content":"test message",
                   "timestamp":"2024-01-01T00:00:00+00:00","attachments":[],"channel_id":"42"}),
                json!({"id":"10","author":"test","author_id":"1","content":"test message",
                   "timestamp":"2024-01-01T00:00:00+00:00","attachments":[],"channel_id":"42"})
            ]
        );
    }

    #[test]
    fn search_enum_names_encode_back_unchanged() {
        for name in [
            "link", "embed", "file", "video", "image", "sound", "sticker",
        ] {
            let value: SearchHas = serde_json::from_value(json!(name)).unwrap();
            assert_eq!(wire_name(value), name);
        }
        for name in ["timestamp", "relevance"] {
            let value: SortBy = serde_json::from_value(json!(name)).unwrap();
            assert_eq!(wire_name(value), name);
        }
        for name in ["asc", "desc"] {
            let value: SortOrder = serde_json::from_value(json!(name)).unwrap();
            assert_eq!(wire_name(value), name);
        }
    }

    #[test]
    fn search_has_deserializes_all_variants() {
        for (s, expected) in [
            ("link", SearchHas::Link),
            ("embed", SearchHas::Embed),
            ("file", SearchHas::File),
            ("video", SearchHas::Video),
            ("image", SearchHas::Image),
            ("sound", SearchHas::Sound),
            ("sticker", SearchHas::Sticker),
        ] {
            let v: SearchHas = serde_json::from_value(json!(s)).unwrap();
            assert_eq!(v, expected);
        }
    }

    #[test]
    fn sort_by_deserializes() {
        let v: SortBy = serde_json::from_value(json!("timestamp")).unwrap();
        assert_eq!(v, SortBy::Timestamp);
        let v: SortBy = serde_json::from_value(json!("relevance")).unwrap();
        assert_eq!(v, SortBy::Relevance);
    }

    #[test]
    fn sort_order_deserializes() {
        let v: SortOrder = serde_json::from_value(json!("asc")).unwrap();
        assert_eq!(v, SortOrder::Asc);
        let v: SortOrder = serde_json::from_value(json!("desc")).unwrap();
        assert_eq!(v, SortOrder::Desc);
    }

    #[test]
    fn filter_results_produces_distinct_messages() {
        fn make_msg(id: &str) -> Value {
            json!({
                "id": id,
                "type": 0,
                "channel_id": "42",
                "author": {
                    "id": "1", "username": "test", "global_name": null,
                    "avatar": null, "discriminator": "0", "public_flags": 0
                },
                "content": format!("message {id}"),
                "timestamp": "2024-01-01T00:00:00.000000+00:00",
                "edited_timestamp": null,
                "tts": false,
                "mention_everyone": false,
                "mentions": [],
                "mention_roles": [],
                "attachments": [],
                "embeds": [],
                "pinned": false
            })
        }
        let page1_raw = vec![json!([make_msg("100")]), json!([make_msg("101")])];
        let page2_raw = vec![json!([make_msg("200")]), json!([make_msg("201")])];

        let state = SharedState::new();

        let page1 = filtered_wire(&state, &page1_raw);
        let page2 = filtered_wire(&state, &page2_raw);

        assert_eq!(page1.len(), 2);
        assert_eq!(page2.len(), 2);

        let page1_ids: Vec<&str> = page1.iter().map(|m| m["id"].as_str().unwrap()).collect();
        let page2_ids: Vec<&str> = page2.iter().map(|m| m["id"].as_str().unwrap()).collect();
        for id in &page2_ids {
            assert!(
                !page1_ids.contains(id),
                "page 2 should contain different messages than page 1"
            );
        }
    }

    mod proptests {
        use super::*;
        use proptest::prelude::*;

        proptest! {
            #[test]
            fn search_limit_valid_range(v in 1u64..=25) {
                let limit = SearchLimit::try_from(v).unwrap();
                prop_assert_eq!(u64::from(limit.get()), v);
            }

            #[test]
            fn search_limit_invalid_rejects(v in prop_oneof![Just(0u64), 26u64..]) {
                prop_assert!(SearchLimit::try_from(v).is_err());
            }

            #[test]
            fn search_offset_valid_range(v in 0u64..=9975) {
                let offset = SearchOffset::try_from(v).unwrap();
                prop_assert_eq!(u64::from(offset.get()), v);
            }

            #[test]
            fn search_offset_invalid_rejects(v in 9976u64..) {
                prop_assert!(SearchOffset::try_from(v).is_err());
            }
        }
    }
}
