//! Minimal live Microsoft Bot Connector edge used by the Teams canary.

use crate::teams::{
    AdmissionPolicy, AuthenticatedTeamsEnvelope, ProbeError, authenticate_activity,
    connector_key_id, correlated_reply, parse_connector_metadata, validate_reply_reference,
};
use reqwest::{Client, Url};
use secrecy::{ExposeSecret, SecretString};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{future::Future, sync::Arc, time::Duration};
use thiserror::Error;
use tokio::sync::{Mutex, RwLock, Semaphore};

const OPENID_URL: &str = "https://login.botframework.com/v1/.well-known/openidconfiguration";
const SCOPE: &str = "https://api.botframework.com/.default";
const METADATA_REFRESH_INTERVAL_SECONDS: u64 = 24 * 60 * 60;
const FAILED_METADATA_REFRESH_RETRY_SECONDS: u64 = 60;
const UNKNOWN_KEY_REFRESH_INTERVAL_SECONDS: u64 = 60 * 60;
const MAX_COLD_AUTHENTICATIONS: usize = 16;
const MAX_OPENID_BYTES: usize = 64 * 1024;
const MAX_JWKS_BYTES: usize = 256 * 1024;
const MAX_TOKEN_RESPONSE_BYTES: usize = 64 * 1024;
const MAX_REPLY_RECEIPT_BYTES: usize = 16 * 1024;

#[derive(Clone, Debug)]
pub struct BotAccessToken {
    value: SecretString,
    pub expires_in: Duration,
}

pub trait BotTokenProvider: Send + Sync {
    fn access_token(&self) -> impl Future<Output = Result<BotAccessToken, TeamsEdgeError>> + Send;
}

#[derive(Clone, Debug)]
pub struct ClientSecretTokenProvider {
    client: Client,
    endpoint: Url,
    client_id: String,
    client_secret: SecretString,
}

impl ClientSecretTokenProvider {
    pub fn new(
        client: Client,
        tenant_id: &str,
        client_id: String,
        client_secret: SecretString,
    ) -> Result<Self, TeamsEdgeError> {
        let mut endpoint = Url::parse("https://login.microsoftonline.com/")?;
        endpoint
            .path_segments_mut()
            .map_err(|_| TeamsEdgeError::InvalidTokenEndpoint)?
            .extend([tenant_id, "oauth2", "v2.0", "token"]);
        Ok(Self {
            client,
            endpoint,
            client_id,
            client_secret,
        })
    }

    #[cfg(test)]
    fn with_endpoint(
        client: Client,
        endpoint: Url,
        client_id: String,
        client_secret: SecretString,
    ) -> Self {
        Self {
            client,
            endpoint,
            client_id,
            client_secret,
        }
    }
}

#[derive(Serialize)]
struct TokenForm<'a> {
    grant_type: &'static str,
    client_id: &'a str,
    client_secret: &'a str,
    scope: &'static str,
}
#[derive(Deserialize)]
struct TokenResponse {
    access_token: SecretString,
    expires_in: u64,
}

impl BotTokenProvider for ClientSecretTokenProvider {
    async fn access_token(&self) -> Result<BotAccessToken, TeamsEdgeError> {
        let response = self
            .client
            .post(self.endpoint.clone())
            .form(&TokenForm {
                grant_type: "client_credentials",
                client_id: &self.client_id,
                client_secret: self.client_secret.expose_secret(),
                scope: SCOPE,
            })
            .send()
            .await?
            .error_for_status()?;
        let body: TokenResponse =
            bounded_json(response, MAX_TOKEN_RESPONSE_BYTES, "token response").await?;
        Ok(BotAccessToken {
            value: body.access_token,
            expires_in: Duration::from_secs(body.expires_in),
        })
    }
}

#[derive(Clone)]
pub struct TeamsEdge<P> {
    client: Client,
    token_provider: P,
    policy: AdmissionPolicy,
    openid_url: Url,
    metadata: Arc<RwLock<MetadataCache>>,
    metadata_refresh: Arc<Mutex<()>>,
    cold_authentication_limit: Arc<Semaphore>,
}

#[derive(Clone, Default)]
struct MetadataCache {
    current: Option<CachedMetadata>,
    last_refresh_attempt: Option<u64>,
    last_unknown_key_refresh: Option<u64>,
}

impl MetadataCache {
    fn refresh_retry_limited(&self, now: u64) -> bool {
        self.last_refresh_attempt.is_some_and(|attempt| {
            now.saturating_sub(attempt) < FAILED_METADATA_REFRESH_RETRY_SECONDS
        })
    }

    fn usable_value(&self) -> Result<crate::teams::FrozenOpenId, TeamsEdgeError> {
        self.current
            .clone()
            .map(|entry| entry.value)
            .ok_or(TeamsEdgeError::MetadataUnavailable)
    }
}

#[derive(Clone)]
struct CachedMetadata {
    value: crate::teams::FrozenOpenId,
    fetched_at: u64,
}

impl<P: BotTokenProvider> TeamsEdge<P> {
    pub fn new(
        client: Client,
        token_provider: P,
        policy: AdmissionPolicy,
    ) -> Result<Self, TeamsEdgeError> {
        Ok(Self {
            client,
            token_provider,
            policy,
            openid_url: Url::parse(OPENID_URL)?,
            metadata: Arc::new(RwLock::new(MetadataCache::default())),
            metadata_refresh: Arc::new(Mutex::new(())),
            cold_authentication_limit: Arc::new(Semaphore::new(MAX_COLD_AUTHENTICATIONS)),
        })
    }

    #[cfg(test)]
    fn with_openid_url(
        client: Client,
        token_provider: P,
        policy: AdmissionPolicy,
        openid_url: Url,
    ) -> Self {
        Self {
            client,
            token_provider,
            policy,
            openid_url,
            metadata: Arc::new(RwLock::new(MetadataCache::default())),
            metadata_refresh: Arc::new(Mutex::new(())),
            cold_authentication_limit: Arc::new(Semaphore::new(MAX_COLD_AUTHENTICATIONS)),
        }
    }

    #[cfg(test)]
    pub(crate) fn with_metadata(
        client: Client,
        token_provider: P,
        policy: AdmissionPolicy,
        metadata: crate::teams::FrozenOpenId,
        now: u64,
    ) -> Self {
        Self {
            client,
            token_provider,
            policy,
            openid_url: Url::parse(OPENID_URL).expect("static OpenID URL is valid"),
            metadata: Arc::new(RwLock::new(MetadataCache {
                current: Some(CachedMetadata {
                    value: metadata,
                    fetched_at: now,
                }),
                last_refresh_attempt: None,
                last_unknown_key_refresh: None,
            })),
            metadata_refresh: Arc::new(Mutex::new(())),
            cold_authentication_limit: Arc::new(Semaphore::new(MAX_COLD_AUTHENTICATIONS)),
        }
    }

    pub async fn authenticate_and_reply(
        &self,
        authorization: &str,
        raw_activity: &[u8],
        now: u64,
        reply_text: &str,
    ) -> Result<LiveReplyReceipt, TeamsEdgeError> {
        let envelope = self.authenticate(authorization, raw_activity, now).await?;
        self.reply(&envelope, reply_text).await
    }

    /// Authenticate one inbound Activity and seal every field later reply code may use.
    pub(crate) async fn authenticate(
        &self,
        authorization: &str,
        raw_activity: &[u8],
        now: u64,
    ) -> Result<AuthenticatedTeamsEnvelope, TeamsEdgeError> {
        connector_key_id(authorization)?;
        let metadata = self.metadata(now).await?;
        match authenticate_activity(authorization, raw_activity, &metadata, &self.policy, now) {
            Err(ProbeError::UnknownKeyId) => {
                let refreshed = self.metadata_after_unknown_key(now).await?;
                Ok(authenticate_activity(
                    authorization,
                    raw_activity,
                    &refreshed,
                    &self.policy,
                    now,
                )?)
            }
            result => Ok(result?),
        }
    }

    async fn metadata(&self, now: u64) -> Result<crate::teams::FrozenOpenId, TeamsEdgeError> {
        let cache = self.metadata.read().await.clone();
        if let Some(cached) = cache.current.clone() {
            if now.saturating_sub(cached.fetched_at) < METADATA_REFRESH_INTERVAL_SECONDS {
                return Ok(cached.value);
            }
            if cache.refresh_retry_limited(now) {
                return Ok(cached.value);
            }
            // A caller already refreshing stale-but-usable keys must not stop
            // other local signature verification.
            let Ok(refresh) = self.metadata_refresh.try_lock() else {
                return Ok(cached.value);
            };
            let cache = self.metadata.read().await.clone();
            if cache.refresh_retry_limited(now)
                || cache.current.as_ref().is_some_and(|entry| {
                    now.saturating_sub(entry.fetched_at) < METADATA_REFRESH_INTERVAL_SECONDS
                })
            {
                return cache.usable_value();
            }
            return self.refresh_metadata(now, refresh).await;
        }
        let _cold = self
            .cold_authentication_limit
            .clone()
            .try_acquire_owned()
            .map_err(|_| TeamsEdgeError::AuthenticationLimitClosed)?;
        let refresh = self.metadata_refresh.lock().await;
        let cache = self.metadata.read().await.clone();
        if cache.refresh_retry_limited(now)
            || cache.current.as_ref().is_some_and(|entry| {
                now.saturating_sub(entry.fetched_at) < METADATA_REFRESH_INTERVAL_SECONDS
            })
        {
            return cache.usable_value();
        }
        self.refresh_metadata(now, refresh).await
    }

    async fn metadata_after_unknown_key(
        &self,
        now: u64,
    ) -> Result<crate::teams::FrozenOpenId, TeamsEdgeError> {
        let cached = self.metadata.read().await.clone();
        if cached.last_unknown_key_refresh.is_some_and(|attempt| {
            now.saturating_sub(attempt) < UNKNOWN_KEY_REFRESH_INTERVAL_SECONDS
        }) {
            return cached
                .current
                .map(|entry| entry.value)
                .ok_or(TeamsEdgeError::MetadataUnavailable);
        }
        let _cold = self
            .cold_authentication_limit
            .clone()
            .try_acquire_owned()
            .map_err(|_| TeamsEdgeError::AuthenticationLimitClosed)?;
        let refresh = self.metadata_refresh.lock().await;
        let mut cache = self.metadata.write().await;
        if cache.last_unknown_key_refresh.is_some_and(|attempt| {
            now.saturating_sub(attempt) < UNKNOWN_KEY_REFRESH_INTERVAL_SECONDS
        }) {
            return cache
                .current
                .clone()
                .map(|entry| entry.value)
                .ok_or(TeamsEdgeError::MetadataUnavailable);
        }
        cache.last_unknown_key_refresh = Some(now);
        drop(cache);
        self.refresh_metadata(now, refresh).await
    }

    async fn refresh_metadata(
        &self,
        now: u64,
        _refresh: tokio::sync::MutexGuard<'_, ()>,
    ) -> Result<crate::teams::FrozenOpenId, TeamsEdgeError> {
        self.metadata.write().await.last_refresh_attempt = Some(now);
        let response = self
            .client
            .get(self.openid_url.clone())
            .send()
            .await?
            .error_for_status()?;
        let openid = bounded_bytes(response, MAX_OPENID_BYTES, "OpenID metadata").await?;
        let value: serde_json::Value = serde_json::from_slice(&openid)?;
        let jwks_uri = value
            .get("jwks_uri")
            .and_then(serde_json::Value::as_str)
            .ok_or(TeamsEdgeError::MissingJwksUri)?;
        let jwks_url = Url::parse(jwks_uri)?;
        if jwks_url.scheme() != "https" || jwks_url.host_str() != Some("login.botframework.com") {
            return Err(TeamsEdgeError::InvalidJwksUri);
        }
        let response = self.client.get(jwks_url).send().await?.error_for_status()?;
        let jwks = bounded_bytes(response, MAX_JWKS_BYTES, "JWKS metadata").await?;
        let metadata = parse_connector_metadata(&openid, &jwks)?;
        self.metadata.write().await.current = Some(CachedMetadata {
            value: metadata.clone(),
            fetched_at: now,
        });
        Ok(metadata)
    }

    /// Send one reply using only a previously authenticated, sealed envelope.
    pub(crate) async fn reply(
        &self,
        envelope: &AuthenticatedTeamsEnvelope,
        reply_text: &str,
    ) -> Result<LiveReplyReceipt, TeamsEdgeError> {
        validate_reply_reference(&envelope.reference, &self.policy)?;
        let request = correlated_reply(envelope, reply_text)?;
        let token = self.token_provider.access_token().await?;
        let response = self
            .client
            .request(request.method, request.url)
            .bearer_auth(token.value.expose_secret())
            .json(&request.body)
            .send()
            .await?
            .error_for_status()?;
        let response: ConnectorReceipt =
            bounded_json(response, MAX_REPLY_RECEIPT_BYTES, "reply receipt").await?;
        Ok(LiveReplyReceipt {
            incoming_activity_id: envelope.reference.incoming_activity_id.clone(),
            outgoing_activity_id: response.id,
            conversation_id: envelope.reference.conversation_id.clone(),
        })
    }
}

async fn bounded_json<T: DeserializeOwned>(
    response: reqwest::Response,
    limit: usize,
    kind: &'static str,
) -> Result<T, TeamsEdgeError> {
    let bytes = bounded_bytes(response, limit, kind).await?;
    serde_json::from_slice(&bytes).map_err(|source| TeamsEdgeError::ResponseJson { kind, source })
}

async fn bounded_bytes(
    mut response: reqwest::Response,
    limit: usize,
    kind: &'static str,
) -> Result<Vec<u8>, TeamsEdgeError> {
    if response
        .content_length()
        .is_some_and(|length| length > limit as u64)
    {
        return Err(TeamsEdgeError::ResponseTooLarge(kind));
    }
    let mut bytes = Vec::with_capacity(
        response
            .content_length()
            .unwrap_or_default()
            .min(limit as u64) as usize,
    );
    while let Some(chunk) = response.chunk().await? {
        if bytes.len().saturating_add(chunk.len()) > limit {
            return Err(TeamsEdgeError::ResponseTooLarge(kind));
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

#[derive(Deserialize)]
struct ConnectorReceipt {
    id: String,
}

#[derive(Debug, PartialEq, Eq)]
pub struct LiveReplyReceipt {
    pub incoming_activity_id: String,
    pub outgoing_activity_id: String,
    pub conversation_id: String,
}

#[derive(Debug, Error)]
pub enum TeamsEdgeError {
    #[error("Teams authentication or correlation failed")]
    Probe(#[from] ProbeError),
    #[error("Microsoft HTTP request failed")]
    Http(#[from] reqwest::Error),
    #[error("Microsoft URL is invalid")]
    Url(#[from] url::ParseError),
    #[error("token endpoint cannot be constructed")]
    InvalidTokenEndpoint,
    #[error("OpenID metadata has no JWKS URI")]
    MissingJwksUri,
    #[error("OpenID metadata supplied an untrusted JWKS URI")]
    InvalidJwksUri,
    #[error("OpenID metadata JSON is invalid")]
    MetadataJson(#[from] serde_json::Error),
    #[error("Microsoft {kind} JSON is invalid")]
    ResponseJson {
        kind: &'static str,
        #[source]
        source: serde_json::Error,
    },
    #[error("Microsoft {0} exceeds Dione's response-size limit")]
    ResponseTooLarge(&'static str),
    #[error("Teams cold-authentication admission is unavailable")]
    AuthenticationLimitClosed,
    #[error("Teams Connector metadata is unavailable")]
    MetadataUnavailable,
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        Form, Json, Router,
        body::{Body, Bytes},
        extract::{OriginalUri, State},
        http::{HeaderMap, StatusCode},
        routing::{get, post},
    };
    use axum_server::tls_rustls::RustlsConfig;
    use futures_util::stream;
    use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};
    use rcgen::{CertifiedKey, generate_simple_self_signed};
    use serde_json::json;
    use std::{
        collections::{BTreeMap, BTreeSet, HashMap},
        net::TcpListener,
        sync::{
            Arc, Mutex,
            atomic::{AtomicUsize, Ordering},
        },
    };
    use tempfile::TempDir;
    use tokio::sync::mpsc;

    const APP_ID: &str = "00000000-1111-2222-3333-444444444444";
    const TENANT_ID: &str = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee";
    const NOW: u64 = 1_800_000_000;
    const PRIVATE_KEY: &[u8] = include_bytes!("../tests/fixtures/teams/connector-private.pem");
    const JWKS_DOCUMENT: &[u8] = include_bytes!("../tests/fixtures/teams/connector-jwks.json");

    #[derive(Clone, Default)]
    struct FixtureState {
        token_forms: Arc<Mutex<Vec<HashMap<String, String>>>>,
        replies: Arc<Mutex<Vec<CapturedReply>>>,
        openid_requests: Arc<AtomicUsize>,
        jwks_requests: Arc<AtomicUsize>,
    }

    #[derive(Debug)]
    struct CapturedReply {
        authorization: String,
        path: String,
        body: serde_json::Value,
    }

    #[derive(Clone)]
    struct MustNotAcquireToken;

    impl BotTokenProvider for MustNotAcquireToken {
        async fn access_token(&self) -> Result<BotAccessToken, TeamsEdgeError> {
            panic!("revoked reply policy must stop before token acquisition")
        }
    }

    #[tokio::test]
    async fn changed_reply_policy_stops_before_token_acquisition() {
        let edge = TeamsEdge::new(
            Client::new(),
            MustNotAcquireToken,
            AdmissionPolicy {
                app_id: APP_ID.to_owned(),
                tenant_id: TENANT_ID.to_owned(),
                allowed_conversation_id: "conversation/id".to_owned(),
                allowed_service_hosts: BTreeSet::new(),
                channels: BTreeMap::from([(
                    "msteams".to_owned(),
                    crate::teams::ChannelPolicy {
                        requires_key_endorsement: true,
                    },
                )]),
            },
        )
        .expect("construct policy-revoked edge");
        let envelope = AuthenticatedTeamsEnvelope {
            reference: crate::teams::AuthenticatedConversationReference {
                service_url: Url::parse("https://connector.test/").unwrap(),
                channel_id: "msteams".to_owned(),
                conversation_id: "conversation/id".to_owned(),
                incoming_activity_id: "activity/id".to_owned(),
                bot_id: "bot".to_owned(),
                sender_id: "sender".to_owned(),
                dione_authorized_app_id: APP_ID.to_owned(),
                dione_authorized_tenant_id: TENANT_ID.to_owned(),
            },
            text: String::new(),
        };

        assert!(matches!(
            edge.reply(&envelope, "must not send").await,
            Err(TeamsEdgeError::Probe(ProbeError::ServiceHostDenied))
        ));
    }

    #[tokio::test]
    async fn client_secret_provider_uses_single_tenant_v2_scope_without_exposing_secret() {
        let (captured_tx, mut captured_rx) = mpsc::unbounded_channel();
        let app = Router::new().route(
            "/tenant/oauth2/v2.0/token",
            post(
                move |Form(form): Form<std::collections::HashMap<String, String>>| async move {
                    captured_tx.send(form).expect("capture token form");
                    Json(json!({
                        "access_token": "test-access-token",
                        "expires_in": 3599
                    }))
                },
            ),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind fixture server");
        let address = listener.local_addr().expect("fixture address");
        let server = tokio::spawn(async move { axum::serve(listener, app).await });
        let endpoint =
            Url::parse(&format!("http://{address}/tenant/oauth2/v2.0/token")).expect("fixture URL");
        let provider = ClientSecretTokenProvider::with_endpoint(
            Client::new(),
            endpoint,
            "app-id".to_owned(),
            SecretString::from("short-lived-secret".to_owned()),
        );

        assert!(!format!("{provider:?}").contains("short-lived-secret"));
        let token = provider
            .access_token()
            .await
            .expect("token acquisition succeeds");
        assert_eq!(token.value.expose_secret(), "test-access-token");
        assert_eq!(token.expires_in, Duration::from_secs(3599));
        let form = captured_rx.recv().await.expect("token form captured");
        assert_eq!(
            form.get("grant_type").map(String::as_str),
            Some("client_credentials")
        );
        assert_eq!(form.get("client_id").map(String::as_str), Some("app-id"));
        assert_eq!(
            form.get("client_secret").map(String::as_str),
            Some("short-lived-secret")
        );
        assert_eq!(form.get("scope").map(String::as_str), Some(SCOPE));
        server.abort();
    }

    #[tokio::test]
    async fn composed_edge_confines_reply_and_stops_before_token_on_failed_admission() {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let fixture = FixtureState::default();
        let CertifiedKey { cert, key_pair } = generate_simple_self_signed(vec![
            "connector.test".to_owned(),
            "login.botframework.com".to_owned(),
        ])
        .expect("generate fixture certificate");
        let tls = RustlsConfig::from_pem(
            cert.pem().into_bytes(),
            key_pair.serialize_pem().into_bytes(),
        )
        .await
        .expect("load fixture TLS certificate");
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind TLS fixture server");
        let address = listener.local_addr().expect("fixture address");
        let app = Router::new()
            .route("/openid", get(openid))
            .route("/v1/keys", get(jwks))
            .route("/tenant/oauth2/v2.0/token", post(token))
            .route("/v3/conversations/{*rest}", post(reply))
            .with_state(fixture.clone());
        let server = tokio::spawn(async move {
            axum_server::from_tcp_rustls(listener, tls)
                .serve(app.into_make_service())
                .await
        });

        let certificate = reqwest::Certificate::from_pem(cert.pem().as_bytes())
            .expect("parse fixture certificate");
        let client = Client::builder()
            .add_root_certificate(certificate)
            .resolve("connector.test", address)
            .resolve("login.botframework.com", address)
            .timeout(Duration::from_secs(2))
            .build()
            .expect("build fixture client");
        let provider = ClientSecretTokenProvider::with_endpoint(
            client.clone(),
            Url::parse("https://connector.test/tenant/oauth2/v2.0/token").expect("token URL"),
            APP_ID.to_owned(),
            SecretString::from("short-lived-secret".to_owned()),
        );
        let edge = TeamsEdge::with_openid_url(
            client,
            provider,
            fixture_policy(),
            Url::parse("https://connector.test/openid").expect("OpenID URL"),
        );
        let authorization = signed_authorization("https://connector.test/");

        let queue_dir = TempDir::new().expect("create queue directory");
        let queue_path = camino::Utf8PathBuf::from_path_buf(queue_dir.path().to_owned())
            .expect("UTF-8 queue path");
        let queue = crate::codex::CodexEventQueue::load(&queue_path).expect("load resident queue");
        let resident_thread =
            crate::codex::CodexThreadId::parse("thread-janus").expect("parse resident thread");
        let bridge = crate::teams_runtime::TeamsResidentBridge::load(
            edge.clone(),
            queue.clone(),
            &queue_path,
        )
        .await
        .expect("load Teams resident bridge");

        let unavailable = bridge
            .admit(&authorization, &activity(TENANT_ID), NOW)
            .await
            .expect_err("admission fails without a bound live resident");
        assert!(matches!(
            unavailable,
            crate::teams_runtime::TeamsRuntimeError::Resident(message)
                if message.contains("no exact live resident route")
        ));
        assert_eq!(queue.status().await.queued, 0);
        assert_eq!(bridge.pending_reply_count(), 0);

        queue
            .bind_live_thread(Some(resident_thread.clone()))
            .await
            .expect("bind resident thread");
        let unavailable = bridge
            .admit(&authorization, &activity(TENANT_ID), NOW)
            .await
            .expect_err("admission fails before the live consumer registers");
        assert!(matches!(
            unavailable,
            crate::teams_runtime::TeamsRuntimeError::Resident(message)
                if message.contains("no exact live resident route")
        ));
        assert_eq!(queue.status().await.queued, 0);
        assert_eq!(bridge.pending_reply_count(), 0);

        drop(bridge);
        let bridge = crate::teams_runtime::TeamsResidentBridge::load(
            edge.clone(),
            queue.clone(),
            &queue_path,
        )
        .await
        .expect("reload after failed queue admission");
        assert_eq!(
            bridge.pending_reply_count(),
            0,
            "queue failure cleanup must remain durable after reload"
        );

        let consumer = queue
            .register_live_consumer()
            .await
            .expect("register live resident");

        let first_activity = activity(TENANT_ID);
        let duplicate_activity = activity(TENANT_ID);
        let (first, duplicate) = tokio::join!(
            bridge.admit(&authorization, &first_activity, NOW),
            bridge.admit(&authorization, &duplicate_activity, NOW),
        );
        first.expect("admit authenticated Activity");
        duplicate.expect("racing duplicate authenticated Activity is accepted");
        assert_eq!(queue.status().await.queued, 1);
        assert_eq!(
            bridge.pending_reply_count(),
            1,
            "duplicate admission must not retain a fresh reply handle"
        );

        drop(bridge);
        drop(queue);
        let queue = crate::codex::CodexEventQueue::load(&queue_path)
            .expect("reload resident queue before delivery");
        let resumed_consumer = queue
            .register_live_consumer()
            .await
            .expect("resume live resident before delivery");
        assert_eq!(resumed_consumer, consumer);
        let bridge = crate::teams_runtime::TeamsResidentBridge::load(
            edge.clone(),
            queue.clone(),
            &queue_path,
        )
        .await
        .expect("reload Teams reply authority before delivery");
        assert_eq!(bridge.pending_reply_count(), 1);
        assert!(
            queue
                .next_live_event(
                    &consumer,
                    &crate::codex::CodexThreadId::parse("thread-other").unwrap(),
                    Duration::ZERO,
                    Duration::from_secs(30),
                )
                .await
                .expect("check other thread")
                .is_none(),
            "Teams event must not cross into another resident thread"
        );
        let delivered = queue
            .next_live_event(
                &consumer,
                &resident_thread,
                Duration::ZERO,
                Duration::from_secs(30),
            )
            .await
            .expect("lease resident event")
            .expect("event reaches exact resident thread");
        assert_eq!(delivered.event["params"]["content"], "hello");
        assert_eq!(delivered.event["params"]["meta"]["provider"], "teams");
        assert_eq!(delivered.event["params"]["meta"]["tenant_id"], TENANT_ID);
        let reply_handle = delivered.event["params"]["meta"]["reply_handle"]
            .as_str()
            .expect("opaque reply handle");
        assert!(reply_handle.starts_with("teams-"));
        assert!(!reply_handle.contains("conversation/id"));
        bridge
            .admit(&authorization, &activity(TENANT_ID), NOW)
            .await
            .expect("duplicate after delivery is accepted");
        assert_eq!(queue.status().await.queued, 1);
        assert_eq!(
            bridge.pending_reply_count(),
            1,
            "duplicate after delivery must retain only the original authority"
        );

        drop(bridge);
        drop(queue);
        let queue = crate::codex::CodexEventQueue::load(&queue_path)
            .expect("reload resident queue after delivery");
        let resumed_consumer = queue
            .register_live_consumer()
            .await
            .expect("resume live resident after delivery");
        assert_eq!(resumed_consumer, consumer);
        let bridge =
            crate::teams_runtime::TeamsResidentBridge::load(edge, queue.clone(), &queue_path)
                .await
                .expect("reload Teams reply authority after delivery");
        assert_eq!(bridge.pending_reply_count(), 1);

        let receipt = bridge
            .reply(reply_handle, "resident reply")
            .await
            .expect("resident speech uses sealed authority");
        assert_eq!(receipt.incoming_activity_id, "activity/id");
        assert_eq!(receipt.outgoing_activity_id, "outgoing-activity-id");
        assert_eq!(receipt.conversation_id, "conversation/id");
        assert_eq!(bridge.pending_reply_count(), 0);
        bridge
            .admit(&authorization, &activity(TENANT_ID), NOW)
            .await
            .expect("duplicate after reply but before acknowledgement is accepted");
        assert_eq!(queue.status().await.queued, 1);
        assert_eq!(
            bridge.pending_reply_count(),
            0,
            "duplicate after reply must not mint replacement authority"
        );
        queue
            .acknowledge(&consumer, &delivered.delivery_token)
            .await
            .expect("acknowledge resident event");
        bridge
            .admit(&authorization, &activity(TENANT_ID), NOW)
            .await
            .expect("processed duplicate authenticated Activity is accepted");
        assert_eq!(queue.status().await.queued, 0);
        assert_eq!(
            bridge.pending_reply_count(),
            0,
            "processed duplicate must not retain a fresh reply handle"
        );

        {
            let forms = fixture.token_forms.lock().expect("token forms lock");
            assert_eq!(forms.len(), 1);
            assert_eq!(
                forms[0].get("grant_type").map(String::as_str),
                Some("client_credentials")
            );
            assert_eq!(forms[0].get("client_id").map(String::as_str), Some(APP_ID));
            assert_eq!(
                forms[0].get("client_secret").map(String::as_str),
                Some("short-lived-secret")
            );
            assert_eq!(forms[0].get("scope").map(String::as_str), Some(SCOPE));
        }

        {
            let replies = fixture.replies.lock().expect("replies lock");
            assert_eq!(replies.len(), 1);
            assert_eq!(replies[0].authorization, "Bearer fixture-access-token");
            assert_eq!(
                replies[0].path,
                "/v3/conversations/conversation%2Fid/activities/activity%2Fid"
            );
            assert_eq!(
                replies[0].body,
                json!({
                    "type": "message",
                    "from": {"id": "bot-id"},
                    "recipient": {"id": "sender-id"},
                    "conversation": {"id": "conversation/id"},
                    "replyToId": "activity/id",
                    "text": "resident reply"
                })
            );
        }

        let replay = bridge
            .reply(reply_handle, "must not send twice")
            .await
            .expect_err("reply handle is single-use");
        assert!(matches!(
            replay,
            crate::teams_runtime::TeamsRuntimeError::UnknownReplyHandle
        ));

        let error = bridge
            .admit(&authorization, &activity("wrong-tenant"), NOW)
            .await
            .expect_err("tenant denial stops the edge");
        assert!(matches!(
            error,
            crate::teams_runtime::TeamsRuntimeError::Edge(TeamsEdgeError::Probe(
                ProbeError::TenantDenied
            ))
        ));
        assert_eq!(
            fixture.token_forms.lock().expect("token forms lock").len(),
            1
        );
        assert_eq!(fixture.replies.lock().expect("replies lock").len(), 1);
        assert_eq!(fixture.openid_requests.load(Ordering::SeqCst), 1);
        assert_eq!(fixture.jwks_requests.load(Ordering::SeqCst), 1);
        server.abort();
    }

    #[tokio::test]
    async fn metadata_cache_singleflights_cold_and_rate_limits_unknown_key_refresh() {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let fixture = FixtureState::default();
        let CertifiedKey { cert, key_pair } = generate_simple_self_signed(vec![
            "connector.test".to_owned(),
            "login.botframework.com".to_owned(),
        ])
        .expect("generate fixture certificate");
        let tls = RustlsConfig::from_pem(
            cert.pem().into_bytes(),
            key_pair.serialize_pem().into_bytes(),
        )
        .await
        .expect("load fixture TLS certificate");
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind metadata fixture");
        let address = listener.local_addr().expect("metadata fixture address");
        let app = Router::new()
            .route("/openid", get(openid))
            .route("/v1/keys", get(jwks))
            .with_state(fixture.clone());
        let server = tokio::spawn(async move {
            axum_server::from_tcp_rustls(listener, tls)
                .serve(app.into_make_service())
                .await
        });
        let certificate = reqwest::Certificate::from_pem(cert.pem().as_bytes())
            .expect("parse fixture certificate");
        let client = Client::builder()
            .add_root_certificate(certificate)
            .resolve("connector.test", address)
            .resolve("login.botframework.com", address)
            .timeout(Duration::from_secs(2))
            .build()
            .expect("build fixture client");
        let edge = TeamsEdge::with_openid_url(
            client.clone(),
            MustNotAcquireToken,
            fixture_policy(),
            Url::parse("https://connector.test/openid").expect("OpenID URL"),
        );
        let authorization = signed_authorization("https://connector.test/");
        let mut cold = tokio::task::JoinSet::new();
        for _ in 0..MAX_COLD_AUTHENTICATIONS {
            let edge = edge.clone();
            let authorization = authorization.clone();
            cold.spawn(async move {
                edge.authenticate(&authorization, &activity(TENANT_ID), NOW)
                    .await
            });
        }
        while let Some(result) = cold.join_next().await {
            result
                .expect("join cold authentication")
                .expect("cold fan-in authenticates from one metadata refresh");
        }
        assert_eq!(fixture.openid_requests.load(Ordering::SeqCst), 1);
        assert_eq!(fixture.jwks_requests.load(Ordering::SeqCst), 1);

        edge.authenticate(&authorization, &activity(TENANT_ID), NOW + 1)
            .await
            .expect("fresh metadata cache is reused");
        assert_eq!(fixture.openid_requests.load(Ordering::SeqCst), 1);

        let unknown = signed_authorization_with_kid("https://connector.test/", "unknown-kid");
        let mut unknown_fan_in = tokio::task::JoinSet::new();
        for _ in 0..MAX_COLD_AUTHENTICATIONS {
            let edge = edge.clone();
            let unknown = unknown.clone();
            unknown_fan_in.spawn(async move {
                edge.authenticate(&unknown, &activity(TENANT_ID), NOW + 2)
                    .await
            });
        }
        while let Some(result) = unknown_fan_in.join_next().await {
            let result = result.expect("join unknown-key authentication");
            assert!(matches!(
                result,
                Err(TeamsEdgeError::Probe(ProbeError::UnknownKeyId))
            ));
        }
        assert_eq!(fixture.openid_requests.load(Ordering::SeqCst), 2);
        assert_eq!(fixture.jwks_requests.load(Ordering::SeqCst), 2);
        assert!(matches!(
            edge.authenticate(&unknown, &activity(TENANT_ID), NOW + 3)
                .await,
            Err(TeamsEdgeError::Probe(ProbeError::UnknownKeyId))
        ));
        assert_eq!(fixture.openid_requests.load(Ordering::SeqCst), 2);
        assert!(matches!(
            edge.authenticate(
                &unknown,
                &activity(TENANT_ID),
                NOW + 2 + UNKNOWN_KEY_REFRESH_INTERVAL_SECONDS,
            )
            .await,
            Err(TeamsEdgeError::Probe(ProbeError::UnknownKeyId))
        ));
        assert_eq!(fixture.openid_requests.load(Ordering::SeqCst), 3);
        assert_eq!(fixture.jwks_requests.load(Ordering::SeqCst), 3);

        edge.metadata(
            NOW + 2 + UNKNOWN_KEY_REFRESH_INTERVAL_SECONDS + METADATA_REFRESH_INTERVAL_SECONDS,
        )
        .await
        .expect("metadata is refreshed after the normal 24-hour interval");
        assert_eq!(fixture.openid_requests.load(Ordering::SeqCst), 4);
        assert_eq!(fixture.jwks_requests.load(Ordering::SeqCst), 4);

        let cold_edge = TeamsEdge::with_openid_url(
            client,
            MustNotAcquireToken,
            fixture_policy(),
            Url::parse("https://connector.test/openid").expect("OpenID URL"),
        );
        let permits = cold_edge
            .cold_authentication_limit
            .clone()
            .acquire_many_owned(MAX_COLD_AUTHENTICATIONS as u32)
            .await
            .expect("hold cold admission permits");
        assert!(matches!(
            cold_edge
                .authenticate(&authorization, &activity(TENANT_ID), NOW)
                .await,
            Err(TeamsEdgeError::AuthenticationLimitClosed)
        ));
        drop(permits);
        let before = fixture.openid_requests.load(Ordering::SeqCst);
        assert!(matches!(
            cold_edge
                .authenticate("Bearer malformed", &activity(TENANT_ID), NOW)
                .await,
            Err(TeamsEdgeError::Probe(ProbeError::InvalidHeader(_)))
        ));
        assert_eq!(fixture.openid_requests.load(Ordering::SeqCst), before);
        server.abort();
    }

    #[tokio::test]
    async fn failed_cold_metadata_refresh_is_shared_by_the_admitted_wave() {
        let requests = Arc::new(AtomicUsize::new(0));
        let app = Router::new().route(
            "/openid",
            get({
                let requests = requests.clone();
                move || {
                    let requests = requests.clone();
                    async move {
                        requests.fetch_add(1, Ordering::SeqCst);
                        StatusCode::SERVICE_UNAVAILABLE
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind failed-metadata fixture");
        let address = listener.local_addr().expect("failed-metadata address");
        let server = tokio::spawn(async move { axum::serve(listener, app).await });
        let edge = TeamsEdge::with_openid_url(
            Client::new(),
            MustNotAcquireToken,
            fixture_policy(),
            Url::parse(&format!("http://{address}/openid")).expect("failed-metadata URL"),
        );
        let authorization = signed_authorization("https://connector.test/");

        let mut cold = tokio::task::JoinSet::new();
        for _ in 0..MAX_COLD_AUTHENTICATIONS {
            let edge = edge.clone();
            let authorization = authorization.clone();
            cold.spawn(async move {
                edge.authenticate(&authorization, &activity(TENANT_ID), NOW)
                    .await
            });
        }
        while let Some(result) = cold.join_next().await {
            assert!(
                result.expect("join failed cold authentication").is_err(),
                "metadata outage must fail authentication"
            );
        }
        assert_eq!(
            requests.load(Ordering::SeqCst),
            1,
            "one failed cold wave must produce one metadata request"
        );

        assert!(matches!(
            edge.authenticate(&authorization, &activity(TENANT_ID), NOW + 1)
                .await,
            Err(TeamsEdgeError::MetadataUnavailable)
        ));
        assert_eq!(requests.load(Ordering::SeqCst), 1);

        assert!(
            edge.authenticate(
                &authorization,
                &activity(TENANT_ID),
                NOW + FAILED_METADATA_REFRESH_RETRY_SECONDS,
            )
            .await
            .is_err()
        );
        assert_eq!(
            requests.load(Ordering::SeqCst),
            2,
            "a new refresh is allowed when the bounded retry interval expires"
        );
        server.abort();
    }

    #[tokio::test]
    async fn metadata_response_body_is_bounded_during_actual_read() {
        let app = Router::new().route(
            "/openid",
            get(|| async {
                Body::from_stream(stream::iter([
                    Ok::<_, std::convert::Infallible>(Bytes::from(vec![b'x'; MAX_OPENID_BYTES])),
                    Ok(Bytes::from_static(b"x")),
                ]))
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind oversized fixture");
        let address = listener.local_addr().expect("oversized fixture address");
        let server = tokio::spawn(async move { axum::serve(listener, app).await });
        let edge = TeamsEdge::with_openid_url(
            Client::new(),
            MustNotAcquireToken,
            fixture_policy(),
            Url::parse(&format!("http://{address}/openid")).expect("fixture URL"),
        );
        assert!(matches!(
            edge.authenticate(
                &signed_authorization("https://connector.test/"),
                &activity(TENANT_ID),
                NOW,
            )
            .await,
            Err(TeamsEdgeError::ResponseTooLarge("OpenID metadata"))
        ));
        server.abort();
    }

    fn fixture_policy() -> AdmissionPolicy {
        AdmissionPolicy {
            app_id: APP_ID.to_owned(),
            tenant_id: TENANT_ID.to_owned(),
            allowed_conversation_id: "conversation/id".to_owned(),
            allowed_service_hosts: BTreeSet::from(["connector.test".to_owned()]),
            channels: BTreeMap::from([(
                "msteams".to_owned(),
                crate::teams::ChannelPolicy {
                    requires_key_endorsement: true,
                },
            )]),
        }
    }

    fn signed_authorization(service_url: &str) -> String {
        signed_authorization_with_kid(service_url, "fixture-rsa-1")
    }

    fn signed_authorization_with_kid(service_url: &str, key_id: &str) -> String {
        let mut header = Header::new(Algorithm::RS256);
        header.kid = Some(key_id.to_owned());
        let token = encode(
            &header,
            &json!({
                "iss": "https://api.botframework.com",
                "aud": APP_ID,
                "exp": NOW + 600,
                "serviceurl": service_url
            }),
            &EncodingKey::from_rsa_pem(PRIVATE_KEY).expect("fixture private key"),
        )
        .expect("sign fixture connector token");
        format!("Bearer {token}")
    }

    fn activity(tenant_id: &str) -> Vec<u8> {
        serde_json::to_vec(&json!({
            "type": "message",
            "id": "activity/id",
            "serviceUrl": "https://connector.test/",
            "channelId": "msteams",
            "from": {"id": "sender-id"},
            "recipient": {"id": "bot-id"},
            "conversation": {"id": "conversation/id"},
            "channelData": {"tenant": {"id": tenant_id}},
            "text": "hello"
        }))
        .expect("serialize fixture Activity")
    }

    async fn openid(State(state): State<FixtureState>) -> Json<serde_json::Value> {
        state.openid_requests.fetch_add(1, Ordering::SeqCst);
        Json(json!({
            "issuer": "https://api.botframework.com",
            "jwks_uri": "https://login.botframework.com/v1/keys",
            "id_token_signing_alg_values_supported": ["RS256"]
        }))
    }

    async fn jwks(State(state): State<FixtureState>) -> Json<serde_json::Value> {
        state.jwks_requests.fetch_add(1, Ordering::SeqCst);
        Json(serde_json::from_slice(JWKS_DOCUMENT).expect("fixture JWKS JSON"))
    }

    async fn token(
        State(state): State<FixtureState>,
        Form(form): Form<HashMap<String, String>>,
    ) -> Json<serde_json::Value> {
        state
            .token_forms
            .lock()
            .expect("token forms lock")
            .push(form);
        Json(json!({
            "access_token": "fixture-access-token",
            "expires_in": 3599
        }))
    }

    async fn reply(
        State(state): State<FixtureState>,
        OriginalUri(uri): OriginalUri,
        headers: HeaderMap,
        body: Bytes,
    ) -> Json<serde_json::Value> {
        state
            .replies
            .lock()
            .expect("replies lock")
            .push(CapturedReply {
                authorization: headers
                    .get("authorization")
                    .and_then(|value| value.to_str().ok())
                    .unwrap_or_default()
                    .to_owned(),
                path: uri.path().to_owned(),
                body: serde_json::from_slice(&body).expect("reply body JSON"),
            });
        Json(json!({"id": "outgoing-activity-id"}))
    }
}
