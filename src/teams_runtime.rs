//! Teams ingress bridge into Dione's existing resident delivery machinery.

use crate::{
    codex::CodexEventQueue,
    teams::AuthenticatedTeamsEnvelope,
    teams_edge::{BotTokenProvider, LiveReplyReceipt, TeamsEdge, TeamsEdgeError},
    timestamp::Timestamp,
};
use axum::{
    Router,
    body::Bytes,
    extract::{DefaultBodyLimit, State},
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    routing::post,
};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use thiserror::Error;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const DEFAULT_PENDING_LIMIT: usize = 256;
const REPLY_HANDLE_TTL: Duration = Duration::from_secs(15 * 60);

struct PendingReply {
    envelope: AuthenticatedTeamsEnvelope,
    expires_at: Instant,
}

#[derive(Clone)]
pub struct TeamsResidentBridge<P> {
    edge: Arc<TeamsEdge<P>>,
    queue: CodexEventQueue,
    pending: Arc<Mutex<HashMap<String, PendingReply>>>,
    pending_limit: usize,
}

impl<P: BotTokenProvider> TeamsResidentBridge<P> {
    pub fn new(edge: TeamsEdge<P>, queue: CodexEventQueue) -> Self {
        Self {
            edge: Arc::new(edge),
            queue,
            pending: Arc::new(Mutex::new(HashMap::new())),
            pending_limit: DEFAULT_PENDING_LIMIT,
        }
    }

    /// Authenticate a Teams Activity, retain its sealed reply authority, and
    /// enqueue a transport-specific notification for the already-bound Codex resident.
    pub async fn admit(
        &self,
        authorization: &str,
        raw_activity: &[u8],
        now: u64,
    ) -> Result<(), TeamsRuntimeError> {
        let envelope = self
            .edge
            .authenticate(authorization, raw_activity, now)
            .await?;
        let handle = format!("teams-{}", Uuid::new_v4());
        let notification = resident_notification(&envelope, &handle);
        {
            let mut pending = self.pending.lock().expect("Teams reply registry poisoned");
            pending.retain(|_, reply| reply.expires_at > Instant::now());
            if pending.len() >= self.pending_limit {
                return Err(TeamsRuntimeError::ReplyRegistryFull);
            }
            pending.insert(
                handle.clone(),
                PendingReply {
                    envelope,
                    expires_at: Instant::now() + REPLY_HANDLE_TTL,
                },
            );
        }
        match self.queue.enqueue_live(notification).await {
            Ok(()) => Ok(()),
            Err(error) => {
                self.pending
                    .lock()
                    .expect("Teams reply registry poisoned")
                    .remove(&handle);
                Err(TeamsRuntimeError::Resident(error.to_string()))
            }
        }
    }

    pub async fn reply(
        &self,
        handle: &str,
        text: &str,
    ) -> Result<LiveReplyReceipt, TeamsRuntimeError> {
        let pending = {
            let mut replies = self.pending.lock().expect("Teams reply registry poisoned");
            replies.retain(|_, reply| reply.expires_at > Instant::now());
            replies
                .remove(handle)
                .ok_or(TeamsRuntimeError::UnknownReplyHandle)?
        };
        Ok(self.edge.reply(&pending.envelope, text).await?)
    }
}

pub async fn run_listener<P: BotTokenProvider + Clone + 'static>(
    bridge: Arc<TeamsResidentBridge<P>>,
    listen: std::net::SocketAddr,
    cancel: CancellationToken,
) -> Result<(), std::io::Error> {
    let app = Router::new()
        .route("/api/messages", post(messages::<P>))
        .layer(DefaultBodyLimit::max(256 * 1024))
        .with_state(bridge);
    let listener = tokio::net::TcpListener::bind(listen).await?;
    let bound = listener.local_addr()?;
    tracing::info!(listen = %bound, "Teams resident listener bound");
    let shutdown = async move {
        cancel.cancelled_owned().await;
        tracing::info!(listen = %bound, "Teams resident listener received cancellation");
    };
    let result = axum::serve(listener, app)
        .with_graceful_shutdown(shutdown)
        .await;
    match &result {
        Ok(()) => tracing::info!(listen = %bound, "Teams resident listener stopped normally"),
        Err(error) => tracing::error!(listen = %bound, %error, "Teams resident listener failed"),
    }
    result
}

async fn messages<P: BotTokenProvider>(
    State(bridge): State<Arc<TeamsResidentBridge<P>>>,
    headers: HeaderMap,
    body: Bytes,
) -> impl IntoResponse {
    let Some(authorization) = headers
        .get("authorization")
        .and_then(|value| value.to_str().ok())
    else {
        return StatusCode::UNAUTHORIZED;
    };
    let Ok(now) = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH) else {
        return StatusCode::INTERNAL_SERVER_ERROR;
    };
    match bridge.admit(authorization, &body, now.as_secs()).await {
        Ok(()) => StatusCode::ACCEPTED,
        Err(TeamsRuntimeError::Edge(TeamsEdgeError::Probe(_))) => StatusCode::UNAUTHORIZED,
        Err(error) => {
            tracing::error!(%error, "Teams resident ingress failed");
            StatusCode::SERVICE_UNAVAILABLE
        }
    }
}

fn resident_notification(envelope: &AuthenticatedTeamsEnvelope, reply_handle: &str) -> Value {
    json!({
        "jsonrpc": "2.0",
        "method": "notifications/claude/channel",
        "params": {
            "content": envelope.text,
            "meta": {
                "provider": "teams",
                "message_id": envelope.reference.incoming_activity_id,
                "conversation_id": envelope.reference.conversation_id,
                "channel_id": envelope.reference.channel_id,
                "user_id": envelope.reference.sender_id,
                "bot_id": envelope.reference.bot_id,
                "tenant_id": envelope.reference.dione_authorized_tenant_id,
                "reply_handle": reply_handle,
                "ts": Timestamp::now(),
            }
        }
    })
}

pub trait TeamsReplyAuthority: Send + Sync {
    fn reply<'a>(
        &'a self,
        handle: &'a str,
        text: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<LiveReplyReceipt, TeamsRuntimeError>> + Send + 'a>>;
}

impl<P: BotTokenProvider> TeamsReplyAuthority for TeamsResidentBridge<P> {
    fn reply<'a>(
        &'a self,
        handle: &'a str,
        text: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<LiveReplyReceipt, TeamsRuntimeError>> + Send + 'a>>
    {
        Box::pin(async move { self.reply(handle, text).await })
    }
}

#[derive(Debug, Error)]
pub enum TeamsRuntimeError {
    #[error(transparent)]
    Edge(#[from] TeamsEdgeError),
    #[error("Teams reply registry is full")]
    ReplyRegistryFull,
    #[error("Teams reply handle is unknown or already consumed")]
    UnknownReplyHandle,
    #[error("resident delivery failed: {0}")]
    Resident(String),
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        teams::AdmissionPolicy,
        teams_edge::{BotAccessToken, TeamsEdgeError},
    };
    use std::{collections::BTreeSet, time::Duration};
    use tempfile::TempDir;

    #[derive(Clone)]
    struct UnusedTokenProvider;

    impl BotTokenProvider for UnusedTokenProvider {
        async fn access_token(&self) -> Result<BotAccessToken, TeamsEdgeError> {
            panic!("listener bind test must not acquire a token")
        }
    }

    #[tokio::test]
    async fn teams_listener_bind_failure_does_not_cancel_discord_lifecycle() {
        let occupied = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("occupy local port");
        let listen = occupied.local_addr().expect("occupied address");
        let queue_dir = TempDir::new().expect("create queue directory");
        let queue_path = camino::Utf8PathBuf::from_path_buf(queue_dir.path().to_owned())
            .expect("UTF-8 queue path");
        let queue = CodexEventQueue::load(&queue_path).expect("load queue");
        let edge = TeamsEdge::new(
            reqwest::Client::new(),
            UnusedTokenProvider,
            AdmissionPolicy {
                app_id: "app".to_owned(),
                tenant_id: "tenant".to_owned(),
                allowed_conversation_id: "conversation/id".to_owned(),
                allowed_service_hosts: BTreeSet::from(["connector.test".to_owned()]),
                channels: Default::default(),
            },
        )
        .expect("construct edge");
        let lifecycle = CancellationToken::new();
        let error = run_listener(
            Arc::new(TeamsResidentBridge::new(edge, queue)),
            listen,
            lifecycle.clone(),
        )
        .await
        .expect_err("occupied port rejects Teams listener");
        assert_eq!(error.kind(), std::io::ErrorKind::AddrInUse);
        assert!(!lifecycle.is_cancelled());
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert!(!lifecycle.is_cancelled());
    }

    #[tokio::test]
    async fn teams_listener_remains_alive_idle_until_explicit_cancellation() {
        let reserved = std::net::TcpListener::bind("127.0.0.1:0").expect("reserve local port");
        let listen = reserved.local_addr().expect("reserved address");
        drop(reserved);
        let queue_dir = TempDir::new().expect("create queue directory");
        let queue_path = camino::Utf8PathBuf::from_path_buf(queue_dir.path().to_owned())
            .expect("UTF-8 queue path");
        let queue = CodexEventQueue::load(&queue_path).expect("load queue");
        let edge = TeamsEdge::new(
            reqwest::Client::new(),
            UnusedTokenProvider,
            AdmissionPolicy {
                app_id: "app".to_owned(),
                tenant_id: "tenant".to_owned(),
                allowed_conversation_id: "conversation/id".to_owned(),
                allowed_service_hosts: BTreeSet::from(["connector.test".to_owned()]),
                channels: Default::default(),
            },
        )
        .expect("construct edge");
        let lifecycle = CancellationToken::new();
        let task_lifecycle = lifecycle.clone();
        let mut listener = tokio::spawn(run_listener(
            Arc::new(TeamsResidentBridge::new(edge, queue)),
            listen,
            task_lifecycle,
        ));

        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if tokio::net::TcpStream::connect(listen).await.is_ok() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("listener binds");
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut listener)
                .await
                .is_err(),
            "idle listener exited without cancellation"
        );

        lifecycle.cancel();
        tokio::time::timeout(Duration::from_secs(1), listener)
            .await
            .expect("listener stops after cancellation")
            .expect("listener task joins")
            .expect("listener stops normally");
    }
}
