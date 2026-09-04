//! Teams ingress bridge into Dione's existing resident delivery machinery.

use crate::{
    codex::{CodexEventQueue, EnqueueOutcome, ProviderEventKey},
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
use camino::{Utf8Path, Utf8PathBuf};
use chrono::{DateTime, TimeDelta, Utc};
use reqwest::Url;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs::{File, OpenOptions},
    future::Future,
    io::{self, Read, Write},
    pin::Pin,
    sync::{Arc, Mutex},
    time::Duration,
};
use thiserror::Error;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const DEFAULT_PENDING_LIMIT: usize = 256;
// The admission body is bounded separately. This tighter durable-record limit
// bounds the identity and reply reference retained after the message body is
// discarded. The total file limit is derived from the maximum pending count,
// maximum compact record size, and an equal allowance for map keys plus JSON
// pretty-print framing.
const MAX_PENDING_REPLY_RECORD_BYTES: usize = 16 * 1024;
const MAX_REPLY_AUTHORITY_STORE_BYTES: usize =
    DEFAULT_PENDING_LIMIT * MAX_PENDING_REPLY_RECORD_BYTES * 2;
const REPLY_HANDLE_TTL: Duration = Duration::from_secs(15 * 60);
const REPLY_AUTHORITY_FILE_NAME: &str = "teams-reply-authorities.json";
const REPLY_AUTHORITY_SCHEMA_VERSION: u32 = 1;

#[derive(Clone, Debug, Serialize, Deserialize)]
struct SealedReplyAuthority {
    service_url: String,
    channel_id: String,
    conversation_id: String,
    incoming_activity_id: String,
    bot_id: String,
    sender_id: String,
    dione_authorized_app_id: String,
    dione_authorized_tenant_id: String,
}

impl SealedReplyAuthority {
    fn seal(envelope: &AuthenticatedTeamsEnvelope) -> Self {
        let reference = &envelope.reference;
        Self {
            service_url: reference.service_url.to_string(),
            channel_id: reference.channel_id.clone(),
            conversation_id: reference.conversation_id.clone(),
            incoming_activity_id: reference.incoming_activity_id.clone(),
            bot_id: reference.bot_id.clone(),
            sender_id: reference.sender_id.clone(),
            dione_authorized_app_id: reference.dione_authorized_app_id.clone(),
            dione_authorized_tenant_id: reference.dione_authorized_tenant_id.clone(),
        }
    }

    fn open(&self) -> Result<AuthenticatedTeamsEnvelope, TeamsRuntimeError> {
        Ok(AuthenticatedTeamsEnvelope {
            reference: crate::teams::AuthenticatedConversationReference {
                service_url: Url::parse(&self.service_url)
                    .map_err(|error| TeamsRuntimeError::ReplyStore(error.to_string()))?,
                channel_id: self.channel_id.clone(),
                conversation_id: self.conversation_id.clone(),
                incoming_activity_id: self.incoming_activity_id.clone(),
                bot_id: self.bot_id.clone(),
                sender_id: self.sender_id.clone(),
                dione_authorized_app_id: self.dione_authorized_app_id.clone(),
                dione_authorized_tenant_id: self.dione_authorized_tenant_id.clone(),
            },
            // Reply construction uses only the authenticated reference. Avoid
            // persisting a second copy of the user-authored message body.
            text: String::new(),
        })
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct PendingReply {
    event_key: ProviderEventKey,
    authority: SealedReplyAuthority,
    expires_at: DateTime<Utc>,
}

impl PendingReply {
    fn validate(&self) -> Result<(), TeamsRuntimeError> {
        if !self.event_key.matches_teams_reference(
            &self.authority.dione_authorized_tenant_id,
            &self.authority.bot_id,
            &self.authority.conversation_id,
            &self.authority.incoming_activity_id,
        ) {
            return Err(TeamsRuntimeError::ReplyStore(
                "Teams reply authority does not match its provider event key".to_owned(),
            ));
        }
        self.authority.open()?;
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct ReplyAuthorityState {
    schema_version: u32,
    #[serde(default)]
    pending: BTreeMap<String, PendingReply>,
}

impl Default for ReplyAuthorityState {
    fn default() -> Self {
        Self {
            schema_version: REPLY_AUTHORITY_SCHEMA_VERSION,
            pending: BTreeMap::new(),
        }
    }
}

struct TeamsReplyStore {
    path: Utf8PathBuf,
    temporary_path: Utf8PathBuf,
    state: ReplyAuthorityState,
}

impl TeamsReplyStore {
    fn load(state_dir: &Utf8Path) -> Result<Self, TeamsRuntimeError> {
        std::fs::create_dir_all(state_dir).map_err(Self::store_error)?;
        let path = state_dir.join(REPLY_AUTHORITY_FILE_NAME);
        let temporary_path = state_dir.join(format!("{REPLY_AUTHORITY_FILE_NAME}.tmp"));
        let state = match Self::read_no_follow(&path) {
            Ok(bytes) => serde_json::from_slice(&bytes).map_err(Self::store_error)?,
            Err(error) if error.kind() == io::ErrorKind::NotFound => ReplyAuthorityState::default(),
            Err(error) => return Err(Self::store_error(error)),
        };
        if state.schema_version != REPLY_AUTHORITY_SCHEMA_VERSION {
            return Err(TeamsRuntimeError::ReplyStore(format!(
                "unsupported Teams reply authority schema version {}",
                state.schema_version
            )));
        }
        Self::validate_state(&state)?;
        let mut store = Self {
            path,
            temporary_path,
            state,
        };
        if store.prune_expired(Utc::now()) {
            store.persist().map_err(Self::store_error)?;
        }
        Ok(store)
    }

    fn insert(
        &mut self,
        handle: String,
        pending: PendingReply,
        pending_limit: usize,
        now: DateTime<Utc>,
    ) -> Result<(), TeamsRuntimeError> {
        pending.validate()?;
        self.transaction(|state| {
            state.pending.retain(|_, reply| reply.expires_at > now);
            if state.pending.len() >= pending_limit {
                return Err(TeamsRuntimeError::ReplyRegistryFull);
            }
            if state.pending.insert(handle, pending).is_some() {
                return Err(TeamsRuntimeError::ReplyStore(
                    "Teams reply handle collision".to_owned(),
                ));
            }
            Ok(())
        })
    }

    fn take(
        &mut self,
        handle: &str,
        now: DateTime<Utc>,
    ) -> Result<PendingReply, TeamsRuntimeError> {
        self.transaction(|state| {
            state.pending.retain(|_, reply| reply.expires_at > now);
            state
                .pending
                .remove(handle)
                .ok_or(TeamsRuntimeError::UnknownReplyHandle)
        })
    }

    fn discard(&mut self, handle: &str, now: DateTime<Utc>) -> Result<(), TeamsRuntimeError> {
        self.transaction(|state| {
            state.pending.retain(|_, reply| reply.expires_at > now);
            state.pending.remove(handle);
            Ok(())
        })
    }

    fn prune_expired(&mut self, now: DateTime<Utc>) -> bool {
        let before = self.state.pending.len();
        self.state.pending.retain(|_, reply| reply.expires_at > now);
        self.state.pending.len() != before
    }

    fn transaction<T>(
        &mut self,
        mutate: impl FnOnce(&mut ReplyAuthorityState) -> Result<T, TeamsRuntimeError>,
    ) -> Result<T, TeamsRuntimeError> {
        let previous = self.state.clone();
        let result = mutate(&mut self.state);
        match result {
            Ok(value) => match self.persist() {
                Ok(()) => Ok(value),
                Err(error) => {
                    self.state = previous;
                    Err(Self::store_error(error))
                }
            },
            Err(error) => {
                self.state = previous;
                Err(error)
            }
        }
    }

    fn persist(&self) -> io::Result<()> {
        Self::validate_state(&self.state).map_err(io::Error::other)?;
        let bytes = serde_json::to_vec_pretty(&self.state).map_err(io::Error::other)?;
        if bytes.len() > MAX_REPLY_AUTHORITY_STORE_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Teams reply authority store exceeds its durable size limit",
            ));
        }
        let mut options = OpenOptions::new();
        options.create(true).write(true).truncate(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
        }
        let mut temporary = options.open(&self.temporary_path)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            temporary.set_permissions(std::fs::Permissions::from_mode(0o600))?;
        }
        temporary.write_all(&bytes)?;
        temporary.sync_all()?;
        drop(temporary);
        std::fs::rename(&self.temporary_path, &self.path)?;
        let Some(parent) = self.path.parent() else {
            return Ok(());
        };
        File::open(parent)?.sync_all()
    }

    fn read_no_follow(path: &Utf8Path) -> io::Result<Vec<u8>> {
        let source_metadata = std::fs::symlink_metadata(path)?;
        if !source_metadata.file_type().is_file() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Teams reply authority source is not a regular file",
            ));
        }
        let mut options = OpenOptions::new();
        options.read(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
        }
        let file = options.open(path)?;
        let metadata = file.metadata()?;
        if !metadata.file_type().is_file() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Teams reply authority source is not a regular file",
            ));
        }
        if metadata.len() > MAX_REPLY_AUTHORITY_STORE_BYTES as u64 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Teams reply authority store exceeds its durable size limit",
            ));
        }
        let mut bytes = Vec::with_capacity(metadata.len() as usize);
        file.take((MAX_REPLY_AUTHORITY_STORE_BYTES + 1) as u64)
            .read_to_end(&mut bytes)?;
        if bytes.len() > MAX_REPLY_AUTHORITY_STORE_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Teams reply authority store exceeds its durable size limit",
            ));
        }
        Ok(bytes)
    }

    fn validate_state(state: &ReplyAuthorityState) -> Result<(), TeamsRuntimeError> {
        if state.pending.len() > DEFAULT_PENDING_LIMIT {
            return Err(TeamsRuntimeError::ReplyStore(
                "Teams reply authority store exceeds its pending-record limit".to_owned(),
            ));
        }
        for (handle, pending) in &state.pending {
            pending.validate()?;
            let record_bytes = serde_json::to_vec(&(handle, pending)).map_err(Self::store_error)?;
            if record_bytes.len() > MAX_PENDING_REPLY_RECORD_BYTES {
                return Err(TeamsRuntimeError::ReplyStore(
                    "Teams reply authority record exceeds its durable size limit".to_owned(),
                ));
            }
        }
        Ok(())
    }

    fn store_error(error: impl std::fmt::Display) -> TeamsRuntimeError {
        TeamsRuntimeError::ReplyStore(error.to_string())
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.state.pending.len()
    }
}

#[derive(Clone)]
pub struct TeamsResidentBridge<P> {
    edge: Arc<TeamsEdge<P>>,
    queue: CodexEventQueue,
    pending: Arc<Mutex<TeamsReplyStore>>,
    pending_limit: usize,
}

impl<P: BotTokenProvider> TeamsResidentBridge<P> {
    pub fn load(
        edge: TeamsEdge<P>,
        queue: CodexEventQueue,
        state_dir: &Utf8Path,
    ) -> Result<Self, TeamsRuntimeError> {
        Ok(Self {
            edge: Arc::new(edge),
            queue,
            pending: Arc::new(Mutex::new(TeamsReplyStore::load(state_dir)?)),
            pending_limit: DEFAULT_PENDING_LIMIT,
        })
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
        let event_key = ProviderEventKey::teams(
            &envelope.reference.dione_authorized_tenant_id,
            &envelope.reference.bot_id,
            &envelope.reference.conversation_id,
            &envelope.reference.incoming_activity_id,
        )
        .map_err(|_| TeamsRuntimeError::InvalidActivityIdentity)?;
        if self.queue.contains_provider_event(&event_key).await {
            return Ok(());
        }
        let handle = format!("teams-{}", Uuid::new_v4());
        let notification = resident_notification(&envelope, &handle);
        {
            self.pending
                .lock()
                .expect("Teams reply registry poisoned")
                .insert(
                    handle.clone(),
                    PendingReply {
                        event_key: event_key.clone(),
                        authority: SealedReplyAuthority::seal(&envelope),
                        expires_at: Utc::now()
                            + TimeDelta::from_std(REPLY_HANDLE_TTL)
                                .expect("reply handle TTL fits chrono duration"),
                    },
                    self.pending_limit,
                    Utc::now(),
                )?;
        }
        match self.queue.enqueue_live(notification, event_key).await {
            Ok(EnqueueOutcome::Inserted) => Ok(()),
            Ok(EnqueueOutcome::Duplicate) => {
                self.pending
                    .lock()
                    .expect("Teams reply registry poisoned")
                    .discard(&handle, Utc::now())?;
                Ok(())
            }
            Err(error) => {
                self.pending
                    .lock()
                    .expect("Teams reply registry poisoned")
                    .discard(&handle, Utc::now())?;
                Err(TeamsRuntimeError::Resident(error.to_string()))
            }
        }
    }

    pub async fn reply(
        &self,
        handle: &str,
        text: &str,
    ) -> Result<LiveReplyReceipt, TeamsRuntimeError> {
        let pending = self
            .pending
            .lock()
            .expect("Teams reply registry poisoned")
            .take(handle, Utc::now())?;
        pending.validate()?;
        let envelope = pending.authority.open()?;
        Ok(self.edge.reply(&envelope, text).await?)
    }

    #[cfg(test)]
    pub(crate) fn pending_reply_count(&self) -> usize {
        self.pending
            .lock()
            .expect("Teams reply registry poisoned")
            .len()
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
    #[error("Teams reply authority store failed: {0}")]
    ReplyStore(String),
    #[error("Teams activity identity is invalid")]
    InvalidActivityIdentity,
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

    #[derive(Clone)]
    struct FailingTokenProvider;

    impl BotTokenProvider for FailingTokenProvider {
        async fn access_token(&self) -> Result<BotAccessToken, TeamsEdgeError> {
            Err(TeamsEdgeError::InvalidTokenEndpoint)
        }
    }

    fn pending_reply(activity_id: &str) -> PendingReply {
        PendingReply {
            event_key: ProviderEventKey::teams("tenant", "bot", "conversation/id", activity_id)
                .expect("valid Teams event key"),
            authority: SealedReplyAuthority {
                service_url: "https://connector.test/".to_owned(),
                channel_id: "msteams".to_owned(),
                conversation_id: "conversation/id".to_owned(),
                incoming_activity_id: activity_id.to_owned(),
                bot_id: "bot".to_owned(),
                sender_id: "sender".to_owned(),
                dione_authorized_app_id: "app".to_owned(),
                dione_authorized_tenant_id: "tenant".to_owned(),
            },
            expires_at: Utc::now() + TimeDelta::minutes(15),
        }
    }

    #[test]
    fn reply_authority_survives_reload_and_is_consumed_durably() {
        let state_dir = TempDir::new().expect("create state directory");
        let state_path =
            Utf8PathBuf::from_path_buf(state_dir.path().to_owned()).expect("UTF-8 state path");
        {
            let mut store = TeamsReplyStore::load(&state_path).expect("load empty reply store");
            store
                .insert(
                    "teams-handle".to_owned(),
                    pending_reply("activity/id"),
                    DEFAULT_PENDING_LIMIT,
                    Utc::now(),
                )
                .expect("persist reply authority");
        }

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(state_path.join(REPLY_AUTHORITY_FILE_NAME))
                .expect("reply authority metadata")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600);
        }

        {
            let mut store = TeamsReplyStore::load(&state_path).expect("reload reply store");
            let restored = store
                .take("teams-handle", Utc::now())
                .expect("consume restored reply authority before send");
            restored.validate().expect("restored authority is bound");
            assert_eq!(store.len(), 0);
        }

        let mut reloaded = TeamsReplyStore::load(&state_path).expect("reload consumed store");
        assert!(matches!(
            reloaded.take("teams-handle", Utc::now()),
            Err(TeamsRuntimeError::UnknownReplyHandle)
        ));
    }

    #[tokio::test]
    async fn outbound_failure_does_not_restore_consumed_reply_authority() {
        let state_dir = TempDir::new().expect("create state directory");
        let state_path =
            Utf8PathBuf::from_path_buf(state_dir.path().to_owned()).expect("UTF-8 state path");
        let queue = CodexEventQueue::load(&state_path).expect("load queue");
        let edge = TeamsEdge::new(
            reqwest::Client::new(),
            FailingTokenProvider,
            AdmissionPolicy {
                app_id: "app".to_owned(),
                tenant_id: "tenant".to_owned(),
                allowed_conversation_id: "conversation/id".to_owned(),
                allowed_service_hosts: BTreeSet::from(["connector.test".to_owned()]),
                channels: std::collections::BTreeMap::from([(
                    "msteams".to_owned(),
                    crate::teams::ChannelPolicy {
                        requires_key_endorsement: true,
                    },
                )]),
            },
        )
        .expect("construct edge");
        let bridge = TeamsResidentBridge::load(edge, queue, &state_path)
            .expect("load Teams resident bridge");
        bridge
            .pending
            .lock()
            .expect("Teams reply registry")
            .insert(
                "teams-handle".to_owned(),
                pending_reply("activity/id"),
                DEFAULT_PENDING_LIMIT,
                Utc::now(),
            )
            .expect("persist reply authority");

        assert!(matches!(
            bridge.reply("teams-handle", "one attempted reply").await,
            Err(TeamsRuntimeError::Edge(
                TeamsEdgeError::InvalidTokenEndpoint
            ))
        ));
        assert_eq!(bridge.pending_reply_count(), 0);
        drop(bridge);

        let store = TeamsReplyStore::load(&state_path).expect("reload consumed authority store");
        assert_eq!(
            store.len(),
            0,
            "failed outbound attempt must not restore consumed authority"
        );
    }

    #[tokio::test]
    async fn restored_authority_is_rejected_under_a_different_app_identity() {
        let state_dir = TempDir::new().expect("create state directory");
        let state_path =
            Utf8PathBuf::from_path_buf(state_dir.path().to_owned()).expect("UTF-8 state path");
        {
            let mut store = TeamsReplyStore::load(&state_path).expect("load empty reply store");
            store
                .insert(
                    "teams-handle".to_owned(),
                    pending_reply("activity/id"),
                    DEFAULT_PENDING_LIMIT,
                    Utc::now(),
                )
                .expect("persist reply authority");
        }
        let queue = CodexEventQueue::load(&state_path).expect("load queue");
        let edge = TeamsEdge::new(
            reqwest::Client::new(),
            UnusedTokenProvider,
            AdmissionPolicy {
                app_id: "different-app".to_owned(),
                tenant_id: "tenant".to_owned(),
                allowed_conversation_id: "conversation/id".to_owned(),
                allowed_service_hosts: BTreeSet::from(["connector.test".to_owned()]),
                channels: std::collections::BTreeMap::from([(
                    "msteams".to_owned(),
                    crate::teams::ChannelPolicy {
                        requires_key_endorsement: true,
                    },
                )]),
            },
        )
        .expect("construct edge under replacement app identity");
        let bridge = TeamsResidentBridge::load(edge, queue, &state_path)
            .expect("reload Teams resident bridge");

        assert!(matches!(
            bridge.reply("teams-handle", "must not send").await,
            Err(TeamsRuntimeError::Edge(TeamsEdgeError::Probe(
                crate::teams::ProbeError::AppDenied
            )))
        ));
        assert_eq!(bridge.pending_reply_count(), 0);
    }

    #[tokio::test]
    async fn restored_authority_is_rejected_under_a_different_conversation_policy() {
        let state_dir = TempDir::new().expect("create state directory");
        let state_path =
            Utf8PathBuf::from_path_buf(state_dir.path().to_owned()).expect("UTF-8 state path");
        {
            let mut store = TeamsReplyStore::load(&state_path).expect("load empty reply store");
            store
                .insert(
                    "teams-handle".to_owned(),
                    pending_reply("activity/id"),
                    DEFAULT_PENDING_LIMIT,
                    Utc::now(),
                )
                .expect("persist reply authority");
        }
        let queue = CodexEventQueue::load(&state_path).expect("load queue");
        let edge = TeamsEdge::new(
            reqwest::Client::new(),
            UnusedTokenProvider,
            AdmissionPolicy {
                app_id: "app".to_owned(),
                tenant_id: "tenant".to_owned(),
                allowed_conversation_id: "different-conversation".to_owned(),
                allowed_service_hosts: BTreeSet::from(["connector.test".to_owned()]),
                channels: std::collections::BTreeMap::from([(
                    "msteams".to_owned(),
                    crate::teams::ChannelPolicy {
                        requires_key_endorsement: true,
                    },
                )]),
            },
        )
        .expect("construct edge under replacement conversation policy");
        let bridge = TeamsResidentBridge::load(edge, queue, &state_path)
            .expect("reload Teams resident bridge");

        assert!(matches!(
            bridge.reply("teams-handle", "must not send").await,
            Err(TeamsRuntimeError::Edge(TeamsEdgeError::Probe(
                crate::teams::ProbeError::ConversationDenied
            )))
        ));
        assert_eq!(bridge.pending_reply_count(), 0);
    }

    #[test]
    fn unexposed_orphan_authority_is_reclaimed_after_expiry() {
        let state_dir = TempDir::new().expect("create state directory");
        let state_path =
            Utf8PathBuf::from_path_buf(state_dir.path().to_owned()).expect("UTF-8 state path");
        let mut store = TeamsReplyStore::load(&state_path).expect("load empty reply store");
        let mut orphan = pending_reply("orphan/activity");
        orphan.expires_at = Utc::now() - TimeDelta::seconds(1);
        store
            .state
            .pending
            .insert("unexposed-handle".to_owned(), orphan);
        store.persist().expect("persist simulated crash orphan");
        drop(store);

        let store = TeamsReplyStore::load(&state_path).expect("reload and prune expired orphan");
        assert_eq!(store.len(), 0);
        let persisted: ReplyAuthorityState = serde_json::from_slice(
            &std::fs::read(state_path.join(REPLY_AUTHORITY_FILE_NAME))
                .expect("read pruned authority state"),
        )
        .expect("decode pruned authority state");
        assert!(persisted.pending.is_empty());
    }

    #[test]
    fn mismatched_provider_key_is_rejected_on_reload() {
        let state_dir = TempDir::new().expect("create state directory");
        let state_path =
            Utf8PathBuf::from_path_buf(state_dir.path().to_owned()).expect("UTF-8 state path");
        let mut store = TeamsReplyStore::load(&state_path).expect("load empty reply store");
        let mut pending = pending_reply("activity/id");
        pending.authority.incoming_activity_id = "other/activity".to_owned();
        store
            .state
            .pending
            .insert("teams-handle".to_owned(), pending);
        std::fs::write(
            state_path.join(REPLY_AUTHORITY_FILE_NAME),
            serde_json::to_vec(&store.state).expect("serialize mismatched fixture"),
        )
        .expect("write mismatched fixture outside validated production persistence");
        drop(store);

        assert!(matches!(
            TeamsReplyStore::load(&state_path),
            Err(TeamsRuntimeError::ReplyStore(message))
                if message.contains("does not match")
        ));
    }

    #[cfg(unix)]
    #[test]
    fn reply_authority_store_refuses_symlink_source() {
        use std::os::unix::fs::symlink;

        let state_dir = TempDir::new().expect("create state directory");
        let state_path =
            Utf8PathBuf::from_path_buf(state_dir.path().to_owned()).expect("UTF-8 state path");
        let outside = state_path.join("outside.json");
        std::fs::write(
            &outside,
            serde_json::to_vec(&ReplyAuthorityState::default()).unwrap(),
        )
        .expect("write outside fixture");
        symlink(&outside, state_path.join(REPLY_AUTHORITY_FILE_NAME))
            .expect("create authority symlink");

        assert!(matches!(
            TeamsReplyStore::load(&state_path),
            Err(TeamsRuntimeError::ReplyStore(_))
        ));
    }

    #[cfg(unix)]
    #[test]
    fn reply_authority_store_refuses_non_regular_source_without_blocking() {
        use std::ffi::CString;

        let state_dir = TempDir::new().expect("create state directory");
        let state_path =
            Utf8PathBuf::from_path_buf(state_dir.path().to_owned()).expect("UTF-8 state path");
        let fifo_path = state_path.join(REPLY_AUTHORITY_FILE_NAME);
        let fifo = CString::new(fifo_path.as_str()).expect("FIFO path has no NUL");
        // SAFETY: `fifo` is a valid, NUL-terminated path and the mode is valid.
        let status = unsafe { libc::mkfifo(fifo.as_ptr(), 0o600) };
        assert_eq!(status, 0, "create FIFO fixture");

        assert!(matches!(
            TeamsReplyStore::load(&state_path),
            Err(TeamsRuntimeError::ReplyStore(message))
                if message.contains("not a regular file")
        ));
    }

    #[test]
    fn reply_authority_store_refuses_oversized_source_before_allocation() {
        let state_dir = TempDir::new().expect("create state directory");
        let state_path =
            Utf8PathBuf::from_path_buf(state_dir.path().to_owned()).expect("UTF-8 state path");
        let file = File::create(state_path.join(REPLY_AUTHORITY_FILE_NAME))
            .expect("create oversized authority fixture");
        file.set_len((MAX_REPLY_AUTHORITY_STORE_BYTES + 1) as u64)
            .expect("size oversized authority fixture");

        assert!(matches!(
            TeamsReplyStore::load(&state_path),
            Err(TeamsRuntimeError::ReplyStore(message))
                if message.contains("exceeds its durable size limit")
        ));
    }

    #[test]
    fn reply_authority_store_enforces_pending_record_limit() {
        let state_dir = TempDir::new().expect("create state directory");
        let state_path =
            Utf8PathBuf::from_path_buf(state_dir.path().to_owned()).expect("UTF-8 state path");
        let mut state = ReplyAuthorityState::default();
        for index in 0..=DEFAULT_PENDING_LIMIT {
            state.pending.insert(
                format!("handle-{index}"),
                pending_reply(&format!("activity-{index}")),
            );
        }
        std::fs::write(
            state_path.join(REPLY_AUTHORITY_FILE_NAME),
            serde_json::to_vec(&state).expect("serialize excessive pending state"),
        )
        .expect("write excessive pending state");

        assert!(matches!(
            TeamsReplyStore::load(&state_path),
            Err(TeamsRuntimeError::ReplyStore(message))
                if message.contains("pending-record limit")
        ));
    }

    #[test]
    fn reply_authority_store_enforces_serialized_record_limit() {
        let state_dir = TempDir::new().expect("create state directory");
        let state_path =
            Utf8PathBuf::from_path_buf(state_dir.path().to_owned()).expect("UTF-8 state path");
        let mut oversized = pending_reply("activity/id");
        oversized.authority.service_url = format!(
            "https://connector.test/{}",
            "a".repeat(MAX_PENDING_REPLY_RECORD_BYTES)
        );
        let mut state = ReplyAuthorityState::default();
        state
            .pending
            .insert("oversized-handle".to_owned(), oversized);
        std::fs::write(
            state_path.join(REPLY_AUTHORITY_FILE_NAME),
            serde_json::to_vec(&state).expect("serialize oversized pending record"),
        )
        .expect("write oversized pending record");

        assert!(matches!(
            TeamsReplyStore::load(&state_path),
            Err(TeamsRuntimeError::ReplyStore(message))
                if message.contains("record exceeds its durable size limit")
        ));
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
            Arc::new(
                TeamsResidentBridge::load(edge, queue, &queue_path)
                    .expect("load Teams resident bridge"),
            ),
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
            Arc::new(
                TeamsResidentBridge::load(edge, queue, &queue_path)
                    .expect("load Teams resident bridge"),
            ),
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
