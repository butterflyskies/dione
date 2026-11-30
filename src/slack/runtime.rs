//! The Slack bridge: Socket Mode intake, resident admission, and handle-bound replies.

use super::{
    SlackInstallation, SlackPolicySource, SlackReplyHandle, SlackTs,
    api::{SlackApi, SlackApiError, ThreadMessage},
    event::{SlackDestination, classify},
    reply_handle::{SlackReplyHandleError, SlackReplyKey},
    wire::{EventCallback, Frame},
};
use crate::{
    delivery::{Admission, Inbox},
    timestamp::Timestamp,
};
use camino::Utf8Path;
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::{
    io,
    sync::Arc,
    time::{Duration, Instant},
};
use thiserror::Error;
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::TcpStream,
    time::{interval, sleep, timeout},
};
use tokio_rustls::TlsConnector;
use tokio_tungstenite::{
    WebSocketStream, client_async,
    tungstenite::{self, Message},
};
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use url::Url;

const REPLY_HANDLE_TTL: chrono::TimeDelta = chrono::TimeDelta::hours(24);
const MAX_REPLY_CHARS: usize = 40_000;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
const PING_INTERVAL: Duration = Duration::from_secs(30);
const STALE_AFTER: Duration = Duration::from_secs(120);
const MAX_BACKOFF: Duration = Duration::from_secs(60);

/// What Slack recorded for a sent reply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlackReplyReceipt {
    pub(crate) channel_id: super::SlackChannelId,
    pub(crate) thread_ts: SlackTs,
    pub(crate) message_ts: SlackTs,
}

/// Owns one Slack installation's intake, policy, and reply authority.
pub struct SlackBridge {
    api: Arc<SlackApi>,
    installation: SlackInstallation,
    policy: SlackPolicySource,
    key: SlackReplyKey,
    inbox: Inbox,
    sends: TaskTracker,
}

impl SlackBridge {
    /// Confirms the bot token's installation and loads the reply key.
    pub(crate) async fn connect(
        api: SlackApi,
        policy: SlackPolicySource,
        state_dir: &Utf8Path,
        inbox: Inbox,
    ) -> Result<Self, SlackRuntimeError> {
        let installation = api.auth_test().await?;
        let key = SlackReplyKey::load_or_create(state_dir)?;
        let current = policy.current();
        tracing::info!(
            team_id = %installation.team_id,
            bot_user_id = %installation.bot_user_id,
            allowed_channels = current.allowed_channels.len(),
            allowed_users = current.allowed_users.len(),
            admins = current.admins.len(),
            "Slack installation confirmed"
        );
        Ok(Self {
            api: Arc::new(api),
            installation,
            policy,
            key,
            inbox,
            sends: TaskTracker::new(),
        })
    }

    /// Admits one Events API payload and says whether to acknowledge its envelope.
    ///
    /// Denied and malformed events are acknowledged without storing them. An
    /// admitted event is acknowledged only once the inbox shows it; anything
    /// else is left for Slack to redeliver, which is safe because the inbox
    /// deduplicates by message identity.
    pub(crate) async fn admit(&self, payload: Value) -> bool {
        let callback: EventCallback = match serde_path_to_error::deserialize(payload) {
            Ok(callback) => callback,
            Err(error) => {
                tracing::warn!(%error, "malformed Slack event acknowledged without admission");
                return true;
            }
        };
        let message = match classify(&self.installation, &self.policy.current(), &callback) {
            Ok(message) => message,
            Err(skip) => {
                tracing::info!(
                    ?skip,
                    event_type = %callback.event.kind,
                    channel_id = callback.event.channel.as_deref().unwrap_or(""),
                    user_id = callback.event.message.user.as_deref().unwrap_or(""),
                    "Slack event not admitted"
                );
                return true;
            }
        };
        let reply_handle = match self
            .key
            .seal(message.destination(), chrono::Utc::now() + REPLY_HANDLE_TTL)
        {
            Ok(handle) => handle,
            Err(error) => {
                tracing::error!(%error, "failed to seal a Slack reply handle");
                return false;
            }
        };
        let (channel_id, message_ts, revision) = (
            message.channel_id.clone(),
            message.message_ts.clone(),
            message.revision.label(),
        );
        let event = match message.inbox_event(&reply_handle, &Timestamp::now()) {
            Ok(event) => event,
            Err(error) => {
                tracing::warn!(%error, %channel_id, %message_ts, "Slack event acknowledged without admission");
                return true;
            }
        };
        match self.inbox.admit(event).await {
            Ok(Admission::Committed) => {
                tracing::info!(%channel_id, %message_ts, revision, "Slack event admitted");
                true
            }
            Ok(Admission::Duplicate) => {
                tracing::debug!(%channel_id, %message_ts, revision, "Slack event already admitted");
                true
            }
            Ok(Admission::CommittedDurabilityUncertain(error)) => {
                tracing::warn!(%error, %channel_id, %message_ts, "Slack event visible but not confirmed durable; left for redelivery");
                false
            }
            Ok(Admission::CompletionUnknown(error)) => {
                tracing::warn!(%error, %channel_id, %message_ts, "Slack admission outcome unknown; left for redelivery");
                false
            }
            Err(error) => {
                tracing::warn!(%error, %channel_id, %message_ts, "Slack event left for redelivery");
                false
            }
        }
    }

    fn authorize(&self, handle: &SlackReplyHandle) -> Result<SlackDestination, SlackRuntimeError> {
        let destination = self.key.open(handle, chrono::Utc::now())?;
        if destination.team_id != self.installation.team_id {
            return Err(SlackRuntimeErrorKind::WrongInstallation.into());
        }
        if !self.policy.current().admits_destination(&destination) {
            return Err(SlackRuntimeErrorKind::Revoked.into());
        }
        Ok(destination)
    }

    /// Checks that `text` could post to the destination sealed in `handle`
    /// now, without sending anything.
    pub(crate) fn check_reply(
        &self,
        handle: &SlackReplyHandle,
        text: &str,
    ) -> Result<SlackDestination, SlackRuntimeError> {
        if text.trim().is_empty() {
            return Err(SlackRuntimeErrorKind::EmptyReply.into());
        }
        if text.chars().count() > MAX_REPLY_CHARS {
            return Err(SlackRuntimeErrorKind::ReplyTooLong.into());
        }
        self.authorize(handle)
    }

    /// Posts a threaded reply to the destination sealed in `handle`.
    ///
    /// The send runs to completion even if the caller goes away. A transport
    /// failure after the request left Dione means the reply may have posted.
    pub(crate) async fn reply(
        &self,
        handle: &SlackReplyHandle,
        text: &str,
    ) -> Result<SlackReplyReceipt, SlackRuntimeError> {
        let destination = self.check_reply(handle, text)?;
        let api = self.api.clone();
        let text = text.to_owned();
        let task = self.sends.spawn(async move {
            let message_ts = api.post_message(&destination, &text).await?;
            Ok(SlackReplyReceipt {
                channel_id: destination.channel_id,
                thread_ts: destination.thread_ts,
                message_ts,
            })
        });
        task.await
            .map_err(|source| SlackRuntimeError::from(SlackRuntimeErrorKind::ReplyTask(source)))?
    }

    /// Reads the thread sealed in `handle`, newest messages last.
    pub(crate) async fn read_thread(
        &self,
        handle: &SlackReplyHandle,
        limit: u16,
    ) -> Result<Vec<ThreadMessage>, SlackRuntimeError> {
        let destination = self.authorize(handle)?;
        Ok(self.api.replies(&destination, limit.clamp(1, 100)).await?)
    }

    /// Waits for sends already in flight. Call after new tool calls stop.
    pub async fn drain_replies(&self) {
        self.sends.close();
        self.sends.wait().await;
    }
}

/// Keeps one Socket Mode connection open until cancellation or a credential failure.
pub async fn run_socket_mode(
    bridge: Arc<SlackBridge>,
    cancel: CancellationToken,
) -> Result<(), SlackRuntimeError> {
    let mut backoff = Duration::from_secs(1);
    loop {
        let attempt = async {
            let url = bridge.api.open_connection().await?;
            connect_and_serve(&url, &bridge, &cancel).await
        };
        let outcome = tokio::select! {
            () = cancel.cancelled() => return Ok(()),
            outcome = attempt => outcome,
        };
        match outcome {
            Ok(true) => {
                backoff = Duration::from_secs(1);
                tracing::info!("Slack Socket Mode connection ended; reconnecting");
                continue;
            }
            Ok(false) => tracing::warn!("Slack Socket Mode connection closed before hello"),
            Err(SlackRuntimeError {
                kind: SlackRuntimeErrorKind::Api(error),
            }) if error.is_credential_failure() => {
                return Err(SlackRuntimeErrorKind::Api(error).into());
            }
            Err(error) => tracing::warn!(%error, ?backoff, "Slack Socket Mode connection failed"),
        }
        if cancel.is_cancelled() {
            return Ok(());
        }
        tokio::select! {
            () = cancel.cancelled() => return Ok(()),
            () = sleep(backoff) => {}
        }
        backoff = (backoff * 2).min(MAX_BACKOFF);
    }
}

async fn connect_and_serve(
    url: &Url,
    bridge: &SlackBridge,
    cancel: &CancellationToken,
) -> Result<bool, SlackRuntimeError> {
    let tls = match url.scheme() {
        "wss" => true,
        "ws" if bridge.api.endpoints().allow_plaintext => false,
        _ => return Err(SlackRuntimeErrorKind::InvalidSocketUrl.into()),
    };
    let host = url
        .host_str()
        .ok_or(SlackRuntimeErrorKind::InvalidSocketUrl)?;
    let port = url
        .port_or_known_default()
        .ok_or(SlackRuntimeErrorKind::InvalidSocketUrl)?;
    let tcp = timeout(CONNECT_TIMEOUT, TcpStream::connect((host, port)))
        .await
        .map_err(|_| SlackRuntimeErrorKind::ConnectTimeout)?
        .map_err(SlackRuntimeErrorKind::Connect)?;
    if !tls {
        return serve(handshake(url, tcp).await?, bridge, cancel).await;
    }
    let name = rustls::pki_types::ServerName::try_from(host.to_owned())
        .map_err(|_| SlackRuntimeErrorKind::InvalidSocketUrl)?;
    let stream = timeout(CONNECT_TIMEOUT, tls_connector()?.connect(name, tcp))
        .await
        .map_err(|_| SlackRuntimeErrorKind::ConnectTimeout)?
        .map_err(SlackRuntimeErrorKind::Connect)?;
    serve(handshake(url, stream).await?, bridge, cancel).await
}

fn tls_connector() -> Result<TlsConnector, SlackRuntimeError> {
    let mut roots = rustls::RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let config = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .map_err(SlackRuntimeErrorKind::Tls)?
    .with_root_certificates(roots)
    .with_no_client_auth();
    Ok(TlsConnector::from(Arc::new(config)))
}

async fn handshake<S: AsyncRead + AsyncWrite + Unpin>(
    url: &Url,
    stream: S,
) -> Result<WebSocketStream<S>, SlackRuntimeError> {
    let (socket, _) = timeout(CONNECT_TIMEOUT, client_async(url.as_str(), stream))
        .await
        .map_err(|_| SlackRuntimeErrorKind::ConnectTimeout)?
        .map_err(socket_error)?;
    Ok(socket)
}

/// Serves one connection. Returns whether Slack said hello, so a refresh
/// reconnects at once while a connection that never became ready backs off.
async fn serve<S: AsyncRead + AsyncWrite + Unpin>(
    mut socket: WebSocketStream<S>,
    bridge: &SlackBridge,
    cancel: &CancellationToken,
) -> Result<bool, SlackRuntimeError> {
    let mut hello = false;
    let mut ping = interval(PING_INTERVAL);
    ping.tick().await;
    let mut last_frame = Instant::now();
    loop {
        tokio::select! {
            () = cancel.cancelled() => {
                let _ = socket.close(None).await;
                return Ok(hello);
            }
            _ = ping.tick() => {
                if last_frame.elapsed() > STALE_AFTER {
                    return Err(SlackRuntimeErrorKind::StaleSocket.into());
                }
                socket.send(Message::Ping(Vec::new())).await.map_err(socket_error)?;
            }
            frame = socket.next() => {
                let Some(frame) = frame else { return Ok(hello) };
                let frame = frame.map_err(socket_error)?;
                last_frame = Instant::now();
                let text = match frame {
                    Message::Text(text) => text,
                    Message::Close(_) => return Ok(hello),
                    Message::Ping(_) | Message::Pong(_) | Message::Binary(_) | Message::Frame(_) => continue,
                };
                match Frame::parse(&text) {
                    Ok(Frame::Hello) => {
                        hello = true;
                        tracing::info!("Slack Socket Mode connected");
                    }
                    Ok(Frame::Disconnect { reason }) => {
                        tracing::info!(reason = reason.as_deref().unwrap_or(""), "Slack asked Dione to reconnect");
                        return Ok(hello);
                    }
                    Ok(Frame::Event { envelope_id, payload }) => {
                        if bridge.admit(payload).await {
                            acknowledge(&mut socket, envelope_id).await?;
                        }
                    }
                    Ok(Frame::Ignored { envelope_id }) => acknowledge(&mut socket, envelope_id).await?,
                    Ok(Frame::Unknown) => tracing::debug!("unknown Slack Socket Mode frame ignored"),
                    Err(error) => tracing::warn!(%error, "malformed Slack Socket Mode frame ignored"),
                }
            }
        }
    }
}

async fn acknowledge<S: AsyncRead + AsyncWrite + Unpin>(
    socket: &mut WebSocketStream<S>,
    envelope_id: String,
) -> Result<(), SlackRuntimeError> {
    socket
        .send(Message::Text(
            json!({ "envelope_id": envelope_id }).to_string(),
        ))
        .await
        .map_err(|source| socket_error(source).into())
}

fn socket_error(source: tungstenite::Error) -> SlackRuntimeErrorKind {
    SlackRuntimeErrorKind::Socket(Box::new(source))
}

/// A Slack bridge operation failed.
#[derive(Debug, Error)]
#[error("Slack bridge failed")]
pub struct SlackRuntimeError {
    /// What failed.
    #[source]
    pub kind: SlackRuntimeErrorKind,
}

impl From<SlackRuntimeErrorKind> for SlackRuntimeError {
    fn from(kind: SlackRuntimeErrorKind) -> Self {
        Self { kind }
    }
}
impl From<SlackApiError> for SlackRuntimeError {
    fn from(error: SlackApiError) -> Self {
        SlackRuntimeErrorKind::Api(error).into()
    }
}
impl From<SlackReplyHandleError> for SlackRuntimeError {
    fn from(error: SlackReplyHandleError) -> Self {
        SlackRuntimeErrorKind::Handle(error).into()
    }
}

/// Slack bridge failure categories.
#[derive(Debug, Error)]
pub enum SlackRuntimeErrorKind {
    /// A Web API call failed.
    #[error(transparent)]
    Api(SlackApiError),
    /// A reply handle was refused.
    #[error(transparent)]
    Handle(SlackReplyHandleError),
    /// The handle names another workspace.
    #[error("reply handle belongs to another Slack installation")]
    WrongInstallation,
    /// Current policy no longer admits the handle's destination.
    #[error("reply destination is no longer allowed")]
    Revoked,
    /// A reply had no visible text.
    #[error("reply text is empty")]
    EmptyReply,
    /// A reply exceeded Slack's message length.
    #[error("reply text exceeds 40000 characters")]
    ReplyTooLong,
    /// The owned send task did not finish normally.
    #[error("reply task failed; the reply may have posted")]
    ReplyTask(#[source] tokio::task::JoinError),
    /// Slack returned an unusable Socket Mode URL.
    #[error("invalid Socket Mode URL")]
    InvalidSocketUrl,
    /// The TCP or TLS connection failed.
    #[error("failed to connect to Socket Mode")]
    Connect(#[source] io::Error),
    /// The TCP, TLS, or WebSocket handshake took too long.
    #[error("Socket Mode connection timed out")]
    ConnectTimeout,
    /// TLS configuration failed.
    #[error("failed to configure TLS")]
    Tls(#[source] rustls::Error),
    /// The WebSocket failed.
    #[error("Socket Mode WebSocket failed")]
    Socket(#[source] Box<tungstenite::Error>),
    /// No frame arrived for too long.
    #[error("Socket Mode connection went silent")]
    StaleSocket,
}

#[cfg(test)]
#[path = "runtime_tests.rs"]
mod tests;
