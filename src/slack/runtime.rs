//! The Slack bridge: Socket Mode intake, resident admission, and handle-bound replies.

use super::{
    SlackInstallation, SlackMessage, SlackPolicySource, SlackReplyHandle, SlackRevision, SlackTs,
    SlackUserId,
    api::{SlackApi, SlackApiError, SlackApiErrorKind, ThreadMessage},
    event::{SlackDestination, classify},
    reply_handle::{SlackReplyHandleError, SlackReplyKey},
    threads::{SlackThread, SlackThreads},
    wire::{EventCallback, Frame},
};
use crate::{
    config::LoadedConfig,
    delivery::{Admission, Inbox},
    discord::chunk_preserving_fences,
    no_rly::delivery::PostedMessages,
    queue::{AccessQueue, AccessRequest, AccessRequester},
    rate_limiter::{ChannelRef, ParticipantId, RateLimitDecision, RateLimiter},
    recent_map::RecentMap,
};
use camino::Utf8Path;
use chrono::{DateTime, TimeDelta, Utc};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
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
const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
const PING_INTERVAL: Duration = Duration::from_secs(30);
const STALE_AFTER: Duration = Duration::from_secs(120);
const MAX_BACKOFF: Duration = Duration::from_secs(60);
/// How long a looked-up display name, or a failed lookup, is reused.
const NAME_TTL: Duration = Duration::from_secs(60 * 60);
/// The longest a display-name lookup may delay an acknowledgement.
const NAME_LOOKUP_TIMEOUT: Duration = Duration::from_millis(1500);

/// The most display names kept. Above it the oldest is looked up again.
const NAME_CAP: usize = 1_000;

/// An empty sender-name cache: [`NAME_CAP`] answers, [`NAME_TTL`] each.
fn name_cache() -> std::sync::Mutex<RecentMap<SlackUserId, Option<String>>> {
    std::sync::Mutex::new(RecentMap::new(Some(NAME_CAP), Some(NAME_TTL)))
}

/// What Slack recorded for a sent reply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlackReplyReceipt {
    pub(crate) channel_id: super::SlackChannelId,
    pub(crate) thread_ts: SlackTs,
    /// Every posted chunk's timestamp, in order, the first included.
    pub(crate) chunk_ts: PostedMessages<SlackTs>,
    /// Set when a later chunk failed after earlier ones posted.
    pub(crate) unsent: Option<SlackUnsent>,
}

/// The chunks of a reply that did not post, and why.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlackUnsent {
    pub(crate) failure: SlackPartialFailure,
    /// The rendered text of each unsent chunk, in order, so a retry posts
    /// exactly these and nothing Slack already accepted.
    pub(crate) remaining: Vec<String>,
}

/// Why a reply stopped after some of its chunks posted.
#[derive(Debug, Clone, Error)]
#[error("Slack reply partly posted; the rest failed")]
pub struct SlackPartialFailure {
    #[source]
    error: Arc<SlackApiError>,
}

impl SlackPartialFailure {
    /// The Web API failure that stopped the reply.
    pub fn error(&self) -> &SlackApiError {
        &self.error
    }

    /// Whether the first unsent chunk may have posted anyway: its request
    /// left Dione and no answer came back, so resuming could post it twice.
    pub fn first_unsent_may_have_posted(&self) -> bool {
        matches!(self.error.kind, SlackApiErrorKind::Transport(_))
    }
}

/// Failures are equal when they name the same method and the same failure.
impl PartialEq for SlackPartialFailure {
    fn eq(&self, other: &Self) -> bool {
        self.error.method == other.error.method
            && self.error.kind.to_string() == other.error.kind.to_string()
            && self.first_unsent_may_have_posted() == other.first_unsent_may_have_posted()
    }
}
impl Eq for SlackPartialFailure {}

impl SlackReplyReceipt {
    /// The first chunk's timestamp.
    pub(crate) fn message_ts(&self) -> SlackTs {
        self.chunk_ts.first()
    }

    /// The fields `slack_reply`, `no_rly` and `rephrase` report for a send.
    pub(crate) fn to_json(&self) -> Value {
        let mut value = json!({
            "channel_id": self.channel_id,
            "thread_ts": self.thread_ts,
            "message_ts": self.message_ts(),
        });
        if self.chunk_ts.len() > 1 || self.unsent.is_some() {
            value["chunk_ts"] = json!(self.chunk_ts);
        }
        if let Some(unsent) = &self.unsent {
            let error = unsent.failure.error();
            value["error"] = json!(format!("{error}: {}", error.kind));
            value["partially_delivered"] = json!(true);
            value["unsent_chunks"] = json!(unsent.remaining.len());
        }
        value
    }
}

/// Owns one Slack installation's intake, policy, and reply authority.
pub struct SlackBridge {
    api: Arc<SlackApi>,
    installation: SlackInstallation,
    policy: SlackPolicySource,
    key: SlackReplyKey,
    inbox: Inbox,
    rate_limiter: std::sync::Mutex<RateLimiter>,
    /// `users.info` answers, failed lookups included, reused for [`NAME_TTL`].
    names: std::sync::Mutex<RecentMap<SlackUserId, Option<String>>>,
    /// Each conversation's open coalescing window: when its held events
    /// reach the host.
    windows: std::sync::Mutex<HashMap<WindowKey, DateTime<Utc>>>,
    threads: Arc<SlackThreads>,
    /// The access-request queue Discord shares.
    access: Arc<tokio::sync::Mutex<AccessQueue>>,
    sends: TaskTracker,
}

/// A delivery-delay window's conversation: a channel, and a thread root in it
/// unless the channel is a DM.
type WindowKey = (super::SlackChannelId, Option<SlackTs>);

/// The conversation whose delivery-delay window holds `message`: a whole DM, else one thread.
fn window_key(message: &SlackMessage) -> WindowKey {
    let thread =
        (message.surface != super::SlackSurface::DirectMessage).then(|| message.thread_ts.clone());
    (message.channel_id.clone(), thread)
}

impl SlackBridge {
    /// Confirms the bot token's installation and loads the reply key.
    pub(crate) async fn connect(
        api: SlackApi,
        policy: SlackPolicySource,
        state_dir: &Utf8Path,
        inbox: Inbox,
        access: Arc<tokio::sync::Mutex<AccessQueue>>,
    ) -> Result<Self, SlackRuntimeError> {
        let installation = api.auth_test().await?;
        let key = SlackReplyKey::load_or_create(state_dir).await?;
        let threads = SlackThreads::load(state_dir)
            .await
            .map_err(SlackRuntimeErrorKind::Threads)?;
        let current = policy.current();
        let rate_limiter = std::sync::Mutex::new(RateLimiter::new(
            policy.config().rate_limit_runtime().clone(),
        ));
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
            rate_limiter,
            names: name_cache(),
            windows: std::sync::Mutex::default(),
            threads: Arc::new(threads),
            access,
            sends: TaskTracker::new(),
        })
    }

    /// Admits one Events API payload and says whether to acknowledge its envelope.
    ///
    /// Denied and malformed events are acknowledged without storing them. An
    /// admitted event is acknowledged only once the inbox shows it; anything
    /// else is left for Slack to redeliver, which is safe because the inbox
    /// deduplicates by message identity.
    ///
    /// A `redelivered` event is not charged to `[rate_limit]` again: its first
    /// delivery was charged, and was left unacknowledged only because the
    /// inbox did not confirm it.
    pub(crate) async fn admit(&self, payload: Value, redelivered: bool) -> bool {
        let callback: EventCallback = match serde_path_to_error::deserialize(payload) {
            Ok(callback) => callback,
            Err(error) => {
                tracing::warn!(%error, "malformed Slack event acknowledged without admission");
                return true;
            }
        };
        let config = self.policy.config();
        let team_id = &self.installation.team_id;
        let posted_in = |channel_id: &super::SlackChannelId, thread_ts: &SlackTs| {
            self.threads.contains(&SlackThread {
                team_id: team_id.clone(),
                channel_id: channel_id.clone(),
                thread_ts: thread_ts.clone(),
            })
        };
        let policy = self.policy.current();
        let mut message = match classify(&self.installation, &policy, &posted_in, &callback) {
            Ok(message) => message,
            Err(super::event::Skip::AccessRequested) => {
                self.request_access(&config, &policy.admins, &callback)
                    .await;
                return true;
            }
            Err(skip) => {
                // Trace, as Discord logs its skips: with channel subscriptions
                // this fires for everyone who posts where Dione is a member.
                tracing::trace!(
                    ?skip,
                    event_type = %callback.event.kind,
                    channel_id = callback.event.channel.as_deref().unwrap_or(""),
                    user_id = callback.event.message.user.as_deref().unwrap_or(""),
                    "Slack event not admitted"
                );
                return true;
            }
        };
        if !redelivered && let Some(retry_after) = self.rate_limited(&config, &message) {
            tracing::info!(
                channel_id = %message.channel_id,
                user_id = %message.user_id,
                retry_after_ms = u64::try_from(retry_after.as_millis()).unwrap_or(u64::MAX),
                "Slack message rate limited; acknowledged and dropped"
            );
            return true;
        }
        message.sender_name = self
            .sender_name(&message.user_id, message.sender_name.take())
            .await;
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
        let event = match message.inbox_event(&reply_handle, &message.occurred_at(&config)) {
            Ok(event) => event,
            Err(error) => {
                tracing::warn!(%error, %channel_id, %message_ts, "Slack event acknowledged without admission");
                return true;
            }
        };
        let deliver_after = self.deliver_after(&config, &message);
        match self.inbox.admit_held(event, deliver_after).await {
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

    /// Applies `[rate_limit]` to a new message, keyed by sender and channel
    /// as Discord's delivery loop keys it. Edits and deletions are not
    /// limited. Returns how long the sender must wait when denied.
    fn rate_limited(&self, config: &LoadedConfig, message: &SlackMessage) -> Option<Duration> {
        if message.revision != SlackRevision::Posted {
            return None;
        }
        let mut limiter = self
            .rate_limiter
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let decision = limiter.admit_post(
            config.rate_limit_runtime(),
            &ParticipantId::new(message.user_id.as_str()),
            &ChannelRef::new(message.channel_id.as_str()),
            &[],
            Instant::now(),
        );
        match decision {
            RateLimitDecision::Allowed { .. } => None,
            RateLimitDecision::Denied { retry_after, .. } => Some(retry_after),
        }
    }

    /// Records a DM from an unknown sender in the access-request queue
    /// Discord shares, and DMs each Slack admin, as Discord notifies its
    /// admins, at most once per `[access_requests] notify_cooldown_seconds`.
    /// The notices post after the acknowledgement.
    async fn request_access(
        &self,
        config: &LoadedConfig,
        admins: &std::collections::BTreeSet<SlackUserId>,
        callback: &EventCallback,
    ) {
        let message = &callback.event.message;
        let Some(user) = message
            .user
            .as_deref()
            .and_then(|user| SlackUserId::parse(user.to_owned()).ok())
        else {
            return;
        };
        let shown = message
            .user_profile
            .as_ref()
            .and_then(|profile| profile.shown_name());
        let name = self
            .sender_name(&user, shown)
            .await
            .unwrap_or_else(|| user.as_str().to_owned());
        let request = AccessRequest {
            user_id: AccessRequester::Slack(user.clone()),
            username: name,
            message_preview: message.text.clone().unwrap_or_default(),
            timestamp: Utc::now(),
        };
        let notice = {
            let mut queue = self.access.lock().await;
            queue
                .request(
                    request,
                    config.access_requests.max_pending,
                    Duration::from_secs(config.access_requests.notify_cooldown_seconds),
                )
                .map(|request| request.admin_notice("*"))
        };
        tracing::info!(user_id = %user, notify = notice.is_some(), "Slack DM from an unknown sender queued for access");
        let Some(notice) = notice else {
            return;
        };
        for admin in admins {
            let admin = admin.clone();
            let api = self.api.clone();
            let notice = notice.clone();
            self.sends.spawn(async move {
                if let Err(error) = api.post_message(admin.as_str(), None, &notice).await {
                    tracing::warn!(%error, admin = %admin, "failed to send a Slack access-request notice");
                }
            });
        }
    }

    /// When the host may receive `message`, under `[delivery]
    /// delivery_delay_ms` or the channel's override. As Discord's delivery
    /// buffer batches a channel, the first event of a conversation opens a
    /// window and every event of that conversation admitted before it closes
    /// reaches the host with it. No delay leaves the event unheld.
    fn deliver_after(
        &self,
        config: &LoadedConfig,
        message: &SlackMessage,
    ) -> Option<DateTime<Utc>> {
        let delay = config.slack_delivery_delay_ms(&message.channel_id);
        let delay = TimeDelta::try_milliseconds(i64::try_from(delay).ok()?)?;
        if delay.is_zero() {
            return None;
        }
        let now = Utc::now();
        let mut windows = self
            .windows
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        windows.retain(|_, closes| *closes > now);
        let conversation = window_key(message);
        if let Some(closes) = windows.get(&conversation) {
            return Some(*closes);
        }
        let closes = now.checked_add_signed(delay)?;
        windows.insert(conversation, closes);
        Some(closes)
    }

    /// The name to show for `user`: the one the event carried, else the
    /// cached lookup.
    async fn sender_name(&self, user: &SlackUserId, shown: Option<String>) -> Option<String> {
        match shown {
            Some(name) => Some(name),
            None => self.display_name(user).await,
        }
    }

    /// The sender's display name from `users.info`, cached for an hour. A
    /// failed or slow lookup leaves the name out; it never blocks admission.
    async fn display_name(&self, user: &SlackUserId) -> Option<String> {
        let cached = self
            .names
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(user, Instant::now())
            .cloned();
        if let Some(name) = cached {
            return name;
        }
        let name = match timeout(NAME_LOOKUP_TIMEOUT, self.api.display_name(user)).await {
            Ok(Ok(name)) => name,
            Ok(Err(error)) => {
                tracing::debug!(%error, kind = %error.kind, "Slack display name lookup failed");
                None
            }
            Err(_) => {
                tracing::debug!("Slack display name lookup timed out");
                None
            }
        };
        self.names
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(user.clone(), name.clone(), Instant::now());
        name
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
        self.authorize(handle)
    }

    /// Posts a threaded reply to the destination sealed in `handle`, split
    /// into `[slack] text_chunk_limit` chunks as Discord splits a reply.
    ///
    /// The send runs to completion even if the caller goes away. A failed
    /// first chunk is an error. A later failure returns the chunks that
    /// posted, with the rest marked unsent. A transport failure after a
    /// request left Dione means that chunk may have posted.
    pub(crate) async fn reply(
        &self,
        handle: &SlackReplyHandle,
        text: &str,
    ) -> Result<SlackReplyReceipt, SlackRuntimeError> {
        let destination = self.check_reply(handle, text)?;
        let config = self.policy.config();
        let chunks: Vec<String> = chunk_preserving_fences(
            text,
            config.raw.slack.text_chunk_limit(),
            config.raw.slack.chunk_mode(),
        )
        .map_err(SlackRuntimeErrorKind::Unchunkable)?
        .into_iter()
        .map(|chunk| chunk.rendered)
        .collect();
        self.post_chunks(destination, None, chunks).await
    }

    /// Finishes a reply that posted only `posted`: posts `chunks`, the rendered
    /// chunks it left unsent, as Discord resumes a partly sent held reply.
    /// The receipt lists every chunk, `posted` first. Policy is rechecked as
    /// for any reply.
    pub(crate) async fn resume_reply(
        &self,
        handle: &SlackReplyHandle,
        posted: PostedMessages<SlackTs>,
        chunks: Vec<String>,
    ) -> Result<SlackReplyReceipt, SlackRuntimeError> {
        let destination = self.check_reply(handle, &chunks.concat())?;
        self.post_chunks(destination, Some(posted), chunks).await
    }

    /// Posts `chunks` in order after the `posted` ones. Nothing posted yet
    /// and a failed chunk is an error; otherwise a failure returns what
    /// posted with the rest unsent.
    async fn post_chunks(
        &self,
        destination: SlackDestination,
        posted: Option<PostedMessages<SlackTs>>,
        mut chunks: Vec<String>,
    ) -> Result<SlackReplyReceipt, SlackRuntimeError> {
        let api = self.api.clone();
        let threads = self.threads.clone();
        let task = self.sends.spawn(async move {
            let (channel, thread_ts) = (
                destination.channel_id.as_str(),
                Some(&destination.thread_ts),
            );
            let mut chunk_ts = match posted {
                Some(posted) => posted,
                None => {
                    if chunks.is_empty() {
                        return Err(SlackRuntimeError::from(SlackRuntimeErrorKind::EmptyReply));
                    }
                    let first = chunks.remove(0);
                    let ts = match api.post_message(channel, thread_ts, &first).await {
                        Ok(ts) => ts,
                        Err(error) => return Err(SlackRuntimeError::from(error)),
                    };
                    remember_thread(&threads, &destination).await;
                    PostedMessages::new(ts, Vec::new())
                }
            };
            let mut unsent = None;
            for (index, chunk) in chunks.iter().enumerate() {
                match api.post_message(channel, thread_ts, chunk).await {
                    Ok(ts) => chunk_ts.push(ts),
                    Err(error) => {
                        unsent = Some(SlackUnsent {
                            failure: SlackPartialFailure {
                                error: Arc::new(error),
                            },
                            remaining: chunks[index..].to_vec(),
                        });
                        break;
                    }
                }
            }
            Ok(SlackReplyReceipt {
                channel_id: destination.channel_id,
                thread_ts: destination.thread_ts,
                chunk_ts,
                unsent,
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

/// Records that Dione posted in the destination's thread, so a later
/// message there counts as directed. A failed write is logged; the reply
/// already posted.
async fn remember_thread(threads: &SlackThreads, destination: &SlackDestination) {
    let thread = SlackThread {
        team_id: destination.team_id.clone(),
        channel_id: destination.channel_id.clone(),
        thread_ts: destination.thread_ts.clone(),
    };
    if let Err(error) = threads.record(thread).await {
        tracing::warn!(
            %error,
            channel_id = %destination.channel_id,
            thread_ts = %destination.thread_ts,
            "failed to record a Slack thread Dione posted in"
        );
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
                    Ok(Frame::Event { envelope_id, payload, redelivered }) => {
                        if bridge.admit(payload, redelivered).await {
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
    /// Fenced text cannot be split within `[slack] text_chunk_limit`.
    #[error(transparent)]
    Unchunkable(crate::discord::chunker::FenceChunkError),
    /// The record of threads Dione posted in could not be read.
    #[error("failed to read the Slack thread record")]
    Threads(#[source] io::Error),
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
