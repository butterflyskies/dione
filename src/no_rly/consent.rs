//! The consent gate — orchestrates bounce → {release | rephrase | expire}.
//!
//! [`ConsentGate`] owns the hold queue and the audit journal, and is the only
//! way the three verbs touch either. Delivery goes through the
//! [`DeliverReply`] seam so every gate semantic is testable without a Discord
//! connection.
//!
//! # Consent semantics
//!
//! A handle yields **at most one successful send**, ever. A delivery
//! *reserves* its entry under the queue lock (marking it in-flight), releases
//! the lock for the Discord send, then re-acquires it to settle (consume) on
//! success — so:
//!
//! - a successful release or rephrase kills the handle (no replay);
//! - a *failed* send (outbound gate, Discord error) leaves the handle live
//!   until its deadline, because consuming it would strand the message with
//!   nothing sent and nothing retrievable;
//! - an *interrupted* send (a panic or a cancellation) kills the handle,
//!   because part of the message may already be posted. The next sweep or
//!   drain journals it as [`Outcome::Expired`]. The Slack bridge posts from
//!   its own task: a panic there comes back as an error that counts as
//!   interrupted, and a cancelled caller leaves the task posting, so the
//!   journal can say expired for a message that posted;
//! - a long message with a part already posted, by this attempt or an earlier
//!   one, that stops on an error that may still have posted the failed part
//!   kills the handle too, so the part is not sent twice;
//! - two concurrent actions on the same handle serialize on the reservation:
//!   the second sees the entry in-flight and loses with a dead handle, so only
//!   one send ever reaches the wire.
//!
//! Because the lock is not held across the send, one slow delivery cannot
//! serialize the whole gate (bounce, expiry sweep, stats, shutdown drain) or
//! eat the shutdown drain window — while an in-flight entry is invisible to
//! sweep/drain/evict, so it cannot be resolved out from under its send.
//!
//! Expiry is enforced at reserve time (see [`super::queue`]), so a handle past
//! its TTL is dead even if the background sweep has not caught it yet.

use crate::{
    contradictionary::{Contradictionary, DiaryRecord},
    discord::FenceContext,
    no_rly::{
        journal::{self, JournalHandle, Outcome},
        judge::{RejectReason, Verdict},
        queue::{ClaimError, Held, HoldHandle, HoldQueue},
    },
    slack::{SlackReplyHandle, SlackTs, runtime::SlackReplyReceipt},
};
use camino::Utf8Path;
use serenity::model::id::{ChannelId, ForumTagId, MessageId};
use std::time::{Duration, Instant};
use thiserror::Error;
use tokio::sync::Mutex;

/// Everything needed to send (or re-send) one reply. Held verbatim in the
/// queue: release sends exactly this, and rephrase replaces only `content` —
/// addressing (channel, reply threading, ping suppression) carries over.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplyRequest {
    /// Target channel.
    pub channel_id: ChannelId,
    /// Message text.
    pub content: String,
    /// Message being replied to, if any.
    pub reply_to_message_id: Option<MessageId>,
    /// Whether to suppress the reply ping.
    pub suppress_ping: bool,
    /// Whether to suppress Discord link previews.
    pub suppress_embeds: bool,
    /// Full-message contradictionary records pending completion after a
    /// partial chunked delivery. This is internal retry context, not wire data.
    pub(crate) pending_diary_records: Vec<DiaryRecord>,
    /// Fence state active before `content`, retained across a partial retry.
    pub(crate) fence_context: Option<FenceContext>,
    /// The reply's first posted chunk, set once a partial send has posted one.
    /// A later attempt continues that reply instead of starting a new one.
    pub(crate) first_posted: Option<MessageId>,
    /// Set when the text opens a forum post in `channel_id`.
    pub(crate) forum_post: Option<ForumPost>,
}

/// The title and tags of a forum post. Its text is the request's `content`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ForumPost {
    pub(crate) name: String,
    pub(crate) applied_tags: Vec<ForumTagId>,
}

/// A held Slack reply: the sealed handle that names its thread, and the text.
/// Release sends exactly this, and rephrase replaces only `content`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlackReplyRequest {
    pub(crate) handle: SlackReplyHandle,
    pub(crate) content: String,
    /// What a rewritten replacement owes the diary once it lands. Empty, the
    /// send scans its own text, as a Discord release does.
    pub(crate) pending_diary_records: Vec<DiaryRecord>,
    /// Set after a send posted only some chunks: the next attempt posts just
    /// the rest, so no chunk Slack accepted posts twice.
    pub(crate) resume: Option<SlackResume>,
}

/// Where a partly posted Slack reply stopped.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlackResume {
    /// The chunks already in the thread, in order.
    pub(crate) posted: PostedMessages<SlackTs>,
    /// The rendered chunks still to post, in order.
    pub(crate) chunks: Vec<String>,
}

impl SlackReplyRequest {
    pub(crate) fn new(handle: SlackReplyHandle, content: String) -> Self {
        Self {
            handle,
            content,
            pending_diary_records: Vec::new(),
            resume: None,
        }
    }
}

/// One held message and the platform its addressing belongs to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HeldReply {
    Discord(ReplyRequest),
    Slack(SlackReplyRequest),
}

impl HeldReply {
    pub(crate) fn content(&self) -> &str {
        match self {
            Self::Discord(request) => &request.content,
            Self::Slack(request) => &request.content,
        }
    }

    /// The same addressing with new text and the diary records that text owes.
    fn with_content(&self, content: String, diary: Vec<DiaryRecord>) -> Self {
        match self {
            Self::Discord(request) => Self::Discord(ReplyRequest {
                channel_id: request.channel_id,
                content,
                reply_to_message_id: request.reply_to_message_id,
                suppress_ping: request.suppress_ping,
                suppress_embeds: request.suppress_embeds,
                pending_diary_records: diary,
                fence_context: None,
                first_posted: request.first_posted,
                forum_post: request.forum_post.clone(),
            }),
            Self::Slack(request) => Self::Slack(SlackReplyRequest {
                handle: request.handle.clone(),
                content,
                pending_diary_records: diary,
                resume: None,
            }),
        }
    }

    /// What a partial send left to deliver. Discord keeps the fence state the
    /// failure reported, so the retry renders the remainder the same way, and
    /// the reply's first posted chunk, so the retry threads it the same way.
    fn with_remainder(
        &self,
        remainder: String,
        diary: Vec<DiaryRecord>,
        fence: Option<FenceContext>,
        sent: &PostedMessages,
    ) -> Self {
        match self {
            Self::Discord(request) => Self::Discord(ReplyRequest {
                content: remainder,
                pending_diary_records: diary,
                fence_context: fence,
                first_posted: request.first_posted.or(Some(sent.first())),
                ..request.clone()
            }),
            Self::Slack(_) => self.with_content(remainder, diary),
        }
    }

    fn diary(&self) -> &[DiaryRecord] {
        match self {
            Self::Discord(request) => &request.pending_diary_records,
            Self::Slack(request) => &request.pending_diary_records,
        }
    }
}

impl From<ReplyRequest> for HeldReply {
    fn from(request: ReplyRequest) -> Self {
        Self::Discord(request)
    }
}

impl From<SlackReplyRequest> for HeldReply {
    fn from(request: SlackReplyRequest) -> Self {
        Self::Slack(request)
    }
}

/// What a released or rephrased message became on its platform.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Delivered {
    /// Discord message IDs of the sent chunks.
    Discord(Vec<MessageId>),
    /// The Slack reply.
    Slack(SlackReplyReceipt),
}

impl Delivered {
    /// Puts chunks an earlier partial attempt posted ahead of this attempt's.
    fn after(self, earlier: &[MessageId]) -> Self {
        match self {
            Self::Discord(ids) => Self::Discord(earlier.iter().copied().chain(ids).collect()),
            Self::Slack(receipt) => Self::Slack(receipt),
        }
    }
}

pub use super::delivery::{DeliverError, DeliveryCause, DeliveryProgress, PostedMessages};

/// The delivery seam: sends a held message to its platform. Implemented by
/// the real messaging context and by test doubles.
pub trait DeliverReply: Send + Sync {
    /// Attempt the Discord send. `Err` carries the failure plus any partial
    /// progress (see [`DeliverError`]).
    fn deliver(
        &self,
        request: &ReplyRequest,
    ) -> impl Future<Output = Result<Vec<MessageId>, DeliverError>> + Send;

    /// Attempt the Slack send. A deliverer without Slack refuses it.
    fn deliver_slack(
        &self,
        _request: &SlackReplyRequest,
    ) -> impl Future<Output = Result<SlackReplyReceipt, DeliveryCause>> + Send {
        async { Err(DeliveryCause::SlackUnavailable) }
    }
}

/// Why a held send returned no delivery.
enum SendFailure {
    /// The send stopped without reporting what it posted. The reservation must
    /// stay in place, so that nothing sends the message again.
    Interrupted(DeliveryCause),
    /// The send reported what it posted, so a retry can finish it.
    Retryable(HeldFailure),
}

/// Why a held reply did not land in full.
enum HeldFailure {
    /// A Discord send failed, or a Slack send posted nothing.
    Deliver(DeliverError),
    /// A Slack send posted some chunks. `remainder` posts only the rest.
    SlackPartial {
        cause: DeliveryCause,
        posted: PostedMessages<SlackTs>,
        remainder: Box<HeldReply>,
    },
}

impl HeldFailure {
    fn progress(&self) -> DeliveryProgress {
        match self {
            Self::Deliver(failure) => failure.progress(),
            Self::SlackPartial { posted, .. } => DeliveryProgress::Slack(Box::new(posted.clone())),
        }
    }
}

/// Every part of a held reply known to have posted, when the failed one may
/// have posted too: such a handle must not send again. `None` leaves it live,
/// with nothing known to have posted or nothing in doubt.
fn posted_before_doubt(earlier: &[MessageId], failure: &DeliverError) -> Option<PostedMessages> {
    if !failure.cause().may_have_posted() {
        return None;
    }
    let now = match failure {
        DeliverError::Partial(failure) => Some(&failure.sent),
        DeliverError::Total(_) => None,
    };
    let mut ids = earlier
        .iter()
        .copied()
        .chain(now.into_iter().flat_map(|sent| sent.iter()));
    let first = ids.next()?;
    Some(PostedMessages::new(first, ids.collect()))
}

async fn deliver_held<D: DeliverReply>(
    deliver: &D,
    request: &HeldReply,
) -> Result<Delivered, SendFailure> {
    match request {
        HeldReply::Discord(request) => deliver
            .deliver(request)
            .await
            .map(Delivered::Discord)
            .map_err(|failure| SendFailure::Retryable(HeldFailure::Deliver(failure))),
        HeldReply::Slack(request) => {
            let receipt = deliver.deliver_slack(request).await.map_err(|cause| {
                if cause.is_interrupted() {
                    SendFailure::Interrupted(cause)
                } else {
                    SendFailure::Retryable(HeldFailure::Deliver(DeliverError::total(cause)))
                }
            })?;
            let Some(unsent) = &receipt.unsent else {
                return Ok(Delivered::Slack(receipt));
            };
            Err(SendFailure::Retryable(HeldFailure::SlackPartial {
                cause: DeliveryCause::SlackPartial(unsent.failure.clone()),
                posted: receipt.chunk_ts.clone(),
                remainder: Box::new(HeldReply::Slack(SlackReplyRequest {
                    resume: Some(SlackResume {
                        posted: receipt.chunk_ts.clone(),
                        chunks: unsent.remaining.clone(),
                    }),
                    ..request.clone()
                })),
            }))
        }
    }
}

/// What a bounce hands back to the construct: the single-use handle, the
/// named reason, and how long the decision window is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BounceTicket {
    /// The freshly minted single-use handle.
    pub handle: HoldHandle,
    /// Why the message bounced.
    pub reason: RejectReason,
    /// Time until the handle expires.
    pub expires_in: Duration,
    /// The handle this bounce chains from (set on rephrase re-bounces).
    pub parent: Option<HoldHandle>,
}

/// A successful release.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Released {
    /// What the platform recorded for the send.
    pub delivered: Delivered,
    /// Bounce-to-release latency in milliseconds.
    pub latency_ms: u64,
}

/// A successful rephrase — either the replacement went out, or it bounced
/// again and the chain continues under a new handle.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Rephrased {
    /// The replacement passed judgment and was sent.
    Sent {
        /// What the platform recorded for the send.
        delivered: Delivered,
    },
    /// The replacement bounced too. The old handle is dead; the new ticket
    /// chains to it.
    ReBounced(BounceTicket),
}

/// A rephrase replacement: the text as the construct wrote it, and the text
/// to send when it judges clear. The two differ only when the
/// contradictionary's `auto` tier rewrote it, and then `diary_records`
/// carries what the rewritten send owes the diary once it lands.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Replacement<'a> {
    /// The replacement as written. A failed send holds this, so a later
    /// release sends what the construct wrote, verbatim.
    pub written: &'a str,
    /// The text judged and sent.
    pub send: &'a str,
    /// Diary records for the sent text, written once every chunk lands.
    pub diary_records: Vec<DiaryRecord>,
}

impl<'a> From<&'a str> for Replacement<'a> {
    /// A replacement sent as written.
    fn from(text: &'a str) -> Self {
        Self {
            written: text,
            send: text,
            diary_records: Vec::new(),
        }
    }
}

/// Why an action on a handle did not go through.
#[derive(Debug, Error)]
pub enum RejectedHandle {
    /// The handle never existed, was already used, or expired and was swept.
    #[error("unknown or already-used handle: {0}")]
    Unknown(HoldHandle),
    /// The handle expired before the action; the expiry has been journaled.
    #[error("handle {handle} expired before action; the held message was journaled as expired")]
    Expired {
        /// The dead handle.
        handle: HoldHandle,
        /// Why the message had bounced.
        reason: RejectReason,
    },
    /// Delivery failed. The handle is still live until its deadline.
    #[error("send failed: {error} (handle {handle} still live for {}s)", expires_in.as_secs())]
    SendFailed {
        /// The still-live handle.
        handle: HoldHandle,
        /// The delivery error.
        #[source]
        error: DeliveryCause,
        /// Progress made by this attempt.
        progress: DeliveryProgress,
        /// Time remaining before the handle expires.
        expires_in: Duration,
    },
    /// Part of the message posted, and the part that failed may have posted
    /// too. The handle is dead, so nothing sends that part a second time.
    #[error("send failed: {error} (handle {handle} can't be used again)")]
    Unconfirmed {
        /// The dead handle.
        handle: HoldHandle,
        /// The delivery error.
        #[source]
        error: DeliveryCause,
        /// The parts known to have posted, over every attempt.
        sent: PostedMessages,
    },
    /// Delivery stopped without reporting what it posted. The handle is dead,
    /// because sending again could post the message twice.
    #[error("send interrupted: {error} (handle {handle} can't be used again)")]
    Interrupted {
        /// The dead handle.
        handle: HoldHandle,
        /// The delivery error.
        #[source]
        error: DeliveryCause,
    },
}

/// The consent gate: hold queue plus the audit journal's single-writer handle.
///
/// The queue lock is held only to reserve/settle a handle — never across the
/// Discord send. A delivery reserves its entry under the lock (marking it
/// in-flight so no sweep, drain, eviction, or concurrent claim can touch it),
/// drops the lock for the await, then re-acquires it to settle or release the
/// reservation. So one slow send no longer serializes bounce/expire/stats/drain
/// or eats the shutdown drain window, while single-use is still enforced by the
/// in-flight reservation.
#[derive(Debug)]
pub struct ConsentGate {
    queue: Mutex<HoldQueue<HeldReply>>,
    journal: JournalHandle,
}

impl ConsentGate {
    /// A gate whose journal lives in `state_dir`. Spawns the journal's
    /// single-writer task, so it must be constructed within a Tokio runtime.
    pub fn new(state_dir: &Utf8Path) -> Self {
        Self {
            queue: Mutex::new(HoldQueue::new()),
            journal: JournalHandle::spawn(state_dir),
        }
    }

    /// The gate's audit journal.
    pub fn journal(&self) -> &JournalHandle {
        &self.journal
    }

    /// Number of messages currently held.
    pub async fn pending(&self) -> usize {
        self.queue.lock().await.len()
    }

    /// Park a bounced request and mint its ticket.
    ///
    /// `max_pending` caps the queue (values below 1 are treated as 1): a
    /// bounce arriving at capacity first evicts an entry whose send was cut off,
    /// or else the one closest to expiry, and journals it as expired, so a runaway loop cannot grow the
    /// queue without bound between sweeps.
    pub async fn bounce(
        &self,
        request: impl Into<HeldReply>,
        reason: RejectReason,
        ttl: Duration,
        max_pending: usize,
        now: Instant,
    ) -> BounceTicket {
        let mut queue = self.queue.lock().await;
        while queue.len() >= max_pending.max(1) {
            let Some((evicted_handle, entry)) = queue.evict_next_expiring() else {
                break;
            };
            tracing::warn!(
                handle = %evicted_handle,
                "no_rly hold queue at capacity; evicting an entry"
            );
            self.journal_expired(&evicted_handle, &entry, now);
        }
        let handle = queue.hold(request.into(), reason.clone(), None, ttl, now);
        BounceTicket {
            handle,
            reason,
            expires_in: ttl,
            parent: None,
        }
    }

    /// Release: send the byte-identical held message. On success the handle
    /// is consumed and the bounce is journaled as [`Outcome::Released`].
    ///
    /// Ordering semantic: the message lands **when released**, not at its
    /// original position in the conversation. That is inherent to the design
    /// — the pause for judgment is the feature — and is documented rather
    /// than fought.
    pub async fn release<D: DeliverReply>(
        &self,
        deliver: &D,
        handle: &HoldHandle,
        now: Instant,
    ) -> Result<Released, RejectedHandle> {
        // Reserve under the lock (marks the entry in-flight), then drop the
        // lock for the send.
        let entry = {
            let mut queue = self.queue.lock().await;
            self.reserve_live(&mut queue, handle, now)?
        };

        match deliver_held(deliver, &entry.payload).await {
            Ok(delivered) => {
                {
                    let mut queue = self.queue.lock().await;
                    queue.settle(handle);
                }
                let latency_ms = entry.latency(now).as_millis() as u64;
                self.journal_release(handle, &entry, latency_ms);
                Ok(Released {
                    delivered: delivered.after(&entry.sent_ids),
                    latency_ms,
                })
            }
            // The reservation stays, and dropping the snapshot on return marks
            // the entry interrupted for the next sweep.
            Err(SendFailure::Interrupted(error)) => Err(RejectedHandle::Interrupted {
                handle: handle.clone(),
                error,
            }),
            Err(SendFailure::Retryable(HeldFailure::Deliver(failure)))
                if posted_before_doubt(&entry.sent_ids, &failure).is_some() =>
            {
                let sent = posted_before_doubt(&entry.sent_ids, &failure);
                self.queue.lock().await.settle(handle);
                let latency_ms = entry.latency(now).as_millis() as u64;
                self.journal_release(handle, &entry, latency_ms);
                Err(RejectedHandle::Unconfirmed {
                    handle: handle.clone(),
                    error: failure.into_cause(),
                    sent: sent.expect("checked by the guard"),
                })
            }
            Err(SendFailure::Retryable(failure)) => {
                let progress = failure.progress();
                let mut queue = self.queue.lock().await;
                let full = entry
                    .original_message
                    .clone()
                    .unwrap_or_else(|| entry.payload.content().to_owned());
                let cause = match failure {
                    HeldFailure::Deliver(DeliverError::Partial(failure)) => {
                        let remainder_req = entry.payload.with_remainder(
                            failure.remainder,
                            failure.diary,
                            failure.fence.map(|fence| *fence),
                            &failure.sent,
                        );
                        queue.record_partial(
                            handle,
                            remainder_req,
                            failure.sent.iter().collect(),
                            full,
                        );
                        failure.cause
                    }
                    HeldFailure::SlackPartial {
                        cause, remainder, ..
                    } => {
                        queue.record_partial(handle, *remainder, Vec::new(), full);
                        cause
                    }
                    HeldFailure::Deliver(DeliverError::Total(failure)) => {
                        queue.release_reservation(handle);
                        failure.cause
                    }
                };
                drop(queue);
                Err(RejectedHandle::SendFailed {
                    handle: handle.clone(),
                    error: cause,
                    progress,
                    expires_in: entry.expires_in(now),
                })
            }
        }
    }

    /// Rephrase: judge `replacement` and either send it (killing the handle,
    /// journaling the (original, reason, replacement) triple) or re-bounce it
    /// under a new handle chained to the old one.
    ///
    /// The old handle dies on a re-bounce too: the original text can never
    /// be sent once a replacement was offered — the chain carries the story
    /// forward instead.
    ///
    /// A judged-clear replacement whose *delivery* fails leaves the handle
    /// live for retry — holding the replacement, not the original. Offering
    /// a replacement withdraws consent for the original text on every path,
    /// so a later release or rephrase of the still-live handle operates on
    /// the rephrased content and can never silently revert. What is held is
    /// the replacement as written ([`Replacement::written`]), so a release
    /// sends it verbatim; only a partial delivery, whose sent text is already
    /// in the room, keeps the remainder of the text that was sent.
    ///
    /// The exception: once any attempt has posted a part, a failure that may
    /// have posted the next one kills the handle.
    pub async fn rephrase<'r, D: DeliverReply>(
        &self,
        deliver: &D,
        judge: Option<&Contradictionary>,
        handle: &HoldHandle,
        replacement: impl Into<Replacement<'r>>,
        ttl: Duration,
        now: Instant,
    ) -> Result<Rephrased, RejectedHandle> {
        let replacement = replacement.into();
        let entry = {
            let mut queue = self.queue.lock().await;
            self.reserve_live(&mut queue, handle, now)?
        };

        // Only the content changes; the addressing carries over.
        let as_written = entry.payload.with_content(
            replacement.written.to_string(),
            entry.payload.diary().to_vec(),
        );
        let mut diary = entry.payload.diary().to_vec();
        diary.extend(replacement.diary_records);
        let request = entry
            .payload
            .with_content(replacement.send.to_string(), diary);

        // With no contradictionary configured, the replacement judges clear.
        let verdict = judge.map_or(Verdict::Clear, |judge| judge.judge(replacement.send));
        match verdict {
            Verdict::Clear => {
                self.queue.lock().await.update_payload(handle, as_written);
                match deliver_held(deliver, &request).await {
                    Ok(delivered) => {
                        {
                            let mut queue = self.queue.lock().await;
                            queue.settle(handle);
                        }
                        let latency_ms = entry.latency(now).as_millis() as u64;
                        self.journal_rephrase(handle, &entry, replacement.send, latency_ms);
                        Ok(Rephrased::Sent {
                            delivered: delivered.after(&entry.sent_ids),
                        })
                    }
                    // As in `release`, the reservation stays.
                    Err(SendFailure::Interrupted(error)) => Err(RejectedHandle::Interrupted {
                        handle: handle.clone(),
                        error,
                    }),
                    Err(SendFailure::Retryable(HeldFailure::Deliver(failure)))
                        if posted_before_doubt(&entry.sent_ids, &failure).is_some() =>
                    {
                        let sent = posted_before_doubt(&entry.sent_ids, &failure);
                        self.queue.lock().await.settle(handle);
                        let latency_ms = entry.latency(now).as_millis() as u64;
                        self.journal_rephrase(handle, &entry, replacement.send, latency_ms);
                        Err(RejectedHandle::Unconfirmed {
                            handle: handle.clone(),
                            error: failure.into_cause(),
                            sent: sent.expect("checked by the guard"),
                        })
                    }
                    Err(SendFailure::Retryable(failure)) => {
                        let progress = failure.progress();
                        let original = entry
                            .withdrawn_original
                            .clone()
                            .unwrap_or_else(|| entry.payload.content().to_owned());
                        let mut queue = self.queue.lock().await;
                        queue.set_withdrawn_original(handle, original);
                        let cause = match failure {
                            HeldFailure::Deliver(DeliverError::Partial(failure)) => {
                                let remainder_req = request.with_remainder(
                                    failure.remainder,
                                    failure.diary,
                                    failure.fence.map(|fence| *fence),
                                    &failure.sent,
                                );
                                queue.record_partial(
                                    handle,
                                    remainder_req,
                                    failure.sent.iter().collect(),
                                    request.content().to_owned(),
                                );
                                failure.cause
                            }
                            HeldFailure::SlackPartial {
                                cause, remainder, ..
                            } => {
                                queue.record_partial(
                                    handle,
                                    *remainder,
                                    Vec::new(),
                                    request.content().to_owned(),
                                );
                                cause
                            }
                            HeldFailure::Deliver(DeliverError::Total(failure)) => {
                                queue.release_reservation(handle);
                                failure.cause
                            }
                        };
                        queue.refresh_deadline(handle, now + ttl);
                        drop(queue);
                        Err(RejectedHandle::SendFailed {
                            handle: handle.clone(),
                            error: cause,
                            progress,
                            expires_in: ttl,
                        })
                    }
                }
            }
            Verdict::Bounce(new_reason) => {
                let latency_ms = entry.latency(now).as_millis() as u64;
                let new_handle = {
                    let mut queue = self.queue.lock().await;
                    queue.hold_again(handle, as_written, new_reason.clone(), ttl, now)
                };
                self.journal_rephrase(handle, &entry, replacement.written, latency_ms);
                Ok(Rephrased::ReBounced(BounceTicket {
                    handle: new_handle,
                    reason: new_reason,
                    expires_in: ttl,
                    parent: Some(handle.clone()),
                }))
            }
        }
    }

    /// Sweep entries past their deadline, and entries whose delivery was
    /// interrupted, journaling each as expired.
    /// Returns how many expired. Run periodically by the server.
    pub async fn expire_due(&self, now: Instant) -> usize {
        let expired = self.queue.lock().await.sweep_expired(now);
        for (handle, entry) in &expired {
            self.journal_expired(handle, entry, now);
        }
        expired.len()
    }

    /// Drain every pending entry as expired. Called at shutdown: the queue
    /// is in-memory, so anything still held would otherwise vanish without
    /// an audit trail. Blocks until those records have actually reached disk
    /// (in-flight sends own their own entries and are skipped by the drain).
    pub async fn drain_shutdown(&self) -> usize {
        let now = Instant::now();
        let drained = self.queue.lock().await.drain();
        for (handle, entry) in &drained {
            self.journal_expired(handle, entry, now);
        }
        // The journal writer is asynchronous; make sure the drained records
        // are durable before the process exits.
        self.journal.flush().await;
        drained.len()
    }

    /// Reserve a live entry for delivery (marking it in-flight) or map the
    /// failure, journaling lazy expiry.
    fn reserve_live(
        &self,
        queue: &mut HoldQueue<HeldReply>,
        handle: &HoldHandle,
        now: Instant,
    ) -> Result<Held<HeldReply>, RejectedHandle> {
        match queue.reserve(handle, now) {
            Ok(entry) => Ok(entry),
            Err(ClaimError::Unknown) => Err(RejectedHandle::Unknown(handle.clone())),
            Err(ClaimError::Expired(entry)) => {
                self.journal_expired(handle, &entry, now);
                Err(RejectedHandle::Expired {
                    handle: handle.clone(),
                    reason: entry.reason.clone(),
                })
            }
        }
    }

    /// Journal a plain release. If the entry carries a withdrawn original (a
    /// prior rephrase moved consent to the replacement), record it as the
    /// (original, reason, replacement) triple instead of losing the original.
    fn journal_release(&self, handle: &HoldHandle, entry: &Held<HeldReply>, latency_ms: u64) {
        let sent = entry
            .original_message
            .as_deref()
            .unwrap_or(entry.payload.content());
        match entry.withdrawn_original.as_deref() {
            Some(original) => self.append_resolution(
                handle,
                entry,
                Outcome::Rephrased,
                original,
                Some(sent),
                latency_ms,
            ),
            None => {
                self.append_resolution(handle, entry, Outcome::Released, sent, None, latency_ms)
            }
        }
    }

    /// Journal a rephrase (clean send or re-bounce): the `message` is the true
    /// original (preserved across a prior failed rephrase), the `replacement`
    /// is the text that went out (or re-bounced).
    fn journal_rephrase(
        &self,
        handle: &HoldHandle,
        entry: &Held<HeldReply>,
        replacement: &str,
        latency_ms: u64,
    ) {
        let original = entry
            .withdrawn_original
            .as_deref()
            .or(entry.original_message.as_deref())
            .unwrap_or(entry.payload.content());
        self.append_resolution(
            handle,
            entry,
            Outcome::Rephrased,
            original,
            Some(replacement),
            latency_ms,
        );
    }

    fn journal_expired(&self, handle: &HoldHandle, entry: &Held<HeldReply>, now: Instant) {
        if entry.is_interrupted() {
            tracing::warn!(
                %handle,
                "no_rly delivery stopped before it reported what it posted; journaling it as expired"
            );
        }
        let latency_ms = entry.latency(now).as_millis() as u64;
        // Record the full held text that was abandoned — the replacement if a
        // rephrase moved consent, the remainder-preserving full text if a
        // partial send shrank the payload. After an interrupted rephrase this
        // is not always the text that was sent: an earlier partial send keeps
        // its older full text here, and an `auto` rewrite keeps the
        // replacement as written.
        let message = entry
            .original_message
            .as_deref()
            .unwrap_or(entry.payload.content());
        self.append_resolution(handle, entry, Outcome::Expired, message, None, latency_ms);
    }

    /// Build and enqueue one journal record. The enqueue is fire-and-forget
    /// (the single-writer task owns the file), so a journal problem can never
    /// block or undo the consented action.
    fn append_resolution(
        &self,
        handle: &HoldHandle,
        entry: &Held<HeldReply>,
        outcome: Outcome,
        message: &str,
        replacement: Option<&str>,
        latency_ms: u64,
    ) {
        let record = journal::ResolvedBounce {
            handle: handle.as_str(),
            parent: entry.parent.as_ref().map(HoldHandle::as_str),
            message,
            reason: entry.reason.clone(),
            outcome,
            replacement,
            bounced_at: entry.bounced_at.clone(),
            latency_ms,
        }
        .into_record();
        self.journal.append(&record);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        config::ChunkMode,
        contradictionary::{Action, Contradictionary, Entry, MatchMode},
        discord::{chunk_preserving_fences, chunk_preserving_fences_with_context},
        no_rly::{
            journal::{BounceRecord, JournalRecord, StatsFilter},
            judge::ReasonEntry,
        },
    };
    use camino::Utf8PathBuf;
    use std::{
        collections::VecDeque,
        sync::{Arc, Mutex as StdMutex},
    };
    use tempfile::TempDir;

    const TTL: Duration = Duration::from_secs(180);
    const MAX_PENDING: usize = 32;

    /// Scripted deliverer: pops one result per call, records every request.
    struct MockDeliver {
        results: StdMutex<VecDeque<Result<Vec<MessageId>, serenity::Error>>>,
        requests: StdMutex<Vec<ReplyRequest>>,
    }

    impl MockDeliver {
        fn scripted(results: Vec<Result<Vec<MessageId>, serenity::Error>>) -> Self {
            Self {
                results: StdMutex::new(results.into()),
                requests: StdMutex::new(Vec::new()),
            }
        }

        fn ok() -> Self {
            Self::scripted(vec![Ok(vec![MessageId::new(1001)])])
        }

        fn requests(&self) -> Vec<ReplyRequest> {
            self.requests.lock().unwrap().clone()
        }
    }

    impl DeliverReply for MockDeliver {
        async fn deliver(&self, request: &ReplyRequest) -> Result<Vec<MessageId>, DeliverError> {
            self.requests.lock().unwrap().push(request.clone());
            self.results
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or(Ok(vec![MessageId::new(9999)]))
                .map_err(|source| {
                    DeliverError::total(DeliveryCause::ChunkSend {
                        index: 0,
                        source: source.into(),
                    })
                })
        }
    }

    fn gate() -> (TempDir, ConsentGate) {
        let dir = TempDir::new().unwrap();
        let path = Utf8PathBuf::try_from(dir.path().to_path_buf()).unwrap();
        let gate = ConsentGate::new(&path);
        (dir, gate)
    }

    fn reason() -> RejectReason {
        RejectReason {
            matches: vec![ReasonEntry {
                pattern: "straightforward".into(),
                reason: Some("nothing ever is".into()),
            }],
        }
    }

    fn request(content: &str) -> ReplyRequest {
        ReplyRequest {
            channel_id: ChannelId::new(42),
            content: content.into(),
            pending_diary_records: Vec::new(),
            fence_context: None,
            first_posted: None,
            forum_post: None,
            reply_to_message_id: Some(MessageId::new(7)),
            suppress_ping: true,
            suppress_embeds: true,
        }
    }

    fn judge() -> Contradictionary {
        Contradictionary::new(vec![Entry {
            pattern: "straightforward".into(),
            action: Action::Block,
            match_mode: MatchMode::Word,
            replace: None,
            reason: Some("nothing ever is".into()),
        }])
    }

    async fn journal_bounces(gate: &ConsentGate) -> Vec<BounceRecord> {
        // The journal writer is asynchronous; flush so queued records are on
        // disk before we read them back.
        gate.journal().flush().await;
        gate.journal()
            .load()
            .unwrap()
            .records
            .into_iter()
            .filter_map(|r| match r {
                JournalRecord::Bounce(b) => Some(b),
                JournalRecord::Summary(_) => None,
            })
            .collect()
    }

    #[tokio::test]
    async fn release_sends_byte_identical_and_journals() {
        let (_dir, gate) = gate();
        let deliver = MockDeliver::ok();
        let now = Instant::now();

        let original = request("a straightforward plan");
        let ticket = gate
            .bounce(original.clone(), reason(), TTL, MAX_PENDING, now)
            .await;
        assert_eq!(ticket.expires_in, TTL);
        assert_eq!(ticket.parent, None);

        let released = gate
            .release(&deliver, &ticket.handle, now + Duration::from_secs(2))
            .await
            .expect("release must succeed");
        assert_eq!(
            released.delivered,
            Delivered::Discord(vec![MessageId::new(1001)])
        );
        assert_eq!(released.latency_ms, 2000);
        assert_eq!(
            deliver.requests(),
            vec![original],
            "release must send the exact held request — content, addressing, and all"
        );

        let bounces = journal_bounces(&gate).await;
        assert_eq!(bounces.len(), 1);
        assert_eq!(bounces[0].outcome, Outcome::Released);
        assert_eq!(bounces[0].handle, ticket.handle);
        assert_eq!(bounces[0].message, "a straightforward plan");
        assert_eq!(bounces[0].latency_ms, 2000);
        assert_eq!(bounces[0].replacement, None);
    }

    #[tokio::test]
    async fn released_handle_is_dead() {
        let (_dir, gate) = gate();
        let deliver = MockDeliver::scripted(vec![
            Ok(vec![MessageId::new(1)]),
            Ok(vec![MessageId::new(2)]),
        ]);
        let now = Instant::now();
        let ticket = gate
            .bounce(request("msg"), reason(), TTL, MAX_PENDING, now)
            .await;

        gate.release(&deliver, &ticket.handle, now).await.unwrap();
        match gate.release(&deliver, &ticket.handle, now).await {
            Err(RejectedHandle::Unknown(_)) => {}
            other => panic!("second release must see a dead handle, got {other:?}"),
        }
        assert_eq!(deliver.requests().len(), 1, "no replay: one send, ever");
    }

    #[tokio::test]
    async fn expired_handle_cannot_release_and_is_journaled() {
        let (_dir, gate) = gate();
        let deliver = MockDeliver::ok();
        let now = Instant::now();
        let ticket = gate
            .bounce(request("msg"), reason(), TTL, MAX_PENDING, now)
            .await;

        let late = now + TTL + Duration::from_secs(1);
        match gate.release(&deliver, &ticket.handle, late).await {
            Err(RejectedHandle::Expired { handle, .. }) => {
                assert_eq!(handle, ticket.handle);
            }
            other => panic!("expected Expired, got {other:?}"),
        }
        assert!(
            deliver.requests().is_empty(),
            "nothing may send past expiry"
        );

        let bounces = journal_bounces(&gate).await;
        assert_eq!(bounces.len(), 1);
        assert_eq!(bounces[0].outcome, Outcome::Expired);
    }

    #[tokio::test]
    async fn failed_send_leaves_handle_live_for_retry() {
        let (_dir, gate) = gate();
        let deliver = MockDeliver::scripted(vec![
            Err(serenity::Error::Other("discord hiccup")),
            Ok(vec![MessageId::new(1002)]),
        ]);
        let now = Instant::now();
        let ticket = gate
            .bounce(request("msg"), reason(), TTL, MAX_PENDING, now)
            .await;

        match gate.release(&deliver, &ticket.handle, now).await {
            Err(RejectedHandle::SendFailed { error, .. }) => {
                assert!(matches!(error, DeliveryCause::ChunkSend { index: 0, .. }));
            }
            other => panic!("expected SendFailed, got {other:?}"),
        }
        assert!(
            journal_bounces(&gate).await.is_empty(),
            "a failed send is not an outcome — the bounce is still open"
        );

        let released = gate
            .release(&deliver, &ticket.handle, now + Duration::from_secs(5))
            .await
            .expect("retry within the TTL must work");
        assert_eq!(
            released.delivered,
            Delivered::Discord(vec![MessageId::new(1002)])
        );

        let bounces = journal_bounces(&gate).await;
        assert_eq!(bounces.len(), 1, "exactly one outcome per bounce");
        assert_eq!(bounces[0].outcome, Outcome::Released);
    }

    #[tokio::test]
    async fn failed_rephrase_delivery_retry_sends_replacement_not_original() {
        let (_dir, gate) = gate();
        let deliver = MockDeliver::scripted(vec![
            Err(serenity::Error::Other("discord hiccup")),
            Ok(vec![MessageId::new(1003)]),
        ]);
        let now = Instant::now();
        let ticket = gate
            .bounce(
                request("a straightforward plan"),
                reason(),
                TTL,
                MAX_PENDING,
                now,
            )
            .await;

        match gate
            .rephrase(
                &deliver,
                Some(&judge()),
                &ticket.handle,
                "a solid plan",
                TTL,
                now,
            )
            .await
        {
            Err(RejectedHandle::SendFailed { handle, .. }) => assert_eq!(handle, ticket.handle),
            other => panic!("expected SendFailed, got {other:?}"),
        }

        let released = gate
            .release(&deliver, &ticket.handle, now + Duration::from_secs(5))
            .await
            .expect("retry within the TTL must work");
        assert_eq!(
            released.delivered,
            Delivered::Discord(vec![MessageId::new(1003)])
        );

        let sent = deliver.requests();
        assert_eq!(sent.len(), 2, "the failed attempt and the retry");
        assert_eq!(
            sent[1].content, "a solid plan",
            "consent went to the replacement — the retry must never revert to the original"
        );

        // Journal integrity: a rephrase that only failed to *deliver* the first
        // time is still a rephrase, not a verbatim release. The record keeps
        // the original text (which the reason names) and the replacement that
        // actually went out — the (original, reason, replacement) triple.
        let bounces = journal_bounces(&gate).await;
        assert_eq!(bounces.len(), 1);
        assert_eq!(bounces[0].outcome, Outcome::Rephrased);
        assert_eq!(
            bounces[0].message, "a straightforward plan",
            "the original bounced text must survive into the journal"
        );
        assert_eq!(
            bounces[0].replacement.as_deref(),
            Some("a solid plan"),
            "the journal records the replacement that actually went out"
        );
    }

    #[tokio::test]
    async fn failed_rephrase_delivery_second_rephrase_operates_on_replacement() {
        let (_dir, gate) = gate();
        let deliver = MockDeliver::scripted(vec![
            Err(serenity::Error::Other("discord hiccup")),
            Ok(vec![MessageId::new(1004)]),
        ]);
        let now = Instant::now();
        let ticket = gate
            .bounce(
                request("a straightforward plan"),
                reason(),
                TTL,
                MAX_PENDING,
                now,
            )
            .await;

        gate.rephrase(
            &deliver,
            Some(&judge()),
            &ticket.handle,
            "a solid plan",
            TTL,
            now,
        )
        .await
        .expect_err("first delivery is scripted to fail");

        let result = gate
            .rephrase(
                &deliver,
                Some(&judge()),
                &ticket.handle,
                "a revised plan",
                TTL,
                now,
            )
            .await
            .expect("second rephrase must succeed");
        assert!(matches!(result, Rephrased::Sent { .. }));
        assert_eq!(deliver.requests().last().unwrap().content, "a revised plan");

        let bounces = journal_bounces(&gate).await;
        assert_eq!(bounces.len(), 1);
        assert_eq!(bounces[0].outcome, Outcome::Rephrased);
        assert_eq!(
            bounces[0].message, "a straightforward plan",
            "the true original survives across chained rephrase attempts, not the intermediate"
        );
        assert_eq!(bounces[0].replacement.as_deref(), Some("a revised plan"));
    }

    #[tokio::test]
    async fn rephrase_clean_sends_replacement_and_journals_triple() {
        let (_dir, gate) = gate();
        let deliver = MockDeliver::ok();
        let now = Instant::now();
        let original = request("a straightforward plan");
        let ticket = gate
            .bounce(original.clone(), reason(), TTL, MAX_PENDING, now)
            .await;

        let result = gate
            .rephrase(
                &deliver,
                Some(&judge()),
                &ticket.handle,
                "a solid plan",
                TTL,
                now + Duration::from_secs(3),
            )
            .await
            .expect("clean rephrase must succeed");
        assert!(matches!(result, Rephrased::Sent { .. }));

        let sent = deliver.requests();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].content, "a solid plan");
        assert_eq!(
            sent[0].channel_id, original.channel_id,
            "rephrase replaces content, not addressing"
        );
        assert_eq!(sent[0].reply_to_message_id, original.reply_to_message_id);
        assert_eq!(sent[0].suppress_ping, original.suppress_ping);
        assert_eq!(sent[0].suppress_embeds, original.suppress_embeds);

        let bounces = journal_bounces(&gate).await;
        assert_eq!(bounces.len(), 1);
        assert_eq!(bounces[0].outcome, Outcome::Rephrased);
        assert_eq!(bounces[0].message, "a straightforward plan");
        assert_eq!(bounces[0].replacement.as_deref(), Some("a solid plan"));
        assert_eq!(bounces[0].reason, reason());
        assert_eq!(bounces[0].latency_ms, 3000);
    }

    #[tokio::test]
    async fn rephrase_rebounce_chains_new_handle_and_kills_old() {
        let (_dir, gate) = gate();
        let deliver = MockDeliver::ok();
        let now = Instant::now();
        let ticket = gate
            .bounce(
                request("a straightforward plan"),
                reason(),
                TTL,
                MAX_PENDING,
                now,
            )
            .await;

        let result = gate
            .rephrase(
                &deliver,
                Some(&judge()),
                &ticket.handle,
                "still a straightforward plan",
                TTL,
                now,
            )
            .await
            .expect("re-bounce is a success shape, not an error");
        let new_ticket = match result {
            Rephrased::ReBounced(t) => t,
            other => panic!("expected ReBounced, got {other:?}"),
        };
        assert_ne!(new_ticket.handle, ticket.handle);
        assert_eq!(new_ticket.parent, Some(ticket.handle.clone()));
        assert!(deliver.requests().is_empty(), "nothing sent on re-bounce");

        match gate.release(&deliver, &ticket.handle, now).await {
            Err(RejectedHandle::Unknown(_)) => {}
            other => panic!("old handle must be dead after rephrase, got {other:?}"),
        }

        let released = gate
            .release(&deliver, &new_ticket.handle, now + Duration::from_secs(1))
            .await
            .expect("chained handle releases the replacement text");
        assert_eq!(
            released.delivered,
            Delivered::Discord(vec![MessageId::new(1001)])
        );
        assert_eq!(
            deliver.requests().last().unwrap().content,
            "still a straightforward plan"
        );

        let bounces = journal_bounces(&gate).await;
        assert_eq!(bounces.len(), 2);
        assert_eq!(bounces[0].outcome, Outcome::Rephrased);
        assert_eq!(bounces[1].outcome, Outcome::Released);
        assert_eq!(
            bounces[1].parent.as_ref(),
            Some(&ticket.handle),
            "chain link must survive into the journal"
        );
        let stats = gate.journal().stats(&StatsFilter::default()).unwrap();
        assert_eq!(stats.chained, 1);
        assert_eq!(stats.dangling_parents, 0);
    }

    #[tokio::test]
    async fn rephrase_without_a_judge_sends() {
        let (_dir, gate) = gate();
        let deliver = MockDeliver::ok();
        let now = Instant::now();
        let ticket = gate
            .bounce(
                request("a straightforward plan"),
                reason(),
                TTL,
                MAX_PENDING,
                now,
            )
            .await;
        let result = gate
            .rephrase(
                &deliver,
                None,
                &ticket.handle,
                "still a straightforward plan",
                TTL,
                now,
            )
            .await
            .unwrap();
        assert!(
            matches!(result, Rephrased::Sent { .. }),
            "with no judge configured the replacement goes out"
        );
    }

    #[tokio::test]
    async fn bounce_at_capacity_evicts_entry_closest_to_expiry() {
        let (_dir, gate) = gate();
        let deliver = MockDeliver::scripted(vec![
            Ok(vec![MessageId::new(1)]),
            Ok(vec![MessageId::new(2)]),
        ]);
        let now = Instant::now();

        let soonest = gate
            .bounce(request("one"), reason(), Duration::from_secs(10), 2, now)
            .await;
        let second = gate.bounce(request("two"), reason(), TTL, 2, now).await;
        let third = gate.bounce(request("three"), reason(), TTL, 2, now).await;
        assert_eq!(gate.pending().await, 2, "capacity holds at max_pending");

        match gate.release(&deliver, &soonest.handle, now).await {
            Err(RejectedHandle::Unknown(_)) => {}
            other => panic!("evicted handle must be dead, got {other:?}"),
        }
        gate.release(&deliver, &second.handle, now)
            .await
            .expect("survivor releases");
        gate.release(&deliver, &third.handle, now)
            .await
            .expect("the bounce that triggered eviction is held normally");

        let bounces = journal_bounces(&gate).await;
        assert_eq!(bounces.len(), 3, "the eviction is journaled, not dropped");
        assert_eq!(bounces[0].outcome, Outcome::Expired);
        assert_eq!(bounces[0].message, "one");
        assert_eq!(bounces[0].handle, soonest.handle);
    }

    #[tokio::test]
    async fn bounce_treats_zero_max_pending_as_one() {
        let (_dir, gate) = gate();
        let now = Instant::now();
        gate.bounce(request("one"), reason(), TTL, 0, now).await;
        gate.bounce(request("two"), reason(), TTL, 0, now).await;
        assert_eq!(
            gate.pending().await,
            1,
            "a zero cap must not strand or loop"
        );
    }

    #[tokio::test]
    async fn expire_due_journals_and_empties() {
        let (_dir, gate) = gate();
        let now = Instant::now();
        gate.bounce(request("one"), reason(), TTL, MAX_PENDING, now)
            .await;
        gate.bounce(request("two"), reason(), TTL, MAX_PENDING, now)
            .await;

        assert_eq!(gate.expire_due(now + Duration::from_secs(60)).await, 0);
        assert_eq!(gate.pending().await, 2);

        assert_eq!(gate.expire_due(now + TTL + Duration::from_secs(1)).await, 2);
        assert_eq!(gate.pending().await, 0);

        let bounces = journal_bounces(&gate).await;
        assert_eq!(bounces.len(), 2);
        assert!(bounces.iter().all(|b| b.outcome == Outcome::Expired));
    }

    #[tokio::test]
    async fn drain_shutdown_journals_pending_as_expired() {
        let (_dir, gate) = gate();
        let now = Instant::now();
        gate.bounce(request("in flight"), reason(), TTL, MAX_PENDING, now)
            .await;

        assert_eq!(gate.drain_shutdown().await, 1);
        assert_eq!(gate.pending().await, 0);

        let bounces = journal_bounces(&gate).await;
        assert_eq!(bounces.len(), 1);
        assert_eq!(bounces[0].outcome, Outcome::Expired);
        assert_eq!(bounces[0].message, "in flight");
    }

    /// Deliverer that yields mid-send, widening the window in which a second
    /// concurrent action could slip in if the gate did not hold its lock
    /// across delivery.
    struct YieldingDeliver {
        sends: StdMutex<u32>,
    }

    impl DeliverReply for YieldingDeliver {
        async fn deliver(&self, _request: &ReplyRequest) -> Result<Vec<MessageId>, DeliverError> {
            tokio::task::yield_now().await;
            let mut sends = self.sends.lock().unwrap();
            *sends += 1;
            Ok(vec![MessageId::new(u64::from(*sends))])
        }
    }

    /// Witnesses the documented serialization guarantee: two concurrent
    /// releases of the same handle race on real threads, exactly one wins,
    /// the loser sees a dead handle, and exactly one send reaches the wire.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_releases_on_one_handle_yield_exactly_one_send() {
        let dir = TempDir::new().unwrap();
        let path = Utf8PathBuf::try_from(dir.path().to_path_buf()).unwrap();
        let gate = Arc::new(ConsentGate::new(&path));
        let deliver = Arc::new(YieldingDeliver {
            sends: StdMutex::new(0),
        });
        let now = Instant::now();
        let ticket = gate
            .bounce(request("msg"), reason(), TTL, MAX_PENDING, now)
            .await;

        let spawn_release = |gate: Arc<ConsentGate>, deliver: Arc<YieldingDeliver>| {
            let handle = ticket.handle.clone();
            tokio::spawn(async move { gate.release(&*deliver, &handle, now).await })
        };
        let a = spawn_release(gate.clone(), deliver.clone());
        let b = spawn_release(gate.clone(), deliver.clone());
        let (a, b) = (a.await.unwrap(), b.await.unwrap());

        let winners = [&a, &b].into_iter().filter(|r| r.is_ok()).count();
        assert_eq!(winners, 1, "exactly one concurrent release may succeed");
        let loser = if a.is_ok() { b } else { a };
        match loser {
            Err(RejectedHandle::Unknown(h)) => assert_eq!(h, ticket.handle),
            other => panic!("the loser must see a dead handle, got {other:?}"),
        }
        assert_eq!(*deliver.sends.lock().unwrap(), 1, "one send, ever");

        let bounces = journal_bounces(&gate).await;
        assert_eq!(bounces.len(), 1, "exactly one outcome per bounce");
        assert_eq!(bounces[0].outcome, Outcome::Released);
    }

    #[tokio::test]
    async fn unknown_handle_is_rejected_without_journaling() {
        let (_dir, gate) = gate();
        let deliver = MockDeliver::ok();
        let bogus = HoldHandle::new("nr-0000-1");
        match gate.release(&deliver, &bogus, Instant::now()).await {
            Err(RejectedHandle::Unknown(h)) => assert_eq!(h, bogus),
            other => panic!("expected Unknown, got {other:?}"),
        }
        assert!(journal_bounces(&gate).await.is_empty());
    }

    // ── Partial multi-chunk delivery ─────────────────────────────────────

    /// Deliverer that fails its first send after posting one chunk, reporting
    /// partial progress; the second send succeeds.
    struct PartialThenOk {
        calls: StdMutex<u32>,
        requests: StdMutex<Vec<ReplyRequest>>,
        diary_records: Option<Vec<DiaryRecord>>,
    }

    /// Real chunker seam: fail after one fenced chunk, then render the typed
    /// continuation on retry.
    struct FencedPartialThenOk {
        calls: StdMutex<u32>,
        requests: StdMutex<Vec<ReplyRequest>>,
        retry_rendered: StdMutex<Vec<String>>,
    }

    impl DeliverReply for FencedPartialThenOk {
        async fn deliver(&self, request: &ReplyRequest) -> Result<Vec<MessageId>, DeliverError> {
            self.requests.lock().unwrap().push(request.clone());
            let mut calls = self.calls.lock().unwrap();
            *calls += 1;
            let chunks = chunk_preserving_fences_with_context(
                &request.content,
                28,
                ChunkMode::Paragraph,
                request.fence_context.clone(),
            )
            .expect("fenced chunks");
            if *calls == 1 {
                let failed = &chunks[1];
                Err(DeliverError::partial(
                    DeliveryCause::ChunkSend {
                        index: 1,
                        source: serenity::Error::Other("chunk 1 failed").into(),
                    },
                    PostedMessages::new(MessageId::new(100), Vec::new()),
                    request.content[failed.source.start..].to_string(),
                    Vec::new(),
                    failed.incoming.clone(),
                ))
            } else {
                *self.retry_rendered.lock().unwrap() =
                    chunks.iter().map(|chunk| chunk.rendered.clone()).collect();
                Ok(vec![MessageId::new(101)])
            }
        }
    }

    impl DeliverReply for PartialThenOk {
        async fn deliver(&self, request: &ReplyRequest) -> Result<Vec<MessageId>, DeliverError> {
            self.requests.lock().unwrap().push(request.clone());
            let mut n = self.calls.lock().unwrap();
            *n += 1;
            if *n == 1 {
                Err(DeliverError::partial(
                    DeliveryCause::ChunkSend {
                        index: 1,
                        source: serenity::Error::Other("chunk 1 of 2 failed").into(),
                    },
                    PostedMessages::new(MessageId::new(100), Vec::new()),
                    "the second half".into(),
                    self.diary_records
                        .clone()
                        .unwrap_or_else(|| request.pending_diary_records.clone()),
                    None,
                ))
            } else {
                Ok(vec![MessageId::new(101)])
            }
        }
    }

    /// A rewritten replacement sends its rewrite and carries the records it
    /// owes; when part of it already landed, the retry resumes the sent
    /// text, records still pending, rather than reverting to the original.
    #[tokio::test]
    async fn partial_rewritten_rephrase_resumes_the_sent_text_with_its_records() {
        let (_dir, gate) = gate();
        let deliver = PartialThenOk {
            calls: StdMutex::new(0),
            requests: StdMutex::new(Vec::new()),
            diary_records: None,
        };
        let now = Instant::now();
        let ticket = gate
            .bounce(request("straightforward"), reason(), TTL, MAX_PENDING, now)
            .await;
        let records = vec![DiaryRecord::log_now("auto", "we use it")];

        let replacement = Replacement {
            written: "we utilize it",
            send: "we use it",
            diary_records: records.clone(),
        };
        match gate
            .rephrase(
                &deliver,
                Some(&judge()),
                &ticket.handle,
                replacement,
                TTL,
                now,
            )
            .await
        {
            Err(RejectedHandle::SendFailed { .. }) => {}
            other => panic!("expected partial failure, got {other:?}"),
        }
        gate.release(&deliver, &ticket.handle, now)
            .await
            .expect("retry completes");

        let sent = deliver.requests.lock().unwrap().clone();
        assert_eq!(sent[0].content, "we use it");
        assert_eq!(sent[0].pending_diary_records, records);
        assert_eq!(sent[1].content, "the second half");
        assert_eq!(sent[1].pending_diary_records, records);
        assert!(sent.iter().all(|request| request.suppress_embeds));
    }

    /// Posts one part and is refused for the next, then loses every answer.
    struct RefusedThenLost(StdMutex<u8>);

    impl DeliverReply for RefusedThenLost {
        async fn deliver(&self, _request: &ReplyRequest) -> Result<Vec<MessageId>, DeliverError> {
            let mut calls = self.0.lock().unwrap();
            *calls += 1;
            if *calls == 1 {
                return Err(DeliverError::partial(
                    DeliveryCause::ChunkSend {
                        index: 1,
                        source: serenity::Error::Other("refused").into(),
                    },
                    PostedMessages::new(MessageId::new(100), Vec::new()),
                    "the second half".to_owned(),
                    Vec::new(),
                    None,
                ));
            }
            // A body that will not decode follows a 2xx.
            let lost = serde_json::from_str::<serde_json::Value>("not json").unwrap_err();
            Err(DeliverError::total(DeliveryCause::ChunkSend {
                index: 0,
                source: serenity::Error::Json(lost).into(),
            }))
        }
    }

    #[test_case::test_case(false, false; "release, then release")]
    #[test_case::test_case(false, true; "release, then rephrase")]
    #[test_case::test_case(true, false; "rephrase, then release")]
    #[tokio::test]
    async fn a_doubtful_retry_of_the_remainder_kills_the_handle(
        rephrase_first: bool,
        rephrase_next: bool,
    ) {
        let (_dir, gate) = gate();
        let deliver = RefusedThenLost(StdMutex::new(0));
        let now = Instant::now();
        let text = "the first half the second half";
        let ticket = gate
            .bounce(request(text), reason(), TTL, MAX_PENDING, now)
            .await;
        let first = if rephrase_first {
            gate.rephrase(&deliver, None, &ticket.handle, text, TTL, now)
                .await
                .err()
        } else {
            gate.release(&deliver, &ticket.handle, now).await.err()
        };
        assert!(
            matches!(first, Some(RejectedHandle::SendFailed { .. })),
            "{first:?}"
        );

        let next = if rephrase_next {
            gate.rephrase(&deliver, None, &ticket.handle, "another half", TTL, now)
                .await
                .err()
        } else {
            gate.release(&deliver, &ticket.handle, now).await.err()
        };
        let Some(RejectedHandle::Unconfirmed { sent, .. }) = next else {
            panic!("expected Unconfirmed, got {next:?}");
        };
        assert_eq!(sent.iter().collect::<Vec<_>>(), [MessageId::new(100)]);
        assert!(matches!(
            gate.release(&deliver, &ticket.handle, now).await,
            Err(RejectedHandle::Unknown(_))
        ));
        assert_eq!(*deliver.0.lock().unwrap(), 2, "nothing more is sent");
    }

    /// Holds a reply, posts its first part, then rephrases it `holds` times,
    /// each time into a text that is held again. Returns the last handle.
    async fn half_posted_and_held_again(
        gate: &ConsentGate,
        deliver: &RefusedThenLost,
        holds: usize,
        now: Instant,
    ) -> HoldHandle {
        let text = "the first half the second half";
        let mut handle = gate
            .bounce(request(text), reason(), TTL, MAX_PENDING, now)
            .await
            .handle;
        let first = gate.release(deliver, &handle, now).await;
        assert!(
            matches!(first, Err(RejectedHandle::SendFailed { .. })),
            "{first:?}"
        );
        for _ in 0..holds {
            let text = "a straightforward half";
            let held = gate
                .rephrase(deliver, Some(&judge()), &handle, text, TTL, now)
                .await;
            let Ok(Rephrased::ReBounced(ticket)) = held else {
                panic!("expected ReBounced, got {held:?}");
            };
            handle = ticket.handle;
        }
        handle
    }

    #[test_case::test_case(1, false; "held once more, then released")]
    #[test_case::test_case(1, true; "held once more, then rephrased")]
    #[test_case::test_case(2, false; "held twice more, then released")]
    #[tokio::test]
    async fn a_doubtful_send_after_another_hold_kills_the_handle(holds: usize, rephrase: bool) {
        let (_dir, gate) = gate();
        let deliver = RefusedThenLost(StdMutex::new(0));
        let now = Instant::now();
        let handle = half_posted_and_held_again(&gate, &deliver, holds, now).await;

        let next = if rephrase {
            gate.rephrase(&deliver, None, &handle, "another half", TTL, now)
                .await
                .err()
        } else {
            gate.release(&deliver, &handle, now).await.err()
        };
        let Some(RejectedHandle::Unconfirmed { sent, .. }) = next else {
            panic!("expected Unconfirmed, got {next:?}");
        };
        assert_eq!(sent.iter().collect::<Vec<_>>(), [MessageId::new(100)]);
        assert!(matches!(
            gate.release(&deliver, &handle, now).await,
            Err(RejectedHandle::Unknown(_))
        ));
        assert_eq!(*deliver.0.lock().unwrap(), 2, "nothing more is sent");
    }

    #[tokio::test]
    async fn a_release_after_another_hold_reports_the_parts_posted_before_it() {
        let (_dir, gate) = gate();
        let now = Instant::now();
        let refused = RefusedThenLost(StdMutex::new(0));
        let handle = half_posted_and_held_again(&gate, &refused, 1, now).await;

        let released = gate
            .release(&MockDeliver::ok(), &handle, now)
            .await
            .expect("the rest goes out");
        assert_eq!(
            released.delivered,
            Delivered::Discord(vec![MessageId::new(100), MessageId::new(1001)])
        );
    }

    #[tokio::test]
    async fn a_half_posted_reply_held_again_still_expires() {
        let (_dir, gate) = gate();
        let deliver = RefusedThenLost(StdMutex::new(0));
        let now = Instant::now();
        let handle = half_posted_and_held_again(&gate, &deliver, 1, now).await;

        assert!(matches!(
            gate.release(&deliver, &handle, now + TTL).await,
            Err(RejectedHandle::Expired { .. })
        ));
        assert_eq!(*deliver.0.lock().unwrap(), 1, "nothing more is sent");
        assert_eq!(gate.pending().await, 0);
        let outcomes: Vec<_> = journal_bounces(&gate)
            .await
            .into_iter()
            .map(|bounce| bounce.outcome)
            .collect();
        assert_eq!(outcomes, [Outcome::Rephrased, Outcome::Expired]);
    }

    #[tokio::test]
    async fn partial_delivery_retry_resumes_from_the_remainder() {
        let (_dir, gate) = gate();
        let deliver = PartialThenOk {
            calls: StdMutex::new(0),
            requests: StdMutex::new(Vec::new()),
            diary_records: None,
        };
        let now = Instant::now();
        let mut payload = request("the first half the second half");
        payload.pending_diary_records = vec![
            DiaryRecord::log_now("log", &payload.content),
            DiaryRecord::celebrate_now("celebrate", &payload.content),
            DiaryRecord::override_now("block", &payload.content),
        ];
        let expected_diary = payload.pending_diary_records.clone();
        let ticket = gate.bounce(payload, reason(), TTL, MAX_PENDING, now).await;

        // First attempt: chunk 0 lands, chunk 1 fails — the handle stays live.
        match gate.release(&deliver, &ticket.handle, now).await {
            Err(RejectedHandle::SendFailed { .. }) => {}
            other => panic!("expected SendFailed on partial delivery, got {other:?}"),
        }

        // Retry: resumes with only the undelivered remainder — chunk 0 is never
        // posted twice.
        let released = gate
            .release(&deliver, &ticket.handle, now + Duration::from_secs(1))
            .await
            .expect("retry resumes and completes");
        let sent = deliver.requests.lock().unwrap().clone();
        assert!(sent.iter().all(|request| request.suppress_embeds));
        assert_eq!(sent.len(), 2);
        assert_eq!(sent[0].content, "the first half the second half");
        assert_eq!(sent[0].pending_diary_records, expected_diary);
        assert_eq!(
            sent[1].content, "the second half",
            "the retry must resume from the remainder, not re-post the delivered chunk"
        );
        assert_eq!(sent[1].pending_diary_records, expected_diary);
        assert_eq!(
            released.delivered,
            Delivered::Discord(vec![MessageId::new(100), MessageId::new(101)]),
            "the released IDs fold the earlier partial chunk with the resumed one"
        );

        let bounces = journal_bounces(&gate).await;
        assert_eq!(bounces.len(), 1);
        assert_eq!(bounces[0].outcome, Outcome::Released);
        assert_eq!(
            bounces[0].message, "the first half the second half",
            "the journal records the full original message, not the trailing chunk"
        );
    }

    #[tokio::test]
    async fn partial_fenced_retry_carries_rendering_context_through_gate() {
        let (_dir, gate) = gate();
        let deliver = FencedPartialThenOk {
            calls: StdMutex::new(0),
            requests: StdMutex::new(Vec::new()),
            retry_rendered: StdMutex::new(Vec::new()),
        };
        let content = "before\n```rust\none two three four five six seven\n```\nafter";
        assert!(
            chunk_preserving_fences(content, 28, ChunkMode::Paragraph)
                .expect("initial chunks")
                .len()
                > 1
        );
        let now = Instant::now();
        let ticket = gate
            .bounce(request(content), reason(), TTL, MAX_PENDING, now)
            .await;

        assert!(matches!(
            gate.release(&deliver, &ticket.handle, now).await,
            Err(RejectedHandle::SendFailed { .. })
        ));
        gate.release(&deliver, &ticket.handle, now + Duration::from_secs(1))
            .await
            .expect("typed continuation completes");

        let requests = deliver.requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert!(requests[1].fence_context.is_some());
        let rendered = deliver.retry_rendered.lock().unwrap();
        assert!(
            rendered
                .first()
                .is_some_and(|chunk| chunk.starts_with("```rust\n"))
        );
        for chunk in rendered.iter() {
            let mut state = None;
            for line in chunk.split_inclusive('\n') {
                if line.contains("after") {
                    assert_eq!(state, None, "post-fence text must render outside code");
                }
                state = crate::discord::chunker::advance_fence(&state, line);
            }
            assert_eq!(state, None, "every retry chunk must be fence-balanced");
        }
    }

    #[tokio::test]
    async fn partial_rephrase_retry_preserves_send_diary_context() {
        let (_dir, gate) = gate();
        let mut replacement = request("the first half the second half");
        let expected_diary = vec![
            DiaryRecord::log_now("log", &replacement.content),
            DiaryRecord::celebrate_now("celebrate", &replacement.content),
        ];
        let deliver = PartialThenOk {
            calls: StdMutex::new(0),
            requests: StdMutex::new(Vec::new()),
            diary_records: Some(expected_diary.clone()),
        };
        let now = Instant::now();
        let ticket = gate
            .bounce(replacement.clone(), reason(), TTL, MAX_PENDING, now)
            .await;

        replacement.content = "the first half the second half".into();
        match gate
            .rephrase(
                &deliver,
                Some(&judge()),
                &ticket.handle,
                replacement.content.as_str(),
                TTL,
                now,
            )
            .await
        {
            Err(RejectedHandle::SendFailed { .. }) => {}
            other => panic!("expected partial rephrase failure, got {other:?}"),
        }
        gate.rephrase(
            &deliver,
            Some(&judge()),
            &ticket.handle,
            replacement.content.as_str(),
            TTL,
            now + Duration::from_secs(1),
        )
        .await
        .expect("retry completes");

        let requests = deliver.requests.lock().unwrap().clone();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].pending_diary_records, Vec::new());
        assert_eq!(requests[1].pending_diary_records, expected_diary);
    }

    // ── Fail-then-expire lifecycle ───────────────────────────────────────

    #[tokio::test]
    async fn failed_rephrase_then_expire_journals_the_replacement_as_expired() {
        let (_dir, gate) = gate();
        let deliver = MockDeliver::scripted(vec![Err(serenity::Error::Other("discord hiccup"))]);
        let now = Instant::now();
        let ttl = Duration::from_secs(100);
        let ticket = gate
            .bounce(
                request("a straightforward plan"),
                reason(),
                ttl,
                MAX_PENDING,
                now,
            )
            .await;

        gate.rephrase(
            &deliver,
            Some(&judge()),
            &ticket.handle,
            "a solid plan",
            ttl,
            now,
        )
        .await
        .expect_err("scripted to fail delivery");

        // The refreshed deadline is now + ttl; let it lapse.
        let expired = gate.expire_due(now + ttl + Duration::from_secs(1)).await;
        assert_eq!(expired, 1);

        let bounces = journal_bounces(&gate).await;
        assert_eq!(bounces.len(), 1);
        assert_eq!(bounces[0].outcome, Outcome::Expired);
        assert_eq!(
            bounces[0].message, "a solid plan",
            "the abandoned held text is the consented replacement, not the original"
        );
    }

    // ── TTL refresh on judged-clear-but-failed rephrase ──────────────────

    #[tokio::test]
    async fn failed_rephrase_earns_a_fresh_decision_window() {
        let (_dir, gate) = gate();
        let deliver = MockDeliver::scripted(vec![
            Err(serenity::Error::Other("discord hiccup")),
            Ok(vec![MessageId::new(1)]),
        ]);
        let now = Instant::now();
        let ttl = Duration::from_secs(100);
        let ticket = gate
            .bounce(
                request("a straightforward plan"),
                reason(),
                ttl,
                MAX_PENDING,
                now,
            )
            .await;

        // Rephrase near the very end of the original window; delivery fails.
        gate.rephrase(
            &deliver,
            Some(&judge()),
            &ticket.handle,
            "a solid plan",
            ttl,
            now + Duration::from_secs(90),
        )
        .await
        .expect_err("scripted to fail delivery");

        // The original deadline was now + 100. Without a refresh a release at
        // now + 150 would find the handle expired; the fresh TTL keeps it live
        // — symmetric with the fresh window a re-bounce mints.
        let released = gate
            .release(&deliver, &ticket.handle, now + Duration::from_secs(150))
            .await;
        assert!(
            released.is_ok(),
            "a judged-clear replacement that only failed to send must earn a fresh TTL, got {released:?}"
        );
    }

    // ── Shutdown drain vs an in-flight send ──────────────────────────────

    /// Deliverer that signals when it has entered the send (the handle is now
    /// in-flight, the queue lock released) and then blocks until told to
    /// proceed — so a test can race the shutdown drain against a live send.
    struct BlockingDeliver {
        entered: Arc<tokio::sync::Notify>,
        proceed: StdMutex<Option<tokio::sync::oneshot::Receiver<()>>>,
    }

    impl DeliverReply for BlockingDeliver {
        async fn deliver(&self, _request: &ReplyRequest) -> Result<Vec<MessageId>, DeliverError> {
            self.entered.notify_one();
            let rx = self.proceed.lock().unwrap().take();
            if let Some(rx) = rx {
                let _ = rx.await;
            }
            Ok(vec![MessageId::new(777)])
        }
    }

    /// #1136: shutdown drains once while a send is running and once after it.
    #[tokio::test]
    async fn a_send_cut_off_after_the_first_drain_is_journaled_by_the_last_one() {
        let (_dir, gate) = gate();
        let gate = Arc::new(gate);
        let now = Instant::now();
        let ticket = gate
            .bounce(request("held text"), reason(), TTL, MAX_PENDING, now)
            .await;
        let entered = Arc::new(tokio::sync::Notify::new());
        let (_proceed, never) = tokio::sync::oneshot::channel();
        let deliver = BlockingDeliver {
            entered: entered.clone(),
            proceed: StdMutex::new(Some(never)),
        };
        let release = tokio::spawn({
            let gate = gate.clone();
            let handle = ticket.handle.clone();
            async move { gate.release(&deliver, &handle, now).await }
        });
        entered.notified().await;
        assert_eq!(gate.drain_shutdown().await, 0);

        release.abort();
        assert!(release.await.unwrap_err().is_cancelled());
        assert_eq!(gate.drain_shutdown().await, 1);
        let bounces = journal_bounces(&gate).await;
        assert_eq!(bounces.len(), 1);
        assert_eq!(bounces[0].handle, ticket.handle);
        assert_eq!(bounces[0].outcome, Outcome::Expired);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn drain_shutdown_skips_an_in_flight_send_and_never_double_journals() {
        let dir = TempDir::new().unwrap();
        let path = Utf8PathBuf::try_from(dir.path().to_path_buf()).unwrap();
        let gate = Arc::new(ConsentGate::new(&path));
        let now = Instant::now();

        let in_flight = gate
            .bounce(request("in flight"), reason(), TTL, MAX_PENDING, now)
            .await;
        let _abandoned = gate
            .bounce(request("abandoned"), reason(), TTL, MAX_PENDING, now)
            .await;

        let entered = Arc::new(tokio::sync::Notify::new());
        let (proceed_tx, proceed_rx) = tokio::sync::oneshot::channel();
        let deliver = Arc::new(BlockingDeliver {
            entered: entered.clone(),
            proceed: StdMutex::new(Some(proceed_rx)),
        });

        let release = {
            let gate = gate.clone();
            let deliver = deliver.clone();
            let handle = in_flight.handle.clone();
            tokio::spawn(async move { gate.release(&*deliver, &handle, now).await })
        };

        // Wait until the release is mid-send (its entry is in-flight).
        entered.notified().await;

        // Drain now: it must skip the in-flight entry and journal only the
        // abandoned one, so the in-flight send is never double-resolved.
        let drained = gate.drain_shutdown().await;
        assert_eq!(drained, 1, "drain skips the in-flight entry");

        // Let the send finish; it settles and journals its own release.
        proceed_tx.send(()).unwrap();
        let released = release.await.unwrap();
        assert!(released.is_ok(), "the in-flight send completes and settles");

        let bounces = journal_bounces(&gate).await;
        assert_eq!(
            bounces.len(),
            2,
            "exactly one outcome per bounce, no double-journal"
        );
        assert_eq!(
            bounces
                .iter()
                .filter(|b| b.outcome == Outcome::Released)
                .count(),
            1
        );
        assert_eq!(
            bounces
                .iter()
                .filter(|b| b.outcome == Outcome::Expired)
                .count(),
            1
        );
    }

    // ── A delivery that stops without reporting what it posted ───────────

    /// Deliverer that posts and then panics before it can report the post.
    struct PanickingDeliver;

    impl DeliverReply for PanickingDeliver {
        async fn deliver(&self, _request: &ReplyRequest) -> Result<Vec<MessageId>, DeliverError> {
            tokio::task::yield_now().await;
            panic!("delivery panic sentinel");
        }
    }

    #[tokio::test]
    async fn a_panicked_release_is_journaled_and_never_sent_again() {
        let (_dir, gate) = gate();
        let gate = Arc::new(gate);
        let now = Instant::now();
        let ticket = gate
            .bounce(request("held text"), reason(), TTL, MAX_PENDING, now)
            .await;

        let release = tokio::spawn({
            let gate = gate.clone();
            let handle = ticket.handle.clone();
            async move { gate.release(&PanickingDeliver, &handle, now).await }
        });
        assert!(release.await.unwrap_err().is_panic());

        let retry = MockDeliver::ok();
        assert!(matches!(
            gate.release(&retry, &ticket.handle, now).await,
            Err(RejectedHandle::Unknown(_))
        ));
        assert!(
            retry.requests().is_empty(),
            "the panicked send may have posted, so nothing may send it again"
        );

        assert_eq!(
            gate.expire_due(now).await,
            1,
            "the next sweep takes the entry without waiting for its deadline"
        );
        assert_eq!(gate.pending().await, 0);
        let bounces = journal_bounces(&gate).await;
        assert_eq!(bounces.len(), 1);
        assert_eq!(bounces[0].handle, ticket.handle);
        assert_eq!(bounces[0].outcome, Outcome::Expired);
        assert_eq!(bounces[0].message, "held text");
    }

    #[tokio::test]
    async fn a_panicked_rephrase_journals_the_replacement_at_shutdown() {
        let (_dir, gate) = gate();
        let gate = Arc::new(gate);
        let now = Instant::now();
        let ticket = gate
            .bounce(
                request("a straightforward plan"),
                reason(),
                TTL,
                MAX_PENDING,
                now,
            )
            .await;

        let rephrase = tokio::spawn({
            let gate = gate.clone();
            let handle = ticket.handle.clone();
            async move {
                gate.rephrase(
                    &PanickingDeliver,
                    Some(&judge()),
                    &handle,
                    "a solid plan",
                    TTL,
                    now,
                )
                .await
            }
        });
        assert!(rephrase.await.unwrap_err().is_panic());

        assert_eq!(gate.drain_shutdown().await, 1);
        let bounces = journal_bounces(&gate).await;
        assert_eq!(bounces.len(), 1);
        assert_eq!(bounces[0].outcome, Outcome::Expired);
        assert_eq!(
            bounces[0].message, "a solid plan",
            "with no earlier partial send, the record names the replacement as written"
        );
    }

    /// Deliverer whose Slack send task panics, as the Slack bridge reports it.
    #[derive(Default)]
    struct PanickedSlackTask {
        sends: std::sync::atomic::AtomicUsize,
    }

    impl DeliverReply for PanickedSlackTask {
        async fn deliver(&self, _request: &ReplyRequest) -> Result<Vec<MessageId>, DeliverError> {
            unreachable!("the held reply is a Slack one")
        }

        async fn deliver_slack(
            &self,
            _request: &SlackReplyRequest,
        ) -> Result<SlackReplyReceipt, DeliveryCause> {
            self.sends.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let task: tokio::task::JoinHandle<()> =
                tokio::spawn(async { panic!("Slack send task panic sentinel") });
            let source = task.await.unwrap_err();
            Err(DeliveryCause::Slack(Box::new(
                crate::slack::SlackRuntimeErrorKind::ReplyTask(source).into(),
            )))
        }
    }

    #[tokio::test]
    async fn a_panicked_slack_send_kills_the_handle_and_is_never_sent_again() {
        for rephrased in [false, true] {
            let (_dir, gate) = gate();
            let deliver = PanickedSlackTask::default();
            let now = Instant::now();
            let held = SlackReplyRequest::new(
                SlackReplyHandle::parse("slack-e30.AA").unwrap(),
                "held text".into(),
            );
            let ticket = gate.bounce(held, reason(), TTL, MAX_PENDING, now).await;

            let error = if rephrased {
                gate.rephrase(&deliver, None, &ticket.handle, "new text", TTL, now)
                    .await
                    .unwrap_err()
            } else {
                gate.release(&deliver, &ticket.handle, now)
                    .await
                    .unwrap_err()
            };
            assert!(
                matches!(&error, RejectedHandle::Interrupted { handle, .. } if *handle == ticket.handle),
                "{error:?}"
            );
            assert_eq!(
                crate::no_rly::wire::rejected_handle_json(error),
                serde_json::json!({"error": format!(
                    "send interrupted: Slack reply failed: reply task failed; the reply may have posted (handle {} can't be used again); delivery ambiguous; reconcile before resending",
                    ticket.handle
                ), "delivery_ambiguous": true})
            );

            assert!(matches!(
                gate.release(&deliver, &ticket.handle, now).await,
                Err(RejectedHandle::Unknown(_))
            ));
            assert_eq!(
                deliver.sends.load(std::sync::atomic::Ordering::SeqCst),
                1,
                "the first send may have posted, so nothing may send it again"
            );

            assert_eq!(gate.expire_due(now).await, 1);
            let bounces = journal_bounces(&gate).await;
            assert_eq!(bounces.len(), 1);
            assert_eq!(bounces[0].outcome, Outcome::Expired);
            assert_eq!(
                bounces[0].message,
                if rephrased { "new text" } else { "held text" }
            );
        }
    }

    #[tokio::test]
    async fn a_cancelled_release_is_swept_only_after_its_send_stops() {
        let (_dir, gate) = gate();
        let gate = Arc::new(gate);
        let now = Instant::now();
        let ticket = gate
            .bounce(request("held text"), reason(), TTL, MAX_PENDING, now)
            .await;
        let entered = Arc::new(tokio::sync::Notify::new());
        let (_proceed, proceed_rx) = tokio::sync::oneshot::channel();
        let deliver = BlockingDeliver {
            entered: entered.clone(),
            proceed: StdMutex::new(Some(proceed_rx)),
        };
        let release = tokio::spawn({
            let gate = gate.clone();
            let handle = ticket.handle.clone();
            async move { gate.release(&deliver, &handle, now).await }
        });
        entered.notified().await;
        assert_eq!(
            gate.expire_due(now + TTL).await,
            0,
            "a running send keeps its entry even past the deadline"
        );

        release.abort();
        assert!(release.await.unwrap_err().is_cancelled());

        assert_eq!(gate.expire_due(now).await, 1);
        let bounces = journal_bounces(&gate).await;
        assert_eq!(bounces.len(), 1);
        assert_eq!(bounces[0].outcome, Outcome::Expired);
    }

    // ── Concurrent-delivery witness (looped, with an in-flight counter) ──

    /// Deliverer that counts how many of its sends run at once and records the
    /// peak, so a test can prove no two deliveries for one handle overlap.
    struct ConcurrencyWitness {
        in_flight: StdMutex<u32>,
        peak: StdMutex<u32>,
    }

    impl DeliverReply for ConcurrencyWitness {
        async fn deliver(&self, _request: &ReplyRequest) -> Result<Vec<MessageId>, DeliverError> {
            {
                let mut n = self.in_flight.lock().unwrap();
                *n += 1;
                let mut peak = self.peak.lock().unwrap();
                *peak = (*peak).max(*n);
            }
            tokio::task::yield_now().await;
            *self.in_flight.lock().unwrap() -= 1;
            Ok(vec![MessageId::new(1)])
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn racing_releases_never_deliver_a_handle_twice_over_many_rounds() {
        let (_dir, gate) = gate();
        let gate = Arc::new(gate);
        let witness = Arc::new(ConcurrencyWitness {
            in_flight: StdMutex::new(0),
            peak: StdMutex::new(0),
        });
        let now = Instant::now();

        for _ in 0..64 {
            let ticket = gate
                .bounce(request("msg"), reason(), TTL, MAX_PENDING, now)
                .await;
            let spawn = || {
                let gate = gate.clone();
                let witness = witness.clone();
                let handle = ticket.handle.clone();
                tokio::spawn(async move { gate.release(&*witness, &handle, now).await })
            };
            let a = spawn();
            let b = spawn();
            let (a, b) = (a.await.unwrap(), b.await.unwrap());
            assert_eq!(
                [&a, &b].into_iter().filter(|r| r.is_ok()).count(),
                1,
                "exactly one concurrent release per handle may win"
            );
        }
        assert_eq!(
            *witness.peak.lock().unwrap(),
            1,
            "no two deliveries for a single handle ever overlapped"
        );
    }
    struct InterruptedDelivery {
        attempts: StdMutex<usize>,
        requests: StdMutex<Vec<ReplyRequest>>,
    }
    impl DeliverReply for InterruptedDelivery {
        async fn deliver(&self, request: &ReplyRequest) -> Result<Vec<MessageId>, DeliverError> {
            self.requests.lock().unwrap().push(request.clone());
            let mut attempts = self.attempts.lock().unwrap();
            *attempts += 1;
            let cause = DeliveryCause::ChunkSend {
                index: 1,
                source: serenity::Error::Other("interrupted").into(),
            };
            match *attempts {
                1 => Err(DeliverError::partial(
                    cause,
                    PostedMessages::new(MessageId::new(100), vec![]),
                    "second third".into(),
                    request.pending_diary_records.clone(),
                    None,
                )),
                2 => Err(DeliverError::total(cause)),
                3 => Err(DeliverError::partial(
                    cause,
                    PostedMessages::new(MessageId::new(101), vec![]),
                    "third".into(),
                    request.pending_diary_records.clone(),
                    None,
                )),
                4 => Ok(vec![MessageId::new(102)]),
                _ => panic!("unexpected retry"),
            }
        }
    }
    #[tokio::test]
    async fn repeated_partial_and_total_retries_preserve_progress_and_diary() {
        let (_dir, gate) = gate();
        let deliver = InterruptedDelivery {
            attempts: StdMutex::new(0),
            requests: StdMutex::new(Vec::new()),
        };
        let now = Instant::now();
        let mut payload = request("first second third");
        payload.pending_diary_records = vec![DiaryRecord::log_now("log", &payload.content)];
        let diary = payload.pending_diary_records.clone();
        let ticket = gate.bounce(payload, reason(), TTL, MAX_PENDING, now).await;
        for expected in [
            DeliveryProgress::Partial(PostedMessages::new(MessageId::new(100), vec![])),
            DeliveryProgress::None,
            DeliveryProgress::Partial(PostedMessages::new(MessageId::new(101), vec![])),
        ] {
            let failure = gate
                .release(&deliver, &ticket.handle, now)
                .await
                .unwrap_err();
            let RejectedHandle::SendFailed {
                progress, handle, ..
            } = failure
            else {
                panic!("retry must remain live")
            };
            assert_eq!(progress, expected);
            assert_eq!(handle, ticket.handle);
        }
        let released = gate.release(&deliver, &ticket.handle, now).await.unwrap();
        assert_eq!(
            released.delivered,
            Delivered::Discord(vec![
                MessageId::new(100),
                MessageId::new(101),
                MessageId::new(102)
            ])
        );
        let requests = deliver.requests.lock().unwrap().clone();
        assert_eq!(
            requests
                .iter()
                .map(|request| request.content.as_str())
                .collect::<Vec<_>>(),
            [
                "first second third",
                "second third",
                "second third",
                "third"
            ]
        );
        assert!(
            requests
                .iter()
                .all(|request| request.pending_diary_records == diary)
        );
        let journal = journal_bounces(&gate).await;
        assert_eq!(journal.len(), 1);
        assert_eq!(journal[0].message, "first second third");
        assert_eq!(journal[0].outcome, Outcome::Released);
        assert_eq!(gate.pending().await, 0);
    }
}
