//! Bounded Discord lifecycle admission ledger.
//!
//! Identity caches answer provider lookups; this ledger answers whether a
//! create/edit/delete belongs to an already admitted Discord message lineage.
//! Active admissions remain available for passive lifecycle events for seven
//! days, subject to oldest-first capacity eviction. Terminal tombstones remain
//! for one day. Expiry only removes passive-event availability; it never
//! changes a prior delivery decision.
//!
//! Discord exposes no authenticated correlation between a provider's deleted
//! original message and its later webhook repost. Distinct message IDs therefore
//! remain independent lineages: the ledger does not suppress either event based
//! on timing or content similarity.

use crate::{
    attention::types::{DirectAuthorKind, SourceAuthorKind, content_hash},
    discord::{
        phantom_alarm::PhantomAlarms,
        verified_action::{
            EventContext, LifecycleAdmissionFacts, LifecycleProvenance, effective_user_id,
        },
    },
    rate_limiter::ChannelRef,
};
use serenity::model::{
    Timestamp,
    id::{ChannelId, MessageId, UserId, WebhookId},
};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::time::Instant;

const ACTIVE_RETENTION: Duration = Duration::from_secs(7 * 24 * 60 * 60);
const TOMBSTONE_RETENTION: Duration = Duration::from_secs(24 * 60 * 60);
const DEFAULT_MAX_ACTIVE: usize = 16_384;
const DEFAULT_MAX_TOMBSTONES: usize = 16_384;

/// The exact coordinates a lifecycle event must match: its channel and its
/// guild or DM context.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Binding {
    channel_id: ChannelId,
    context: EventContext,
}

#[derive(Debug)]
enum StoredLineage {
    Direct(DirectAuthorKind),
    Verified(LifecycleAdmissionFacts),
}

impl StoredLineage {
    fn same_actor_lineage(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Direct(left), Self::Direct(right)) => left == right,
            (Self::Verified(left), Self::Verified(right)) => left.same_actor_lineage(right),
            (Self::Direct(_), Self::Verified(_)) | (Self::Verified(_), Self::Direct(_)) => false,
        }
    }
}

#[derive(Debug)]
struct ActiveRecord {
    binding: Binding,
    actor_id: UserId,
    thread_parent_id: Option<ChannelId>,
    /// Lowercase hex SHA-256 of the content, as `attention::types::content_hash` spells it.
    content_hash: String,
    last_version: Timestamp,
    admission_order: u64,
    expires_at: Instant,
    lineage: StoredLineage,
}

#[derive(Debug)]
struct Tombstone {
    binding: Binding,
    cause: TerminalCause,
    terminal_at: Instant,
    expires_at: Instant,
}

/// A Discord message found in the durable inbox at startup. An earlier process
/// admitted it, and that record is gone (#355).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct QueuedMessage {
    pub(crate) channel_id: ChannelId,
    pub(crate) message_id: MessageId,
    pub(crate) content_hash: String,
}

/// Why a message id left the active set.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TerminalCause {
    /// An admitted message was deleted.
    Deleted,
    /// An admitted message expired or was evicted for capacity.
    Retired,
    /// A delete arrived for a message this ledger never admitted.
    UnadmittedDelete,
}

impl Tombstone {
    fn lineage_confirmed(&self) -> bool {
        self.cause != TerminalCause::UnadmittedDelete
    }
}

struct LedgerState {
    /// Messages that may be admitted again, by `(channel, message)`, with the
    /// hash of the newest text that was queued.
    queued: HashMap<(ChannelId, MessageId), String>,
    active: HashMap<MessageId, ActiveRecord>,
    tombstones: HashMap<MessageId, Tombstone>,
    next_admission_order: u64,
}

impl Default for LedgerState {
    fn default() -> Self {
        Self {
            queued: HashMap::new(),
            active: HashMap::new(),
            tombstones: HashMap::new(),
            next_admission_order: 1,
        }
    }
}

/// Result of verifying a message against active lifecycle admission.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VerifyResult {
    Admitted {
        channel: ChannelRef,
    },
    Unknown,
    /// The message was admitted in the claimed channel and then deleted.
    Deleted,
    Expired,
    ChannelMismatch {
        admitted_channel: ChannelRef,
        claimed_channel: ChannelRef,
    },
    Unavailable,
}

/// Immutable delivery facts returned only by an admitted transition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LifecycleSnapshot {
    channel_id: ChannelId,
    message_id: MessageId,
    context: EventContext,
    actor_id: UserId,
    author_kind: SourceAuthorKind,
    thread_parent_id: Option<ChannelId>,
    provenance: Option<LifecycleProvenance>,
}

impl LifecycleSnapshot {
    pub(crate) fn channel_id(&self) -> ChannelId {
        self.channel_id
    }

    pub(crate) fn message_id(&self) -> MessageId {
        self.message_id
    }

    pub(crate) fn thread_parent_id(&self) -> Option<ChannelId> {
        self.thread_parent_id
    }

    /// The participant identity exposed to downstream delivery consumers.
    ///
    /// Verified represented actions collapse to the represented Discord user;
    /// direct, app-only, and unavailable actions retain the observed author.
    pub(crate) fn effective_user_id(&self) -> UserId {
        effective_user_id(self.provenance.as_ref(), self.actor_id)
    }

    /// The parent sender a reply may be attributed to: `None` when the sender
    /// is unknown, otherwise the effective participant.
    pub(crate) fn attributable_user_id(&self) -> Option<UserId> {
        self.provenance
            .as_ref()
            .is_none_or(LifecycleProvenance::sender_known)
            .then(|| self.effective_user_id())
    }

    /// Returns the transport-aware author class captured at admission. A
    /// webhook of an unknown creator is `Unknown`.
    pub(crate) fn author_kind(&self) -> SourceAuthorKind {
        self.author_kind
    }

    /// The observed author: the webhook transport for a verified lineage.
    pub(crate) fn actor_id(&self) -> UserId {
        self.actor_id
    }

    /// The verified provenance, or `None` for a direct lineage.
    pub(crate) fn provenance(&self) -> Option<&LifecycleProvenance> {
        self.provenance.as_ref()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum TransitionResult {
    Admitted(LifecycleSnapshot),
    Duplicate,
    Rejected,
    Unavailable,
}

impl TransitionResult {
    /// The snapshot to deliver from; every other result delivers nothing.
    pub(crate) fn admitted(self) -> Option<LifecycleSnapshot> {
        match self {
            Self::Admitted(snapshot) => Some(snapshot),
            Self::Duplicate | Self::Rejected | Self::Unavailable => None,
        }
    }
}

/// The operator's receipt for an event that can't be recorded and so isn't
/// delivered (#355). A lock that a panic broke stays broken, so every later
/// event is lost too, until a restart. IDs only, never the text.
fn cannot_record(
    message_id: MessageId,
    channel_id: ChannelId,
    reason: &'static str,
) -> TransitionResult {
    tracing::error!(
        %message_id, %channel_id, reason,
        "Dione can't record a Discord message, edit or deletion, and it delivers none that it \
         can't record. Restart Dione, or it will miss later ones too"
    );
    TransitionResult::Unavailable
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SourceDeliveryFailure {
    Unavailable,
    Invalidated,
}

pub struct IngressLedger {
    state: Mutex<LedgerState>,
    active_retention: Duration,
    tombstone_retention: Duration,
    max_active: usize,
    max_tombstones: usize,
    /// Alarms about targets this ledger didn't know, so repeats can be counted.
    pub(crate) phantom_alarms: Arc<PhantomAlarms>,
    #[cfg(test)]
    observed_verifications: Mutex<Vec<VerifyResult>>,
}

impl Default for IngressLedger {
    fn default() -> Self {
        Self {
            state: Mutex::new(LedgerState::default()),
            active_retention: ACTIVE_RETENTION,
            tombstone_retention: TOMBSTONE_RETENTION,
            max_active: DEFAULT_MAX_ACTIVE,
            max_tombstones: DEFAULT_MAX_TOMBSTONES,
            phantom_alarms: Arc::default(),
            #[cfg(test)]
            observed_verifications: Mutex::new(Vec::new()),
        }
    }
}

impl IngressLedger {
    pub fn new() -> Self {
        Self::default()
    }

    /// Remembers the messages that were in the durable inbox at startup, oldest
    /// first. This admits none of them: see [`queued_hash`](Self::queued_hash).
    pub(crate) fn note_queued(&self, messages: Vec<QueuedMessage>) {
        if let Ok(mut state) = self.state.lock() {
            state.queued.extend(messages.into_iter().map(|message| {
                (
                    (message.channel_id, message.message_id),
                    message.content_hash,
                )
            }));
        }
    }

    /// The hash of the text a message had in the durable inbox at startup, or
    /// `None` if it wasn't there. Only such a message may be admitted again,
    /// after it is fetched and checked against today's rules.
    pub(crate) fn queued_hash(
        &self,
        message_id: MessageId,
        channel_id: ChannelId,
    ) -> Option<String> {
        let state = self.state.lock().ok()?;
        state.queued.get(&(channel_id, message_id)).cloned()
    }

    /// Compatibility constructor for direct admitted Discord messages.
    #[cfg(test)]
    pub fn note_admitted(
        &self,
        message_id: MessageId,
        channel_id: ChannelId,
        user_id: UserId,
        content: &str,
    ) {
        let _ = self.admit_direct_create(
            message_id,
            channel_id,
            EventContext::DirectMessage,
            user_id,
            DirectAuthorKind::Human,
            None,
            content,
            Timestamp::now(),
        );
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "direct Discord lifecycle binding is explicit"
    )]
    pub(crate) fn admit_direct_create(
        &self,
        message_id: MessageId,
        channel_id: ChannelId,
        context: EventContext,
        actor_id: UserId,
        author_kind: DirectAuthorKind,
        thread_parent_id: Option<ChannelId>,
        content: &str,
        version: Timestamp,
    ) -> TransitionResult {
        self.insert_create(
            message_id,
            channel_id,
            context,
            actor_id,
            thread_parent_id,
            content,
            version,
            StoredLineage::Direct(author_kind),
        )
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "verified lifecycle binding is checked field by field"
    )]
    pub(crate) fn admit_verified_create(
        &self,
        facts: LifecycleAdmissionFacts,
        message_id: MessageId,
        channel_id: ChannelId,
        context: EventContext,
        webhook_id: WebhookId,
        actor_id: UserId,
        thread_parent_id: Option<ChannelId>,
        content: &str,
        version: Timestamp,
    ) -> TransitionResult {
        if !facts
            .binding()
            .matches(message_id, channel_id, context, webhook_id)
        {
            return TransitionResult::Rejected;
        }
        self.insert_create(
            message_id,
            channel_id,
            context,
            actor_id,
            thread_parent_id,
            content,
            version,
            StoredLineage::Verified(facts),
        )
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "single internal constructor preserves exact lifecycle inputs"
    )]
    fn insert_create(
        &self,
        message_id: MessageId,
        channel_id: ChannelId,
        context: EventContext,
        actor_id: UserId,
        thread_parent_id: Option<ChannelId>,
        content: &str,
        version: Timestamp,
        lineage: StoredLineage,
    ) -> TransitionResult {
        let now = Instant::now();
        let binding = Binding {
            channel_id,
            context,
        };
        let Ok(mut state) = self.state.lock() else {
            return cannot_record(message_id, channel_id, "ledger-broken");
        };
        self.cleanup(&mut state, now);
        if let Some(tombstone) = state.tombstones.get(&message_id) {
            if tombstone.binding == binding || tombstone.lineage_confirmed() {
                return TransitionResult::Rejected;
            }
            state.tombstones.remove(&message_id);
        }
        let content_hash = content_hash(content);
        if let Some(existing) = state.active.get(&message_id) {
            return if existing.binding == binding
                && existing.actor_id == actor_id
                && existing.content_hash == content_hash
                && existing.last_version == version
                && existing.lineage.same_actor_lineage(&lineage)
            {
                TransitionResult::Duplicate
            } else {
                TransitionResult::Rejected
            };
        }
        let Some(next_admission_order) = state.next_admission_order.checked_add(1) else {
            return cannot_record(message_id, channel_id, "ledger-out-of-numbers");
        };
        let admission_order = state.next_admission_order;
        state.next_admission_order = next_admission_order;
        if state.active.len() >= self.max_active
            && let Some(oldest) = state
                .active
                .iter()
                .min_by_key(|(_, record)| record.admission_order)
                .map(|(id, _)| *id)
            && let Some(record) = state.active.remove(&oldest)
        {
            self.insert_tombstone(
                &mut state,
                oldest,
                record.binding,
                TerminalCause::Retired,
                now,
                now,
            );
        }
        let record = ActiveRecord {
            binding,
            actor_id,
            thread_parent_id,
            content_hash,
            last_version: version,
            admission_order,
            expires_at: now + self.active_retention,
            lineage,
        };
        let snapshot = Self::snapshot(message_id, &record);
        state.active.insert(message_id, record);
        TransitionResult::Admitted(snapshot)
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "verified edit transition checks every bound coordinate"
    )]
    pub(crate) fn transition_verified_edit(
        &self,
        facts: LifecycleAdmissionFacts,
        message_id: MessageId,
        channel_id: ChannelId,
        context: EventContext,
        webhook_id: WebhookId,
        actor_id: UserId,
        content: &str,
        version: Timestamp,
    ) -> TransitionResult {
        if !facts
            .binding()
            .matches(message_id, channel_id, context, webhook_id)
        {
            return TransitionResult::Rejected;
        }
        self.transition_edit(
            message_id,
            Binding {
                channel_id,
                context,
            },
            actor_id,
            content,
            version,
            Some(StoredLineage::Verified(facts)),
            |_| true,
        )
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "passive edit transition checks current policy and binding"
    )]
    pub(crate) fn transition_passive_edit(
        &self,
        message_id: MessageId,
        channel_id: ChannelId,
        context: EventContext,
        actor_id: UserId,
        content: &str,
        version: Timestamp,
        policy_allows: impl FnOnce(&LifecycleSnapshot) -> bool,
    ) -> TransitionResult {
        self.transition_edit(
            message_id,
            Binding {
                channel_id,
                context,
            },
            actor_id,
            content,
            version,
            None,
            policy_allows,
        )
    }

    /// The one edit rule: the record must exist with the same binding and
    /// actor, an incoming lineage must be the same actor's, and the policy
    /// must allow it. Then an older version, or a different content at the
    /// same version, is rejected, and repeated content is a duplicate.
    #[expect(
        clippy::too_many_arguments,
        reason = "each argument is one coordinate the edit is checked against"
    )]
    fn transition_edit(
        &self,
        message_id: MessageId,
        binding: Binding,
        actor_id: UserId,
        content: &str,
        version: Timestamp,
        incoming: Option<StoredLineage>,
        policy_allows: impl FnOnce(&LifecycleSnapshot) -> bool,
    ) -> TransitionResult {
        let now = Instant::now();
        let Ok(mut state) = self.state.lock() else {
            return cannot_record(message_id, binding.channel_id, "ledger-broken");
        };
        self.cleanup(&mut state, now);
        let Some(record) = state.active.get_mut(&message_id) else {
            return TransitionResult::Rejected;
        };
        if record.binding != binding
            || record.actor_id != actor_id
            || incoming
                .as_ref()
                .is_some_and(|incoming| !record.lineage.same_actor_lineage(incoming))
            || !policy_allows(&Self::snapshot(message_id, record))
        {
            return TransitionResult::Rejected;
        }
        let content_hash = content_hash(content);
        if version < record.last_version {
            return TransitionResult::Rejected;
        }
        if version == record.last_version {
            return if content_hash == record.content_hash {
                TransitionResult::Duplicate
            } else {
                TransitionResult::Rejected
            };
        }
        record.last_version = version;
        if content_hash == record.content_hash {
            return TransitionResult::Duplicate;
        }
        record.content_hash = content_hash;
        if let Some(incoming) = incoming {
            record.lineage = incoming;
        }
        TransitionResult::Admitted(Self::snapshot(message_id, record))
    }

    pub(crate) fn transition_delete(
        &self,
        message_id: MessageId,
        channel_id: ChannelId,
        context: EventContext,
    ) -> TransitionResult {
        let now = Instant::now();
        let binding = Binding {
            channel_id,
            context,
        };
        let Ok(mut state) = self.state.lock() else {
            return cannot_record(message_id, channel_id, "ledger-broken");
        };
        self.cleanup(&mut state, now);
        let Some(record) = state.active.get(&message_id) else {
            if let Some(tombstone) = state.tombstones.get(&message_id) {
                return if tombstone.binding == binding {
                    TransitionResult::Duplicate
                } else {
                    TransitionResult::Rejected
                };
            }
            self.insert_tombstone(
                &mut state,
                message_id,
                binding,
                TerminalCause::UnadmittedDelete,
                now,
                now,
            );
            return TransitionResult::Rejected;
        };
        if record.binding != binding {
            return TransitionResult::Rejected;
        }
        let Some(record) = state.active.remove(&message_id) else {
            return TransitionResult::Unavailable;
        };
        let snapshot = Self::snapshot(message_id, &record);
        self.insert_tombstone(
            &mut state,
            message_id,
            record.binding,
            TerminalCause::Deleted,
            now,
            now,
        );
        TransitionResult::Admitted(snapshot)
    }

    pub fn verify(&self, message_id: MessageId, claimed_channel: ChannelId) -> VerifyResult {
        let now = Instant::now();
        let result = match self.state.lock() {
            Ok(mut state) => {
                if state
                    .active
                    .get(&message_id)
                    .is_some_and(|record| record.expires_at <= now)
                {
                    self.expire(&mut state, message_id, now);
                    VerifyResult::Expired
                } else {
                    match state.active.get(&message_id) {
                        None => match state.tombstones.get(&message_id) {
                            Some(tombstone)
                                if tombstone.cause == TerminalCause::Deleted
                                    && tombstone.binding.channel_id == claimed_channel
                                    && tombstone.expires_at > now =>
                            {
                                VerifyResult::Deleted
                            }
                            _ => VerifyResult::Unknown,
                        },
                        Some(record) if record.binding.channel_id == claimed_channel => {
                            VerifyResult::Admitted {
                                channel: ChannelRef::new(record.binding.channel_id.to_string()),
                            }
                        }
                        Some(record) => VerifyResult::ChannelMismatch {
                            admitted_channel: ChannelRef::new(
                                record.binding.channel_id.to_string(),
                            ),
                            claimed_channel: ChannelRef::new(claimed_channel.to_string()),
                        },
                    }
                }
            }
            Err(_) => VerifyResult::Unavailable,
        };
        #[cfg(test)]
        if let Ok(mut observations) = self.observed_verifications.lock() {
            observations.push(result.clone());
        }
        result
    }

    /// Returns an exact-bound active delivery snapshot for trusted reply
    /// identity normalization. Unknown, expired, or mismatched records fail
    /// closed without exposing transport author identity.
    pub(crate) fn active_snapshot(
        &self,
        message_id: MessageId,
        channel_id: ChannelId,
        context: EventContext,
    ) -> Option<LifecycleSnapshot> {
        let now = Instant::now();
        let mut state = self.state.lock().ok()?;
        self.cleanup(&mut state, now);
        let record = state.active.get(&message_id)?;
        (record.binding
            == Binding {
                channel_id,
                context,
            })
        .then(|| Self::snapshot(message_id, record))
    }

    /// Recheck a source version and its existing admitted lineage at a delayed effect.
    /// Unknown/expired lineage is not permission; callers must re-resolve it.
    pub(crate) fn delivery_check(
        &self,
        message_id: MessageId,
        channel_id: ChannelId,
        expected_hash: &str,
        config: &crate::config::LoadedConfig,
        targeting: crate::discord::events::MessageTargeting,
    ) -> Result<(), SourceDeliveryFailure> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| SourceDeliveryFailure::Unavailable)?;
        self.cleanup(&mut state, Instant::now());
        if state.tombstones.contains_key(&message_id) {
            return Err(SourceDeliveryFailure::Invalidated);
        }
        let record = state
            .active
            .get(&message_id)
            .ok_or(SourceDeliveryFailure::Unavailable)?;
        if record.binding.channel_id != channel_id || record.content_hash != expected_hash {
            return Err(SourceDeliveryFailure::Invalidated);
        }
        if crate::gate::bot_author_dropped(
            config,
            matches!(
                &record.lineage,
                StoredLineage::Direct(DirectAuthorKind::Bot)
            ),
            record.actor_id.get(),
        ) {
            return Err(SourceDeliveryFailure::Invalidated);
        }
        match record.binding.context {
            EventContext::DirectMessage => matches!(
                crate::gate::InboundGate::check_dm(config, record.actor_id.get()),
                crate::gate::GateDecision::Deliver
            ),
            EventContext::Guild(guild) => {
                let mention = match targeting {
                    crate::discord::events::MessageTargeting::GuildDirected(kind) => Some(kind),
                    _ => None,
                };
                crate::discord::events::passive_edit_policy_allows(
                    config,
                    crate::gate::gate_channel(
                        config,
                        channel_id.get(),
                        record.thread_parent_id.map(ChannelId::get),
                    ),
                    Some(guild.get()),
                    mention,
                    &Self::snapshot(message_id, record),
                )
            }
        }
        .then_some(())
        .ok_or(SourceDeliveryFailure::Invalidated)
    }

    fn cleanup(&self, state: &mut LedgerState, now: Instant) {
        let expired: Vec<_> = state
            .active
            .iter()
            .filter_map(|(id, record)| (record.expires_at <= now).then_some(*id))
            .collect();
        for message_id in expired {
            self.expire(state, message_id, now);
        }
        state
            .tombstones
            .retain(|_, tombstone| tombstone.expires_at > now);
    }

    /// Moves one active record to a confirmed tombstone dated from its expiry.
    fn expire(&self, state: &mut LedgerState, message_id: MessageId, now: Instant) {
        if let Some(record) = state.active.remove(&message_id) {
            self.insert_tombstone(
                state,
                message_id,
                record.binding,
                TerminalCause::Retired,
                record.expires_at,
                now,
            );
        }
    }

    fn insert_tombstone(
        &self,
        state: &mut LedgerState,
        message_id: MessageId,
        binding: Binding,
        cause: TerminalCause,
        terminal_at: Instant,
        now: Instant,
    ) {
        let expires_at = terminal_at + self.tombstone_retention;
        if expires_at <= now {
            return;
        }
        if state.tombstones.len() >= self.max_tombstones
            && let Some(oldest) = state
                .tombstones
                .iter()
                .min_by_key(|(_, tombstone)| tombstone.terminal_at)
                .map(|(id, _)| *id)
        {
            state.tombstones.remove(&oldest);
        }
        state.tombstones.insert(
            message_id,
            Tombstone {
                binding,
                cause,
                terminal_at,
                expires_at,
            },
        );
    }

    fn snapshot(message_id: MessageId, record: &ActiveRecord) -> LifecycleSnapshot {
        let (author_kind, provenance) = match &record.lineage {
            StoredLineage::Direct(kind) => ((*kind).into(), None),
            StoredLineage::Verified(facts) => {
                let provenance = facts.provenance();
                // The attention store saves this, so it has no value of its own.
                let kind = match provenance {
                    LifecycleProvenance::Unverified => SourceAuthorKind::Unknown,
                    LifecycleProvenance::AppOnly { .. }
                    | LifecycleProvenance::Represented { .. }
                    | LifecycleProvenance::Unavailable => SourceAuthorKind::VerifiedWebhook,
                };
                (kind, Some(provenance.clone()))
            }
        };
        LifecycleSnapshot {
            channel_id: record.binding.channel_id,
            message_id,
            context: record.binding.context,
            actor_id: record.actor_id,
            author_kind,
            thread_parent_id: record.thread_parent_id,
            provenance,
        }
    }

    #[cfg(test)]
    pub fn take_observed_verifications(&self) -> Vec<VerifyResult> {
        self.observed_verifications
            .lock()
            .map(|mut observations| std::mem::take(&mut *observations))
            .unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::discord::verified_action::{LifecycleProvenance, test_lifecycle_facts};
    use proptest::prelude::*;
    use serenity::model::id::GuildId;
    use uuid::Uuid;

    fn ledger(max_active: usize) -> IngressLedger {
        IngressLedger {
            state: Mutex::new(LedgerState::default()),
            active_retention: ACTIVE_RETENTION,
            tombstone_retention: TOMBSTONE_RETENTION,
            max_active,
            max_tombstones: 2,
            phantom_alarms: Arc::default(),
            observed_verifications: Mutex::new(Vec::new()),
        }
    }

    fn admit_direct(ledger: &IngressLedger, id: u64, content: &str) -> TransitionResult {
        ledger.admit_direct_create(
            MessageId::new(id),
            ChannelId::new(100),
            EventContext::Guild(GuildId::new(200)),
            UserId::new(300),
            DirectAuthorKind::Human,
            None,
            content,
            Timestamp::from_unix_timestamp(id as i64).unwrap(),
        )
    }

    fn represented_facts(message_id: u64, user_id: u64) -> LifecycleAdmissionFacts {
        test_lifecycle_facts(
            MessageId::new(message_id),
            ChannelId::new(100),
            GuildId::new(200),
            WebhookId::new(400),
            LifecycleProvenance::Represented {
                discord_user_id: UserId::new(user_id),
                system_id: Some(Uuid::from_u128(user_id as u128)),
                member_id: Some(Uuid::from_u128(user_id as u128 + 1)),
            },
        )
    }

    fn admit_verified(
        ledger: &IngressLedger,
        facts: LifecycleAdmissionFacts,
        content: &str,
        version: i64,
    ) -> TransitionResult {
        ledger.admit_verified_create(
            facts,
            MessageId::new(10),
            ChannelId::new(100),
            EventContext::Guild(GuildId::new(200)),
            WebhookId::new(400),
            UserId::new(500),
            Some(ChannelId::new(99)),
            content,
            Timestamp::from_unix_timestamp(version).unwrap(),
        )
    }

    #[test]
    fn effective_participant_collapses_represented_transport_identity() {
        let ledger = IngressLedger::new();
        let TransitionResult::Admitted(represented) =
            admit_verified(&ledger, represented_facts(10, 700), "hello", 10)
        else {
            panic!("represented create must admit");
        };
        assert_eq!(represented.effective_user_id(), UserId::new(700));

        let direct_ledger = IngressLedger::new();
        let TransitionResult::Admitted(direct) = admit_direct(&direct_ledger, 11, "hello") else {
            panic!("direct create must admit");
        };
        assert_eq!(direct.effective_user_id(), UserId::new(300));

        let app_only_ledger = IngressLedger::new();
        let app_only_facts = test_lifecycle_facts(
            MessageId::new(10),
            ChannelId::new(100),
            GuildId::new(200),
            WebhookId::new(400),
            LifecycleProvenance::AppOnly {
                creator: UserId::new(600),
            },
        );
        let TransitionResult::Admitted(app_only) =
            admit_verified(&app_only_ledger, app_only_facts, "hello", 10)
        else {
            panic!("app-only create must admit");
        };
        assert_eq!(app_only.effective_user_id(), UserId::new(500));
    }

    #[test]
    fn duplicate_conflict_and_out_of_order_transitions_fail_closed() {
        let ledger = IngressLedger::new();
        assert!(matches!(
            admit_direct(&ledger, 10, "one"),
            TransitionResult::Admitted(_)
        ));
        assert_eq!(
            admit_direct(&ledger, 10, "one"),
            TransitionResult::Duplicate
        );
        assert_eq!(
            admit_direct(&ledger, 10, "other"),
            TransitionResult::Rejected
        );
        let context = EventContext::Guild(GuildId::new(200));
        assert!(matches!(
            ledger.transition_passive_edit(
                MessageId::new(10),
                ChannelId::new(100),
                context,
                UserId::new(300),
                "two",
                Timestamp::from_unix_timestamp(11).unwrap(),
                |_| true,
            ),
            TransitionResult::Admitted(_)
        ));
        assert_eq!(
            ledger.transition_passive_edit(
                MessageId::new(10),
                ChannelId::new(100),
                context,
                UserId::new(300),
                "old",
                Timestamp::from_unix_timestamp(9).unwrap(),
                |_| true,
            ),
            TransitionResult::Rejected
        );
        assert_eq!(
            ledger.transition_passive_edit(
                MessageId::new(10),
                ChannelId::new(100),
                context,
                UserId::new(300),
                "two",
                Timestamp::from_unix_timestamp(13).unwrap(),
                |_| true,
            ),
            TransitionResult::Duplicate
        );
        assert_eq!(
            ledger.transition_passive_edit(
                MessageId::new(10),
                ChannelId::new(100),
                context,
                UserId::new(300),
                "out of order",
                Timestamp::from_unix_timestamp(12).unwrap(),
                |_| true,
            ),
            TransitionResult::Rejected
        );
        assert_eq!(
            ledger.transition_passive_edit(
                MessageId::new(10),
                ChannelId::new(100),
                context,
                UserId::new(300),
                "same version conflict",
                Timestamp::from_unix_timestamp(13).unwrap(),
                |_| true,
            ),
            TransitionResult::Rejected
        );
        assert!(matches!(
            ledger.transition_delete(MessageId::new(10), ChannelId::new(100), context),
            TransitionResult::Admitted(_)
        ));
        assert_eq!(
            ledger.transition_delete(MessageId::new(10), ChannelId::new(100), context),
            TransitionResult::Duplicate
        );
        assert_eq!(
            admit_direct(&ledger, 10, "late"),
            TransitionResult::Rejected
        );
    }

    #[tokio::test(start_paused = true)]
    async fn active_retention_is_seven_days_and_capacity_evicts_oldest() {
        let ledger = ledger(2);
        assert!(matches!(
            admit_direct(&ledger, 10, "a"),
            TransitionResult::Admitted(_)
        ));
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(matches!(
            admit_direct(&ledger, 11, "b"),
            TransitionResult::Admitted(_)
        ));
        assert!(matches!(
            admit_direct(&ledger, 12, "c"),
            TransitionResult::Admitted(_)
        ));
        assert_eq!(
            ledger.verify(MessageId::new(10), ChannelId::new(100)),
            VerifyResult::Unknown
        );
        assert_eq!(
            admit_direct(&ledger, 10, "late"),
            TransitionResult::Rejected
        );
        assert!(matches!(
            admit_direct(&ledger, 13, "d"),
            TransitionResult::Admitted(_)
        ));
        assert_eq!(
            ledger.verify(MessageId::new(11), ChannelId::new(100)),
            VerifyResult::Unknown
        );
        assert!(matches!(
            ledger.verify(MessageId::new(12), ChannelId::new(100)),
            VerifyResult::Admitted { .. }
        ));
        tokio::time::advance(ACTIVE_RETENTION).await;
        assert_eq!(
            ledger.verify(MessageId::new(12), ChannelId::new(100)),
            VerifyResult::Expired
        );
    }

    #[test]
    fn verify_reports_deleted_only_for_admitted_deletes_in_the_claimed_channel() {
        let ledger = IngressLedger::new();
        ledger.note_admitted(MessageId::new(10), ChannelId::new(100), UserId::new(1), "a");
        ledger.transition_delete(
            MessageId::new(10),
            ChannelId::new(100),
            EventContext::DirectMessage,
        );
        ledger.transition_delete(
            MessageId::new(11),
            ChannelId::new(100),
            EventContext::DirectMessage,
        );

        assert_eq!(
            ledger.verify(MessageId::new(10), ChannelId::new(100)),
            VerifyResult::Deleted
        );
        assert_eq!(
            ledger.verify(MessageId::new(10), ChannelId::new(200)),
            VerifyResult::Unknown,
            "a deleted id claimed in another channel is not this deletion"
        );
        assert_eq!(
            ledger.verify(MessageId::new(11), ChannelId::new(100)),
            VerifyResult::Unknown,
            "a delete for a never-admitted message is not a known deletion"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn tombstone_retention_is_bounded_to_one_day() {
        let ledger = ledger(2);
        assert!(matches!(
            admit_direct(&ledger, 10, "a"),
            TransitionResult::Admitted(_)
        ));
        let context = EventContext::Guild(GuildId::new(200));
        assert!(matches!(
            ledger.transition_delete(MessageId::new(10), ChannelId::new(100), context),
            TransitionResult::Admitted(_)
        ));
        assert_eq!(
            admit_direct(&ledger, 10, "replay"),
            TransitionResult::Rejected
        );
        tokio::time::advance(TOMBSTONE_RETENTION).await;
        assert!(matches!(
            admit_direct(&ledger, 10, "new after bounded retention"),
            TransitionResult::Admitted(_)
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn lazy_cleanup_does_not_refresh_expiry_tombstone_retention() {
        let ledger = ledger(2);
        assert!(matches!(
            admit_direct(&ledger, 10, "a"),
            TransitionResult::Admitted(_)
        ));
        tokio::time::advance(ACTIVE_RETENTION + TOMBSTONE_RETENTION).await;
        assert!(matches!(
            admit_direct(&ledger, 10, "new after complete lifecycle window"),
            TransitionResult::Admitted(_)
        ));
    }

    #[test]
    fn tombstone_binding_mismatch_is_rejected_without_suppressing_later_create() {
        let ledger = IngressLedger::new();
        let guild = EventContext::Guild(GuildId::new(200));
        assert_eq!(
            ledger.transition_delete(MessageId::new(10), ChannelId::new(999), guild),
            TransitionResult::Rejected
        );
        assert!(matches!(
            admit_direct(&ledger, 10, "canonical create"),
            TransitionResult::Admitted(_)
        ));
        assert!(matches!(
            ledger.transition_delete(MessageId::new(10), ChannelId::new(100), guild),
            TransitionResult::Admitted(_)
        ));
        assert_eq!(
            ledger.admit_direct_create(
                MessageId::new(10),
                ChannelId::new(999),
                guild,
                UserId::new(300),
                DirectAuthorKind::Human,
                None,
                "conflicting create",
                Timestamp::from_unix_timestamp(20).unwrap(),
            ),
            TransitionResult::Rejected
        );
        assert_eq!(
            ledger.transition_delete(MessageId::new(10), ChannelId::new(999), guild),
            TransitionResult::Rejected
        );
        assert_eq!(
            ledger.transition_delete(MessageId::new(10), ChannelId::new(100), guild),
            TransitionResult::Duplicate
        );
    }

    /// #355: an event that can't be recorded isn't delivered, and the log says so.
    #[test]
    fn a_broken_ledger_delivers_nothing_and_says_so_for_each_event() {
        #[derive(Clone, Default)]
        struct Log(std::sync::Arc<Mutex<Vec<u8>>>);
        impl std::io::Write for Log {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(bytes);
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        let ledger = IngressLedger::new();
        std::thread::scope(|scope| {
            let broken = scope.spawn(|| {
                let _state = ledger.state.lock().unwrap();
                panic!("break the ledger's lock");
            });
            assert!(broken.join().is_err());
        });

        let log = Log::default();
        let writer = log.clone();
        crate::harness::test_support::ask_every_subscriber();
        let subscriber = tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            assert!(
                admit_direct(&ledger, 10, "text-canary")
                    .admitted()
                    .is_none()
            );
            assert!(
                admit_direct(&ledger, 11, "text-canary")
                    .admitted()
                    .is_none()
            );
            assert!(
                ledger
                    .transition_delete(
                        MessageId::new(12),
                        ChannelId::new(100),
                        EventContext::of(None),
                    )
                    .admitted()
                    .is_none()
            );
        });

        let log = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
        let receipts: Vec<&str> = log.lines().collect();
        assert_eq!(receipts.len(), 3, "{log}");
        for (receipt, id) in receipts.iter().zip([10, 11, 12]) {
            assert!(receipt.contains("ERROR"), "{log}");
            assert!(
                receipt.contains(&format!("message_id={id} channel_id=100")),
                "{log}"
            );
            assert!(receipt.contains("ledger-broken"), "{log}");
        }
        assert!(!log.contains("text-canary"), "{log}");
    }

    #[test]
    fn admission_order_exhaustion_fails_without_evicting_existing_lineage() {
        let ledger = IngressLedger::new();
        assert!(matches!(
            admit_direct(&ledger, 10, "a"),
            TransitionResult::Admitted(_)
        ));
        ledger
            .state
            .lock()
            .expect("test ledger lock")
            .next_admission_order = u64::MAX;
        assert_eq!(
            admit_direct(&ledger, 11, "b"),
            TransitionResult::Unavailable
        );
        assert!(matches!(
            ledger.verify(MessageId::new(10), ChannelId::new(100)),
            VerifyResult::Admitted { .. }
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn active_admission_survives_five_minutes_without_refresh() {
        let ledger = ledger(2);
        assert!(matches!(
            admit_direct(&ledger, 10, "a"),
            TransitionResult::Admitted(_)
        ));
        tokio::time::advance(Duration::from_secs(5 * 60 + 1)).await;
        assert!(matches!(
            ledger.verify(MessageId::new(10), ChannelId::new(100)),
            VerifyResult::Admitted { .. }
        ));
    }

    #[test]
    fn verified_actor_drift_and_transient_unavailable_cannot_rewrite_lineage() {
        let ledger = IngressLedger::new();
        assert!(matches!(
            admit_verified(&ledger, represented_facts(10, 600), "one", 10),
            TransitionResult::Admitted(_)
        ));
        assert_eq!(
            admit_verified(&ledger, represented_facts(10, 601), "one", 10),
            TransitionResult::Rejected
        );
        let webhook_drift = test_lifecycle_facts(
            MessageId::new(10),
            ChannelId::new(100),
            GuildId::new(200),
            WebhookId::new(401),
            LifecycleProvenance::Represented {
                discord_user_id: UserId::new(600),
                system_id: Some(Uuid::from_u128(600)),
                member_id: Some(Uuid::from_u128(601)),
            },
        );
        assert_eq!(
            ledger.transition_verified_edit(
                webhook_drift,
                MessageId::new(10),
                ChannelId::new(100),
                EventContext::Guild(GuildId::new(200)),
                WebhookId::new(401),
                UserId::new(500),
                "two",
                Timestamp::from_unix_timestamp(11).unwrap(),
            ),
            TransitionResult::Rejected
        );
        assert_eq!(
            ledger.transition_verified_edit(
                represented_facts(10, 601),
                MessageId::new(10),
                ChannelId::new(100),
                EventContext::Guild(GuildId::new(200)),
                WebhookId::new(400),
                UserId::new(500),
                "two",
                Timestamp::from_unix_timestamp(11).unwrap(),
            ),
            TransitionResult::Rejected
        );
        let unavailable = test_lifecycle_facts(
            MessageId::new(10),
            ChannelId::new(100),
            GuildId::new(200),
            WebhookId::new(400),
            LifecycleProvenance::Unavailable,
        );
        assert_eq!(
            ledger.transition_verified_edit(
                unavailable,
                MessageId::new(10),
                ChannelId::new(100),
                EventContext::Guild(GuildId::new(200)),
                WebhookId::new(400),
                UserId::new(500),
                "two",
                Timestamp::from_unix_timestamp(11).unwrap(),
            ),
            TransitionResult::Rejected
        );
        assert!(matches!(
            ledger.transition_verified_edit(
                represented_facts(10, 600),
                MessageId::new(10),
                ChannelId::new(100),
                EventContext::Guild(GuildId::new(200)),
                WebhookId::new(400),
                UserId::new(500),
                "two",
                Timestamp::from_unix_timestamp(11).unwrap(),
            ),
            TransitionResult::Admitted(_)
        ));
    }

    #[test]
    fn passive_edit_rechecks_policy_and_exact_binding() {
        let ledger = IngressLedger::new();
        assert!(matches!(
            admit_verified(&ledger, represented_facts(10, 600), "one", 10),
            TransitionResult::Admitted(_)
        ));
        assert_eq!(
            ledger.transition_passive_edit(
                MessageId::new(10),
                ChannelId::new(100),
                EventContext::Guild(GuildId::new(200)),
                UserId::new(500),
                "two",
                Timestamp::from_unix_timestamp(11).unwrap(),
                |lineage| {
                    matches!(
                        lineage.provenance(),
                        Some(LifecycleProvenance::Represented { discord_user_id, .. })
                            if discord_user_id.get() == 999
                    )
                },
            ),
            TransitionResult::Rejected
        );
        assert_eq!(
            ledger.transition_passive_edit(
                MessageId::new(10),
                ChannelId::new(100),
                EventContext::DirectMessage,
                UserId::new(500),
                "two",
                Timestamp::from_unix_timestamp(11).unwrap(),
                |_| true,
            ),
            TransitionResult::Rejected
        );
        assert!(matches!(
            ledger.transition_passive_edit(
                MessageId::new(10),
                ChannelId::new(100),
                EventContext::Guild(GuildId::new(200)),
                UserId::new(500),
                "two",
                Timestamp::from_unix_timestamp(11).unwrap(),
                |lineage| {
                    matches!(
                        lineage.provenance(),
                        Some(LifecycleProvenance::Represented { discord_user_id, .. })
                            if discord_user_id.get() == 600
                    )
                },
            ),
            TransitionResult::Admitted(_)
        ));
    }

    #[test]
    fn delete_batch_is_per_id_atomic_and_idempotent() {
        let ledger = IngressLedger::new();
        assert!(matches!(
            admit_direct(&ledger, 10, "a"),
            TransitionResult::Admitted(_)
        ));
        assert!(matches!(
            admit_direct(&ledger, 11, "b"),
            TransitionResult::Admitted(_)
        ));
        let context = EventContext::Guild(GuildId::new(200));
        let first: Vec<_> = [10, 99, 11]
            .into_iter()
            .map(|id| ledger.transition_delete(MessageId::new(id), ChannelId::new(100), context))
            .collect();
        assert!(matches!(first[0], TransitionResult::Admitted(_)));
        assert_eq!(first[1], TransitionResult::Rejected);
        assert!(matches!(first[2], TransitionResult::Admitted(_)));
        assert_eq!(
            ledger.transition_delete(MessageId::new(10), ChannelId::new(100), context),
            TransitionResult::Duplicate
        );
        assert_eq!(
            admit_direct(&ledger, 99, "late create"),
            TransitionResult::Rejected
        );
    }

    #[test]
    fn distinct_original_and_repost_ids_never_correlate() {
        let ledger = IngressLedger::new();
        assert!(matches!(
            admit_verified(
                &ledger,
                test_lifecycle_facts(
                    MessageId::new(10),
                    ChannelId::new(100),
                    GuildId::new(200),
                    WebhookId::new(400),
                    LifecycleProvenance::AppOnly {
                        creator: UserId::new(600),
                    },
                ),
                "original",
                10,
            ),
            TransitionResult::Admitted(_)
        ));
        assert!(matches!(
            ledger.admit_verified_create(
                test_lifecycle_facts(
                    MessageId::new(11),
                    ChannelId::new(100),
                    GuildId::new(200),
                    WebhookId::new(400),
                    LifecycleProvenance::AppOnly {
                        creator: UserId::new(600),
                    },
                ),
                MessageId::new(11),
                ChannelId::new(100),
                EventContext::Guild(GuildId::new(200)),
                WebhookId::new(400),
                UserId::new(500),
                None,
                "repost",
                Timestamp::from_unix_timestamp(11).unwrap(),
            ),
            TransitionResult::Admitted(_)
        ));
        assert!(matches!(
            ledger.transition_delete(
                MessageId::new(10),
                ChannelId::new(100),
                EventContext::Guild(GuildId::new(200)),
            ),
            TransitionResult::Admitted(_)
        ));
        assert!(matches!(
            ledger.verify(MessageId::new(11), ChannelId::new(100)),
            VerifyResult::Admitted { .. }
        ));
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        #[test]
        fn verified_create_rejects_every_single_coordinate_mutation(
            dimension in 0u8..5,
            message in 1u64..u64::MAX,
            channel in 1u64..u64::MAX,
            guild in 1u64..u64::MAX,
            webhook in 1u64..u64::MAX,
        ) {
            let alternate = |value: u64| if value == u64::MAX { 1 } else { value + 1 };
            let facts = test_lifecycle_facts(
                MessageId::new(message),
                ChannelId::new(channel),
                GuildId::new(guild),
                WebhookId::new(webhook),
                LifecycleProvenance::AppOnly { creator: UserId::new(600) },
            );
            let raw_message = MessageId::new(if dimension == 0 { alternate(message) } else { message });
            let raw_channel = ChannelId::new(if dimension == 1 { alternate(channel) } else { channel });
            let raw_context = if dimension == 3 {
                EventContext::DirectMessage
            } else {
                EventContext::Guild(GuildId::new(
                    if dimension == 2 { alternate(guild) } else { guild },
                ))
            };
            let raw_webhook = WebhookId::new(if dimension == 4 { alternate(webhook) } else { webhook });

            prop_assert!(matches!(
                IngressLedger::new().admit_verified_create(
                    facts,
                    raw_message,
                    raw_channel,
                    raw_context,
                    raw_webhook,
                    UserId::new(500),
                    None,
                    "content",
                    Timestamp::from_unix_timestamp(1).unwrap(),
                ),
                TransitionResult::Rejected
            ));
        }

        #[test]
        fn arbitrary_lifecycle_sequences_never_admit_passive_without_matching_active(
            operations in proptest::collection::vec(
                (0u8..5, 1u64..8, any::<bool>(), any::<bool>(), 1i64..40, any::<bool>()),
                1..100,
            )
        ) {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .start_paused(true)
                .build()
                .expect("paused test runtime");
            let _paused_time = runtime.enter();
            let ledger = ledger(3);
            for (kind, id, alternate_channel, dm, version, alternate_content) in operations {
                let channel = ChannelId::new(if alternate_channel { 101 } else { 100 });
                let context = if dm {
                    EventContext::DirectMessage
                } else {
                    EventContext::Guild(GuildId::new(200))
                };
                let content = if alternate_content { "alternate" } else { "content" };
                match kind {
                    0 => {
                        let _ = ledger.admit_direct_create(
                            MessageId::new(id), channel, context, UserId::new(300),
                            DirectAuthorKind::Human, None, content,
                            Timestamp::from_unix_timestamp(version).unwrap(),
                        );
                    }
                    1 | 2 => {
                        let had_matching_active = ledger.state.lock().is_ok_and(|state| {
                            state.active.get(&MessageId::new(id)).is_some_and(|record| {
                                record.binding == Binding { channel_id: channel, context }
                                    && record.actor_id == UserId::new(300)
                            })
                        });
                        let result = ledger.transition_passive_edit(
                            MessageId::new(id), channel, context, UserId::new(300), content,
                            Timestamp::from_unix_timestamp(version).unwrap(), |_| true,
                        );
                        if matches!(result, TransitionResult::Admitted(_)) {
                            prop_assert!(had_matching_active);
                        }
                    }
                    3 => {
                        let had_matching_active = ledger.state.lock().is_ok_and(|state| {
                            state.active.get(&MessageId::new(id)).is_some_and(|record| {
                                record.binding == Binding { channel_id: channel, context }
                            })
                        });
                        let result = ledger.transition_delete(MessageId::new(id), channel, context);
                        if matches!(result, TransitionResult::Admitted(_)) {
                            prop_assert!(had_matching_active);
                            let was_removed = ledger.state.lock().is_ok_and(|state| {
                                !state.active.contains_key(&MessageId::new(id))
                            });
                            prop_assert!(was_removed);
                        }
                    }
                    _ => {
                        runtime.block_on(tokio::time::advance(if alternate_content {
                            ACTIVE_RETENTION + TOMBSTONE_RETENTION
                        } else {
                            Duration::from_secs(5 * 60 + 1)
                        }));
                    }
                }
                let bounds_hold = ledger.state.lock().is_ok_and(|state| {
                    state.active.len() <= 3
                        && state.tombstones.len() <= 2
                        && state.active.keys().all(|id| !state.tombstones.contains_key(id))
                });
                prop_assert!(bounds_hold);
            }
        }
    }
}
