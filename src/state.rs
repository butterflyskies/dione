use crate::{discord::ids::Snowflake, recent_map::RecentMap, remembered::Remembered};
use camino::Utf8Path;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serenity::{
    http::Http,
    model::id::{ChannelId, MessageId, UserId, WebhookId},
};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::RwLock;

// ── Types ─────────────────────────────────────────────────────────────────────

/// A pending permission relay request waiting for admin response.
pub struct PendingPermission {
    pub request_id: String,
    pub channel_id: ChannelId,
    pub created_at: DateTime<Utc>,
}

/// A DM channel and the person it is with, as `dm-channels.json` keeps it.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct DmChannel {
    channel_id: ChannelId,
    user_id: UserId,
}

/// Shared runtime state accessed by both MCP and Discord tasks.
pub struct SharedState {
    /// Recently sent Discord message IDs used for reply-to-bot detection.
    pub recent_sent_ids: BTreeSet<u64>,
    /// DM channel IDs seen since this process started, for O(1) outbound gate
    /// checks.
    pub dm_channel_ids: HashSet<u64>,
    /// DM channels kept across restarts, each with the person it is with. The
    /// access rules may have changed since one was recorded, so an entry alone
    /// is not permission: the outbound gate also checks that person against
    /// the current config.
    pub(crate) remembered_dms: HashMap<ChannelId, UserId>,
    /// The file behind `remembered_dms`. `None` keeps nothing across restarts.
    dm_record: Option<Arc<Remembered<DmChannel>>>,
    /// Pending permission relay requests keyed by Discord message ID.
    pub pending_permissions: BTreeMap<u64, PendingPermission>,
    /// Message IDs confirmed not authored by the bot (negative cache for reaction lookups).
    pub non_bot_message_ids: BTreeSet<u64>,
    /// Cache of user ID → username, populated from message events.
    pub user_names: BTreeMap<u64, String>,
    /// Cache of thread channel ID → parent channel ID. Populated when we
    /// encounter messages in threads and look up the parent via the Discord API.
    /// `None` means the channel was looked up and confirmed **not** to be a thread
    /// (negative cache), avoiding repeated HTTP calls.
    pub thread_parents: BTreeMap<u64, Option<u64>>,
    /// Cache of webhook ID → the Discord user ID of the bot that created it.
    /// It stores an observed fact, not a classification verdict, so provider
    /// semantics are re-derived at use time under current policy (P3 —
    /// webhook cache stores facts). The oldest insertion is evicted first,
    /// regardless of key value.
    webhook_creators: RecentMap<u64, u64>,
}

/// Thread-safe shared state handle.
pub type State = Arc<RwLock<SharedState>>;

/// Maximum recent-sent-ID entries kept in memory.
const SENT_IDS_CAP: usize = 200;

const DM_RECORD_FILE: &str = "dm-channels.json";
/// The most DM channels kept across restarts.
const DM_RECORD_CAP: usize = 4096;

const THREAD_CACHE_CAP: usize = 200;
const WEBHOOK_CACHE_CAP: usize = 200;
const WEBHOOK_CREATOR_TTL: Duration = Duration::from_secs(300);

// ── Implementation ────────────────────────────────────────────────────────────

impl SharedState {
    /// Creates a new, empty shared state.
    pub fn new() -> Self {
        Self {
            recent_sent_ids: BTreeSet::new(),
            dm_channel_ids: HashSet::new(),
            remembered_dms: HashMap::new(),
            dm_record: None,
            pending_permissions: BTreeMap::new(),
            non_bot_message_ids: BTreeSet::new(),
            user_names: BTreeMap::new(),
            thread_parents: BTreeMap::new(),
            webhook_creators: RecentMap::new(Some(WEBHOOK_CACHE_CAP), Some(WEBHOOK_CREATOR_TTL)),
        }
    }

    /// Records a known DM channel for the outbound gate.
    pub fn record_dm_channel(&mut self, channel_id: u64) {
        self.dm_channel_ids.insert(channel_id);
    }

    /// Whether `channel_id` is a DM channel, from this process or an earlier
    /// one. This is not permission to use it: see `OutboundGate::allows`.
    pub(crate) fn is_dm_channel(&self, channel_id: ChannelId) -> bool {
        self.dm_channel_ids.contains(&channel_id.get())
            || self.remembered_dms.contains_key(&channel_id)
    }

    /// The person a remembered DM channel is with.
    pub(crate) fn remembered_dm_person(&self, channel_id: u64) -> Option<UserId> {
        let channel_id = Snowflake::new(channel_id)?.channel();
        self.remembered_dms.get(&channel_id).copied()
    }

    /// Records a sent message ID and auto-prunes if the set exceeds `cap`.
    ///
    /// **Contract — authenticated ids only.** Only ids proven bot-authored may
    /// be recorded: a Discord send-response id, or an id whose `author.id` a
    /// `get_message` confirmed equals the bot. Never a claimed/inbound author
    /// field. `is_own_send` and the phantom-canary own-send exemption trust this
    /// set as *proof* of own authorship — an unauthenticated id recorded here
    /// would let a spoof claiming our identity borrow the exemption.
    pub fn note_sent(&mut self, id: u64) {
        self.recent_sent_ids.insert(id);
        self.prune_sent_ids(SENT_IDS_CAP);
    }

    /// Returns whether `id` is a recently sent bot-authored message.
    ///
    /// `recent_sent_ids` is populated only from the message IDs Discord returns
    /// for our own sends (and permission-prompt DMs), plus reaction-target
    /// lookups that confirmed `author.id == bot_id` — never from a claimed
    /// author field (see `note_sent`'s contract). It is therefore an
    /// *authenticated* own-authorship signal, safe for the phantom-canary
    /// own-send exemption: a spoofed inbound claiming our identity never passed
    /// through a send path, so its id is never present here.
    ///
    /// The check is by message id only, not `(channel, id)` — an own-send id is
    /// globally unique, so the channel is not needed to authenticate authorship.
    ///
    /// This set is in-memory and capped (`SENT_IDS_CAP`). Eviction past the cap,
    /// and a process restart (which empties it), only weaken the exemption
    /// toward a false phantom alert on an *old* own message — never toward
    /// admitting a spoof. Fully eliminating that residual would need an
    /// authenticated fallback (fetch the target, exempt iff `author.id ==
    /// bot_id`); see SCOPE-334.md.
    pub fn is_own_send(&self, id: u64) -> bool {
        self.recent_sent_ids.contains(&id)
    }

    /// Records a message ID confirmed not authored by the bot.
    pub fn note_non_bot(&mut self, id: u64) {
        self.non_bot_message_ids.insert(id);
        prune_oldest(&mut self.non_bot_message_ids, SENT_IDS_CAP);
    }

    /// Keeps only the most recent `cap` entries by ID value.
    ///
    /// Snowflake IDs are monotonically increasing, so higher values are newer.
    pub fn prune_sent_ids(&mut self, cap: usize) {
        prune_oldest(&mut self.recent_sent_ids, cap);
    }

    /// Records a thread → parent channel mapping for gate and notification lookups.
    ///
    /// Pass `Some(parent_id)` for confirmed threads, or `None` to negatively
    /// cache a channel that is not a thread (avoids repeated HTTP lookups).
    pub fn record_thread_parent(&mut self, thread_id: u64, parent_id: Option<u64>) {
        self.thread_parents.insert(thread_id, parent_id);
        // Prune if over cap — BTreeMap with snowflake keys evicts oldest first,
        // but never the thread just recorded: the caller is about to use it.
        while self.thread_parents.len() > THREAD_CACHE_CAP {
            let oldest = self
                .thread_parents
                .keys()
                .copied()
                .find(|&id| id != thread_id);
            let Some(oldest) = oldest else {
                break;
            };
            self.thread_parents.remove(&oldest);
        }
    }

    /// Caches a user ID → username mapping, pruning if over cap.
    ///
    /// BTreeMap with snowflake keys evicts oldest (smallest) ID first.
    pub fn cache_username(&mut self, user_id: u64, name: String) {
        self.user_names.insert(user_id, name);
        while self.user_names.len() > SENT_IDS_CAP {
            if let Some(&oldest) = self.user_names.keys().next() {
                self.user_names.remove(&oldest);
            } else {
                break;
            }
        }
    }

    /// Caches observed webhook creator facts (not a classification verdict).
    /// FIFO eviction: oldest insertion is evicted first, regardless of key value.
    fn record_webhook_creator(&mut self, webhook_id: u64, creator_bot_id: u64, now: Instant) {
        self.webhook_creators
            .insert(webhook_id, creator_bot_id, now);
    }

    /// Returns a fresh observed creator fact, physically removing stale facts.
    fn cached_webhook_creator(&mut self, webhook_id: u64, now: Instant) -> Option<u64> {
        self.webhook_creators.get(&webhook_id, now).copied()
    }

    /// Removes all pending permission entries matching a `request_id` and
    /// returns the `(ChannelId, MessageId)` pairs of removed siblings so
    /// callers can clean up the corresponding Discord messages.
    ///
    /// The removed message IDs are also re-recorded as bot-sent: callers
    /// delete these messages immediately after removal, and marking them here
    /// guarantees the resulting gateway `message_delete` events are suppressed
    /// even if the original send-time entry was evicted from the capped
    /// `recent_sent_ids` set in the meantime.
    pub fn remove_permissions_by_request_id(
        &mut self,
        request_id: &str,
    ) -> Vec<(ChannelId, MessageId)> {
        let mut removed = Vec::new();
        self.pending_permissions.retain(|&msg_id, p| {
            if p.request_id == request_id {
                removed.push((p.channel_id, MessageId::new(msg_id)));
                false
            } else {
                true
            }
        });
        for &(_, msg_id) in &removed {
            self.note_sent(msg_id.get());
        }
        removed
    }
}

/// Returns a fresh Discord-observed webhook creator fact.
///
/// Callers can request an observation but cannot seed creator facts. Only a
/// successful Discord lookup publishes a positive fact into the bounded cache.
pub(crate) async fn observe_webhook_creator(
    http: &Http,
    state: &State,
    webhook_id: WebhookId,
) -> Option<u64> {
    if let Some(creator_bot_id) = state
        .write()
        .await
        .cached_webhook_creator(webhook_id.get(), Instant::now())
    {
        return Some(creator_bot_id);
    }

    let webhook = match http.get_webhook(webhook_id).await {
        Ok(webhook) => webhook,
        Err(error) => {
            tracing::debug!(
                webhook_id = webhook_id.get(),
                %error,
                "failed to obtain Discord webhook creator facts"
            );
            return None;
        }
    };
    let creator_bot_id = webhook.user.as_ref().map(|user| user.id.get())?;
    state
        .write()
        .await
        .record_webhook_creator(webhook_id.get(), creator_bot_id, Instant::now());
    Some(creator_bot_id)
}

fn prune_oldest(set: &mut BTreeSet<u64>, cap: usize) {
    while set.len() > cap {
        if let Some(&oldest) = set.iter().next() {
            set.remove(&oldest);
        } else {
            break;
        }
    }
}

impl Default for SharedState {
    fn default() -> Self {
        Self::new()
    }
}

/// Creates a new `State` handle wrapping a fresh `SharedState`.
pub fn new_state() -> State {
    Arc::new(RwLock::new(SharedState::new()))
}

/// Creates the state for a starting process, with the DM channels that earlier
/// processes recorded in `state_dir`. A record that can't be read is logged,
/// and the next new DM channel replaces it.
pub(crate) async fn restored_state(state_dir: &Utf8Path) -> State {
    let path = state_dir.join(DM_RECORD_FILE);
    let record = match Remembered::<DmChannel>::load_file(path.clone(), DM_RECORD_CAP).await {
        Ok(record) => record,
        Err(error) => {
            tracing::warn!(%path, %error, "failed to load known DM channels, starting empty");
            Remembered::empty(path, DM_RECORD_CAP)
        }
    };
    let mut state = SharedState::new();
    state.remembered_dms = record
        .entries()
        .into_iter()
        .map(|dm| (dm.channel_id, dm.user_id))
        .collect();
    state.dm_record = Some(Arc::new(record));
    Arc::new(RwLock::new(state))
}

/// Records the DM channel with `user_id` for the outbound gate, and keeps it
/// across restarts. A failed write is logged, and the channel stays usable
/// until this process ends.
pub(crate) async fn remember_dm_channel(state: &State, channel_id: ChannelId, user_id: UserId) {
    let record = {
        let mut state = state.write().await;
        state.record_dm_channel(channel_id.get());
        if state.remembered_dms.get(&channel_id) == Some(&user_id) {
            return;
        }
        state.dm_record.clone()
    };
    let Some(record) = record else {
        return;
    };
    let dm = DmChannel {
        channel_id,
        user_id,
    };
    if let Err(error) = record.record(dm).await {
        tracing::warn!(%channel_id, %error, "failed to keep a DM channel across restarts");
        return;
    }
    state
        .write()
        .await
        .remembered_dms
        .insert(channel_id, user_id);
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    /// A damaged record, or one with an impossible id, doesn't stop Dione. It
    /// starts with no remembered DMs, and the next DM writes a good record.
    #[tokio::test]
    async fn an_unreadable_dm_record_starts_empty_and_is_replaced() {
        for stored in [
            r#"[{"channel_id":"900","user"#,
            r#"[{"channel_id":"0","user_id":"11"}]"#,
        ] {
            let dir = tempfile::tempdir().unwrap();
            let state_dir = Utf8Path::from_path(dir.path()).unwrap();
            std::fs::write(state_dir.join(DM_RECORD_FILE), stored).unwrap();

            let state = restored_state(state_dir).await;
            assert!(state.read().await.remembered_dms.is_empty(), "{stored}");
            remember_dm_channel(&state, ChannelId::new(901), UserId::new(12)).await;

            let restarted = restored_state(state_dir).await;
            let restarted = restarted.read().await;
            assert_eq!(restarted.remembered_dm_person(901), Some(UserId::new(12)));
            assert_eq!(restarted.remembered_dm_person(900), None);
        }
    }

    #[test]
    fn test_prune_sent_ids() {
        let mut state = SharedState::new();
        for i in 0u64..10 {
            state.recent_sent_ids.insert(i);
        }
        state.prune_sent_ids(5);
        assert_eq!(state.recent_sent_ids.len(), 5);
        // Should keep the 5 largest (newest) IDs: 5,6,7,8,9.
        assert_eq!(
            state.recent_sent_ids.iter().copied().collect::<Vec<_>>(),
            vec![5, 6, 7, 8, 9]
        );
    }

    #[test]
    fn test_note_sent_auto_prunes() {
        let mut state = SharedState::new();
        for i in 0u64..=(SENT_IDS_CAP as u64 + 10) {
            state.note_sent(i);
        }
        assert!(
            state.recent_sent_ids.len() <= SENT_IDS_CAP,
            "sent IDs exceeded cap: {}",
            state.recent_sent_ids.len()
        );
    }

    #[test]
    fn is_own_send_reads_only_recorded_ids() {
        // Guards the phantom-canary own-send exemption: is_own_send must be a
        // real lookup, not a constant. A mutation to `true` fails the first and
        // last asserts; a mutation to `false` fails the middle one.
        let mut state = SharedState::new();
        assert!(
            !state.is_own_send(500),
            "unrecorded id must not read as own"
        );
        state.note_sent(500);
        assert!(state.is_own_send(500), "a recorded send must read as own");
        assert!(
            !state.is_own_send(501),
            "an unrelated id must not read as own"
        );
    }

    #[test]
    fn test_record_thread_parent_prunes_at_cap() {
        let mut state = SharedState::new();
        // Insert 210 entries — all positive (Some).
        for i in 0u64..210 {
            state.record_thread_parent(i, Some(i + 1000));
        }
        assert!(
            state.thread_parents.len() <= THREAD_CACHE_CAP,
            "thread_parents exceeded cap: {}",
            state.thread_parents.len()
        );
        // The oldest (lowest) IDs should have been evicted.
        assert!(
            !state.thread_parents.contains_key(&0),
            "oldest entry (0) should be evicted"
        );
        assert!(
            !state.thread_parents.contains_key(&9),
            "oldest entry (9) should be evicted"
        );
        // Newest entries should still be present.
        assert!(
            state.thread_parents.contains_key(&209),
            "newest entry (209) should be retained"
        );
    }

    #[test]
    fn an_old_thread_recorded_in_a_full_cache_is_kept() {
        let mut state = SharedState::new();
        for id in 1_000..1_000 + THREAD_CACHE_CAP as u64 {
            state.record_thread_parent(id, Some(1));
        }
        state.record_thread_parent(7, Some(42));
        assert_eq!(state.thread_parents.get(&7), Some(&Some(42)));
        assert_eq!(state.thread_parents.len(), THREAD_CACHE_CAP);
        assert!(!state.thread_parents.contains_key(&1_000));
    }

    #[test]
    fn test_record_thread_parent_prunes_negative_cache_entries() {
        let mut state = SharedState::new();
        // Insert 210 entries — all negative (None), simulating channels confirmed not-threads.
        for i in 0u64..210 {
            state.record_thread_parent(i, None);
        }
        assert!(
            state.thread_parents.len() <= THREAD_CACHE_CAP,
            "thread_parents exceeded cap with negative entries: {}",
            state.thread_parents.len()
        );
        // Oldest negative entries should be evicted just like positive ones.
        assert!(
            !state.thread_parents.contains_key(&0),
            "oldest negative entry (0) should be evicted"
        );
        // Newest entries should still be present.
        assert!(
            state.thread_parents.contains_key(&209),
            "newest negative entry (209) should be retained"
        );
    }

    #[test]
    fn test_remove_permissions_by_request_id() {
        let mut state = SharedState::new();

        let now = Utc::now();
        // Two messages for the same request_id (multi-admin scenario).
        state.pending_permissions.insert(
            5001,
            PendingPermission {
                request_id: "shared-req".to_string(),
                channel_id: ChannelId::new(9001),
                created_at: now,
            },
        );
        state.pending_permissions.insert(
            5002,
            PendingPermission {
                request_id: "shared-req".to_string(),
                channel_id: ChannelId::new(9002),
                created_at: now,
            },
        );
        // Unrelated request should survive.
        state.pending_permissions.insert(
            5003,
            PendingPermission {
                request_id: "other-req".to_string(),
                channel_id: ChannelId::new(9003),
                created_at: now,
            },
        );

        let removed = state.remove_permissions_by_request_id("shared-req");

        assert_eq!(
            removed.len(),
            2,
            "both entries for shared-req should be removed"
        );
        assert_eq!(
            state.pending_permissions.len(),
            1,
            "unrelated entry should survive"
        );
        assert!(state.pending_permissions.contains_key(&5003));
    }

    /// Removing pending permissions marks the removed message IDs as
    /// bot-sent, so the cleanup deletions that follow are suppressed by the
    /// message_delete handler instead of being delivered via MCP.
    #[test]
    fn test_remove_permissions_marks_removed_ids_as_sent() {
        let mut state = SharedState::new();

        let now = Utc::now();
        for (msg_id, chan_id) in [(5001u64, 9001u64), (5002, 9002)] {
            state.pending_permissions.insert(
                msg_id,
                PendingPermission {
                    request_id: "shared-req".to_string(),
                    channel_id: ChannelId::new(chan_id),
                    created_at: now,
                },
            );
        }
        state.pending_permissions.insert(
            5003,
            PendingPermission {
                request_id: "other-req".to_string(),
                channel_id: ChannelId::new(9003),
                created_at: now,
            },
        );

        state.remove_permissions_by_request_id("shared-req");

        assert!(
            state.recent_sent_ids.contains(&5001),
            "removed prompt 5001 should be marked sent for delete suppression"
        );
        assert!(
            state.recent_sent_ids.contains(&5002),
            "removed sibling 5002 should be marked sent for delete suppression"
        );
        assert!(
            !state.recent_sent_ids.contains(&5003),
            "unrelated pending entry must not be marked sent"
        );
    }

    #[test]
    fn test_record_webhook_creator() {
        let mut state = SharedState::new();
        let now = Instant::now();
        state.record_webhook_creator(100, 466_378_653_216_014_359, now);
        assert_eq!(
            state.cached_webhook_creator(100, now),
            Some(466_378_653_216_014_359)
        );
        assert_eq!(state.cached_webhook_creator(300, now), None);
    }

    #[test]
    fn test_webhook_creator_cache_prunes() {
        let mut state = SharedState::new();
        let now = Instant::now();
        for i in 0u64..210 {
            state.record_webhook_creator(i, i + 1, now);
        }
        assert!(
            state.webhook_creators.len() <= 200,
            "webhook_creators exceeded cap: {}",
            state.webhook_creators.len()
        );
    }

    #[test]
    fn webhook_creator_cache_physically_removes_expired_facts() {
        let mut state = SharedState::new();
        let now = Instant::now();
        state.record_webhook_creator(100, 200, now);

        assert_eq!(
            state.cached_webhook_creator(100, now + WEBHOOK_CREATOR_TTL),
            None
        );
        assert_eq!(state.webhook_creators.len(), 0);
    }
}
