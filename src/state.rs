use crate::{
    discord::{ids::Snowflake, webhook_fault::WebhookFault},
    permissions::Shown,
    recent_map::RecentMap,
    remembered::Remembered,
};
use camino::Utf8Path;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serenity::{
    http::Http,
    model::id::{ChannelId, GuildId, MessageId, UserId, WebhookId},
};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet, btree_map::Entry},
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::RwLock;
use uuid::Uuid;

// ── Types ─────────────────────────────────────────────────────────────────────

/// A pending permission relay request waiting for admin response.
pub struct PendingPermission {
    /// The prompts posted so far, one per admin.
    pub prompts: Vec<(ChannelId, MessageId)>,
    pub created_at: DateTime<Utc>,
    /// Decides whether a click on Allow counts.
    pub(crate) shown: Shown,
}

/// Why a click didn't take a permission request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NotTaken {
    /// It was answered already.
    NotPending,
    /// Allow has to be given in the terminal, for this reason. The request is
    /// still pending.
    AllowRefused(&'static str),
}

/// Whether the bot wrote a message that a tool is about to act on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum OwnAuthorship {
    /// This process sent it.
    Recorded,
    /// Not on record, for example because it was sent before a restart (#486).
    /// It is the bot's own if Discord names this user as its author.
    IfWrittenBy(UserId),
    /// Not on record, and the gateway hasn't said yet who the bot is.
    Unknown,
}

/// A DM channel and the person it is with, as `dm-channels.json` keeps it.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct DmChannel {
    channel_id: ChannelId,
    user_id: UserId,
}

/// A bot that `access.allow_from` keeps out of a configured channel.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) struct BlockedBot {
    pub(crate) bot_user_id: UserId,
    /// The channel whose `[[channels]]` entry applies: for a thread, its parent.
    pub(crate) config_channel_id: ChannelId,
    /// Whether that entry's own `allow_from` keeps the bot out as well.
    pub(crate) channel_blocks_too: bool,
}

/// Shared runtime state accessed by both MCP and Discord tasks.
pub struct SharedState {
    /// Recently sent Discord message IDs used for reply-to-bot detection.
    pub recent_sent_ids: BTreeSet<u64>,
    /// The bot's own user ID, once the gateway is ready.
    own_bot: Option<UserId>,
    /// DM channel IDs seen since this process started, for O(1) outbound gate
    /// checks.
    ///
    /// It has no count limit on purpose (#1003): dropping an entry could refuse
    /// a reply to that person. Only a DM that the config delivers, or one Dione
    /// sent, adds an ID, so strangers can't make it grow.
    pub dm_channel_ids: HashSet<u64>,
    /// DM channels kept across restarts, each with the person it is with. The
    /// access rules may have changed since one was recorded, so an entry alone
    /// is not permission: the outbound gate also checks that person against
    /// the current config.
    pub(crate) remembered_dms: HashMap<ChannelId, UserId>,
    /// The file behind `remembered_dms`. `None` keeps nothing across restarts.
    dm_record: Option<Arc<Remembered<DmChannel>>>,
    /// Pending permission relay requests keyed by request ID.
    pub pending_permissions: BTreeMap<String, PendingPermission>,
    /// Marks this process's permission buttons. Processes that share a bot
    /// token also share its clicks, and only one of them holds the request.
    permission_relay_id: String,
    /// Message IDs confirmed not authored by the bot (negative cache for reaction lookups).
    pub non_bot_message_ids: BTreeSet<u64>,
    /// Cache of user ID → username, populated from message events.
    pub user_names: BTreeMap<u64, String>,
    /// Cache of thread channel ID → parent channel ID. Populated when we
    /// encounter messages in threads and look up the parent via the Discord API.
    /// `None` means the channel was looked up and confirmed **not** to be a thread
    /// (negative cache), avoiding repeated HTTP calls.
    pub thread_parents: BTreeMap<u64, Option<u64>>,
    /// The server of each channel and open thread, as Discord lists them when
    /// Dione connects. A channel never moves to another server.
    channel_servers: HashMap<ChannelId, GuildId>,
    /// Whether each thread was started from a message in its parent channel.
    thread_starters: RecentMap<ChannelId, bool>,
    /// Threads whose starter Discord couldn't say a moment ago. Saves requests
    /// only, so that an outage doesn't hold up every message.
    unanswered_starters: RecentMap<ChannelId, ()>,
    /// Channels Discord just said are gone or hidden from the bot. Saves
    /// requests in a search over all configured channels: it never decides
    /// access.
    hidden_channels: RecentMap<ChannelId, ()>,
    /// Cache of webhook ID → the Discord user ID of the bot that created it.
    /// It stores an observed fact, not a classification verdict, so provider
    /// semantics are re-derived at use time under current policy (P3 —
    /// webhook cache stores facts). The oldest insertion is evicted first,
    /// regardless of key value.
    webhook_creators: RecentMap<u64, u64>,
    /// Creator lookups Discord refused a moment ago. Saves requests only: it
    /// never decides access.
    refused_webhooks: RecentMap<u64, WebhookFault>,
    /// Webhook faults the log has already warned about.
    warned_webhooks: RecentMap<(u64, WebhookFault), ()>,
    /// Blocked bots the log has already warned about.
    warned_bots: RecentMap<BlockedBot, ()>,
}

/// Thread-safe shared state handle.
pub type State = Arc<RwLock<SharedState>>;

/// Maximum recent-sent-ID entries kept in memory.
const SENT_IDS_CAP: usize = 200;

const DM_RECORD_FILE: &str = "dm-channels.json";
/// The most DM channels kept across restarts.
const DM_RECORD_CAP: usize = 4096;

const THREAD_CACHE_CAP: usize = 200;
const UNANSWERED_STARTER_TTL: Duration = Duration::from_secs(60);
/// Also how long a search can miss a channel the bot has just been let into.
const HIDDEN_CHANNEL_TTL: Duration = Duration::from_secs(60);
const WEBHOOK_CACHE_CAP: usize = 200;
const WEBHOOK_CREATOR_TTL: Duration = Duration::from_secs(300);
/// Also how long a newly granted Manage Webhooks can take to work.
const REFUSED_WEBHOOK_TTL: Duration = Duration::from_secs(60);
const WARNED_WEBHOOKS_CAP: usize = 1_000;
const WARNED_BOTS_CAP: usize = 1_000;

// ── Implementation ────────────────────────────────────────────────────────────

impl SharedState {
    /// Creates a new, empty shared state.
    pub fn new() -> Self {
        Self {
            recent_sent_ids: BTreeSet::new(),
            own_bot: None,
            dm_channel_ids: HashSet::new(),
            remembered_dms: HashMap::new(),
            dm_record: None,
            pending_permissions: BTreeMap::new(),
            permission_relay_id: Uuid::new_v4().simple().to_string(),
            non_bot_message_ids: BTreeSet::new(),
            user_names: BTreeMap::new(),
            thread_parents: BTreeMap::new(),
            channel_servers: HashMap::new(),
            thread_starters: RecentMap::new(Some(THREAD_CACHE_CAP), None),
            unanswered_starters: RecentMap::new(
                Some(THREAD_CACHE_CAP),
                Some(UNANSWERED_STARTER_TTL),
            ),
            hidden_channels: RecentMap::new(Some(THREAD_CACHE_CAP), Some(HIDDEN_CHANNEL_TTL)),
            webhook_creators: RecentMap::new(Some(WEBHOOK_CACHE_CAP), Some(WEBHOOK_CREATOR_TTL)),
            refused_webhooks: RecentMap::new(Some(WEBHOOK_CACHE_CAP), Some(REFUSED_WEBHOOK_TTL)),
            warned_webhooks: RecentMap::new(Some(WARNED_WEBHOOKS_CAP), None),
            warned_bots: RecentMap::new(Some(WARNED_BOTS_CAP), None),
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
    /// This set is in-memory and capped (`SENT_IDS_CAP`), so it forgets old
    /// messages, and a restart empties it. Target checks use
    /// `own_authorship`, which also covers those.
    pub fn is_own_send(&self, id: u64) -> bool {
        self.recent_sent_ids.contains(&id)
    }

    /// Records the bot's own user ID, as learned from the gateway's Ready event.
    pub(crate) fn set_own_bot(&mut self, id: UserId) {
        self.own_bot = Some(id);
    }

    /// What this process knows about whether the bot wrote message `id`.
    pub(crate) fn own_authorship(&self, id: MessageId) -> OwnAuthorship {
        if self.is_own_send(id.get()) {
            OwnAuthorship::Recorded
        } else {
            self.own_bot
                .map_or(OwnAuthorship::Unknown, OwnAuthorship::IfWrittenBy)
        }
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

    /// Records the channels and threads Discord lists for a server.
    pub(crate) fn record_server(
        &mut self,
        server: GuildId,
        channels: impl IntoIterator<Item = ChannelId>,
    ) {
        self.channel_servers
            .extend(channels.into_iter().map(|channel| (channel, server)));
    }

    /// Whether `channel` is known to belong to another server than `server`.
    pub(crate) fn in_another_server(&self, channel: ChannelId, server: GuildId) -> bool {
        self.channel_servers
            .get(&channel)
            .is_some_and(|&known| known != server)
    }

    /// Whether Discord said a moment ago that `channel` is gone or hidden.
    pub(crate) fn channel_hidden(&mut self, channel: ChannelId, now: Instant) -> bool {
        self.hidden_channels.get(&channel, now).is_some()
    }

    /// Records that Discord said `channel` is gone or hidden from the bot.
    pub(crate) fn record_hidden_channel(&mut self, channel: ChannelId, now: Instant) {
        self.hidden_channels.insert(channel, (), now);
    }

    /// Whether a thread was started from a message, or `None` when Discord has
    /// to be asked. Just after a failed look-up it reads as not started from one.
    pub(crate) fn thread_starter(&mut self, thread: ChannelId, now: Instant) -> Option<bool> {
        if let Some(known) = self.thread_starters.get(&thread, now) {
            return Some(*known);
        }
        self.unanswered_starters.get(&thread, now).map(|&()| false)
    }

    /// Records whether a thread was started from a message, or with `None`
    /// that the look-up failed.
    pub(crate) fn record_thread_starter(
        &mut self,
        thread: ChannelId,
        from_message: Option<bool>,
        now: Instant,
    ) {
        match from_message {
            Some(known) => self.thread_starters.insert(thread, known, now),
            None => self.unanswered_starters.insert(thread, (), now),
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

    /// Remembers a refusal that asking again soon would only repeat.
    fn record_webhook_refusal(&mut self, webhook_id: u64, fault: WebhookFault, now: Instant) {
        if fault.repeats() {
            self.refused_webhooks.insert(webhook_id, fault, now);
        }
    }

    /// Whether this is the first time the log hears of `fault` on this webhook.
    pub(crate) fn first_webhook_fault(
        &mut self,
        webhook_id: WebhookId,
        fault: WebhookFault,
    ) -> bool {
        self.warned_webhooks
            .first((webhook_id.get(), fault), Instant::now())
    }

    /// Whether this is the first time the log hears of this blocked bot.
    pub(crate) fn first_blocked_bot(&mut self, blocked: BlockedBot) -> bool {
        self.warned_bots.first(blocked, Instant::now())
    }

    /// The value that marks permission buttons posted by this process.
    pub(crate) fn permission_relay_id(&self) -> &str {
        &self.permission_relay_id
    }

    /// Makes a permission request answerable. Called before its first prompt
    /// is posted, because a click can arrive before the post returns. If the
    /// request is pending already, a refusal of Allow stays.
    pub(crate) fn begin_permission(&mut self, request_id: &str, shown: Shown) {
        self.pending_permissions
            .entry(request_id.to_owned())
            .and_modify(|pending| {
                if shown.why_not_allow().is_some() {
                    pending.shown = shown;
                }
            })
            .or_insert_with(|| PendingPermission {
                prompts: Vec::new(),
                created_at: Utc::now(),
                shown,
            });
    }

    /// Records a posted prompt. Returns `false` if the request was answered
    /// while the prompt was being posted, so the caller must delete it.
    ///
    /// The prompt is also recorded as bot-sent, so its later deletion is
    /// suppressed by the message_delete handler.
    pub(crate) fn add_permission_prompt(
        &mut self,
        request_id: &str,
        channel_id: ChannelId,
        message_id: MessageId,
    ) -> bool {
        self.note_sent(message_id.get());
        let Some(pending) = self.pending_permissions.get_mut(request_id) else {
            return false;
        };
        pending.prompts.push((channel_id, message_id));
        true
    }

    /// Takes a pending request so that it can be answered only once, and
    /// returns its prompts for the caller to delete. An Allow that its message
    /// didn't offer leaves the request pending.
    ///
    /// The prompts are re-recorded as bot-sent: the send-time entries may have
    /// been evicted from the capped `recent_sent_ids` set in the meantime.
    pub(crate) fn take_permission(
        &mut self,
        request_id: &str,
        granted: bool,
    ) -> Result<Vec<(ChannelId, MessageId)>, NotTaken> {
        let Entry::Occupied(entry) = self.pending_permissions.entry(request_id.to_owned()) else {
            return Err(NotTaken::NotPending);
        };
        if granted && let Some(reason) = entry.get().shown.why_not_allow() {
            return Err(NotTaken::AllowRefused(reason));
        }
        let pending = entry.remove();
        for (_, message_id) in &pending.prompts {
            self.note_sent(message_id.get());
        }
        Ok(pending.prompts)
    }
}

/// Returns a fresh Discord-observed webhook creator fact.
///
/// Callers can request an observation but cannot seed creator facts. Only a
/// successful Discord lookup publishes a positive fact into the bounded cache.
/// A refusal is remembered for a short time, so that a busy webhook doesn't
/// send Discord one refused request per message.
pub(crate) async fn observe_webhook_creator(
    http: &Http,
    state: &State,
    webhook_id: WebhookId,
) -> Result<u64, WebhookFault> {
    {
        let mut state = state.write().await;
        let now = Instant::now();
        if let Some(creator_bot_id) = state.cached_webhook_creator(webhook_id.get(), now) {
            return Ok(creator_bot_id);
        }
        if let Some(fault) = state.refused_webhooks.get(&webhook_id.get(), now) {
            return Err(*fault);
        }
    }

    let webhook = match http.get_webhook(webhook_id).await {
        Ok(webhook) => webhook,
        Err(error) => {
            tracing::debug!(
                webhook_id = webhook_id.get(),
                %error,
                "failed to obtain Discord webhook creator facts"
            );
            let fault = WebhookFault::from_lookup(&error);
            state
                .write()
                .await
                .record_webhook_refusal(webhook_id.get(), fault, Instant::now());
            return Err(fault);
        }
    };
    let creator_bot_id = webhook
        .user
        .as_ref()
        .map(|user| user.id.get())
        .ok_or(WebhookFault::CreatorNotReported)?;
    state
        .write()
        .await
        .record_webhook_creator(webhook_id.get(), creator_bot_id, Instant::now());
    Ok(creator_bot_id)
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
    fn a_failed_starter_look_up_is_due_again_after_a_minute() {
        let mut state = SharedState::new();
        let (thread, now) = (ChannelId::new(7), Instant::now());
        assert_eq!(state.thread_starter(thread, now), None);
        state.record_thread_starter(thread, None, now);
        assert_eq!(state.thread_starter(thread, now), Some(false));
        let later = now + UNANSWERED_STARTER_TTL;
        assert_eq!(state.thread_starter(thread, later), None);
        state.record_thread_starter(thread, Some(true), later);
        assert_eq!(state.thread_starter(thread, later), Some(true));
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
    fn a_permission_is_taken_once_with_all_its_prompts() {
        let mut state = SharedState::new();
        let prompt = |n: u64| (ChannelId::new(9000 + n), MessageId::new(5000 + n));
        state.begin_permission("shared-req", Shown::Whole);
        state.begin_permission("other-req", Shown::Whole);
        for (request, n) in [("shared-req", 1), ("shared-req", 2), ("other-req", 3)] {
            let (channel, message) = prompt(n);
            assert!(state.add_permission_prompt(request, channel, message));
        }
        state.prune_sent_ids(0);

        assert_eq!(
            state.take_permission("shared-req", true),
            Ok(vec![prompt(1), prompt(2)])
        );
        assert_eq!(
            state.take_permission("shared-req", true),
            Err(NotTaken::NotPending)
        );
        assert!(state.pending_permissions.contains_key("other-req"));
        // The caller deletes the taken prompts, and the message_delete handler
        // must recognise those deletions as our own.
        assert_eq!(state.recent_sent_ids, BTreeSet::from([5001, 5002]));
    }

    #[test]
    fn a_request_shown_in_part_once_can_only_be_denied() {
        let mut state = SharedState::new();
        for shown in [Shown::Whole, Shown::CutByDione, Shown::Whole] {
            state.begin_permission("req", shown);
        }
        assert!(matches!(
            state.take_permission("req", true),
            Err(NotTaken::AllowRefused(_))
        ));
        assert_eq!(state.take_permission("req", false), Ok(Vec::new()));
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

    #[test]
    fn only_a_refusal_is_remembered_and_only_for_a_minute() {
        let mut state = SharedState::new();
        let now = Instant::now();
        state.record_webhook_refusal(100, WebhookFault::NoPermission, now);
        state.record_webhook_refusal(200, WebhookFault::CreatorLookupFailed, now);

        let just_before = now + REFUSED_WEBHOOK_TTL - Duration::from_secs(1);
        assert_eq!(
            state.refused_webhooks.get(&100, just_before),
            Some(&WebhookFault::NoPermission)
        );
        assert_eq!(state.refused_webhooks.get(&200, now), None);
        assert_eq!(
            state.refused_webhooks.get(&100, now + REFUSED_WEBHOOK_TTL),
            None,
            "a permission granted since then takes effect"
        );
    }
}
