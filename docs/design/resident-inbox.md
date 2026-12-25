<!-- design-meta
status: draft
last-updated: 2026-11-29
card: #795 (epic #566, outcome #794); private-context rule #807
-->

# Resident inbox

## Problem

Every resident platform carries one codec per host. `slack_admission.rs` and
`teams_admission.rs` each hold a Codex adapter and an OMP adapter
(`src/composition/slack_admission.rs:27-102`,
`src/composition/teams_admission.rs:16-167`). `HarnessSession::resident_admission`
(`src/harness/session.rs:83-95`) returns a host-specific `ResidentAdmission`
enum (`session.rs:46-49`), and `startup.rs` matches on it once per platform
(`src/startup.rs:614-621`, `src/startup.rs:681-688`). Claude mode has no
durable store, so `resident_admission` refuses it with `TeamsUnavailable`
(`session.rs:91-93`).

A third host done the same way adds a third codec to every platform. The café
direction on #794 asks for the opposite. Platforms own identity, policy, and
events. Hosts own storage and delivery. One contract sits between them, and
neither side names the other.

#793 is the precedent. It put platform-neutral embed types in `src/core`, and
only `src/discord/embeds.rs` knows Discord's shape.

The inbox sits after each platform's admission policy. Slack's `bot_id` skip
(`src/slack/event.rs:242-244`, #798) and the outbound reply tools are out of
scope.

## Data shape

The contract lives in `src/delivery.rs`. That module already owns
`ProviderEventKey` (`src/delivery.rs:11-25`), the dedupe identity that both
host inboxes persist. `ProviderEventKey` names Slack and Teams identity types,
so the contract cannot move into `src/core` without changing the stored key
format in `codex-inbox.json` and `omp-inbox.json`. `src/delivery.rs` stays the
one module that both platforms and hosts import.

```rust
// src/delivery.rs

/// One admitted platform event, ready for any host. Fields are private.
/// `new` and deserialization both run the same checks.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(try_from = "RawInboxEvent")]
pub(crate) struct InboxEvent {
	/// Dedupe identity. The host compares it and stores it, never reads it.
	key: ProviderEventKey,
	/// Message body. At most 262_144 bytes.
	content: String,
	/// Platform metadata, including `provider`, `reply_handle`, and `timestamp`.
	meta: InboxMeta,
}

impl InboxEvent {
	pub(crate) fn new(
		key: ProviderEventKey,
		content: String,
		meta: InboxMeta,
	) -> Result<Self, InboxEventError>;
	pub(crate) fn key(&self) -> &ProviderEventKey;
	pub(crate) fn content(&self) -> &str;
	pub(crate) fn meta(&self) -> &InboxMeta;
}

/// Sorted so that every host serializes the same bytes. Rejects the
/// host-reserved keys on `insert` and on deserialization.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(try_from = "BTreeMap<MetaKey, MetaValue>")]
pub(crate) struct InboxMeta(BTreeMap<MetaKey, MetaValue>);

/// ASCII letters, digits, and underscores, 1 to 64 bytes. Claude Code drops
/// any other channel attribute key without an error.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub(crate) struct MetaKey(String);

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub(crate) enum MetaValue {
	Text(String),
	Flag(bool),
}

/// What the host's inbox reports for one admission. These are facts. Each
/// platform decides which ones it acknowledges.
pub(crate) enum Admission {
	/// The event and its parent directory are synchronized.
	Committed,
	/// The key was already retained. Nothing was inserted.
	Duplicate,
	/// The event is visible, but its directory sync failed.
	CommittedDurabilityUncertain(BoxError),
	/// The inbox accepted the request, and its answer was lost.
	CompletionUnknown(BoxError),
}

/// The inbox refused the event before committing it.
#[derive(Debug, Error)]
#[error("resident inbox refused the event: {kind}")]
pub(crate) struct InboxError {
	pub(crate) kind: InboxErrorKind,
	#[source]
	pub(crate) source: BoxError,
}

#[derive(Debug, Error)]
pub(crate) enum InboxErrorKind {
	/// No bound consumer accepts events now. A later retry can succeed.
	#[error("no resident route is ready")]
	Unavailable,
	/// Replay retention is full.
	#[error("replay capacity is full")]
	ReplayCapacity,
	/// Persistence failed before the commit.
	#[error("resident storage failed")]
	Storage,
}

pub(crate) trait ResidentInbox: Send + Sync {
	/// Stores `event` durably. The host is not handed it before
	/// `deliver_after`; `None` delivers it as soon as the host asks.
	fn admit(
		&self,
		event: InboxEvent,
		deliver_after: Option<DateTime<Utc>>,
	) -> BoxFuture<'_, Result<Admission, InboxError>>;
}

/// The cloneable handle that `SlackBridge` and `TeamsResidentBridge` hold.
#[derive(Clone)]
pub(crate) struct Inbox(Arc<dyn ResidentInbox>);

impl Inbox {
	pub(crate) fn new(inbox: impl ResidentInbox + 'static) -> Self;
	/// Admits `event` for delivery as soon as the host asks.
	pub(crate) async fn admit(&self, event: InboxEvent) -> Result<Admission, InboxError>;
	/// Admits `event` now and holds it from the host until `deliver_after`.
	pub(crate) async fn admit_held(
		&self,
		event: InboxEvent,
		deliver_after: Option<DateTime<Utc>>,
	) -> Result<Admission, InboxError>;
}
```

Hosts add their own lifecycle keys to `meta` when they render. OMP adds
`mcp_session_id`, `binding_id`, `event_id`, and `delivery_token`
(`src/harness/omp_session/actor.rs:630-633`). `InboxMeta` rejects those four
names, so a platform cannot spoof them.

The checks move from the host to the platform. Today OMP validates content
length and `channel_id` inside the inbox (`types.rs:126-143`), after its
dedupe check (`actor.rs:415-433`, `src/durable/queue.rs:266-271`). After the
change, `InboxEvent::new` checks content length, and Teams checks its raw
`channel_id` string before it builds the event. Slack's channel ID is already
a parsed type. A platform treats a failed `InboxEvent::new` as it treats a
malformed payload today. Slack acknowledges it without admission
(`src/slack/runtime.rs:94-99`). Teams returns `503`, as it does now for OMP's
`EventShape`. One consequence: an invalid replay of a stored key is rejected,
where OMP used to return `Duplicate`. The same platform input gives the same
result on both tries, so no valid event changes outcome.

The content limit does not newly reject events on Codex. Slack skips text over
262_144 bytes when it parses the event (`src/slack/event.rs:159`, `:269`), and
Teams caps the whole request body at 256 KiB (`src/teams/runtime.rs:355`).

The reply handle stays a `meta` entry, not its own field. No host reads it. The
model copies it from the notification into `slack_reply` or the Teams reply
tool, and the platform opens it there.

`BTreeMap` plus `#[serde(untagged)]` serializes to the same JSON object that
the hosts build today with `json!`, because `serde_json` is built without
`preserve_order` (`Cargo.toml:38`) and sorts keys either way.

### Shapes considered

- **Pre-rendered JSON frame**, which Codex stores today. Rejected. The three
  hosts write three frames: Codex sends `notifications/claude/channel` with JSON
  values, OMP sends `notifications/dione/event` with lifecycle keys
  (`actor.rs:629-667`), and Claude Code accepts only string values. A
  pre-rendered frame fixes one host's wire format.
- **A platform enum in the trait**, which is today's `ResidentEvent`
  (`src/delivery.rs:44-47`) plus a projection trait. Rejected. Each host then
  persists platform types, as `OmpPayload` does now
  (`src/harness/omp_session/types.rs:107-124`). Each new platform changes
  every host's codec.
- **Trait in `src/core/inbox.rs`, key left in `src/delivery.rs`.** Rejected.
  `src/core` imports nothing outside core except `crate::attention`. A core
  trait that names `ProviderEventKey` would pull Slack and Teams types into it.
- **`provider` derived from the key and reserved for hosts.** Rejected. Each
  platform writes it once in its one constructor, and the frame fixtures pin
  it. Deriving it adds a render step to every host for a value no host reads.
- **Platform-specific outcome types kept and converted from the core ones.**
  Rejected. `SlackAdmission` and `TeamsAdmissionOutcome` are `Admission` under
  other names. Split `JoinError` and `RecvError` variants are not needed
  either, because a test that needs the tokio error downcasts the boxed source.
- **Typed envelope.** Chosen. Each platform builds one value, and each host
  renders it once.

## Platform side

Each platform builds an `InboxEvent` and calls `Inbox::admit`. Both
composition modules become empty, so #796 deletes `src/composition/`.

- **Slack.** `notification_meta` (`src/slack/projection.rs:7-31`) becomes
  `SlackMessage::inbox_event(&self, &SlackReplyHandle, &Timestamp) -> InboxEvent`.
  `SlackBridge` holds `Inbox` in place of `SlackDelivery`. The admission match at
  `src/slack/runtime.rs:134-155` acknowledges only `Committed` and `Duplicate`.
  It leaves `CommittedDurabilityUncertain`, `CompletionUnknown`, and every `Err`
  for Slack to redeliver, as Teams does (#809).
  `SlackResidentEvent`, `SlackAdmission`, `SlackEventSink`, `SlackDelivery`, and
  `SlackDeliveryError` go away (`src/slack/delivery.rs`).
- **Teams.** `resident_event` in `src/teams/runtime.rs` returns `InboxEvent`.
  `TeamsResidentBridge` holds `Inbox`. Teams keeps the same rule
  (`src/teams/runtime.rs:141-195`). Only `Committed` and `Duplicate` return
  `202`, and everything else returns `503` (`runtime.rs:399-419`).
  `TeamsResidentEvent`, `TeamsEventSink`, `TeamsDelivery`, and
  `TeamsAdmissionOutcome` go away. `TeamsDeliveryErrorKind` collapses into
  `InboxErrorKind`. `RouteUnavailable` becomes `Unavailable`, and the edge tests
  that match it (`src/teams/edge.rs:678`, `:694`) assert the same fact under the
  new name.
- **Meta difference.** Teams on Codex writes the receive time as `ts`
  (`teams_admission.rs:129`). Teams on OMP writes it as `timestamp`
  (`actor.rs:650`), and Slack uses `timestamp` on both hosts. One envelope
  means one key. The Teams envelope uses `timestamp`. This rename is the only
  change a Codex user can see, and no test asserts the old `ts` key. Frames
  already queued in `codex-inbox.json` keep `ts`, so a Codex inbox can hold
  both spellings for one upgrade. #796 pins the rendered frames for both hosts
  with fixtures.
- **Teams cleanup.** Teams discards a reply handle it minted when admission
  returns `Duplicate` or `Err` (`src/teams/runtime.rs:151-192`). That cleanup
  stays in Teams and keys off the new `Admission` and `InboxError`.

`ResidentEvent` and `ResidentEvent::provider_key` (`src/delivery.rs:44-56`) go
away. `pub mod composition` (`src/lib.rs:54`) and the public
`SlackDeliveryError` and `TeamsDeliveryError` types leave the library API. #796
names that break in its PR.

## Host side

`HarnessSession::resident_inbox(&self) -> Result<Inbox, HarnessSessionError>`
replaces `resident_admission`. `ResidentAdmission` goes away.
`HarnessSession::codex_admission` (`session.rs:115-124`) has only test
callers in `src/harness/session_tests.rs`, so it can go too. Rename `TeamsUnavailable` to
`ResidentUnavailable`. After #797, only plain OMP mode, which has no control
socket, returns it. `HarnessSessionErrorKind` is `pub` (`src/lib.rs:49`,
`session.rs:180`), so the rename joins the library API break that #796 names.
Its uses are `session_tests.rs:292`, `:405`, and `src/startup/tests.rs:62`.

### Codex

`impl ResidentInbox for CodexEventQueue` in `src/codex/queue.rs`. It renders
`{"jsonrpc":"2.0","method":"notifications/claude/channel","params":{"content","meta"}}`
from the envelope and calls `enqueue_live` (`queue.rs:121-149`) with
`event.key`. `LiveAdmissionOutcome` (`queue.rs:40-45`) maps one to one onto
`Admission`. `LiveQueueErrorKind` maps onto `InboxErrorKind`:
`ResidentUnavailable` to `Unavailable`, `ReplayCapacity` to `ReplayCapacity`,
and `Queue` to `Storage`. That mapping already exists once, in
`teams_admission.rs:150-163`. The stored payload is still the rendered JSON, so
`codex-inbox.json` does not change.

The `ReplayCapacity` text says "teams replay-identity capacity is full" for any
provider (`src/codex/error.rs:54`, `:95`). Slack reaches it too, so reword it
to name no provider, and update the test that asserts it
(`src/teams/runtime.rs:908`).

### OMP

`impl ResidentInbox for OmpAdmission` in `src/harness/omp_session/actor.rs`.
`Command::Admit` carries `InboxEvent` (`actor.rs:47`). The inbox type becomes
`DurableQueue<InboxEvent, ProviderEventKey>` (`actor.rs:38`). `OmpPayload` and
`OmpPayload::from_event` go away, along with the `EventIdentity` check, because
the envelope carries its key and nothing can disagree with it. `notification`
(`actor.rs:629-667`) keeps its lifecycle merge and loses both platform arms.

The error mapping is the Teams one (`teams_admission.rs:53-102`). A lost
`oneshot` reply becomes `Ok(Admission::CompletionUnknown)`.
`Queue(ReplayCapacity)` becomes `ReplayCapacity`. The four resident-route queue
kinds become `Unavailable`, and so does every other `OmpSessionErrorKind`:
the binding and session kinds, `EventShape`, `Output`, `OutputUnavailable`, and
`Worker` (`teams_admission.rs:55-77`). All other queue kinds become `Storage`. Slack on OMP gains this classification. Today Slack on OMP
boxes every error without a kind (`slack_admission.rs:82-98`), and Slack
treats each `Err` the same way, so Slack's behavior does not change.

`omp-inbox.json` changes. Version 1 stores `OmpPayload` entries
(`src/harness/omp_session/codec.rs:74-81`, `:99`). Teams on OMP shipped on
`main`, so version 1 files can exist on disk. The codec writes version 2 with
`InboxEvent` payloads and reads version 1 by converting each entry. The
conversion is the old `OmpPayload` to meta projection, moved from `actor.rs`
into `codec.rs`. It keeps today's load checks: payload key equals replay key,
endpoint parses as a saved session, and leases validate (`codec.rs:99-120`).
It is the one host-side code path that names a platform. Moving it into
`src/composition/` would keep that module alive for one reader after #796
empties it.

Keep the version 1 reader until version 1 is explicitly outside the supported
upgrade path. The 7-day retention ages acknowledged replay receipts only.
The retention filter at `src/durable/engine.rs:201-204` reads only `acknowledged`, so pending entries never expire by age. An
installation can skip the release that first writes version 2.

In version 2, the envelope carries the key, so the entry stores it once.
Write the codec generic over an endpoint validator. OMP keeps its
`SavedSessionId` check, and #797 passes a validator for the fixed Claude
endpoint.

## Claude Code host (#797)

Claude mode runs Dione as a stdio MCP child that exits when stdin closes
(`src/harness/selection.rs:16-20`). "The MCP child restarts" therefore means
that a new Dione process opens the same state directory. Claude Code does not
acknowledge `notifications/claude/channel`. Its reference says that "the await
... resolves when the message is written to the transport"
([channels reference](https://code.claude.com/docs/en/channels-reference.md)).
The store must therefore treat a completed stdout write as delivery. An
acknowledgement tool would make delivery depend on the model calling it every
time. Settling on the next tool call would infer delivery from unrelated
activity.

- **Owner.** Add `ClaudeInbox` in `src/harness/claude_inbox.rs`. It holds a
  `DurableQueue<InboxEvent, ProviderEventKey>` with `file_name:
  "claude-inbox.json"`, `lock_name: "claude-inbox.lock"`, `resident_label:
  "claude-stdio"`, timed replay, `timed_limit: 8192`, and `timed_retention: 7
  days`. Those values copy OMP's (`actor.rs:164-173`). It uses the generic
  version 2 codec from #796.
- **When the store opens.** `PreparedLifecycle::Claude` becomes
  `Claude(Option<Box<ClaudeInbox>>)`. `HarnessSelection::prepare`
  (`selection.rs:36`) opens the inbox only when Slack or Teams is enabled, which
  is the same `resident_enabled` flag that selects resident OMP. A Claude user
  with only Discord gets no new file and no new lock.
- **Who inherits the backlog.** The store belongs to a state directory, not
  to one conversation. The default state directory is user-wide,
  `~/.claude/channels/dione/` (`src/config.rs:1576-1582`). The next Claude
  session that opens it receives every pending event, even when that session
  belongs to another project. This is the intended behavior. `docs/slack.md`
  tells operators to set `DIONE_STATE_DIR` once for each seat that should
  receive Slack. The state directory is one host context, so it may hold at
  most one Slack user's DMs. [Private
  conversations](#private-conversations-807) states that rule, how startup
  enforces it, and that Discord DMs and Teams personal chats are not counted. A new endpoint per process would not change that, and it drops
  the backlog that #797 must replay. Replay that follows one specific
  conversation would need a stable binding identity, which Claude Code does
  not give.
- **Admission and restart.** Resident admission needs a primary resident
  consumer and a bound endpoint (`src/durable/engine.rs:221-240`). At prepare
  time, while Dione holds the store lock, call
  `BindingController::rebind_resident` (`src/durable/queue.rs:711`) with one
  fixed endpoint, `claude`. One call registers or renews the resident, binds the
  endpoint, gives orphaned entries for that endpoint to the resident
  (`engine.rs:378-393`), and clears the old process's leases
  (`engine.rs:397-413`). Admission succeeds from process start. Events that
  arrive before Claude Code sends `notifications/initialized` wait in the
  store. After a restart, the first lease is the oldest ready entry, so replay
  keeps admission order among ready entries. Plain `register_resident` does not clear leases, so the
  lease scan can skip a leased older entry and send a newer one first.
- **Acknowledging the platform.** The platform rules above do not change. Slack
  and Teams acknowledge when `admit` reports a commit, which happens before
  Claude Code sees the event. For `Committed`, the fsync makes that early
  acknowledgement safe. Neither acknowledges `CommittedDurabilityUncertain`, so
  the platform redelivers it and the inbox returns `Duplicate` for the visible
  copy (#809).
- **Delivery.** Add `RunningLifecycle::Claude(Option<RunningClaudeInbox>)`. It
  runs one pump task. The pump starts on `HarnessProtocol::stdio_initialized`
  (`src/mcp/harness_wire.rs:20`, dispatched at `src/mcp/server.rs:971-980`). It
  stops on `stdio_disconnected` and on process shutdown. A second
  `notifications/initialized` does not start a second pump. Each cycle does
  four things in order:
  1. Renew the resident consumer.
  2. Lease the next event.
  3. Write `notifications/claude/channel` to the shared `ProtocolOutput`.
  4. Settle the lease with `ack_checked` and the captured `claude` endpoint
     (`src/durable/queue.rs:617`) after the write returns `Ok`.

  The frame uses only string `meta` values. `Flag` renders as `"true"` or
  `"false"`, the same way `claude.rs:21-27` renders Discord flags today.
- **Pump failure.** A failed stdout write poisons `ProtocolOutput`
  (`src/harness/output.rs:77-100`), and the process shuts down. The entry stays
  leased, and the next process replays it. A failed acknowledgement can be
  visible on disk without a confirmed sync. In that case the pump leases
  nothing more and requests process shutdown, because the next lease could
  resend the same entry or pass it. When the pump has stopped, `admit` returns
  `Unavailable`, so Slack and Teams do not acknowledge new events.
- **Ordering.** The pump holds at most one lease and acknowledges it before it
  leases the next one. Claude Code therefore sees ready events in admission
  order. A held event is not ready until its `deliver_after`: Slack holds a
  conversation's events for `[delivery] delivery_delay_ms` to coalesce them,
  so an event admitted later in another conversation, or with no hold, can
  reach Claude Code first.
  The Discord path writes to the same `ProtocolOutput`, and the two streams are
  not ordered against each other. They never were.
- **Delivery guarantee.** Dione retries each event until one stdout write and
  flush succeed. A crash between the write and the acknowledgement sends that
  event twice. So does a write that fails after it started, because its bytes
  may have reached Claude Code (`src/harness/output.rs:29-34`). Claude Code can still drop a written event without telling
  Dione, as the last item explains. The model can spot a repeat by the full
  key in `meta`: `team_id`, `channel_id`, `message_ts`, and `revision` for
  Slack. `message_ts` alone is not unique across channels or edits.
- **Replay and reply expiry.** Queue retention and reply-handle lifetime are
  separate clocks. A Slack handle expires after 24 hours
  (`src/slack/runtime.rs:34`), and a Teams handle after 15 minutes
  (`src/teams/runtime.rs:122-127`). An event replayed after its handle expires
  still reaches Claude Code, but `slack_reply` or the Teams reply tool refuses
  it. `docs/slack.md` says so.
- **Dedupe.** The durable queue checks `ProviderEventKey` before it inserts
  (`src/durable/queue.rs:254-277`). It keeps acknowledged keys for the
  retention window at most (`retained` in `src/durable/engine.rs`); when the
  limit is reached, the oldest go earlier. A Slack redelivery after a Dione
  restart returns `Duplicate` as long as its key is still kept, and Slack
  acknowledges it; otherwise the session sees it again.
- **Second process.** The lifetime store lock makes a second Dione on the same
  state directory fail at prepare time with `Locked`. Surface that failure as a
  startup error. Two Socket Mode connections would split Slack's events between
  two sessions.
- **Loss that the store cannot see.** If channels are not enabled for the
  server (`--channels`, the development flag, or org policy), Claude Code drops
  events "silently and returns no error"
  ([channels reference](https://code.claude.com/docs/en/channels-reference.md)).
  The pump acknowledges them anyway. Discord on Claude has the same blind spot
  today. Document it in `docs/slack.md`. Dione negotiates at most protocol
  `2025-11-25` (`src/mcp/protocol.rs:13`), so the 2026-07-28 revision that stops
  channel registration does not apply.

## Private conversations (#807)

`docs/design/slack-integration.md:45` governs: "Do not funnel private
conversations into one thread. If the host exposes only one usable context,
reject a configuration that requires isolation instead of claiming support."
A seat is not a trust domain that can absorb several users' DMs. Each private
conversation needs its own host context.

Every host gives one Dione process exactly one context today:

| Host | The one context | Why a second one is not available |
|------|-----------------|-----------------------------------|
| Codex | The bound thread | The queue state holds one `endpoint` (`src/durable/state.rs:50`, set at `src/durable/engine.rs:412`). One delivery worker reads and steers that thread. A second Dione on the state directory fails on `codex-inbox.lock`. |
| OMP | The resident saved session | One control socket and one `omp-inbox.json`, locked by `omp-inbox.lock`. |
| Claude Code | The stdio session | One `claude-inbox.json` bound to the fixed `claude` endpoint. |

So the rule is the same for every host. Slack admits DMs from at most one
user per process, `slack.direct_message_users`. It defaults to every allowed
user and admin, so an old config with two users stops at startup with
`StartupErrorKind::SlackSharedDirectMessages`, which names the users and the
fix. The check runs in `prepare_slack`, not at config parse, so a
last-known-good config cannot hide it. `SlackPolicy` holds
`direct_message_user: Option<SlackUserId>`, so a running policy cannot admit
two DM users. Reply handles recheck it, so moving the DM user to another seat
stops the old seat's DM replies after restart.

The check counts Slack DM users only. Discord and Teams are not counted, and
#807 does not change them: on a seat that also runs Discord or Teams, every
Discord DM that `access.allow_from` and `access.dm_policy` admit, and every
Teams personal chat in `teams.allowed_conversations`, goes into the same host
context as the Slack DM user's DMs. Several Discord users' DMs in one context
is existing Discord behavior. So the one-user guarantee holds for Slack DMs
only, and a Slack DM user whose conversations must stay private needs a seat
that runs Slack alone.

Channel mentions are not private. Several users can share one seat's context
through them. Operators who need DMs from several users run one seat per
user, each with its own Slack app, host session, and `DIONE_STATE_DIR`
(`docs/slack.md`, Private conversations).

A host that can own several contexts in one process would lift this. Codex
could, if Dione started threads itself and the queue bound one endpoint per
conversation key (installation and DM channel). That needs per-endpoint
routing in the durable engine and one delivery worker per thread. It is not
built.

Teams has the same exposure: a seat admits every allowed conversation,
personal chats included, into one context. #807 does not change Teams.

## Discord on the same contract

Recommendation: not now. Revisit after #794 ships.

Discord already reaches all three hosts through one trait, `HarnessProtocol`
(`src/mcp/harness_wire.rs`), which `claude.rs`, `codex.rs`, and `oh_my_pi.rs`
implement, so it is not one integration per platform and host pair today.

Discord's Claude path writes straight to stdout through `ClaudeAdapter`
(`src/harness/claude.rs:56-78`). Before that, the in-memory scheduler batches
events (`src/delivery_buffer.rs`, `DeliveryBuffer`), and `deliver_flushed` sends them
(`src/mcp/server.rs:1067-1106`). That path carries four things the envelope
has no slot for: batching, attention policy, edits, and permission relay. On
Codex, Discord uses the legacy public queue with
attention descriptors (`src/codex/queue.rs:106-120`), not the resident route.
The Discord gateway does not redeliver, so a store would only add restart
survival for events the scheduler holds. `fetch_new_since` already lets a
session recover those events.

The case for moving Discord later is restart survival in Claude mode. Do it as
its own card. The scheduler stays in front of the inbox, and the inbox stores
the flushed batch.

## Card changes

The split into #796 and #797 is right. #796 is a refactor that ends with two
hosts on the trait. #797 adds the third host. Each card ends in a state that
CI can verify. Four corrections:

- **#796** gains four items its card does not name. First, the
  `omp-inbox.json` version 2 format with a kept version 1 reader, and a
  version 2 codec generic over its endpoint validator for #797. Second, the
  Teams-on-Codex `ts` to `timestamp` meta rename, pinned by frame fixtures.
  "No change in what Codex or OMP users see" becomes "no change except the
  Teams-on-Codex `ts` key". Third, `src/composition/` and the public delivery
  error types leave the library API, and the public `TeamsUnavailable` is
  renamed. Fourth, the Codex `ReplayCapacity` text names no provider.
- **#796** acceptance "no host module names a platform" becomes a check that
  can fail. No non-test file under `src/codex/` or `src/harness/` imports
  `crate::slack` or `crate::teams`, or names `ProviderEventKey::Slack` or
  `::Teams`, except the version 1 reader in `omp_session/codec.rs`. No
  non-test file under `src/slack/` or `src/teams/` imports `crate::codex` or
  `crate::harness`. The check covers Slack and Teams only. Host modules still
  name Discord through `LegacyDiscordScope`, which this note leaves alone.
- **#797** gains five items. The store opens only when a resident platform is
  enabled. Prepare calls `rebind_resident`. A held store lock is a startup
  error. A failed acknowledgement stops the pump and the process. The docs
  cover the backlog owner (`DIONE_STATE_DIR` per seat), reply-handle expiry on
  replay, and the silent drop when channels are disabled. "The same `meta`
  Codex and OMP receive" means the same keys with string values.
- **#794**'s step "register `slack_reply` and `slack_read_thread` in Claude
  mode" is likely already done. `startup.rs:294-298` adds the Slack tools in
  every mode once `prepare_slack` succeeds. This is inferred from the code, not
  run. #797's live start shows it.

## Verification

- **#796.** One test for each row of the Codex and OMP error mappings that a
  test can provoke. Each asserts the `Admission` or `InboxErrorKind` and that
  the host error is still reachable by downcast. An `omp-inbox.json` version 1
  file with one queued Slack entry and one queued Teams entry opens and
  delivers after the upgrade. `MetaKey` rejects a reserved, a hyphenated, and
  an empty name, and accepts `edited_ts`. Existing Slack and Teams runtime and
  edge tests assert the same facts under the new type names.
- **#797.** Against a fake Claude MCP client, with an allowed case beside each
  refused one, as `CODING_STANDARDS.md` requires:
  - An event admitted before `notifications/initialized` arrives after it, in
    admission order.
  - An event written but not acknowledged, then a restart, is delivered again
    and first.
  - An event never written, then a restart, is delivered once.
  - A Slack retry of a committed event returns `Duplicate` and writes nothing.
  - `is_admin` arrives as `"true"` or `"false"`.
  - A second process on the same state directory fails at startup.

## What #796 built differently

The code required these small deviations from the plan above. #797 builds on
them.

- **Where the codec lives.** The version 2 codec is
  `src/harness/inbox_codec.rs`. `InboxCodec::new` takes the host's endpoint
  check as a function pointer. The OMP codec in
  `omp_session/codec.rs` wraps it, reads the `version` field, and sends
  version 1 files to the child module `omp_session/codec/v1.rs`. #797's
  `ClaudeInbox` sits under `src/harness/` and cannot reach a private module
  inside `omp_session`. The separate file also makes the boundary exemption a
  single path.
- **Error visibility.** `InboxError`, `InboxErrorKind`, and
  `InboxEventError` are `pub` items inside the crate-private `delivery`
  module, not `pub(crate)`. The public `TeamsRuntimeErrorKind` carries them,
  and a `pub(crate)` type there fails `private_interfaces` under
  `-D warnings`. Code outside the crate cannot name them.
- **Teams checks before it mints.** Teams builds the event before it mints
  reply authority, so a refused shape needs no cleanup. It reports the new
  `TeamsRuntimeErrorKind::EventShape`, and the HTTP answer is still `503`.
- **The unavailable message.** `ResidentUnavailable` keeps the old text,
  "resident Teams or Slack ingress requires a prepared Codex or OMP session".
  Operators see it at startup, and the startup tests pin it. The boundary
  check ignores string literals.
- **One mapping function per host.** `OmpAdmission::enqueue` remains the
  actor request. The `ResidentInbox` impls for OMP and Codex each call one
  `admission` function, and table tests cover every row a test can build.
  A lost actor reply is tested with a constructed `RecvError`, because the
  actor never drops a reply in a test.
- **The boundary check.** `tests/resident_boundaries.rs` runs the check from
  Card changes. It skips test files, inline `mod tests` blocks, comments, and
  string literals. It also rejects `Slack*` and `Teams*` type names in host
  code and `Codex*` and `Omp*` type names in platform code.
- **No meta readers yet.** `InboxMeta` has no `get` or `iter`, because both
  hosts serialize it whole. #797 renders `Flag` values as strings, so it adds
  an iterator.

## What #797 built differently

- **A pump storage failure is retried in place (#657).** The plan stopped the
  process on a failed acknowledgement. The pump now treats a failed renewal,
  lease or acknowledgement alike: it reports live delivery as down, waits 1 to
  30 seconds, and calls `rebind_resident` before the next lease. That clears
  its leases, so the same event comes first again, as it would in a new
  process. An event whose acknowledgement failed isn't written again by the same
  process, only settled. Only a dead MCP output still stops the process.
- **Admission does not renew the resident.** `rebind_resident` at open
  registers it for 24 hours, and the pump renews it before each lease.
  Events that arrive before `notifications/initialized` wait in the store.
- **Shared outcome mapping.** `From<AdmissionOutcome> for Admission` and
  `From<&QueueErrorKind> for InboxErrorKind` live in `src/delivery.rs`. OMP
  and Claude both use them, so the queue rows of the OMP mapping no longer
  repeat in each host.
- **`ResidentUnavailable` keeps its text.** It still says "Codex or OMP".
  Startup can no longer reach it. Claude mode opens its inbox when Slack or
  Teams is enabled, and plain OMP with either one fails
  `validate_teams_control` first.
- **New error variant.** `HarnessSessionErrorKind::Claude` carries the inbox
  failure as a boxed source. That variant is a public library API
  addition.
