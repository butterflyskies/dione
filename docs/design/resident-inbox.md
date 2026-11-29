<!-- design-meta
status: draft
last-updated: 2026-11-29
card: #795 (epic #566, outcome #794)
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

## Data shape

The contract lives in `src/delivery.rs`. That module already owns
`ProviderEventKey` (`src/delivery.rs:11-25`), the dedupe identity that both
host inboxes persist. `ProviderEventKey` names Slack and Teams identity types,
so the contract cannot move into `src/core` without changing the stored key
format in `codex-inbox.json` and `omp-inbox.json`. `src/delivery.rs` stays the
one module that both platforms and hosts import.

```rust
// src/delivery.rs

/// One admitted platform event, ready for any host.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct InboxEvent {
	/// Dedupe identity. The host compares it and stores it, never reads it.
	pub(crate) key: ProviderEventKey,
	/// Message body. At most 262_144 bytes, checked in `InboxEvent::new`.
	pub(crate) content: String,
	/// Platform metadata, including `provider`, `reply_handle`, and `timestamp`.
	pub(crate) meta: InboxMeta,
}

/// Sorted so that every host serializes the same bytes.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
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
	fn admit(&self, event: InboxEvent) -> BoxFuture<'_, Result<Admission, InboxError>>;
}

/// The cloneable handle that `SlackBridge` and `TeamsResidentBridge` hold.
#[derive(Clone)]
pub(crate) struct Inbox(Arc<dyn ResidentInbox>);

impl Inbox {
	pub(crate) fn new(inbox: impl ResidentInbox + 'static) -> Self;
	pub(crate) async fn admit(&self, event: InboxEvent) -> Result<Admission, InboxError>;
}
```

Hosts add their own lifecycle keys to `meta` when they render. OMP adds
`mcp_session_id`, `binding_id`, `event_id`, and `delivery_token`
(`src/harness/omp_session/actor.rs:630-633`). `InboxMeta::insert` rejects those
four names, so a platform cannot spoof them.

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
- **Typed envelope.** Chosen. Each platform builds one value, and each host
  renders it once.

## Platform side

Each platform builds an `InboxEvent` and calls `Inbox::admit`. Both
composition modules become empty, so #796 deletes `src/composition/`.

- **Slack.** `notification_meta` (`src/slack/projection.rs:7-31`) becomes
  `SlackMessage::inbox_event(&self, &SlackReplyHandle, &Timestamp) -> InboxEvent`.
  `SlackBridge` holds `Inbox` in place of `SlackDelivery`. The admission match at
  `src/slack/runtime.rs:134-155` keeps the same acknowledgement rule. Slack
  acknowledges `Committed`, `Duplicate`, and `CommittedDurabilityUncertain`. It
  leaves `CompletionUnknown` and every `Err` for Slack to redeliver.
  `SlackResidentEvent`, `SlackAdmission`, `SlackEventSink`, `SlackDelivery`, and
  `SlackDeliveryError` go away (`src/slack/delivery.rs`).
- **Teams.** `resident_event` in `src/teams/runtime.rs` returns `InboxEvent`.
  `TeamsResidentBridge` holds `Inbox`. Teams keeps its stricter rule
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
  change a Codex user can see, and no test asserts the old `ts` key.

`ResidentEvent` and `ResidentEvent::provider_key` (`src/delivery.rs:44-56`) go
away.

## Host side

`HarnessSession::resident_inbox(&self) -> Result<Inbox, HarnessSessionError>`
replaces `resident_admission`. `ResidentAdmission` goes away.
`HarnessSession::codex_admission` (`session.rs:115-124`) has only test
callers in `src/harness/session_tests.rs`, so it can go too. Rename `TeamsUnavailable` to
`ResidentUnavailable`. After #797, only plain OMP mode, which has no control
socket, returns it.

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
kinds and every binding failure become `Unavailable`. All other queue kinds
become `Storage`. Slack on OMP gains this classification. Today Slack on OMP
boxes every error without a kind (`slack_admission.rs:82-98`), and Slack
treats each `Err` the same way, so Slack's behavior does not change.

`omp-inbox.json` changes. Version 1 stores `OmpPayload` entries
(`src/harness/omp_session/codec.rs:74-81`, `:99`). Teams on OMP shipped on
`main`, so version 1 files can exist on disk. The codec writes version 2 with
`InboxEvent` payloads and reads version 1 by converting each entry. The
conversion is the old `OmpPayload` to meta projection, moved from `actor.rs`
into `codec.rs`. It is the one host-side code path that names a platform. Delete
it one release after #796 ships. By then, the 7-day retention has expired every
version 1 entry (`actor.rs:169-172`).

Write the version 2 codec generic over the endpoint type, so that #797 can
reuse it for Claude.

## Claude Code host (#797)

Claude mode runs Dione as a stdio MCP child that exits when stdin closes
(`src/harness/selection.rs:16-20`). "The MCP child restarts" therefore means
that a new Dione process opens the same state directory. Claude Code does not
acknowledge `notifications/claude/channel`. Its reference says that "the await
... resolves when the message is written to the transport"
([channels reference](https://code.claude.com/docs/en/channels-reference.md)).
The store must therefore treat a completed stdout write as delivery.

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
- **Admission.** Resident admission needs a primary resident consumer and a
  bound endpoint (`src/durable/engine.rs:221-240`). At prepare time, call
  `register_resident` and bind one fixed endpoint, `claude`. Admission then
  succeeds from process start. Events that arrive before Claude Code sends
  `notifications/initialized` wait in the store.
- **Acknowledging the platform.** The platform rules above do not change. Slack
  and Teams acknowledge once `admit` returns `Committed`, which happens before
  Claude Code sees the event. The fsync is what makes that early
  acknowledgement safe.
- **Delivery.** Add `RunningLifecycle::Claude(Option<RunningClaudeInbox>)`. It
  runs one pump task. The pump starts on `HarnessProtocol::stdio_initialized`
  (`src/mcp/harness_wire.rs:20`, dispatched at `src/mcp/server.rs:971-980`). It
  stops on `stdio_disconnected` and on process shutdown. Each cycle does four
  things in order:
  1. Renew the resident consumer.
  2. Lease the next event.
  3. Write `notifications/claude/channel` to the shared `ProtocolOutput`.
  4. Acknowledge the lease token after the write returns `Ok`.

  The frame uses only string `meta` values. `Flag` renders as `"true"` or
  `"false"`, the same way `claude.rs:21-27` renders Discord flags today.
- **Ordering.** The pump holds at most one lease and acknowledges it before it
  leases the next one. Claude Code therefore sees events in admission order.
  The Discord path writes to the same `ProtocolOutput`, and the two streams are
  not ordered against each other. They never were.
- **Replay after restart.** Unacknowledged entries survive in
  `claude-inbox.json`. `register_resident` in the new process gets back the
  same persisted resident consumer, because its label matches
  (`engine.rs:566-581`). Entries that were never leased are sent after
  `notifications/initialized`. An entry that the dead process leased returns
  when its lease expires. Keep the lease short, because a restart waits for it.
  OMP uses 120 seconds (`actor.rs:36`). A crash between the write and
  the acknowledgement sends that one event twice. Delivery is at least once,
  and `message_ts` in `meta` identifies the repeat.
- **Dedupe.** The durable queue checks `ProviderEventKey` before it inserts
  (`src/durable/queue.rs:254-277`). It keeps acknowledged keys for the
  retention window (`engine.rs:201-204`). A Slack redelivery after a Dione
  restart returns `Duplicate`, and Slack acknowledges it.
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

## Discord on the same contract

Recommendation: not now. Revisit after #794 ships.

Discord's Claude path writes straight to stdout through `ClaudeAdapter`
(`src/harness/claude.rs:56-78`), after the in-memory scheduler in
`src/discord/scheduling.rs:51` batches events in `deliver_flushed`
(`src/mcp/server.rs:1103-1150`). That path carries four things the envelope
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

- **#796** gains two items its card does not name. First, the
  `omp-inbox.json` version 2 format with a version 1 reader. The 7-day
  retention makes deleting the reader a follow-up, and the version 2 codec is
  generic over its endpoint for #797. Second, the Teams-on-Codex `ts` to
  `timestamp` meta rename. "No change in what Codex or OMP users see" becomes
  "no change except the Teams-on-Codex `ts` key". `src/composition/` goes away
  in #796.
- **#796** acceptance "no host module names a platform" excludes the version 1
  reader in `omp_session/codec.rs` until it is deleted.
- **#797** gains three items. The store opens only when a resident platform is
  enabled. A held store lock is a startup error. The silent drop when channels
  are disabled is documented.
- **#794**'s step "register `slack_reply` and `slack_read_thread` in Claude
  mode" is likely already done. `startup.rs:294-298` adds the Slack tools in
  every mode once `prepare_slack` succeeds. This is inferred from the code, not
  run. #797's live start shows it.
