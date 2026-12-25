# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/),
and this project adheres to [Semantic Versioning](https://semver.org/).
Changes to `src/` add an entry under `## [Unreleased]`; a release PR made with
`scripts/prepare-release.sh` gives them a version (#1035).

## [Unreleased]

### Added

- A plugin can be turned off and keep its settings, or be left out of the build
  (#1080). With `[plugins] off = ["periapsis"]`, Dione starts no Periapsis
  listener or `periapsis_say`, and a mistake in `[periapsis]` no longer stops
  it. A name Dione doesn't know is logged and ignored. A build with
  `--no-default-features` has no Periapsis code and logs one warning if the
  token is still set. An older release ignores `[plugins]`: before going back,
  unset `PERIAPSIS_BODY_TOKEN` and check that `[periapsis]` is valid. Rust
  callers of the library: `Config` has a new `plugins` field, and without the
  default `periapsis` feature `dione::periapsis`, `Config::periapsis`,
  `PeriapsisConfig` and `PeriapsisConfigError` are absent.
- A new `update_delivery` tool changes `reply_to_mode`, `text_chunk_limit`
  (1 to 2000) and `chunk_mode` for every Discord channel, and answers with the
  old and new values (#44). It is admin only, like the other config tools.
- Codex can bind Dione to each session as it starts (#642). A `SessionStart`
  hook calls the new `bind_codex_session_start` tool, and Codex fills in the
  session ID. It binds only when nothing is bound and never replaces another
  session. `bind_codex_thread` works as before. `event_queue_status` now counts
  `unbound` events: those that arrived while no session was bound, which no
  later binding delivers. No running Codex has tried this yet.
- A message in a thread now says which message the thread was started from, as
  `thread_starter_message_id` next to `thread_parent_id` (#11). The message is
  in the parent channel. The field is left out when the thread was started
  without a message, when it is a forum post, and when Discord doesn't show
  Dione the message. Dione asks Discord once for each thread, or again a
  minute after a failure. Like `thread_parent_id`, the field isn't shown for
  messages that arrive as a batch. Rust callers of the library: `MessageEvent`
  has a new field.
- Messages read with `get_message`, `fetch_messages` and the other read tools
  now carry `reactions` (emoji, count, and whether this bot reacted), and a new
  `get_reactions` tool lists the IDs of everyone who reacted with one emoji
  (#452, #933). The list is complete, or the call is an error, also when Discord
  sends the same page twice. A custom emoji that was deleted is shown as
  `<:deleted:id>`.
- `create_thread` can open a post in a forum or media channel (#107). Give it
  `content`, the post's first message, and optionally up to 5 `applied_tags`,
  by name or ID. Before, Discord refused every forum post. The text is checked
  like a reply, so it can be held for `no_rly` or `rephrase`. Text too long for
  one message is refused, not cut. `content` on any other channel is refused
  too. Threads without `content` work as before.
- `get_gate_policy`, a read-only tool, shows each configured channel's policy as
  the running gate enforces it, with the config generation that
  `update_channel` also returns (#450). It says when a channel has more than one
  config entry, and when a filter admits nobody because its IDs can't be read.
- `mention_exempt` in a `[[channels]]` entry lists people whose messages arrive
  without a mention while `require_mention` is on (#190). It lifts only that
  rule: the ignore list, `allow_from`, mutes and the rule for bots still apply.
  For a PluralKit message, the person behind it counts; other webhooks are never
  exempt. `add_channel` and `update_channel` can set it, and
  `list_config_channels` shows it. An older release ignores the list, so those
  people need a mention again after going back.
- Dione now warns when another process on the machine already runs with its bot
  token (#46). Both can then answer the same message. The newer process logs it
  and tells its seat; neither is stopped. A Dione older than this release isn't
  noticed.
- A notification for a message with files now says, in an `attachment_retrieval`
  field, that the files aren't included and that `download_attachment` saves
  them to the inbox. A batch says it once (#351).
- Show the text of inbound `rich` embeds, such as Alertmanager webhook alerts
  (#787). Live and batch delivery append each embed's title, description,
  fields, footer and URL to the body under an `[embed]` label, and single live
  delivery sets `embed_count`; v1 reads carry an `embeds` array only when one
  is shown, and v2 context reports `embeds` with explicit availability. Text
  past Discord's embed limits is cut and marked `embeds_truncated`. Link
  unfurls and other Discord-generated embed types, embed authors, providers
  and media are not shown, and neither is PluralKit's quote of the message a
  proxied reply answers, which can carry an ignored person's words.
- CI tests each PR into `main` or `develop` merged with its base branch's
  current tip (#1038). The new `Candidate merge` job runs Clippy and the full
  Nextest suite on that merge without pushing it. The trusted receipt
  workflow publishes `Dione integration / Candidate merge` on the PR head
  from Forgejo's own task and activity records, and keeps it pending for a
  PR that changes CI workflows or scripts. A push to `develop` now refreshes
  the statuses of PRs into `develop`, as a push to `main` does for PRs into
  `main`. See docs/pr-ready.md.
- Disabled-by-default informational Forgejo CI adapter. An explicit selected-job
  wait pins an open PR head/base and native job/task identity to this Dione seat.
  Signed native action hints trigger bounded fresh reads and existing durable
  inbox admission; success/recover hints and registration retries deduplicate.
  Pending waits may be withdrawn; admitted or uncertain work cannot be retracted.
  This does not determine required checks, merge readiness, or recipient roles.
  Activation requires separately configured read credentials and webhook/service
  setup; an optional validated startup-only `[ci]` TOML table enables it. Without
  that table no listener, CI tools, or wait-store effects occur. Credentials stay
  in the environment.

### Changed

- Dione has a plugin interface, and Periapsis is the first plugin behind it
  (#1080). Configuration, messages and behaviour are unchanged. Rust callers of
  the library: `StartupErrorKind` replaces its `Periapsis*` variants with
  `Plugin`, `PluginDrain` and `PluginOmpUnsupported`.

- Prepare protected `develop` for work PRs with CI and six-lens review
  (#849). A release PR carries reviewed changes into `main`, where the
  tag job remains. See CODING_STANDARDS.md for rollout and merge rules.

- Concept-golf refactor (epic #971). Each repeated rule now has one
  implementation, across 31 areas of the code. Wire formats, `dione-send`
  output and the Periapsis voice contract are unchanged. Memory and time
  limits keep their values, except the GAIE request bound and the shutdown
  drain window listed below. Operators may notice these changes:
  - **Upgrade note: storage admission is stricter.** The attention, GAIE and
    Teams stores refuse to open under an ancestor directory that is group- or
    world-writable without the sticky bit, or that is owned by someone other
    than root or Dione's user. They refuse a store file whose mode is not
    0600, or that has more than one hard link. Attention and GAIE still
    tighten a legacy 0644 file inside a 0700 directory. They used to `chmod`
    any other file to 0600 and carry on. Teams had no ancestor check before.
    GAIE also refuses an existing data directory unless its mode is exactly
    0700. Only a refused Teams store stops Dione from starting, and only when
    Teams is on. With a refused attention store, Dione starts, reports
    attention as degraded and delivers messages without it. GAIE's store is
    opened only by `gaie_archive`, which exits with an error.
  - A GAIE request, with its retries, can take about 270 s (5 attempts of
    up to 30 s, plus Retry-After waits clamped to 30 s). An outer 90 s
    timeout used to cut it off.
  - GAIE no longer follows HTTP redirects, attachment CDN downloads
    included.
  - On shutdown, the notification flush and the `no_rly` sweeper share one
    500 ms window. Each used to get its own 500 ms, one after the other.
  - When one platform's ingress fails, the other platforms keep running.
    When it was the last live ingress, the process stops so its supervisor
    restarts it, as before. A failure in shared state, or a failed response
    write, still stops the process.
  - A panic in the Claude pump or the Codex worker now stops the process
    (#1018).
  - The Codex worker's retry backoff resets on every rebind.
  - Codex `enqueue` of a malformed payload whose id is already retained
    returns `false` (a duplicate) instead of a validation error.
  - An attention store write is skipped when its caller goes away before the
    write takes the store lane. This covers evaluation, finalize, revalidate
    and every attention control write.
  - A guild mute reads its clock when it takes the writer, and a mute that
    has started finishes even if its caller goes away. A config change that
    was still waiting when its caller went away is no longer applied.
  - A guild mute with a TTL of 0 is refused.
  - Discord presence updates are no longer queued. The `ack_reaction` config
    key is ignored, and old configs that set it still load.
  - When a nameplate refetch fails after its TTL, the plain name is shown
    instead of the stale nameplate file.
  - Message search returns hits whose `channel_id` is numeric. A malformed
    hit is logged with its channel id and parse error, and skipped, even
    when its channel is gated out.
  - Stored access-request previews are cut at 100 characters, as documented,
    not 100 bytes (#1008).
  - A permission prompt to an admin whose id is 0 is skipped with a warning.
    It used to attempt the DM and log the failure.
  - Deadline and shutdown flushes read `tz` and the evidence flag from the
    current config, so a flush after a reload uses the reloaded values.
  - Bell evaluation logs one line with `status=` and `bell_count`, where it
    used `outcome=`. Partial results log at warn.
  - The `claim_handles` and `citation_handles` tool descriptions drop "and
    124 aggregate marker bytes". The 4-handle limit already keeps markers
    within 124 bytes.
  - Traces share the notification event bus and are dropped when it is full.
    They used to have their own 256-event channel.
  - GAIE refuses an empty committed batch, and a corrupt checkpoint fails as
    `Integrity` instead of `Json`.
  - Prepared Rook payloads use codec v2.
  - Ignore-parent tier 2 no longer trusts a webhook parent whose PluralKit
    lookup failed (half of #1010).
  - The Teams edge uses one HTTP client that never follows redirects, so a
    307 or 308 from the token endpoint can't resend the client secret
    (#1028). The resident Teams handler now logs a clock before the Unix
    epoch before it answers 500, and `teams_edge_probe` now logs each
    rejected request as `Teams ingress rejected`.
- The `bells` text on a channel message is shorter (#320). Distances have at
  most three decimals, and each provider's `rid` is printed on its first hit
  only; a later hit from the same `@alias` has that `rid`.
- When Dione drops a message because `access.allow_from` doesn't list the bot
  that wrote it, the log now says so and names the list to change (#638). It is
  a warning the first time for each bot and channel, then debug, with IDs and
  never the text. What Dione delivers doesn't change. It stays silent for your
  bot's own messages, ignored bots, muted servers and channels it isn't
  configured for.
- **Breaking:** `reply`, `edit_message`, `send_dm`, `send_file` captions, forum
  posts, `slack_reply` and `rephrase` now refuse text with a literal `\n`
  outside code, and send nothing (#52). It reached the channel as two
  characters. Use real newlines, or put an intended `\n`, such as the one in
  `C:\new`, in backticks. Dione never rewrites the text. Three places have no
  such check: `dione-send`, because a script can't reword a refused message;
  `teams_reply`, which has none of the checks a Discord reply goes through; and
  speech, which nobody reads.
- **Breaking:** Periapsis now accepts only a loopback `PERIAPSIS_LISTEN_ADDR`
  (#1123). Its link is plain WebSocket, so any other address sent the body token
  and the speech across the network unencrypted. If yours listens on another
  address, such as `0.0.0.0` in a container, Dione now refuses to start and says
  `PERIAPSIS_LISTEN_ADDR must be a loopback address`. Unset it, or set it to
  `127.0.0.1:3979`, and reach that from elsewhere through an SSH tunnel, or
  through a TLS proxy on the same machine or in the same network namespace.
- **Breaking: nameplates are off until you set a source** (#374). Dione no
  longer has a built-in address for the file that adds pronouns to bots' names.
  The old one pointed at a GitHub copy that is no longer updated. To keep
  nameplates, set `url` under `[nameplates]` to a file that can be read without
  signing in, and restart. A config that already sets `url` works as before.
  Without one, Dione logs once at startup that nameplates are off. Rust callers
  of the library: `NameplateConfig::url` is now an `Option<String>`, and
  `nameplates::DEFAULT_NAMEPLATES_URL` is gone.
- **Breaking:** a tool call that carries an extra or misspelled field is now
  refused, and nothing is done (#1088). The error names the unknown fields and
  the allowed ones; before, most tools ignored them and used the default. Values
  of a wrong type are not covered.
- Release metadata is also checked by the base branch's own scripts, which a
  pull request can't change (#623). The check refuses a release whose
  `Cargo.lock` gives the root package another version or is removed, and a version with
  characters SemVer doesn't allow. Branch protection has to require the new
  status for it to hold a merge back.
- Embed text never affects mention targeting, bell recall queries or evidence
  locators. A message with a shown embed is not sent to the attention provider,
  as for attachments.
- **Breaking:** `reply`, `send_dm`, `create_thread`, `no_rly` and `rephrase`
  return `message_ids` as strings, also when only part of a message was sent.
  They were JSON numbers, which JavaScript clients round to another ID. A caller
  that reads them as numbers has to read strings now (#1077).

- Test the Periapsis `OutcomeUnknown` say path: a bridge lost after the
  `say` frame is written leaves the answer's outcome unknown, and the spent
  handle is then refused (#1075). No behaviour change.

### Removed

- `gaie_archive reconcile`. The subcommand now fails at argument parsing.
- GAIE's outer 90 s request timeout and `DiscordArchiveError::RequestTimeout`.
- The `.pre-repair-*.bak` copy GAIE kept when it repaired a torn events
  file.
- Public Rust API. Dione's library surface has no external consumers and is
  not a compatibility promise. No `Cargo.toml` outside Dione's own checkouts
  depends on the crate. Removed or narrowed:
  - modules `principal_policy`, `discord::scheduling`, and `delivery_buffer`
    (now crate-private);
  - `pre_send::{NoRly, FeedbackSink, AuditSink, SinkError,
    SinkFailurePolicy, with_sinks}` and
    `no_rly::{OutboundJudge, AlwaysClear, JOURNAL_MAX_MESSAGE_LEN}`;
  - `gate::OutboundGate::check_channel*`,
    `contradictionary::{evaluate_block, BlockOutcome}` and
    `bell_rings::{evaluate_message, BellOutcome, BellStatus}`;
    `BellProvider` gains a required `connect`;
  - `rook::{ActorKey, ConversationKey, MessageKey, WorkspaceKey, EventKey}`;
  - `gaie::BackfillReport`, and `Archive::open` and `run_backfill` no longer
    take a `CorpusId`;
  - `StartupErrorKind::TeamsHttp`, `ReplyStoreErrorKind::OffloadClosed`,
    `PronounCache` and `ServerConstructionErrorKind::Definition`;
  - the Teams error kinds are crate-private, and `ProbeError.kind` and
    `ReplyStoreError.kind` are no longer public;
  - `teams::BotTokenProvider`, the public `teams::ClientSecretTokenProvider`
    and the type parameter on `TeamsEdge`. `teams::messages_router`,
    `read_request`, `reject` and `AdmissionPolicy::msteams` are added.
- `#[non_exhaustive]` from the last 23 public enums and structs, as the coding
  standards ask (#194). Nothing changes when Dione runs. Rust callers of the
  library can now match the enums without a catch-all arm and build the structs
  whose fields are all public, so a new variant or field will show up as a
  compile error. No `Cargo.toml` in any other repository we can read depends on
  `dione`.

### Fixed

- A hung tool call with 64 or more requests waiting behind it no longer hides
  that the MCP client closed stdin (#46). Once that call has run for 5 seconds,
  a further request is answered as not run, and requests still waiting when
  Dione stops are answered the same way. Notifications, permission requests
  included, have room for 64 more; past that Dione ends the connection. Stopping
  has two clocks: with a full queue, Dione reads past it once the running call
  has taken 5 seconds, and calls then get 5 seconds from the moment it sees that
  stdin closed. Calls that each finish sooner are served first, so the close is
  seen later. With a request to stop, or when the output breaks, those 5 seconds
  start at once.
- Dione keeps taking in Slack, Teams and Periapsis messages when the list that
  recognises repeats is full (#1160). It now forgets the oldest entry for a
  message your session already took; before, it refused new messages. A message
  that still waits is never dropped. A list that is already full recovers by
  itself.
- Allow is refused on a permission request that was edited after Dione posted it
  (#1147). Deny still works. Until you upgrade, don't click Allow on a request
  that Discord marks as edited: answer in the session's terminal.
- A permission request always shows its whole text, in code blocks (#1147).
- A permission request shows characters that change the direction of text as
  their code, such as `<U+202E>`. Before, they could make a command look
  different from the one that runs.
- `send_file` refuses files that hold Dione's own secrets (#1155). It checks the
  file that it opened, and knows the config file and its copies under any name
  (#1168). Only regular files are sent.
- `react` refuses an empty emoji, dots alone, and a custom emoji whose name
  Discord doesn't allow (#1156).
- `set_trace_level` and `set_stderr_level` show only Dione's own log lines
  (#1157). A level alone means all of Dione. `RUST_LOG` and `--log-level` work
  as before.
- In Claude Code, the text of a message can no longer pass for a message from
  somebody else (#1159). A tag of joined words in a message, such as
  `<my-tag>`, arrives as `&lt;my-tag>`. Tags with lookalike or invisible
  characters count too (#1168).
- Memory bells: `deadline_ms` bounds the whole evaluation, connect included,
  as the config template says. Before, it bounded only the recall, so in live
  mode a hung provider held each message for up to 5 s plus `deadline_ms`. A
  connect that outlasts the deadline continues in the background for up to
  5 s. Bells from a provider that was slow to connect can start on a later
  message instead of the first one (#1012).
- A half-written last line in `guild_mute_receipts.jsonl`, left by a crash
  during a guild mute, no longer stops Dione from starting. Dione logs a
  warning and ignores that line, and the next mute change removes it. That
  change locks the file, so a second Dione on the same state directory keeps
  its receipts. Corruption anywhere else in the file still stops startup
  (#987).
- The access-request `queue.json` is synced to disk before it replaces the old
  file, and its directory after. A crash or power loss could leave it empty or
  cut short, losing pending requests (#1001).
- A held message whose delivery panics or is cancelled no longer stays in
  flight until a restart. Part of it may already be posted, so its handle can't
  be used again: `no_rly` and `rephrase` answer that it is unknown or already
  used. The next sweep, within about 15 s, logs a warning and journals it as
  `expired`. A panic in a held Slack reply's send task counts too. Before, the
  error said that the handle was still live, so the next `no_rly` could post
  the reply twice (#1087).
- A Discord reply that fails in a way that may still have posted it (timeout,
  5xx, HTTP 408, lost response) now says so: `delivery_ambiguous: true` and
  "reconcile before resending", as `dione-send` does, so the sender checks the
  channel before sending again. `send_dm`, `no_rly` and `rephrase` report it
  too. The claim-once claim is still released. `dione-send` now treats HTTP 408
  as ambiguous instead of as a plain refusal. A long reply whose later part
  may have posted says so too, and a held one can't be released again, so
  that part is not sent twice (#1076).
- A saved inbox that holds an event from a plugin Dione doesn't have now loads
  (#1080). One such entry used to make the whole file unreadable, Teams and
  Slack messages included. Dione delivers the event with generic wording and
  then removes it, on Oh My Pi too. A malformed Teams or Slack entry is still
  refused. Periapsis events keep their stored values, so older releases still
  read them. Older releases still refuse a file that holds an event under a new
  plugin's name.
- Periapsis: a `heard` that the inbox already holds is refused as `busy`, and
  the body no longer shows `away`. When the inbox is unavailable, the body still
  shows `away`, and Dione now closes the connection so that the bridge
  reconnects and the person can try again (#1080).
- Slack: with a delivery delay set, a DM is one conversation, as
  `docs/slack.md` says. Its top-level and threaded messages share one window,
  keyed by the DM channel. Before, each top-level DM message opened a window
  of its own, so two quick DMs reached the host apart. Channel threads are
  unchanged (#1029).
- Config errors no longer show config values. A TOML error quotes the line it
  refuses, or the value itself, so a mistake on the `token` line could put the
  bot token in a config error event, a tool result or the log. Each error now
  gives only the line, the column and the kind of mistake, such as
  `invalid type`. It no longer lists the accepted values, or says which Dione
  rule refused one. `dione-send` adds the kind to its config error detail. The
  public `ConfigError::Parse` now holds a `ConfigParseError` (#1017).
- In a `require_mention` channel, a Discord message that mentions the bot is
  delivered even when it replies to a message that was dropped only for
  having no mention. Before, the reply was dropped too. Replies to a message
  dropped for any other reason are judged as before, whether or not that
  message mentioned the bot, with one exception: a reply to an ignored
  person's message is now delivered without the quoted text, as it already was
  when their message mentioned the bot (#702).
- A reply to a blocked bot's Discord message no longer carries the bot's words.
  A blocked bot is one that `access.allow_from` doesn't list. Its own messages
  are still dropped. A reply to one is still delivered under the channel's
  rules, with the bot's name, its ID and the ID of its message, but without the
  quoted text. Replies to your bot's own messages, and to bots on
  `access.allow_from`, keep the quote (#1007).
- Dione exits non-zero when an internal failure stopped it: a dead MCP output, a
  failed notification loop, the last live platform ingress, a resident
  control server that can't run, or a stdin read error in a mode where stdin
  ending stops the process (Codex with resident control detaches instead and
  keeps running). A service unit with `Restart=on-failure` now restarts it.
  SIGINT, SIGTERM and the MCP client closing stdin still exit 0. Before, every
  stop exited 0 and the failure showed only in the log (#1023).
- A panic in an MCP tool becomes that call's error, and the next call works.
  Before, it ended the stdio loop: Dione stayed up and messages still arrived,
  but the seat had no tools until a restart. The error says the call may have
  partly taken effect. The same holds for any other MCP request and for the
  resident control socket, where a panic used to close the connection (#1081).
- A plugin that crashes or hangs no longer stops the rest of Dione (#1080).
  Each plugin runs on its own thread, and its inbox writes run outside it, so
  Discord, Slack and Teams messages still arrive and the seat can still reply.
  A plugin that panics or takes more than 10 s to load is logged and left out.
  A plugin tool that takes more than 20 s is answered with an unknown outcome.
  A reply handle sent to the wrong plugin is refused as invalid arguments and
  stays usable. Dione now exits when the last live platform panics, as it
  already did when one failed, and shutdown gives a plugin 20 s to stop.
  Startup also stops when every plugin fails to load and nothing else is
  enabled. Rust callers of the library: `StartupErrorKind` has a new
  `NoPlatformLoaded`.
- A durable store's owner lane lets go of the store before it frees the
  next turn. Before, an operation whose caller was cancelled could still
  hold the store, and its file lock, for a moment after `drain_owned`
  returned, so reopening the store at once could fail as locked (#865).
- A private store unlocks its owner lock when it closes, rather than only
  closing the descriptor. A child process another thread was starting at
  that moment shares the lock until its `exec`, so a store reopened at once
  could fail as locked (#865).
- `add_channel` and `update_channel` refuse an argument they don't know, name
  it in the error, and save nothing. Before, they ignored it, so a misspelled
  `allowFrom` reported success and `add_channel` saved a channel that lets
  everyone speak. They also refuse a `require_mention` that is not a boolean.
  Before, `update_channel` ignored `"true"`, kept the old value and reported
  success (#1086).
- Slack: a failed write of the record of threads Dione has posted in no longer
  leaves the thread recorded in memory only. Memory changes after the record
  file is renamed into place, so until a restart Dione no longer treats a
  thread as recorded that disk doesn't have (#1002).
- `add_channel` and `update_channel` refuse an `allow_from` that is not an
  array of user ID strings, and save nothing. Before, they dropped entries
  that were not strings, so `[123456789]` was saved as an empty list and
  opened the channel to everyone. An explicit `[]` still means everyone.
  `add_channel`, `update_channel` and `remove_channel` also accept a numeric
  channel `id`, which they used to report as `missing id` (#1011).
- A `text_chunk_limit` smaller than one character no longer panics on
  non-ASCII text. The character is sent whole as its own chunk, on Discord
  and Slack. The check that a message with sentex locators fits in one
  Discord message now splits the text the way the send does, so it no longer
  passes a message that the send would split or refuse (#1013).
- An attachment's filename can no longer forge extra attachments or lines in
  a notification. The `attachments` field now shows each name as
  `download_attachment` cleans it before saving: without `[`, `]`, `;` or line
  breaks, and only the part after the last `/`. Before, notifications showed
  the name exactly as Discord sent it (#983).
- A Rook reply refused because its claim write may or may not have reached the
  coordination server now also releases that claim. Before, the server could
  hold it for the whole lease although this seat was not going to answer
  (#1078).
- claim-once: a `reply` whose claim write timed out or failed part way now
  counts as possibly claimed. Dione reports `done` once the reply posts, or
  releases the claim if it doesn't. Before, it treated the claim as never
  sent, so the server could hold it for the whole lease and then promote a
  second seat to answer the same message (#1014).
- A held Discord reply that resumes after posting only some of its chunks
  follows `reply_to_mode` for the rest. In `first` mode the resumed chunks are
  not threaded, and in `all` mode they reply to the reply's first chunk, or
  post without a reference if that chunk has been deleted.
  Before, the first resumed chunk replied to the original message again
  (#1015).
- Attention: losing a reviewed source to revalidation now also removes the
  review batches and evaluation samples that name it. Before, they stayed
  behind, so attention failed every maintenance pass and its store refused to
  open after a restart. A store already in that state opens again: Dione drops
  the leftover reviews and logs how many. Any other mismatch in the file is
  still refused (#1025).
- A resumed GAIE archive run fetches every message newer than its cursor.
  Discord doesn't document which messages `after` returns when more than 100
  are newer. If it returns the oldest, a run used to archive only the first
  100 per channel or thread and leave the rest for later runs. A resumed run
  now asks again from the newest message it has until a page is empty, which
  costs at least one more request for each stream with new messages (#1016).
- `[rate_limit]` values the limiter cannot run are refused when the config
  loads, even with `enabled = false`: `max_tokens = 0`, and a `window_secs` or
  `cooldown_secs` above 4611686018427387903. Before, they loaded, and with
  the limiter enabled a message panicked it and stopped Discord or Slack
  delivery. A refused reload keeps the last-known-good config. **Before you
  upgrade, fix these values:** a seat that has one, such as `max_tokens = 0`
  with the limiter disabled, will not start after the upgrade until it is
  fixed. Last-known-good does not help there, because it holds the same value.
  `dione-send` stops too: it reads the settings before it builds the request,
  so it refuses every send, `--dry-run` included (#1021).
- When PluralKit doesn't know a message yet, Dione asks twice more within a
  second before giving up (#639). PluralKit saves a proxied message after
  posting it, and with an ignore list an unknown sender's message is dropped.
- Dione no longer holds up other work while it writes two files (#1005). The
  `no_rly` journal is written off the async workers, still one record at a time
  and in order. The attention status file syncs without holding the lock that
  publishing a notice needs.
- A test of a cancelled Codex admission waits for the write to reach its gate
  instead of allowing the disk two seconds (#662).
- A test of disabled evidence markers publishes its own config, so another
  test running beside it can't turn them on (#469).
- A phantom canary alert is posted once, not again for every repeat of the same
  blocked call (#356). Repeats within five minutes are counted, and the next
  alert says how many there were and when. Every call is still refused, and
  every refusal is still logged. An alert that Discord didn't accept is posted
  again at the next blocked call. Set `repeat_window_seconds` under
  `[phantom_canary]` for a longer or shorter time, or to 0 for every alert.
  Rust callers of the library: `PhantomCanaryConfig` has a new field.
- An answered permission request keeps its DM, with the tool, description and
  input preview, and gains a line saying who answered (#8). It was replaced and
  then deleted. The other admins' copies are still deleted. A request close to
  Discord's length limit is now shown in part, with the file.
- A bell provider that was turned off or taken out of the config, and later put
  back, now gets a new session (#249). It used to keep its old one. The old
  session ends at the next event Dione handles after the change.
- Tests that publish the process-wide config now take turns, so they no longer
  fail at random under plain `cargo test` (#617). Tests only.
- When messages arrive together, a reply now says whose message it answers, as
  `|to=alice` after `|>message_id` (#1091). Before, the seat had to look the
  message up. A webhook's name that Dione couldn't verify is left out. A `|` in
  anyone's name is now shown as `¦` on these lines, so a name can't pass for
  another field.
- A channel with two `[[channels]]` entries no longer shows one policy and
  enforces another: `update_channel` and `remove_channel` change every entry for
  it, and loading such a config warns once. The last entry is the one enforced,
  as before (#449).
- The reference, the requirements and the config template now say that
  `allow_pk_systems` and `allow_pk_members` take only full PluralKit UUIDs
  (#984). They promised that 5-character short IDs work too, which Dione has
  always refused.
- `add_channel` refuses a channel ID given as a number above 2^53 - 1, which
  includes real Discord IDs (#1094). A client can round a number that long,
  which saved the entry for another channel.
- Two warnings no longer show a config value (#1135). A channel's `coordinate`
  that names no `[coordination]` block is logged by its length. A bell provider
  that can't be reached is logged by its alias, because the query part of its
  address can hold a key. The warning still gives the cause, such as the HTTP
  status, but no longer the text the provider answered with.
- `download_attachment` no longer reports success when a file can't be saved.
  The result names each failed file and why under `failed`, and is an error when
  nothing was saved (#351).
- Memory bells no longer reject a provider's whole answer because one memory is
  in a sub-scope of the provider's scope, such as `my-seat/persona` for
  `my-seat` (#332). The message lost all of that provider's bells and showed
  `partial_error` or `error`. A memory from any other scope still rejects the
  answer.
- Splitting a long message no longer makes a part that is only spaces or line
  breaks. Discord refused that part, and the parts after it were never posted
  (#1134).
- A long line inside a code block no longer makes Dione refuse the message
  because the line starts with backticks. If it doesn't close the block, it
  is split like any other line. A split also no longer cuts off a run of
  backticks that would then close the block early (#852).
- claim-once: a held reply released with `no_rly` or sent with `rephrase` now
  claims the message it answers, so two seats no longer both answer it (#637).
  If another seat has the claim, nothing is sent and the handle stays live. If
  the first part may or may not have posted, the claim is released, so another
  seat can answer the same message too (#1076).
- Dione remembers its Discord DM channels across a restart, in
  `dm-channels.json` in the state directory. Before, replying to or reading a
  known DM by its channel id was refused until the person wrote again or
  `send_dm` opened the channel. After a restart, a remembered channel works
  only while the person is in `access.allow_from`, isn't in
  `access.ignore_from`, and `dm_policy` isn't `disabled` (#47).
- **Breaking:** reactions on the bot's messages now follow the same access rules
  as messages (#404). Before, anyone who could see the message and wasn't
  ignored got through, as often as they liked. A reaction now arrives only from
  a channel you've configured (or a thread in one), from someone its
  `allow_from` admits, or in a DM from someone in `access.allow_from`. Another
  bot's reaction needs that bot in `access.allow_from`. If `[rate_limit]` is on,
  it limits reactions too. They're counted apart from messages, so reacting
  never costs someone a message. In a `require_mention` channel a reaction on
  the bot's own message counts as a mention, so those still arrive. To get back
  reactions you now miss, add the channel under `[[channels]]`, or the person's
  Discord user ID to that channel's `allow_from`. For DMs, use
  `access.allow_from`, which also lets the person send DMs. In a channel limited
  to PluralKit systems or members, list the Discord account too, because a
  reaction doesn't say who is fronting.
- Dione can reply in, read, type in and manage a thread it hasn't seen since it
  started, when the thread belongs to a configured channel (#308, #413). It
  used to refuse until a message arrived there. Now it asks Discord for the
  thread's parent once and remembers the answer. The refusal says which it was:
  the channel isn't permitted, or the lookup at Discord failed. Every other
  access rule is unchanged. Rust callers of the library: `MessagingErrorKind` and
  `DeliveryCause` have a new `OutboundLookup` variant, and `TypingError` has
  `Lookup`.
- **Breaking:** `search_messages` no longer shows that a word was used in a
  channel the seat can't read (#477). Such hits were left out, but `has_more`
  still counted them. Dione now lists the server's channels first and asks
  Discord to search only the configured ones and their threads. If you name
  channels, those it can't read are left out, and if none is left, the search is
  refused instead of finding nothing. So is a search over more than 500
  channels: name fewer. If you name more than 500, it is refused before Dione
  asks Discord anything. A thread Dione hasn't seen since it started is searched
  if you name it. If Discord can't look up a configured channel just then, the
  answer names it in `not_searched`: hits in it may be missing. A configured
  channel that is gone or hidden from the bot is looked up at most once a minute.
- A forwarded message now arrives with its text and attachments, marked as
  forwarded (#337). Before, it arrived empty, because Dione never read the copy
  Discord sends with a forward. Live delivery, message reads, pins, search and
  attachment downloads all cover it. The forwarded words never count as a
  mention or ring a bell, and a forward is not sent to the attention provider.
  Text that is only in a forwarded embed is not shown yet. Rust callers of the
  library: `MessageEvent` has a new `forwarded` field.
- **Breaking:** `access.ignore_from` now covers whoever wrote a forwarded
  message (#373). While the list has entries, a forward from a person on it is
  dropped, and so is one whose author can't be found, such as a message from a
  server or channel the bot can't read. **A seat with an ignore list therefore
  gets no forwards from outside.** Replies to a dropped forward are dropped too.
  A forward of a bot's answer to a slash command is judged by that bot.
- **Breaking:** `access.ignore_from` now covers whoever made a webhook. A person
  on the list could still reach the seat by posting through a webhook they made.
  Its new messages and edits are now dropped, and a reply to one of its earlier
  messages carries no preview of it. PluralKit messages are still judged by the
  person behind them (#484).
- **Breaking:** `no_rly_condense` and `no_rly_vacuum` refuse a call with a
  misspelled or unknown argument, or a cutoff that is not a whole number of
  days, and name it. They used to take the default cutoff and delete records
  (#1088).
- **Breaking:** a click on Allow or Deny in a permission DM is no longer lost
  while the message says "Allowed" (#98). The session gets the answer before
  Discord is updated, so it arrives even if another process with the same bot
  token responded to the click first, or if the click came before Discord
  confirmed the DM. The message now says that the answer was sent to the
  session: Dione isn't told whether the request was already answered in the
  terminal. If an answer can't be used, the person who clicked is told and the
  log says why: Dione restarted since, the request belongs to another process,
  it was already answered, or the session isn't taking events. Buttons posted
  before the upgrade can't be used; answer those in the terminal. Rust callers
  of the library: `SharedState::pending_permissions` is keyed by request ID,
  `PendingPermission` lists its prompts and can only be made by Dione itself,
  `remove_permissions_by_request_id` is gone, and `PermissionError` has a new
  `NotDelivered`.
- A permission request too long for one Discord message now reaches the admins
  (#164). It used to be dropped, and the session waited in its terminal. The
  message says it shows only part of the request, and a file with everything
  Dione received is attached. Such a request can only be denied in Discord; to
  allow it, answer in the session's terminal (#1174). If Claude Code had already
  cut the request, the message says that too. That alone doesn't take Allow
  away.
- A long message is refused, before anything is posted, when splitting it would
  end a part in a hand-written evidence marker. A reader could have taken that
  marker for one Dione attached. The error names the part (#685).
- Someone on `access.ignore_from` no longer gets through while PluralKit
  doesn't answer. If the list has any entry, a PluralKit message whose sender
  can't be confirmed is now dropped, and so are its edits. Without a list
  nothing changes (#639).
- With Codex, an edit to `preamble_mode` or `preamble_template` under
  `[delivery]` takes effect with the next message, without a restart (#372).
  With `"first"`, a session that already had the preamble doesn't get it again,
  even if its text changed. Rust callers of the library:
  `CodexDeliveryConfig::resolve` and `HarnessSession::start` take the published
  configuration, and `CodexDeliveryConfig` no longer implements `Debug`.
- When Dione can't record a Discord message, edit or deletion, it logs an error
  with the IDs and says to restart (#355). As before, it doesn't deliver the
  event. It used to drop it without a word, and then every later one as well.
- After a restart, a message that attention delivers again names its sender by
  nickname, global name or username, as it would have the first time (#1032). It
  showed `<@id>`. A forward from the same channel is no longer shown as a reply
  (#1006).
- The reading tools, such as `fetch_new_since` and `get_message`, no longer show
  a forward as a reply (#1186). They gave the forwarded message's ID as
  `reply_to_message_id`, often one the agent can't open, and could give its
  author as `reply_to_user_id`. With `response_version` 2, `relation` still says
  where a forward came from.
- `dione-send` runs the pre-send hooks when `[pre_send]` is enabled, as its
  documentation says (#1009). It ran none. The hooks only log, at `info` and to
  stderr, so `dione-send` prints and sends the same as before.
- `dione-send` refuses a message that ends in a hand-written evidence marker, or
  would be split so that a part does (#1132). `reply` already did. Nothing is
  posted, and the reason is `contradictionary_bounce`.
- A guild mute or unmute that failed because the disk refused it no longer takes
  effect at the next start (#1136). Its line is removed from the log again. If
  that fails too, the error says that the change may still take effect. While
  another Dione writes to that log, a start waits. Where files can't be locked,
  it reads the log without waiting and logs a warning. If locking fails for
  another reason, Dione doesn't start and says why.
- A held message whose send was cut off while Dione was stopping now gets its
  row in the journal (#1136).
- When too many messages are held, Dione first drops one whose send was cut off
  and so can't be used any more, not a usable one (#1136).
- Dione keeps at most 1,000 Slack display names in memory (#1003). There was no
  limit. Above it, the oldest name is looked up again when it is needed.
- With Codex, a Discord message that was still in the saved inbox when Dione
  restarted can be answered again (#355). Replies, reactions and the other
  message tools were refused in most channels, because Dione had lost its record
  of the message. It now fetches the message and checks the sender and the
  channel under the current rules. If the message was deleted or its text has
  changed, or if it came through a webhook or is a forward, it gets no new
  record and the error says why. This doesn't cover messages that were delivered
  together as one batch. Rust callers of the library: `TargetError` has a new
  `Queued` variant.
- After a restart, Dione can delete, pin, react to, reply to and start a thread
  from messages it sent before (#486). It used to refuse them, because it only
  knew what it had sent since it started. It now asks Discord who wrote the
  message. Other people's messages are treated as before.
- The log now says why a webhook message's sender couldn't be established,
  with a warning the first time for each webhook and cause (#639). Before, the
  message was lost without a visible line, for example when the bot lacked
  Manage Webhooks. Dione also no longer looks up the webhook in channels it
  isn't configured for, nor for the answers to other bots' slash commands. It
  remembers a refused lookup for a minute, so a permission you grant can take
  that long to work.
- **Breaking:** a webhook message whose creator Discord doesn't name now arrives,
  marked as unverified, instead of being dropped (#639). That is only on channels
  with no identity filter, and only while `access.ignore_from` is empty. The mark
  is `sender_verified: false`, or `|unverified` in a batch. Nothing needs
  migrating: the attention store saves these as `unknown`, which older versions
  can read. An identity filter, or any entry in `ignore_from`, still drops them.
  Rust callers of the library: `NotificationEvent::MessageEdit` has a new
  `sender_verified` field.
- A tool call that hangs no longer keeps Dione running after its session ends
  or it is told to stop (#46). Calls already received get 5 seconds; one that is
  still running then is answered as of unknown outcome, since it may have partly
  taken effect. Before, the process stayed up and kept taking events.
- A click on Allow is refused if the permission request was edited after Dione
  posted it (#1147). A session could rewrite a waiting request with
  `edit_message`, its own or that of another session with the same bot, and an
  admin would allow a command they never saw. Putting the text back doesn't
  help. Deny still works. Until you upgrade, don't click Allow on a request that
  Discord marks as edited: answer in the session's terminal.
- A permission request shows its whole text (#1147). The description was read as
  formatting, and a command could close its own code block, so a part could be
  hidden behind a spoiler. Both are now in code blocks they can't close.
- A held reply that has posted a part, and is then rephrased and held again,
  still counts that part. If the next send may have posted, the handle can't be
  used again, and the answer names every part known to be in the channel.
  Before, the new handle stayed live, so another release could post the text a
  second time.
- Hand-written evidence markers: the check that refuses one at the end of a
  message now ignores whitespace around the message. A marker followed by a
  space or a line break got through, and a reader that trims the message could
  have taken it for one Dione attached (#684).
- `get_channel` returns the `guild_id` of a guild channel, so a caller can
  build a message link (#295).
- Fix the type errors that kept Dione from compiling on macOS. The private
  store code mixed `mode_t`, which is 16 bits there, with 32-bit file modes.
  Linux behaviour is unchanged (#1127).
- The PronounDB lookup has limits (#616). An answer over 16 KiB is refused.
  Dione remembers at most 1,024 answers and, separately, 1,024 failures. At most
  8 requests are open at once, and at most 64 people are being looked up; past
  that, a message goes out without pronouns. Several messages from one person
  share one request. The deadline now includes the wait for a free request. A
  failure is remembered for at most a minute, or for `cache_ttl_seconds` if that
  is shorter; it used to hide the person's pronouns for all of that time.
- Codex: when a send gets no answer, Dione now looks for the message in the
  thread before sending it again, so Codex is less likely to get it twice.
  While a turn is running and the message doesn't show yet, delivery waits
  for three looks at most, usually about 15 s, or less if the turn it was
  steered into has ended, and then sends it again, which can give a double
  message. Dione also sends again without that check if Codex refuses to
  list the thread or shows no message ids, if listing breaks the connection,
  and after a restart (#178).
- Codex: when a turn ends just before a message arrives, Dione reads the
  thread again and delivers the message at once. Before, the refused
  `turn/steer` waited out the retry delay, and later messages waited behind it
  (#272).
- **Breaking:** a reply to a webhook or PluralKit message that Dione refused no
  longer carries that message's words when `access.ignore_from` is empty. With a
  list, it already didn't. Dione doesn't record such a refusal, so it leaves out
  the words of every webhook or PluralKit message it has no record of
  delivering: also one from before a restart, one more than 7 days old, or one
  that didn't mention the bot where that is required. The reply itself still
  arrives, with the ID of the message it answers (#1133).
- **Breaking:** a failure in live delivery no longer stops Dione (#657). Its MCP
  tools stay up, and it tries again after 1 to 30 seconds: when another consumer
  still holds the Codex inbox, when the worker that hands saved messages to
  Codex or Claude can't save the inbox, and when the Codex thread can't be saved
  at startup. Before, the first two ended the process, and the last refused to
  start. Oh My Pi already retried, but only the log said so. While delivery is
  down, `event_queue_status` and `get_version` give the reason and the time in a
  new `live_delivery` field, every tool result says it (the start hook's inside
  its answer), and Claude also gets a channel message when delivery goes down
  and when it works again. A crashed delivery worker is reported the same way,
  but needs a restart. Discord messages that arrive while another consumer holds
  the Codex inbox are saved for that consumer and not delivered later (#659). A
  Discord message that can't be saved for Codex, for example because the disk is
  full, still stops Dione, as before. An inbox that can't be opened, and
  settings that aren't valid, still stop the start. Watch `live_delivery` if you
  relied on the process ending: a service manager no longer sees these failures.
- Tests in one process no longer leave settings, coordination events or send
  hooks for one another (#1053). Tests only.
- A test that publishes the config without holding the test lock now fails and
  says so (#1053). Tests only.
- A test of a stopped Periapsis bridge allows a busy machine time to encode its
  large message (#1053). Tests only.
- A `reply_to` or react target that Dione admitted and then saw deleted no
  longer posts a false `PHANTOM CANARY` alert (#815). The reply or reaction is
  refused with reason `target_deleted`, and Dione makes no Discord request for
  it. Without a current deletion record, the usual target checks still apply.
- Claude resident inbox shutdown waits for accepted durable operations after
  joining the delivery pump, including when the pump fails. Ingress must finish
  before shutdown; canceling shutdown does not promise quiescence.

## [0.92.2]

### Fixed

- Periapsis: a `heard` the inbox already holds (same body, conversation and
  turn) is answered `state away` and `done` at once. The voice contract never
  resends a turn, so only a misbehaving bridge produces this, and Dione now
  logs it as a warning. Before, the inbox stored nothing new, so the seat
  never saw the fresh reply handle and the person waited a whole turn
  timeout. The wire contract is unchanged (#1030).

## [0.92.1]

### Changed

- claim-once no longer tells the losing seat "no reply needed" (#968). The
  `done` push and the busy error now say: don't repeat that answer, add
  anything new by replying to the winner's reply, and if the message invites
  the room, send your own voice without `reply_to`. The oh-my-pi event
  preamble drops "reply when appropriate" for the same rule: answers that want
  one reply are deduplicated; ordinary conversation is company.

## [0.92.0]

### Added

- Periapsis voice endpoint (#928, step 1). `PERIAPSIS_BODY_TOKEN` enables a
  WebSocket listener on `PERIAPSIS_LISTEN_ADDR` (default `127.0.0.1:3979`)
  that speaks for the one body named in `[periapsis] body`, under the voice
  endpoint contract's protocol 1. Each `heard` becomes a resident inbox event
  with a single-use reply handle; the new resident tool `periapsis_say`
  answers it once, and Dione sends `say`, `done` and `state idle`. A turn the
  seat does not answer within `turn_timeout_secs` (default 60) speaks
  `timeout_notice`, if set, and ends. `played` and `interrupt` become inbox
  events too; every voice event carries `source: voice` and `private: true`.
  Turn state lives in the connection's task, so a drop or restart ends the
  turn. A queue holding a Periapsis event cannot be read by an older Dione.
  Startup refuses `PERIAPSIS_BODY_TOKEN` in `--mode oh-my-pi` until the
  extension can consume voice events (#929).
- Periapsis bounds: `heard.text` and the `spoken` of `played` and `interrupt`
  are capped at the inbox content limit, `MAX_CONTENT_BYTES` (262,144 bytes).
  A longer frame is refused whole with `error bad_frame`, never truncated, and
  an open turn stays open. `[periapsis] timeout_notice` is capped at 1,024
  bytes when the config loads. Conversation ids must be canonical lowercase
  hyphenated UUIDs; any other spelling is `bad_frame`.

## [0.91.1]

### Security

- Update `serde_json` to 1.0.157 to address RUSTSEC-2026-0649 and
  RUSTSEC-2026-0650.

## [0.91.0]

### Changed

- Discord and Slack hold, release and rephrase replies and write their diary
  records through one platform-independent owner in `no_rly` (#833). One rule
  decides what a send records: a complete send writes every record, a partial
  send that a held handle resumes writes nothing until the rest lands, and a
  partial send that nothing resumes writes only its `auto` records. A Slack
  held reply that a clean `auto` rewrite posts in part now records those
  `auto` records when the rest lands, as Discord does. A Slack direct reply
  that is rewritten and then held now keeps its `auto` diary records, as
  Discord's does; before, they were lost. The log line for a held reply no
  longer names the Discord channel.
- Breaking library API: `dione::no_rly::delivery::PostedMessages` is generic
  over the message ID, defaulting to Discord's `MessageId`, so existing uses
  compile unchanged. `DeliveryProgress::Slack` now carries
  `Box<PostedMessages<SlackTs>>` in place of `Vec<SlackTs>`, so a partly
  posted Slack reply always names its first chunk.
- No Slack code remains under `src/discord` (#843). Access requests, which
  Discord and Slack share, move from `discord::access` to a crate-level
  `access` module, and the `no_rly` and `rephrase` results for held replies
  move to `no_rly`. Behaviour and tool output are unchanged.

## [0.90.1]

### Fixed

- The Oh My Pi extension shows a delivery pause again after delivery has
  recovered (#841). It used to show each status message only once for the
  bridge's lifetime, so a second pause was silent. When delivery binds or
  recovers after a pause or wait, the extension now shows "Dione delivery
  resumed."

## [0.89.1]

### Fixed

- The Oh My Pi extension no longer reports "delivery paused" at OMP startup
  before anything has failed (#838). Interactive OMP starts MCP servers after
  `session_start`, so the bridge now retries quietly for 30 seconds while the
  Dione control socket is absent or refuses connections, then reports the
  pause. A session whose transcript OMP has not yet saved shows a wait message
  instead of a pause. Status messages name Dione rather than Teams for every
  resident provider.

## [0.89.0]

### Added

- Slack provider over Socket Mode (#785). Setting `SLACK_APP_TOKEN` and
  `SLACK_BOT_TOKEN` connects one workspace. Admitted events enter the host's
  durable inbox before their envelope is acknowledged, and Slack redelivers an
  event whose inbox write is not confirmed durable (#809). Edits and deletions
  arrive as separate revisions of the same message. Events carry the sender's
  display name in `meta.user` in Discord's `ID=name` form, so the app manifest
  needs the `users:read` scope (#810). See [Slack](docs/slack.md).
- Slack follows Discord's access rules (#810, #821). An allowed channel
  answers every person in the installing workspace unless its
  `[[slack.channels]]` `allow_from` names senders; that list then admits its
  senders on its own. `ignore_from` overrides every other list. A bot is
  answered when its user ID is in `allowed_users`, `admins` or the channel's
  `allow_from`. `external_users` defaults to `"deny"` for Slack Connect
  channels and senders; `"allow_listed"` admits listed ones. The top-level
  `[mentions] patterns`, `[rate_limit]`, `[delivery] delivery_delay_ms` (and a
  channel's override) and `timezone` apply to Slack. A message in a thread
  Dione has posted in is directed at Dione, as a reply is on Discord.
  `[slack] free_response_channels` admits every message in a listed channel
  without a mention (#806). `[slack]` rereads when `config.toml` changes.
- Slack admits Slack DMs from at most one Slack user per Dione process
  (#807), because a host gives a process one context. `[slack]
  direct_message_users` names that user and defaults to every allowed user
  and admin; if it covers more than one user, Slack refuses to start and names
  them, and `approve_access` refuses a second Slack DM user. The limit counts
  Slack DM users only: Discord DMs and Teams personal chats on the same Dione
  share the host context and are not refused. `[slack] dm_policy` takes
  Discord's `queue` (default), `drop` and `disabled` values (#821). `queue`
  records an unknown sender's DM in the shared access-request queue, where
  `list_access_requests`, `approve_access` and `deny_access` handle it; listed
  requests now carry a `platform` field.
- `slack_reply` posts in the event's thread through a sealed reply handle, and
  `slack_read_thread` reads that thread; both recheck the current policy on
  each call. `slack_reply` runs the contradictionary and pre-send hooks as
  Discord's `reply` does (#808, #810): a block-tier match holds the reply in
  the shared consent gate until `no_rly` or `rephrase`, `no_rly_hooks`
  bypasses named hooks with an audit record, and the diary records match
  Discord's. `[slack] text_chunk_limit` (default and maximum 40000) and
  `chunk_mode` split a long reply; a held reply that only partly posts resumes
  with just its unsent chunks (#821). Web API calls honor `Retry-After`.
- Claude Code mode accepts Slack and Teams events (#797). Dione stores them in
  `claude-inbox.json` and writes them as `notifications/claude/channel` after
  `notifications/initialized`, oldest first; a restart on the same state
  directory replays what is left, and a second Dione there fails at startup.
  Library API: `HarnessSessionErrorKind::Claude`.

### Changed

- Dione starts without a Discord token when Teams or Slack is enabled, and
  then removes the Discord tools.
- Slack and Teams hand events to Codex and OMP through one resident inbox
  contract (#796, design in `docs/design/resident-inbox.md`). Teams on Codex
  now sends the receive time as the meta key `timestamp`, not `ts`; frames
  already queued keep `ts` until the inbox drains. OMP writes
  `omp-inbox.json` version 2 and still reads version 1. A Teams activity that
  no host can store returns `503` and mints no reply authority. The Codex
  replay-capacity error now reads "resident replay-identity capacity is full".
- **Upgrade note for OMP hosts with Teams.** Breaking OMP control surface
  (#789): the private controls `teams_bind_session`, `teams_check_session`,
  `teams_recover_session`, `teams_unbind_session` and `teams_ack_event` are
  now `resident_*`, and the bundled OMP extension reads
  `DIONE_RESIDENT_CONTROL_SOCKET` and `DIONE_RESIDENT_SESSION_STORAGE` in
  place of `DIONE_TEAMS_CONTROL_SOCKET` and `DIONE_TEAMS_SESSION_STORAGE`.
  There are no aliases: an OMP host that still sets only the old names loads
  the extension inactive, reports no error, and leaves Teams events
  undelivered in Dione's inbox. Rename both variables in the OMP host
  environment and upgrade Dione and the extension together. Saved receipts
  keep their `dione.teams.receipt` type.
- Breaking library API (#796): `dione::composition` and
  `dione::teams::delivery` are removed, with `TeamsDelivery` and
  `TeamsDeliveryError`. `HarnessSession::codex_admission` is removed, and
  `TeamsResidentBridge::new` and `new_durable` are no longer public.
  `HarnessSessionErrorKind::TeamsUnavailable` is now `ResidentUnavailable`.
  `TeamsRuntimeErrorKind` variants that carried `TeamsDeliveryError` now carry
  the resident inbox error, and the new `EventShape` variant reports an
  activity no host can store.
- Breaking library API (#808, #821): in `dione::no_rly`, `Released::message_ids`
  is now `delivered: Delivered`, and `Rephrased::Sent` carries `delivered` in
  place of `message_ids`. `Delivered` is `Discord(Vec<MessageId>)` or
  `Slack(SlackReplyReceipt)`. `ConsentGate::bounce` takes
  `impl Into<HeldReply>`. The exhaustive `DeliveryCause` gains
  `SlackUnavailable`, `Slack` and `SlackPartial`, and the exhaustive
  `DeliveryProgress` gains `Slack`, so a `match` on either needs new arms.
  New public items: `Delivered`, `HeldReply`, `SlackReplyRequest`, and
  `dione::slack::SlackPartialFailure`, which `SlackPartial` carries and which
  says whether the first unsent chunk may have posted.

## [0.88.1]

### Removed

- Remove the unwired receipt-gate lab fixture (#216) and its self-contained
  tests. Nothing called it. Active Discord verification and consent gates are
  unchanged.

## [0.88.0]

### Removed

- Breaking MCP surface: remove the `render_latex` and `render_latex_to_channel`
  tools and the LaTeX renderer behind them (#776). Their images rendered light
  grey on white and some commands, such as `\pmod`, did not render. Post
  pre-rendered images with `send_file` instead. Earlier versions kept each
  `render_latex` image as `dione-latex-*.png` in the Dione process's temporary
  directory (`$TMPDIR`; when unset, `/tmp` on Linux or the per-user temporary
  directory on macOS) and never deleted it. These files
  reproduce caller-supplied text and Dione no longer uses them; delete them.
- Drop the `typst`, `typst-render`, `typst-assets`, `typst-as-lib`, `mitex` and
  `png` dependencies, removing 225 packages from `Cargo.lock`. Remove the
  advisory exceptions and the `MPL-2.0` license allowance that only those
  dependencies needed.

## [0.87.3]

### Changed

- Replace real people's names, account handles and private home-directory
  paths in tests, fixtures, docs and audit logs with invented names, role
  words and placeholders.
- Let the known-identities scan exempt one exact public string in one named
  file (`path<TAB>text`), and apply each such entry inside the allow file too.
- Limit the published crate to `src/` and the README with an explicit
  `include` list. Tests, fixtures, docs, audit logs and CI scripts are no
  longer packaged; the crate drops from 436 files to 215.

## [0.87.2]

### Changed

- Use an invented construct name and invented Discord IDs in test fixtures and
  configuration examples instead of real ones.

## [0.87.1]

### Security

- Update Tokio to 1.53.3 to address the Unix `AsyncFd` I/O-safety advisory
  RUSTSEC-2026-0386.
- Update `rmcp` to 3.11 to address the unbounded response buffering in its
  Streamable HTTP client (RUSTSEC-2026-0462), which the bell memory provider
  uses. Update `url` to 2.5.9 to address RUSTSEC-2026-0592.
- Record exact advisory exceptions for the unmaintained `chrono` and `chrono-tz`
  crates (RUSTSEC-2026-0543, RUSTSEC-2026-0555), which have no patched release.
  The migration is tracked in the dependency maintenance record.

### Changed

- Reorganize the README around first-time setup, move detailed configuration
  and delivery contracts to the operator reference, and use locked dependencies
  in the source-install quick start.

## [0.87.0]

### Added

- Pin outbound evidence locators per seat with `[delivery] evidence_marker_version`
  (`"v2"` or `"v3"`). Omission remains concretely V3; reading older formats and
  the independent evidence enable switch are unchanged.

## [0.86.1]

### Added

- Log Teams ingress rejection categories, remediation and validated IIS request
  correlation IDs without credentials, Activity content or raw error values.
- Pin the Teams SDK v2.1.1 compatibility target and a synthetic personal-message
  fixture that protects the current scoped authentication and reply contract.

## [0.86.0]

### Added

- Add `channel_effective_audience` to enumerate a bounded observed channel
  audience using the existing permission evaluator. Return viewer identities,
  unresolved permissions, census completeness, and observation times without
  treating partial member reads or private-thread uncertainty as denial.

## [0.85.1]

### Fixed

- Wait for owned binding publication and completion in the cancellation test
  instead of imposing two-second disk I/O deadlines.

## [0.85.0]

### Changed

- Sentex locators drop the leading-zero padding: `reply` and `send_dm` now emit
  `[🔍=v3:<role>:<token>]`, where the token is the handle's minimal-width
  big-endian bytes in unpadded base64url (handle 2326 → `[🔍=v3:claim:CRY]`
  instead of `[🔍=v2:claim:AAAAAAAACRY]`). Decoding is canonical: it rejects
  an empty token, padding, non-base64url characters, a leading zero byte and
  zero. v1 and v2 markers remain readable and project as written. Hook and
  audit metadata report `sentex_transport` as
  `terminal-visible-role-suffix-v3-after-hooks`. The 124-byte marker budget is
  unchanged and is now computed from the actual token lengths (#541).
- Rollout: 0.84 and earlier silently ignore v3 markers, and rolling back to
  0.84 does not recover the v3 locators already sent. Upgrade all
  evidence-enabled seats together (#541).

## [0.84.1]

### Fixed

- Make the concurrent attention ordering acceptance test independent of elapsed wall time while preserving real provider requests, successful judgments, and direct-delivery ordering checks.

## [0.84.0]

### Fixed

- Share cached user identity display across claim refusals, batch rosters and human event metadata; keep machine user IDs unchanged and avoid duplicate explicit pronouns.
- Recover Teams session transitions from verified saved receipts when an acknowledgement response is lost.
- Retain a single owner for Teams reply authorities and keep durable queue snapshots owner-only on Unix.
- Upgrade legacy durable file permissions only inside verified private state directories, preserving the existing lock inode; refuse exposed layouts.
- Preserve typed retained-state decode failures and validate deserialized Rook publication requests.

## [0.83.0]

### Added

- Preserve the main branch channel visibility tool and channel, thread, and role permission metadata in the typed Discord refactor.

## [0.82.0]

### Added

- Add durable Rook publication claims and idempotent text replies, preserving uncertain outcomes and exact Discord reply references.

## [0.81.0]

### Added

- Add recipient-authorized original-message and context reads with revision checks, bounded lookups and typed access outcomes.

## [0.80.0]

### Added

- Add a durable Rook recipient owner with shared handling claims, bounded retries and replay. Share atomic snapshot persistence with Codex.


## [0.79.0]

### Added

- Add a bounded internal Discord observation path for authorized creates and
  edits, independent of ordinary mention handling and reply authority.
- Preserve source-qualified occurrence identities and require exact-revision
  reads for partial or reference-ambiguous edits.
- Apply recipient room exclusions, sender and self-loop checks, and a shared
  preprocessing deadline. Production observation delivery remains disabled
  until the durable Rook owner and authenticated tools are connected.

- Deliver authenticated Teams events to saved Oh My Pi sessions and reply through
  the existing native Teams reply authority. Require an exact conversation
  allowlist, a private Unix control socket, and a saved file-backed OMP transcript.
- Retain Teams events across child restarts, deduplicate retries, and acknowledge
  delivery only after synchronizing the matching saved-session receipt. Keep stale
  bindings and leases from settling another session's work.

### Changed

- Breaking Rust API: require explicit allowed conversations in Teams admission
  policy and add exhaustive error variants for OMP lifecycle, conversation denial,
  and lost admission responses. Existing Teams setups must configure
  `[teams].allowed_conversations` before enabling the listener.

### Fixed

- Keep accepted work owned through shutdown, complete remaining drains after a
  join failure, and prevent a blocked stdin worker from holding process exit
  after those drains finish.
- Report uncertain notification writes without treating them as confirmed failure,
  and present external Discord and Teams event content as user-role context in OMP.

### Durable queue ownership

### Changed

- Extract common durable queue ownership and storage behind the existing Codex
  inbox codec, preserving legacy inbox records, replay identity, lease settlement,
  and cancellation behavior.
- Move Teams admission into explicit composition and keep resident consumption
  authority separate from public consumer identifiers.
- Breaking Rust API: expose exhaustive shared queue and host delivery error kinds,
  use typed endpoint bindings, and require explicit Teams adapter construction
  from prepared Codex admission queues.

## [0.78.0]

### Added

- Add opt-in `response_version: 2` to `get_message` and `fetch_messages`, with
  module-scoped identities, original timestamps, sender and reply metadata,
  attachments, and explicit observation limits.
- Report history direction, effective limits, observed message boundaries, and
  a pagination hint without claiming that more history is available.
- Return fixed, safe context error messages and separate receipt outcomes.
  Omitted versions and version 1 retain the existing response format.

### Observation validation

### Changed

- Reject Discord observations with mismatched message or channel identities
  before returning data, writing read receipts, or downloading attachments.
- Return typed observation errors when provider timestamps cannot be represented,
  instead of substituting the current time; preserve timestamp precision and
  the original offset unless a display timezone is configured.
- Breaking Rust API: add `MessagingErrorKind::Observation(ObservationError)`
  to the public exhaustive error enum. Downstream exhaustive matches must
  handle this variant.

### Fixed

- Correct six Rustdoc links and a TOML example exposed by strict documentation
  checks.

## [0.77.0]

### Changed

- Keep durable Codex inbox writes owned through caller cancellation, offload
  filesystem work, and drain admitted operations before delivery shutdown.
- Publish queue wakeups and live bindings from the operation that owns the
  durable write, preserving duplicate admission and provider replay policies.
- Breaking Rust API: expose typed queue operation completion uncertainty,
  retain concrete persistence causes, and migrate Codex, Teams, and harness
  callers to asynchronous queue preparation and owned operations.

### Fixed

- Reconcile a changed Codex thread binding after receipt settlement before
  leasing another event, discarding the old client and resetting its preamble.
- Preserve uncertain mutation outcomes without claiming rejection or blindly
  retrying an operation whose completion is unknown.

## [0.76.3]

### Changed

- Apply the project formatter to existing Discord modules without changing behavior.

## [0.76.0]

### Changed

- Register Discord history, pins, message retrieval, attachment downloads, and
  search with their owner, preserving argument and response compatibility,
  current configuration checks, and resident access policy.
- Retain concrete cursor, search parsing, and attachment download error causes
  through typed owner boundaries.

## [0.75.0]

### Changed

- Register pin, unpin, delete, and thread creation tools with the Discord owner,
  retaining their schemas, optional arguments, authorization, and wire responses.
- Keep management tools in the checked default registry when optional modules
  attach, with explicit resident access and current configuration on each call.

## [0.74.0]

### Changed

- Register Discord metadata tools with their owner while preserving discovery,
  request parsing, current configuration, and resident access behavior.
- Validate all default Discord registrations for duplicate and reserved names,
  including when optional module tools are attached.
- Breaking Rust API: `DioneServer::new` returns `ServerConstructionError`, retaining
  concrete definition and registration failures through startup.

## [0.73.0]

### Changed

- Preserve concrete causes in Teams authentication, reply authority, admission,
  and runtime errors while keeping public error responses free of private data.
- Breaking Rust API: expose exhaustive error kinds and distinguish authority
  mutations with uncertain durability from failures before the current mutation.
- Retain both admission and authority-cleanup failures without treating a prior
  storage synchronization failure as a committed current activity.

## [0.72.0]

### Changed

- Register the reply tool from Discord, which now owns its schema, typed
  arguments, execution, and wire response projection.
- Preserve current evidence settings during tool discovery and reload current
  configuration for each reply through shared owner services.
- Breaking Rust API: construct MCP servers with explicit reply event services
  and handle tool-registration errors; access owner services through borrowed
  accessors instead of replacing public service fields independently.

## [0.71.0]

### Changed

- Carry distinct Teams tenant, application, bot, actor, conversation, and activity
  identities through authentication, reply authority, durable deduplication, and
  resident delivery while preserving opaque spelling and serialized values.
- Breaking Rust API: admission policies and OAuth configuration require typed
  application and tenant IDs; reply receipts expose typed activity and conversation
  IDs. Reject malformed coordinates before exposing stored reply authority.
- Treat a malformed successful Connector receipt as an uncertain send with consumed
  reply authority, preventing a second send through the same handle.

## [0.70.0]

### Changed

- Carry typed, scoped message observations through live delivery and every
  harness adapter, with distinct nonempty ordinary batches, managed deliveries,
  and operational controls.
- Move host text presentation out of common event contracts and preserve
  historical durable payloads through a private Codex compatibility encoder.
- Preserve ordered evidence locators and concrete parser causes independently
  of Discord SDK author binding.
- Validate coordinator message, channel, and user identifiers before publication
  so malformed pushes cannot terminate subsequent live notification delivery.
- Breaking Rust API: migrate delivery interfaces, coordinator event identities,
  and evidence parser errors to typed contracts; remove the old batch and
  coalescing interfaces with their callers.

## [0.67.2]

### Fixed

- Preserve acknowledged message IDs in partial reply, DM, held-message release,
  and rephrase results. Partial responses retain their existing error fields and
  add `partially_delivered: true` with the ordered numeric `message_ids` from the
  current attempt. Sending and retry behavior are unchanged.

## [0.67.1]

### Security

- Remove the unsupported Rustls 0.22 Discord transport and update the remaining
  Rustls dependency to 0.23.46 for RUSTSEC-2026-0346 through RUSTSEC-2026-0349.
  Discord uses native TLS with vendored OpenSSL on Linux and system trust roots.
  Dione's direct HTTP clients retain Rustls and bundled trust roots, while RMCP
  retains Rustls with the platform verifier.
- Remove four obsolete Rustls WebPKI advisory exceptions after eliminating the
  vulnerable dependency. Preserve certificate and hostname verification.

## [0.67.0]

### Changed

- Check attention delivery against typed, module-scoped source evidence and the
  recorded scheduling directive. Invalidation now matches the complete module,
  conversation, and message identity.
- Validate attention record identities at construction and durable loading while
  preserving valid strings exactly. Retain concrete initialization, worker, and
  persistence causes when recording delivery receipts.
- Reject malformed managed Codex notifications before enqueue or reload, including
  missing source fields and explicit control methods. Valid historical payloads,
  unknown metadata, and citation migration retain their representation.
- Breaking Rust API: attention guards take typed descriptors and record identities;
  queue, runtime, server, and session constructors require an explicit authority
  scope. Replace optional invalidation selectors with `AttentionInvalidation` and
  update the exhaustive queue error variants.

### Fixed

- Preserve managed work when an invalidation references the same local message ID
  in another conversation or configured module instance.

## [0.66.0]

### Changed

- Carry validated Teams reply handles through MCP, resident delivery, reply
  authority, and durable storage while preserving historical serialized spelling.
- Breaking Rust API: reply authority and bridge calls require `ReplyHandle` instead
  of raw strings. Reject malformed handles before authority lookup.

## [0.65.0]

### Changed

- Register Teams MCP tools through an immutable module-owned registry with validated
  names, startup collision checks, and explicit resident access.
- Breaking Rust API: replace `DioneServer::with_teams_reply` with fallible
  `with_module_tools(teams::mcp_tools(...))` composition and concrete startup errors.
- Reject non-object Teams reply arguments before consuming reply authority.

## [0.64.0]

### Changed

- Scope scheduling queues and immediate-delivery budgets by provider, configured
  module instance, and conversation. Discord owns notification classification.
- Breaking Rust API: the generic delivery buffer accepts adapter-owned events and
  typed durations; Discord callers use its scoped scheduling adapter. Notification
  event variants are exhaustive.
- Return an unrepresentable deadline with its retained payload instead of panicking.

## [0.63.1]

### Fixed

- Encode Claude channel metadata as strings while preserving original message
  content and permission notifications. Structured values use compact JSON text.
  Codex inbox records and Oh My Pi notifications retain their existing types.

## [0.63.0]

### Added

- Add explicit `--mode oh-my-pi` with a dedicated connection and session.
  Versioned Dione event notifications share MCP output with ordinary tools.
  Direct delivery has no durable inbox, permission relay, or Teams ingress.

## [0.62.0]

### Changed

- Move process composition and offline commands into `startup::run`, with typed
  startup errors. Invalid log filters, signal registration, tracing initialization,
  and missing initialized mute state now report errors rather than panic.
- Redact non-Unicode Teams client secrets from startup error chains while retaining
  distinct missing-variable and non-Unicode error kinds.
- Represent configured Teams startup as one complete bridge and listen address.
  Harness adapters own the policy used by runtime and offline commands.
- Breaking Rust imports: replace `teams_delivery`, `teams_edge`, and `teams_runtime`
  with `teams::{delivery, edge, runtime}`. Replace `mcp::ids` and
  `mcp::tools::messaging` with `discord::{ids, messaging}`. The internal
  `teams_reply_store` alias is also removed in favor of `teams::reply_store`.

## [0.61.0]

### Changed

- Own Codex queue preparation, binding, delivery startup, and shutdown in a concrete
  harness session. Retain the inbox lock until delivery shutdown completes.
- Keep live delivery running while accepted ingress and replies drain after process
  cancellation. Claude and Codex retain their existing protocol behavior.

## [0.60.0]

### Changed

- Route MCP notifications and harness tools through a complete harness connection.
  Claude notifications share the response writer; Codex retains its durable queue.
- Breaking Rust API change. `DioneServer::new` takes `HarnessConnection` instead
  of `TransportMode`. The optional Codex builders and `TransportMode` are removed.
  Attention delivery contracts now live in `attention::delivery`.

## [0.59.0]

### Changed
- Move access-request listing, approval, and denial into the crate-private Discord access owner. MCP projects typed observations, receipts, and errors.
- Remove the public Rust `mcp::tools::access` module, `AccessCtx`, and its three operations. The replacements are crate-private; external Rust consumer compatibility is not claimed.
- Preserve MCP fields, permission-switch ordering, legacy stored IDs, uncertain config durability retries, and best-effort queue persistence.

## [0.58.0]

### Changed
- Move LaTeX compilation and retained PNG files into crate-private `rendering`, and authorized attachment delivery into `discord::rendering`. MCP projects typed outcomes and concrete error causes.
- Remove the public Rust `mcp::tools::render` module and its `render_latex_to_png`, `render_latex`, `render_latex_to_channel`, and `render_latex_to_channel_with_hook_overrides` functions. The replacements are crate-private; external Rust consumer compatibility is not claimed.
- Preserve MCP responses, rendering constants, authorization and caption hook ordering, temporary file retention, and synchronous execution.

## [0.57.0]

### Changed
- Move seven Discord metadata reads into the crate-private `discord::introspection` owner with operation-specific observations, typed failure targets, and a distinct role hierarchy position type.
- Remove the public Rust `mcp::tools::introspection` module, `IntrospectionCtx`, and its seven operation functions. The replacement is crate-private; external Rust consumer compatibility is not claimed.
- Preserve MCP argument parsing, response fields, SDK order and error text, private-channel names, and member timestamp localization. MCP formats the typed observations; these reads retain their existing absence of local authorization checks.

## [0.56.0]

### Changed
- Move authorized Discord pin, unpin, delete, and thread creation into the crate-private `discord::management` owner. Message mutations use a complete typed command, and thread creation returns its own typed result.
- Remove the public Rust `mcp::tools::management` module, `ManagementCtx`, and its four operation functions. The replacement is crate-private; external Rust consumer compatibility is not claimed.
- Preserve MCP argument parsing, response fields, error placement, current authorization, and successful thread-parent registration. MCP formats typed management outcomes and errors.

## [0.55.0]

### Changed
- Move guild message search into the internal `discord::messaging::search` owner with validated requests, typed result pages, and typed execution failures. MCP owns search argument parsing and response formatting.
- Remove the public Rust `mcp::tools::search` module and its types and functions. The replacement is crate-private; this release does not provide a public Rust search API.
- Preserve MCP search inputs, query ordering, response fields, error placement, live channel permissions, transport result ordering, and pagination based on raw Discord result groups.

## [0.54.0]

### Changed
- Move Discord message reads and attachment downloads into `discord::messaging::queries`. Rust callers receive message observations, operation-specific page results, typed receipt failures, and successful attachment paths.
- Replace the five public query success JSON contracts and their original import paths. Callers migrate to `queries::{fetch_messages, fetch_new_since, fetch_pins, get_message, download_attachment}` and read-only result accessors.
- Keep MCP response fields, sorting, permission checks, receipt behavior, and best-effort downloads unchanged. The MCP query adapter owns JSON formatting, and search shares the typed message observation.

## [0.53.0]

### Changed
- Give Discord presence one typed request and shared authority for immediate updates, queued acceptance, and reconnect replay. MCP retains its existing response shapes and argument defaults.
- Return typed typing failures while preserving live channel authorization and original transport causes.
- Replace the public Rust `discord::bot_state` module and `mcp::tools::bot_state` alias with `discord::presence` and `discord::typing`. Callers use `PresenceCapability`, complete `PresenceRequest` values, and `TypingCtx`. The single-variant `DiscordCommand` and paired optional context builders are removed.
- Move `SharedPresence`, snapshots, the sink trait, and assembly into `discord::presence`. Stored requests no longer accept SDK-only offline or unknown states. Gateway sinks translate the domain request into SDK values.

## [0.52.0]

### Changed
- Return typed Discord reply, DM, consent, and shared-helper failures. MCP projects the existing tool response fields. Held and partially delivered messages remain unsuccessful tool calls.
- Use typed message IDs and nonempty partial progress in consent retries. Keep retry text, diary records, and fence state outside protocol projections.
- Change the public Rust messaging signatures, delivery trait, consent errors, and queue progress types. Existing module aliases remain available, but callers must migrate to the new result and policy types.

## [0.51.5]

### Changed
- Move Discord messaging, presence operations, and ID validation under Discord ownership. Preserve existing public MCP module paths as compatibility aliases.

### Fixed
- Require the isolated global-mute regression to execute one test so an outdated test selector cannot pass without coverage.

## [0.51.4]

### Changed
- Move the Teams reply tool schema, argument parsing, and execution into the Teams module. MCP retains tool routing, authorization, and response wrapping.

## [0.51.3]

### Changed
- Group Teams ingress, authentication, reply authority, and delivery under one module. Teams admission now hands a harness-neutral event to the Codex adapter while preserving durable replay and reply semantics.

### Fixed
- Validate provider event IDs when restoring the Codex inbox, using the same rules as live admission. Reject invalid persisted IDs without rewriting the inbox.

## [0.51.3]

### Added
- `get_channel` returns guild channel `permission_overwrites` (`type`, `id`, and decimal-string `allow`/`deny`) and, for threads, `parent_id`. A thread's `permission_overwrites` is empty because it inherits its parent channel's; the tool description says so.
- `list_roles` returns each role's `permissions` as a decimal string.
- Add the read-only `can_view_channel` tool. For each requested user it returns `can_view` (`true`, `false`, or `"unknown"`) and the deciding rule, following Discord's permission overwrite order. A thread uses its parent's overwrites; a private thread also needs thread membership or `MANAGE_THREADS`. A result also carries an `error` field when `can_view` is `"unknown"` because a member or thread-membership lookup failed. A lookup that fails because the guild or thread no longer exists, for example a thread deleted mid-call, gives `"unknown"` with an `error` rather than `false`.

## [0.51.2]

### Changed
- Add falsifiable PR quality checks, including historical Codex inbox loading and live delivery regression tests, and require a release binary build in Forgejo CI.

## [0.51.1]

### Added
- Add optional `suppress_embeds` to Discord `reply`, `send_dm`, and `edit_message`. Sends retain normal previews by default; edits preserve the current setting when omitted. Held, rephrased, and chunked sends retain the requested suppression.

## [0.51.0] - 2026-10-05

### Added
- Add authenticated Teams Activity ingress and single-use durable reply authority for the Codex resident, with a bounded local control socket. Signed retries use a durable provider identity so a replay does not enqueue a second Activity.

### Fixed
- Keep accepted resident requests and Teams replies owned through shutdown, drain them before stopping live delivery, and report startup or admission failures without claiming a delivered Activity.

## [0.50.0] - 2026-10-04

### Added
- Add the public `CodexQueueError::InboxDurabilityUncertain` variant for inbox
  writes whose visible commit has unconfirmed crash durability.

### Fixed
- Retain visible Codex inbox commits when directory synchronization fails and
  report the uncertainty for affected writes. Return a retained uncertain
  lease with its original token and a warning so the next event cannot pass
  it. Retry pending directory synchronization before further mutations or
  duplicate checks; a later successful sync does not prove that the failed
  call was crash durable at return. Keep live delivery retrying, preserve
  attention backoff after a retained uncertain deferral, and reconcile the
  thread binding with the retained commit. Retrying events without
  deduplication IDs can still create duplicates.

### Changed
- Make `CodexQueueError` exhaustively matchable by removing its pre-existing
  `#[non_exhaustive]` attribute, as required by the project coding standards.

## [0.49.0] - 2026-10-04

### Added
- Contradictionary `auto` action (lacuna/dione#461): an entry with
  `action = "auto"` and a `replace` text rewrites each match and sends,
  instead of holding. Casing carries over (utilize → use, Utilize → Use,
  UTILIZE → USE). Rewrites run on reply, send_dm and rephrase, in
  `prepare_outbound`, before the pre-send hooks and the evidence markers.
  Every result lists them under `auto_rewrites` (`auto: <match> →
  <replace>`), including errors and holds, and the diary gets one
  `action: "auto"` record per rewrite carrying `matched`, `replacement`,
  the text as written and the text sent. Fails closed: an entry without
  `replace`, in substring mode, or with an identifier-shaped pattern loads
  as `block`; a match inside code, a quotation or blockquote, a URL, path,
  address, handle or token, or a link target holds the message, as do a
  Capitalized match mid-sentence or in a Title Case run, a match that is
  its whole line or bullet, a multi-word match split by anything but
  spaces, any `block` hit, and a rewrite that creates a new hit or leaves
  nothing to send. A rephrase whose send fails stays held as written, so
  `no_rly` sends it verbatim. One-shot `dione-send` refuses an `auto`
  match like a `block` one. (lacuna/dione#462)

## [0.48.1] - 2026-10-03

### Fixed
- Preserve downloaded attachment files when later or concurrent downloads use
  the same sanitized filename. Each download saves an independent copy without
  overwriting existing inbox files or following destination symlinks. Collision
  names stay within the 255-byte filename limit, retaining extensions when feasible.

## [0.48.0] - 2026-10-03

### Removed
- Remove the unused public `ConfigStore::load` async constructor. Configuration
  mutations continue to use `ConfigRuntime::mutate` and its blocking loader.

## [0.47.1] - 2026-10-03

### Changed
- Reply-coordination comments follow CODING_STANDARDS.md §Documentation:
  section banners and "what" labels removed, a few reworded for the API
  consumer. No behaviour change. (lacuna/dione#456)

## [0.47.0] - 2026-09-25

### Added
- Reply coordination for co-hosted constructs (`src/coordination.rs`): a
  per-channel `coordinate = "<name>"` opts a channel (and its threads) into
  a `[coordination.<name>]` claim-once coordinator (`addr`, `lease_ms`,
  `connect_timeout_ms`, `fail_open`; unknown keys and a zero connect
  timeout are rejected). `reply` claims the target message just before
  delivery, after the pre-send hooks and the contradictionary judge; a
  losing seat gets a tool error naming who is ahead, a winning seat
  reports `done` after the send and `release`s if delivery fails, both in
  the background. Every request is bounded by a 2 s ack timeout, so a
  stalled server fails open instead of blocking `reply`. The coordinator's
  `done` / `promoted` pushes arrive as `NotificationEvent::Coordination`
  (message and channel ids in the content) through one process-wide
  forwarder that survives config reloads. Identifies as
  `[pre_send] author_id` when set, else as the gateway's own bot user id
  (lacuna/dione#445). Off by default, fail-open by default.
  (butterflyskies/dione#341)

## [0.46.5]

### Fixed
- Verify targets missing from the session ingress ledger against Discord only
  for replies and reactions. Older direct-author messages work in directly
  configured channels requiring neither mention nor identity filtering; ignored,
  proxied, non-allowlisted bot, muted-guild, and drop-ledger targets (including
  replies to dropped roots) still require ingress. Inherited threads fail closed.
  Delete, pin, unpin, and thread-from-message require ingress or an authenticated
  own-send. Unledgered management attempts alert without claiming Discord 404;
  only Discord's Unknown Message response raises a missing-target alert for
  replies or reactions. Permission and transport failures block without accusation.

## [0.46.4]

### Added
- **Status-packet lint.** Detect bare Discord snowflake IDs, missing links,
  and other structural issues in outbound message content. Includes URL parsing
  with host policy, deterministic attempt-count oracle, and a pinned known-gap
  for repo-qualified snowflake-length references (#379). (#377)

## [0.46.3]

### Added
- Install `cargo xfmt` alias via `.cargo/config.toml` with the custom import
  grouping documented in CODING_STANDARDS.md (#381).
- Update justfile `fmt` and `fmt-check` recipes to use `xfmt`.

## [0.46.2]

### Changed
- Give store finalization test records a longer fixture lifetime so slow CI
  runners do not expire them before their one-time finalization checks.

## [0.46.1]

### Changed
- Give app-server reset/lease-retry and attention identity-race tests longer
  wall-clock waits on small CI runners, with clearer timeout diagnostics.

## [0.46.0]

### Added
- Optional, default-off recipient-local attention with explicit per-room provider
  eligibility, off/log/on controls, native pinned-model TypeSafe judgments,
  source-bound review and retrieval, attributed feedback, local fitting and
  held-out evaluation, and explicit digest promotion/rollback. The `attention`
  MCP tool and `--attention-command` offline CLI share the same controls.
- Safe-turn Codex attention delivery, durable receipt uncertainty and bounded
  recovery, source/access invalidation, and independent degraded/recovery
  diagnostics and notice controls. See [the operator guide](docs/attention.md).

### Changed
- Rust API: `DioneServer::new` is now asynchronous so durable attention recovery
  does not block an async worker. Callers constructing `MessageEvent` must
  supply its verified `author_kind` for delayed source-authority checks.
- Attention notices require an independent operator-owned recipient/channel
  binding; outbound reachability and inbound room grants are not audience authority.
- Policy promotion requires a complete source-bound representative review batch;
  exploratory cohorts and absent propensities cannot authorize enforcement.

### Fixed
- Preserve edit/delete lifecycle events in the durable Codex queue when they
  share a message ID with a previously delivered create.
- Keep attention metadata private, refuse symlinked store artifacts, and preserve
  committed in-memory state when a post-rename directory sync reports failure.
- Retain admitted attention delivery across transient final-guard unavailability
  without losing FIFO order, source invalidation, or duplicate suppression.

## [0.45.0] - 2026-09-15

### Added
- `dione-send`: a one-shot, outbound-only send binary for stateless callers
  such as Trundle's `trundle-wake` egress seam. It loads the config
  read-only (no default-template write, no last-known-good promotion, no
  quarantine), reads the token only from the named `--token-source`
  (`config` or `env:<VAR>`; ambient `DISCORD_BOT_TOKEN` never wins), binds
  the send to the numeric bot user id from `GET /users/@me` via the required
  `--expect-identity`, gates the target against `[[channels]]` alone, refuses
  multi-chunk messages unless `--allow-multi-chunk`, and runs the pre-send
  pipeline and contradictionary judge in-process where a `Bounce` refuses
  outright (no ConsentGate, no no_rly journal, no held ticket). It never
  initializes the gateway, MCP server, config watcher, mute store, or
  ingress ledger. stdout carries exactly one JSON object with a required
  `retryable` boolean and string snowflakes; `--dry-run` reports
  `"status":"preflight_ok"`. Exit 0 sent or dry-run clean, 1 usage/config/IO,
  2 preflight refusal, 3 Discord REST failure. Usage errors also emit the JSON
  object (`reason: usage`). The client runs with Serenity's ratelimiter
  disabled so a 429 surfaces as `retryable:true`; ambiguous POST failures
  (5xx, timeout, lost response) are `retryable:false` with a required
  `delivery_ambiguous:true`, with or without the optional `--nonce`
  (defense-in-depth only: Discord's `enforce_nonce` window is undocumented).
  Config diagnostics are redacted on both stdout and stderr. (#426)

## [0.44.0] - 2026-09-14

### Added
- `access.trusted_webhook_creators`: the bot user IDs whose webhooks are
  eligible for provider resolution, replacing the hardcoded PluralKit-only
  creator list. Ships with PluralKit's application ID; hot-reloads with the
  rest of `[access]`. Creators not on the list, and trusted creators with no
  resolver, stay app-only per #363: the list can demote PluralKit to app-only
  but never widens what a webhook may do. (#323)

## [0.43.1] - 2026-09-14

### Added
- Carry reply linkage (`reply_to_message_id`, `reply_to_user_id`) in the
  per-message objects returned by `fetch_messages`, `fetch_new_since`,
  `get_message`, and `search_messages`, matching what push notifications
  already emit. Keys are omitted for non-replies.

## [0.43.0] - 2026-09-14

### Added
- Deliver Discord webhooks from observed non-PluralKit creators as app-only
  notifications in unrestricted channels. Identity-restricted channels remain
  closed, and PluralKit messages still require represented-principal resolution.

## [0.42.0] - 2026-09-14

### Changed
- Bring Dione's ingress-ledger channel reference and content hashing in-tree,
  removing the embedded `auspex-core` crate and its release dependency. The
  public `VerifyResult` channel type now lives at `dione::ingress_ledger::ChannelRef`.
- Raise the minimum supported Rust version to 1.98 and pin CI formatting,
  linting, tests, packaging, and MSRV checks to that exact toolchain.

### Fixed
- Retry Codex live delivery once when `turn/steer` explicitly rejects a stale
  active-turn ID and names the current turn. Preserve the thread, message ID,
  and payload; do not retry uncertain transport failures through this path.
  Warn when an invalid-request steer rejection matches neither known message.

## [0.41.0] - 2026-09-07

### Added
- **Explicit Discord message reads can emit provenance-only Vaelii receipts.**
  When a Vaelii server URL is configured, `get_message` records exactly six
  deterministic sentexes in one atomic edit: the tool invocation, tool,
  message-ID argument, actor, receipt, and their relationship. Ambient
  delivery, catch-up reads, and restart recovery remain inert; message content
  is never asserted. A failed receipt write is surfaced without discarding the
  retrieved Discord message.

## [0.40.1] - 2026-09-03

### Fixed
- **The phantom-canary no longer fires on a seat's own outbound messages.**
  `verify_message_target` exempts targets whose IDs appear in the
  authenticated `recent_sent_ids` egress record before classifying an
  ingress-ledger miss as suspicious, closing the false-positive class where
  replying or reacting to your own message tripped the canary (#334). Targets
  merely *claiming* own authorship are still quarantined: the exemption keys
  on the authenticated send record, never on the payload's author field.

## [0.40.0] - 2026-09-03

### Changed
- **Vaelii references now preserve whether a message asserts or cites them.**
  The `reply` and `send_dm` MCP tools replace the ambiguous `evidence_keys`
  input with role-separated `claim_handles` and `citation_handles`, carried as
  terminal v2 sentex locators and projected as `claim_locators` and
  `citation_locators` on every receive surface. The old input is rejected
  rather than aliased. Already-published v1 markers and queued Codex events
  remain readable as citations, while raw terminal locators in outbound text
  are rejected so they cannot bypass structured validation or hook auditing.

## [0.39.1] - 2026-09-02

### Fixed
- **Reactions from identity-ignored users are now dropped.** `reaction_add`
  gated guild mutes but never consulted the reactor's identity, so a reaction
  was the one inbound ingress the `ignore_from` list left open — messages,
  edits, and webhook/PluralKit proxies dropped, while a reaction still reached
  the construct. A new `InboundGate::check_reaction` closes it symmetrically
  with the message path, consulted before the authorship lookup so an ignored
  reactor costs no network fetch. This gates identity-ignore only; full
  reaction policy parity and rate-limiting are tracked separately (#404). (#400)

## [0.39.0] - 2026-09-01

### Added
- **Identity-level ignore list.** A configurable `ignore_from` list drops every
  message authored by a listed identity before delivery, statelessly — the
  filter keys on the *authoring* principal, not on the channel or the reply
  context. Drops are author-only (a reply to an ignored author's message is not
  itself dropped), the ignored parent's quoted preview is redacted, and the
  filter is enforced across all six delivery paths. Webhook/PluralKit
  reply-parents, whose live author is not always resolvable, are resolved
  through the ingress ledger keyed by the reply's guild and fail open, so a
  resolution gap never drops a legitimate message. Malformed `ignore_from`
  config entries are logged rather than silently dropped.

## [0.38.1] - 2026-08-29

### Fixed
- **Codex live delivery stays bounded across reconnects.** The app-server
  adapter now reads summary-only thread state and, for an active thread, fetches
  at most the newest turn with its items left unloaded before steering. It no
  longer resumes or downloads full thread history, starts a turn when the
  thread is idle, and fails closed when bounded current-turn state is
  unavailable. This avoids long-lived threads eventually reaching WebSocket
  message-size cliffs and stalling delivery.

## [0.38.0] - 2026-08-27

### Changed
- **Message references are provider-tagged.** `auspex-core::MessageRef` is now
  an exhaustive enum instead of an opaque `u64` newtype, preventing native
  message IDs from different providers from silently colliding. The only
  current variant is Discord; adding a future provider is intentionally a
  breaking change for exhaustive consumers. This migration covers
  `MessageRef` and its Auspex call sites only — `ChannelRef` and
  `PrincipalRef` remain opaque `u64` newtypes. `auspex-core` is bumped to
  0.3.0 for the public API break.

## [0.37.1] - 2026-08-26

### Fixed
- **Rust 1.98 toolchain compatibility.** The floating-stable CI toolchain
  moved to 1.98.0 and turned main red without a source change. Two repairs,
  both toolchain-portable: `build_client` carries
  `#[allow(clippy::result_large_err)]` (the lint is new in 1.98 and
  `serenity::Error`'s size is upstream's), and the five
  `#[expect(dead_code)]` markers in `verified_action` became `#[allow]` with
  their reasons preserved as comments — Rust 1.98 skips dead-code analysis in
  trybuild's compile-fail builds, so the expectations went unfulfilled there
  and leaked warnings into six stderr snapshots. No behavior change.

## [0.37.0] - 2026-08-26

### Added
- **Direct replies inherit a dropped parent's suppression.** When the inbound
  gate drops a guild message — muted guild, mention required, sender outside
  the identity lists — direct replies to it (and their reply chains) are
  suppressed unconditionally, without per-hop policy re-derivation. Drops are
  tracked in a bounded in-memory ledger partitioned by configured gate scope:
  unconfigured channels record nothing, scopes never evict one another, and a
  restart fails open to pre-existing gate behavior. (#361)
- **`get_presence` MCP tool.** Reads back the last presence this process
  requested — status, activity, request timestamp, and whether a gateway sink
  is installed (`sink_installed`; explicitly not a live connection probe).
  `set_presence` now updates the authoritative presence store synchronously
  and answers `"applied"`, so an immediate read-back always reflects it; the
  queued-command fallback (status `"accepted"`) remains for transports
  without the store.

### Changed
- **Presence state is coherent under one lock.** The desired presence and the
  gateway sink slot live behind a single lock with sink callbacks running
  outside it, serialized in arrival order — snapshots can never pair
  observations from different moments, and a slow sink cannot stall reads.
- `DioneServer` and `BotStateCtx` gained constructors with `with_*` builders;
  optional wiring no longer breaks existing constructions when fields are
  added.

## [0.36.0] - 2026-08-26

### Added
- **Fenced Markdown preserved across delivery chunks.** The message chunker no
  longer splits inside fenced code blocks: fences are closed at a chunk
  boundary and reopened (with their info string) in the next chunk, so
  multi-chunk messages render every block correctly. Consent (no_rly) held
  messages carry the same fence-aware chunking. (#213, #246)

### Removed
- **Cingulate runtime integration.** Removed the external classifier dependency,
  adapter module, and startup registration from the public package. The generic
  pre-send hook and outbound-judge seams remain available for independent use.
  Release gates now scan every packaged non-binary file for private dependency
  sources, paths, endpoints, and adapter artifacts, with a non-logging external
  marker input for private data and personal records or identifiers. Public
  Cingulate history remains allowed, while explicitly consented name canaries
  remain absent from the package.

## [0.35.2] - 2026-08-25

### Fixed
- **Channel mismatches are distinguished from phantom ingress.** The `reply_to`
  verifier now blocks mismatched and unknown replies before Discord HTTP instead
  of warn-only discard. Channel mismatches return admitted/claimed channel IDs
  for authorized override without emitting a phantom page; unknown messages
  still trigger the phantom page. Outbound authority is checked before exposing
  ledger provenance.

## [0.35.1] - 2026-08-22

### Fixed
- **Codex event consumers retain their requested lifetime on refresh.** Consumer
  registrations now persist their requested TTL and reuse it when polling,
  acknowledging, claiming primary ownership, or receiving a handoff. Previously
  each operation silently reset the lifetime to 15 minutes, so a crashed
  short-lived bridge could block its replacement much longer than requested.
  Existing inbox files remain compatible and use the historical 15-minute
  default when no persisted TTL is present.

## [0.35.0] - 2026-08-21

### Fixed
- **Presence updates survive gateway reconnects.** After a Discord gateway
  reconnect, the command processor reads from a shared `PresenceSink` trait
  object that is refreshed on each `ready()` event, replacing the previously
  captured shard messenger that targeted a dead shard. The last-desired
  presence state is recorded and replayed automatically on reconnect via
  `install_and_replay()`, restoring the bot's status without MCP intervention.
  Commands are always stored regardless of gateway availability; if no shard
  messenger is available, execution is deferred until the next `ready()` event.
  Replay holds both locks atomically to prevent stale-state races. (#335)
- **Per-channel identity policy now enforces transport/principal separation.**
  The per-channel allowlist previously compared the webhook's user ID (a
  transport artifact) against `allow_from`, silently dropping proxy-authored
  messages even when the represented author was allowed. Verified app actions
  now bind the Discord event to provider-resolved identity facts before a fresh
  policy snapshot evaluates `allow_from`, `allow_pk_systems`, and
  `allow_pk_members`. Restricted channels fail closed when identity resolution
  is unavailable, while unsupported webhook creators cannot enter the verified
  action path. A bounded ingress lifecycle ledger preserves the admitted
  principal and exact message context across edits and deletes without reusing
  short-lived provider proofs. Construct-facing notifications expose the
  represented user as the ordinary participant and retain each message's visible
  sender name without leaking provider or verification state. (#321, #322, #328)

## [0.34.0] - 2026-08-15

### Added
- **Receipt-shaped Vaelii evidence metadata for `reply` and `send_dm`.** Callers
  may attach up to four canonical positive-decimal evidence keys. Dione turns
  them into ordered, terminal `[🔍=v1:…]` locators after all pre-send rewrites,
  carries the ordered locator set through hook and audit context, and returns
  the published locators in the send receipt. Evidence-bearing sends fail
  before Discord delivery if they would be split across messages.
- **Author-bound evidence projection on every receive path.** Live Claude and
  Codex notifications, durable Codex events, `fetch_messages`, `fetch_pins`,
  `fetch_new_since`, and `get_message` expose parsed locators alongside the
  Discord author ID without treating the linked material as verified truth.
  Evidence-bearing events bypass delayed coalescing so their provenance cannot
  be separated from the message that carries it. A bounded per-channel burst
  budget preserves that immediate path without letting authorized senders turn
  evidence suffixes into an unbounded coalescing bypass; overflow waits for the
  normal deadline and then emits as individual FIFO notifications so compact
  batch formatting cannot erase author-bound evidence.

### Security
- Evidence keys reject JSON numbers and non-canonical encodings, locators use
  exact eight-byte big-endian payloads with bounded aggregate marker size, and
  marker parsing excludes quoted, fenced, and arbitrary-backtick inline code.
  Markdown fences are recognized only at their valid indentation boundary, so
  indented backticks neither close a live fence nor open a cross-line inline
  span that suppresses a later claim. Message edits
  project current-content evidence with the editor identity, while
  evidence-bearing sends and replacements fail closed rather than entering the
  `no_rly` hold lifecycle. The first-contact DM branch and lifecycle boundaries
  are covered by end-to-end regression tests.

## [0.33.2] - 2026-08-15

### Fixed
- **Bells: enable TLS on rmcp's HTTP client.** rmcp depends on reqwest 0.13
  (separate from dione/serenity's reqwest 0.12 — no feature unification).
  The `transport-streamable-http-client-reqwest` feature only enabled `json`
  and `stream` on rmcp's reqwest — no TLS at all. Every HTTPS bells provider
  failed with `ConnectError("invalid URL, scheme is not http")` because the
  HTTP client had no HTTPS connector. Added rmcp's `reqwest` feature, which
  enables rustls + `rustls-platform-verifier` (webpki roots + native system
  CA store) on rmcp's reqwest 0.13. Also improved cold-start error logging
  (`Err(_)` → `Err(e)` with debug format). (Ref: dione#313, diagnosed in a
  maintainer session. Prior cert-trust attribution was incomplete — the actual failure was
  absence of TLS, not distrust.)

## [0.33.1] - 2026-08-12

### Fixed
- **Ingress ledger verification on all message-targeted egress.** Added
  `verify_message_target()` boundary covering `react`, `pin_message`,
  `unpin_message`, `delete_message`, and `create_thread`. Previously only
  `reply_to` was verified; a phantom message could trigger reacts, pins, or
  deletes without canary alert. Now fires `PHANTOM CANARY` alert and blocks
  the operation on `Unknown` or `ChannelMismatch`. Refactored `reply_to` to
  use the same function (warn-only, does not block). `ManagementCtx` now
  carries `Arc<IngressLedger>`. (Ref: auspex PR #66, S115 phantom incident.)

## [0.33.0] - 2026-08-07

### Added
- **Durable diary sink for all four contradictionary tiers.** Every gate
  evaluation -- block (held and crossed), log, and celebrate -- now appends
  a JSONL record to `contradictionary.jsonl` under the channel state
  directory. Each line self-identifies via an `action` field, so the single
  sink stays partitionable (`jq 'select(.action == "celebrate")'`).
  Within the block tier, `override` splits holds from crossings, making a
  compliance rate readable off the file itself. Previously only overridden
  blocks were recorded; held blocks, log hits, and celebrate hits were
  invisible to the diary.
- **`evaluate_block` method on `Contradictionary`.** Encapsulates the
  block/log/celebrate/clear decision and diary record construction in one
  call, returning a `BlockOutcome` enum.
- **`DiaryRecord` and `append_diary_record` public API.** Typed diary
  entries with `Serialize`, timestamped via `chrono::Utc`, with message
  text truncated to 2000 characters.

### Fixed
- **Warnectomy.** Fixed all compiler and clippy warnings across the
  workspace: dead-code guards in `auspex-core`, `needless_borrows` in
  bell provider tests, `assertions_on_constants` in app server,
  `await_holding_lock` in GAIE tests, and `useless_format` in nameplates.

## [0.32.0] - 2026-08-07

### Added
- **Root registry with typed verdicts (Slice A).** Canonical root registry in
  `auspex-core` mints opaque `RootId` on admission, tracks epochs, and returns
  nine-variant typed verdicts (`Admitted`, `PreEpoch`, `Expired`, `Evicted`,
  `RestartGap`, `TransportGap`, `ChannelMismatch`, `UnknownComplete`,
  `Unavailable`) — no booleans, no null-as-unknown. New modules: `root_registry`,
  `verdict`, `receipt`. New types: `RootId`, `EpochId`, `ActivationRoot`,
  `DiscordIngressReceipt`, `RootVerdict`. Diagnostics only — does not gate egress
  (Slice B requires harness custody binding). 12 new tests (23 total in crate).

## [0.31.3] - 2026-08-07

### Added
- **Dedicated `fetch_pins` tool.** Retrieves pinned messages from a Discord
  channel, returning them as structured JSON. Enables constructs to access
  pinned reference material (character sheets, design docs, standing decisions)
  without scrolling channel history.

## [0.31.2] - 2026-08-04

### Changed
- **Extracted the provenance verification kernel into `auspex-core`.** The new
  transport-agnostic workspace crate owns typed ingress references, ledger state,
  and verification outcomes. Dione now delegates through a thin Discord adapter;
  canary alerts, configuration, logging, and reply-path effects remain in Dione.

## [0.31.1] - 2026-08-04

### Added
- **Phantom canary alerts to #decontamination-shower.** When the ingress
  ledger egress check detects an Unknown or ChannelMismatch reply target,
  a fire-and-forget alert is posted to the decontamination shower channel.
  Expired and Unavailable results do not alert.

## [0.31.0] - 2026-08-04

### Added
- **Ingress-ledger tracer for phantom reply references.** Gateway-admitted
  Discord messages are recorded in a bounded, in-memory ledger before
  notification delivery is attempted. Reply proposals check referenced
  message IDs against that ledger and distinguish admitted, unknown, expired,
  channel-mismatched, and unavailable evidence. Verification is warning-only
  in this tracer release; it proves gateway admission and channel binding, not
  authorization, LLM delivery, or durable provenance across restarts.

## [0.30.0] - 2026-08-04

### Added
- **Tier-1 Cingulate adapter.** Wires the classifier into the outbound
  message pipeline via `PreSendHook`. The classifier runs in observe mode by
  default; enforce mode is configurable. Extracted from #184.

## [0.29.1] - 2026-08-04

### Fixed
- **Self-reaction notifications for contradictionary celebrate hits.** The gateway
  filters bot self-reactions, which silently dropped the positive-reinforcement
  signal. Celebrate self-reacts now emit a synthetic `Reaction` notification so
  constructs see their own vocabulary wins. Bot author is properly attributed
  via `BotDisplayName` (bounded to 32 bytes).

## [0.29.0] - 2026-08-04

### Changed
- **no_rly v2 — handle-queue consent gate.** A contradictionary `block` match
  no longer rejects with a resend flag: the message is **held** under a
  single-use handle (`nr-xxxx-N`) and the error names the matched pattern(s),
  the configured reason, the handle, and the expiry window. Three verbs act on
  the handle: `no_rly(handle)` releases the byte-identical text, `rephrase(handle,
  content)` sends a re-judged replacement (a re-bounce mints a NEW handle
  chained to the old one), and ignoring it lets it expire (default 3 minutes,
  `contradictionary.hold_ttl_secs`).

### Added
- **no_rly audit journal** (`no_rly_journal.jsonl`): every bounce is journaled
  once, at resolution, with message, structured reason, outcome
  (released/rephrased/expired), bounce + resolution timestamps,
  bounce-to-action latency, and chain links for rephrase re-bounces. New tools:
  `no_rly_stats`, `no_rly_condense`, and `no_rly_vacuum`.
- **Judge seam**: the queue/handle/expiry machinery is behind an
  `OutboundJudge` trait so a future classifier ("cingulate") can replace the
  word-matcher without touching the queue.
- **Hold queue capacity** (`contradictionary.max_pending`, default 32): a
  bounce arriving at capacity evicts the held entry closest to expiry and
  journals it as expired, so a runaway tool loop cannot grow the queue
  without bound between sweeps.

### Fixed
- **Clippy `collapsible_if` cleanups.** Collapsed 8 nested `if let` chains in
  `events.rs` and `gate.rs` (guild mute checks) into `let`-chains, fixing
  `-D clippy::collapsible_if` under Rust 1.95.
- **Doc link errors.** Fixed 3 broken intra-doc links (`DeliveryBuffer`,
  `ConfigStore::save`, `JournalWriter`) and 3 private intra-doc links
  (`RETIRED_ACTIONS`, `IntoNotification`, `IntoNotification::into_notification`).

## [0.28.0] - 2026-08-01

### Added
- **Configurable Codex delivery preambles.** Delivery events can prepend a
  configurable template either once per bound thread or on every event, with an
  advanced no-preamble mode for seats that install the delivery affordance at
  boot.

## [0.27.0] - 2026-07-31

### Added
- **Guild-level push mute with persistent TTL.** Per-guild mute that suppresses
  outbound pushes for a configurable duration, surviving reconnects. (#278, #279)

## [0.26.0] - 2026-07-29

### Added
- **Construct nameplate provider.** Enriches bot users with name/pronouns from
  butterflyskies/construct-nameplates repo, parallel to PronounDB for humans.
  Separate `[nameplates]` config section with own `enabled` flag and configurable
  URL. Input sanitization, response body cap, stale-cache fallback. (#269, #270)

## [0.25.0] - 2026-07-26

### Added
- **Multi-provider bell fan-out.** Concurrent recall across multiple memory-mcp
  providers with merged results. Configurable bell trigger mode (`directed` | `all`)
  with per-channel overrides. Full bell provenance (provider alias, candidate ID,
  distance, recall_id) in delivered events. Nonzero snowflake validation for
  channel override IDs. (#204, #206)

### Changed
- Bell `deadline_ms` validation cap raised from 300ms to 2000ms.
- Transport errors distinguished from partial timeouts in bell status.
- Provider sessions keyed by (endpoint, scope) for concurrent fan-out.
- Cold-start initialization separated from per-message recall deadline.

## [0.24.1] - 2026-07-26

### Fixed
- **Contradictionary sidecar parse-fail-open bug.** A malformed sidecar entry
  no longer silently disables the entire gate. The error path now retains the
  last valid configuration instead of storing an empty one. (#231)
### Changed
- Pronoun display switched from opt-in (`include_for`) to opt-out (`exclude_for`).
  Pronouns are now looked up for all users by default; add user IDs to
  `exclude_for` to suppress. Per-construct `enabled` toggle controls the feature
  entirely.

## [0.24.0] - 2026-07-26

### Added
- **Durable pronoun enforcement** via PronounDB v2 API. Per-user opt-in,
  fail-open with configurable cache TTL. Pronouns appended to display names
  in parentheses format. `PronounDisplayName` newtype, `Vec<u64>` for Discord
  IDs. (#214)

## [0.23.0] - 2026-07-21

### Changed
- **Bells modernization.** Typed `Bell` struct with `loudness` (f64) and
  `timbre` (String) fields, replacing unstructured bell data. `bells_status`
  tightened from `Option<String>` to `Option<BellStatus>` with proper enum
  type (including `PartialTimeout` variant). Wire field renamed from `mem_hits`
  to `bells`. Bells sorted by loudness descending. Lexical bells included
  in output. (#211)

## [0.22.0] - 2026-07-18

### Added
- **Inbound bell shadow evaluation** (`bell_rings`) — shadow-mode memory recall
  prefetch on inbound messages carrying typed directed-delivery evidence. Calls
  a single configured memory-mcp provider/scope, computes typed bells (semantic
  distance, loudness, provenance preserved for later rendering and feedback
  slices), and emits low-cardinality telemetry. Hard 300 ms deadline with
  fail-open on timeout, provider error, or malformed response — the delivered
  event is never rewritten. Disabled by default (`enabled = false`); provider
  scope must be explicit (`all` is rejected). (#200)

## [0.21.0] - 2026-07-14

### Added
- **Generic pre-send hook pipeline.** Typed `PreSendHook` trait with
  observe-only outbound seam. Hooks run before text reaches Discord;
  decisions (pass/halt/redirect) are composable, with per-send bypass
  via `no_rly_hooks`. Surfaces: reply, edit, send_dm, send_file caption,
  render_latex caption, voice-before-TTS. (#177)
- **Cursor pagination for `fetch_messages`** (`before`/`after` optional
  snowflake params). Enables backward and forward pagination through
  channel history, including DMs. Mutually exclusive; results always
  sorted oldest-first; `count` and `has_more` hint included when a
  cursor is provided. Strict cursor validation rejects null, bool,
  object, array, and empty-string values instead of silently ignoring
  them. (#185, #186)

### Fixed
- **Codex WebSocket delivery hardening.** 64 MiB frame/message bounds,
  bounded WebSocket handshake/write operations, lease/retry/acknowledgement
  and rebind correctness. (#181)

## [0.20.0] - 2026-07-11

### Added
- Native Codex transport via `--mode codex`. Dione persists inbound Discord
  events to `codex-inbox.json`, delivers new events live to an exact Codex
  thread through app-server WebSocket `turn/start`/`turn/steer`, and exposes
  structured lease/ack pull tools. `bind_codex_thread` explicitly routes every
  new, resumed, forked, or switched conversation without startup-time guessing.
  Codex conversations register as consumers; an explicit primary receives new
  events and may hand future delivery to another registered conversation.
  Expired leases are redelivered, Discord message IDs remain deduplicated after
  acknowledgement, and a lifetime file lock prevents multiple Dione processes
  from sharing one Codex inbox.

## [0.19.0] - 2026-07-06

### Added
- **Word-mode matching** for contradictionary entries (`match_mode = "word"`,
  now the default). Tokenizes on word boundaries so single-word patterns match
  whole words only — "fizz" catches "hey fizz" but not "fizzy." Multi-token
  patterns work via sentinel-delimited Aho-Corasick.
- **Joiner set** `{- _ ' '}`: hyphens, underscores, ASCII apostrophes, and
  curly right single quotes (U+2019) are word-internal. "bearing" does not
  match inside "load-bearing"; "don" does not match inside "don't."
- `match_mode = "substring"` preserves original Aho-Corasick behavior for
  chom-chom game entries and stem-matching.

### Fixed
- Reaction and message notifications no longer emit an empty `user` field when
  no cached display name is available. Identity resolution now follows a full
  fallback chain — resolved display name → Discord username → the literal
  `"dione"` — so a reactor's username is used instead of surfacing the substrate
  name downstream (#153).

## [0.18.0] - 2026-07-05

### Added
- `no_rly` override for the contradictionary `block` action. A blocked `reply`
  now rejects with an error that names the matched pattern inline
  (`⚠️ blocked: <pattern>`); resending the identical message with `no_rly: true`
  bypasses the block, sends, and appends a durable JSONL entry to
  `~/.claude/channels/dione/contradictionary.jsonl` (timestamp, matched pattern,
  truncated message text, `override: true`). The diary is a real append-to-file
  sink so override history survives process restarts and context clears —
  unlike stderr, which the harness captures but does not persist. warn/log/
  celebrate are unaffected, and `no_rly` on a non-blocked message is a no-op.

## [0.17.0] - 2026-07-04

### Added
- `contradictionary` — concordance-based output filter with aho-corasick matching.
  Self-reacts with 🙊 on warn, blocks before send, ✨ celebrate action. TOML sidecar
  config with case-insensitive matching (#151).
- `set_presence` MCP tool — set Discord bot presence/status (online/idle/dnd/invisible)
  and activity (playing/watching/listening/competing/custom) via MCP (#150).

## [0.15.0] - 2026-07-02

### Added
- `--config <path>` CLI flag to override the default config file location
  (`<state_dir>/config.toml`). Enables running multiple constructs with separate
  configs on the same machine without collision. The override is implemented as a
  process-global `OnceLock` set once at startup, consumed by `reload_config`,
  `config_watcher`, and `ConfigStore` so all config paths stay consistent.
  When omitted, existing behavior is unchanged (#142).

### Fixed
- `cargo-deny` advisory ignores added for new typst transitive dependency
  advisories (#142).

## [0.14.1] - 2026-06-20

### Fixed
- Coalesced batch notifications now use the standard `notifications/claude/channel`
  method instead of the custom `notifications/claude/channel/batch` method that
  Claude Code's MCP client silently drops. Batch content is packed into the
  standard `{ content, meta }` params structure. This fixes message loss when
  multiple Discord messages arrive within the coalesce window. Regression
  introduced in #122; same root cause as the reverts in #91 and #94.

## [0.14.0] - 2026-06-20

### Added
- `coalesce` module (`src/coalesce.rs`) — top-level event coalescing layer that
  sits between `DeliveryBuffer` and stdout. Routes flushed event batches into
  the optimal wire format: single events pass through as individual notifications,
  homogeneous message batches use the `batch_v1` compact format, and mixed-type
  batches (messages + edits + reactions + deletes) use the new `events_v1`
  heterogeneous format. Cross-channel flushes produce a multi-envelope wrapper
  that groups per-channel envelopes (#122).
- `events_v1` wire format — heterogeneous event serialization with `[events]`
  header, `[users]` roster, and typed event lines (`!edit`, `!react`, `!delete`)
  interspersed with message entries. Covers the full event taxonomy: messages,
  edits, reactions, deletes, and graceful fallback for trace/config/permission
  events (#122).
- `multi` envelope format for non-channel events (Trace, PermissionResponse,
  ConfigError) — wraps individual notification params in a
  `{ format: "multi", notifications: [...] }` batch when 2+ non-channel events
  flush together (#122).
- `deliver_flushed()` integration in `mcp/server.rs` — replaces the old
  per-event stdout loop with a single `coalesce()` call that emits one
  JSON-RPC line per flush, regardless of how many events were buffered (#122).

### Changed
- `Timestamp` newtype replaces raw `String` timestamps throughout the codebase —
  parsing happens once at construction, formatting is deferred to display (#122).
- Timezone resolution lifted to startup — `deliver_flushed()` receives a
  pre-resolved `Tz` instead of re-parsing the timezone string on every flush
  (#122).

### Fixed
- Clippy lint cleanup across coalesce and event modules (#122).

## [0.13.0] - 2026-06-19

### Added
- `batch` module (`src/batch.rs`) with `serialize_batch()` — converts coalesced
  `NotificationEvent::Message` vectors into a compact, human-readable text format
  that uses far fewer tokens than individual JSON-RPC notifications. Format uses
  a `[batch]` envelope header, a `[users]` roster for short-name-to-ID mapping,
  and `|`-delimited message lines with optional reply-to and attachment count
  suffixes. Extracted `MessageEvent` struct from `NotificationEvent` for cleaner
  field access. 14 tests covering round-trip serialization, edge cases, and
  timezone localization (#114).

## [0.12.0] - 2026-06-14

### Added
- `reply_to_user_id`, `reply_to_user`, and `reply_to_content_preview` fields on
  inbound `message` notifications — best-effort reply context from Discord's
  embedded `referenced_message` (author ID, author name, and a 100-character
  content preview with ellipsis when truncated). Omitted when the message is not
  a reply, the parent is unavailable, or the reference is a forward/crosspost.
  Not emitted on `message_edit` notifications (closes #100).

## [0.11.0] - 2026-06-14

### Added
- `reply_to_message_id` field on inbound `message`, `message_edit`, and
  `message_delete` notifications — populated when the Discord message is a
  reply to another message (closes #99).
- `Snowflake` newtype at the MCP tool boundary — centralizes Discord snowflake
  validation and rejects `0`, which would panic serenity's typed ID wrappers
  (#103).

### Changed
- MCP tool handlers and inbound notification formatting now use serenity typed
  IDs (`ChannelId`, `MessageId`, `UserId`, `GuildId`) instead of raw `u64` /
  `String` snowflakes throughout the dispatch and event paths (#103).

### Fixed
- Box `BufferResult::Immediate` to avoid large stack frames when the delivery
  buffer bypasses coalescing.

## [0.10.2] - 2026-06-10

### Fixed
- Reverted batch notification wrapping introduced in 0.10.0 — Claude Code
  does not understand the `events` array envelope and silently drops batched
  messages (0.10.1 fixed the method name but not the payload shape). Buffered
  events are now emitted as individual `notifications/claude/channel`
  notifications with standard `{ content, meta }` params. Delivery buffering
  is preserved — flushed events are written as a single stdout chunk so they
  arrive together.

### Removed
- `batch_notification()` function, `into_batch_params()` trait method, and
  `make_batch_notification()` test helper — no longer needed without the
  batch envelope.

## [0.10.1] - 2026-06-10

### Fixed
- Batch coalescing now emits `notifications/claude/channel` instead of
  unrecognized `notifications/claude/channel/batch` method.

## [0.10.0] - 2026-06-10

### Added
- `fetch_new_since` tool — cursor-based message fetch that returns only messages
  after a given message ID, cutting heartbeat token cost to near zero on quiet
  channels. Stateless design: caller owns the cursor (#87).
- Global `delivery_delay_ms` config default in `[delivery]` section — all channels
  inherit the global delay unless they set a per-channel override. Per-channel
  `delivery_delay_ms` is now `Option<u64>` (#91).
- Batch coalescing for buffered notifications — when the delivery buffer flushes,
  all buffered events are coalesced into a single
  `notifications/claude/channel/batch` JSON-RPC notification instead of N separate
  notifications. Single-event flushes also use the batch format (#91).
- `NotificationSender` and `NotificationFormatter` traits — replace free functions
  with trait-based notification dispatch for testability and extensibility (#91).

### Fixed
- Permission prompt cleanup no longer emits spurious `message_delete` notifications.
  Prompt message IDs are now tracked via `note_sent` at send time, and sibling IDs
  are re-marked before deletion, guaranteeing suppression even after cache
  eviction (#90).
## [0.9.0] - 2026-06-09

### Added
- Per-channel delivery buffer with configurable coalescing delay — messages
  are batched before forwarding to the MCP client, reducing notification
  chatter during bursts (#78).
- Rate limiter with token-bucket state machine derived from TLA+ spec —
  enforces per-channel send rate limits with automatic backpressure (#78).
- Live-reloadable config for both delivery buffer and rate limiter (#78).
- Self-contained `rate_limiter.rs` module with 4 proptest properties and
  12 unit tests, matching the formally verified TLA+ model (#77).
- Rate limiter design spec and TLA+ model in `docs/design/` — formal
  specification with TLC model checking (752,862 states explored) (#59).

### Fixed
- Permission DMs no longer expire after 5 minutes — the timeout-based
  expiry is removed entirely (#82).
- All permission DMs (the clicked button and its siblings) are deleted
  after the admin responds, instead of being edited to show status (#82).

### Changed
- 241 tests total including property-based tests for rate limiter and
  delivery buffer.

## [0.8.1] - 2026-06-06

### Fixed
- Stale permission request DMs are now cleaned up: the background pruning task
  edits expired messages to show "Expired" and removes buttons, instead of
  leaving them active indefinitely.
- Button-click handler removes all pending entries for the same request_id
  (multi-admin cleanup), preventing duplicate PermissionResponse events.
- Guard against duplicate event emission when entries are already pruned.

### Changed
- `PendingPermission` stores typed `ChannelId` instead of raw `u64`.
- `prune_stale_permissions` returns `Vec<(ChannelId, MessageId)>` for
  caller-driven message cleanup.
- Removed dead `validate_response` function and unused error variants.
- Failed permission message cleanup logged at `warn` instead of `debug`.

## [0.8.0] - 2026-06-03

### Changed
- Bot messages are no longer unconditionally ignored. If a bot's user ID is in
  the `allow_from` list, its messages (and edits) are now routed through the
  normal message handling path. Unknown bots are still dropped.

## [0.7.0] - 2026-05-29

### Added
- `suppress_ping` boolean parameter on the `reply` tool — when `true`, sets
  `allowed_mentions.replied_user = false` so the reply does not ping the
  person being replied to. Defaults to `false` (existing behavior preserved).
  Closes #55.

### Fixed
- Config store integration test flakiness: parallel tests shared the global
  ArcSwap cache. Tests now use `load_config_from_disk()` against their own
  temp directory instead of the process-wide `load_config()`.

## [0.6.0] - 2026-05-26

### Added
- Thread support: messages in Discord threads are now delivered and gated via
  their parent channel's policy. `create_thread` tool now works end-to-end.
- `ResolvedChannel` struct and `resolve_guild_channel()` helper for DRY
  thread resolution across event handlers.
- Thread-parent cache (`BTreeMap<u64, Option<u64>>`) with negative caching
  to avoid repeated Discord API calls for non-thread channels.
- `OutboundGate::check_channel_with_threads()` allows sending to threads
  whose parent channel is permitted.
- `thread_parent_id` field in Message, MessageEdit, and MessageDelete
  notifications so agents know when a message is in a thread.

## [0.5.0] - 2026-05-23

### Added
- Config management MCP tools: `add_channel`, `remove_channel`, `update_channel`,
  `list_config_channels`, `get_access_config`, `update_dm_policy`, `add_allow_from`,
  `remove_allow_from` — manage dione's config.toml without manual file editing (#33)
- `ConfigStore` type for atomic config mutations with ArcSwap cache update on save
- `DiscordId` newtype for validated Discord snowflake IDs
- `send_dm` tool — initiate DM conversations by user ID, creating the DM channel
  if needed. Shared `create_dm_channel` helper replaces inline logic in
  `notify_admin_dm` (#37)
- Configurable timezone for all timestamps via `timezone` config option (IANA names
  like `"America/Los_Angeles"`). `LocalTimestamp` newtype handles conversion at
  construction (#34)
- `timestamp` module with `LocalTimestamp` type — `Serialize`, `Display`, `From`
  trait impls for ergonomic use in `json!()` macros

### Fixed
- Config cache is now lock-free using `ArcSwap` instead of `Mutex` (#32)
- `to_rfc3339().unwrap_or_default()` no longer produces empty timestamps — falls
  back to `Utc::now()` with warning log (closes #23)
- `ConfigStore::save()` updates the ArcSwap cache immediately after write, eliminating
  redundant disk re-reads
- Tmp file cleanup on rename failure in `ConfigStore::save()`

### Changed
- CI: bump actions, add shared cache key (#27), bump cargo-deny-action (#36)

## [0.4.0] - 2026-05-22

### Added
- Forward `message_edit` and `message_delete` Discord events to MCP client
  - `message_update` handler: filters embed-only updates, gates through
    `InboundGate`, resolves author from 3-level fallback chain
  - `message_delete` handler: filters bot's own messages via `recent_sent_ids`,
    checks `dm_policy` for DM channels
  - `InboundGate::check_guild_passive` for events without mention context —
    enforces channel opt-in and `allow_from` but not `require_mention`
  - Both handlers use `load_config_checked` with `ConfigError` forwarding
  - Snapshot tests for both notification types
- `render_latex` tool — renders LaTeX math to PNG via mitex + typst (pure Rust,
  no external TeX installation)
- `send_file` tool — uploads a local file as a Discord attachment with optional
  caption
- `render_latex_to_channel` tool — renders LaTeX and posts the PNG directly to
  a Discord channel (combines `render_latex` + `send_file`)

### Fixed
- Graceful config recovery: cache last valid config on parse errors, keep file
  intact, send `ConfigError` notification to MCP client (#17)
- Filter bot's own reactions from channel events (#15)
- Resolve usernames on reaction events via message cache (#16)

## [0.3.0] - 2026-05-17

### Added
- CLI argument parsing with clap (`--version`, `--log-level`)
- Runtime trace-level control via MCP tools:
  - `set_trace_level` — controls channel-forwarding filter; matching trace
    events are sent as channel notifications with `type="trace"` metadata
  - `set_stderr_level` — controls stderr logging filter
  - `get_version` — returns dione version at runtime
- Tracing channel layer: a custom tracing `Layer` that forwards events as
  MCP channel notifications, differentiated from Discord events via
  `type="trace"` in notification metadata

### Fixed
- Permission relay: handle inbound `notifications/claude/channel/permission_request`
  from Claude Code (was falling through to "unknown method" — permission DMs
  were never sent to admins)

## [0.2.0] - 2026-05-17

### Fixed
- Declare `claude/channel` and `claude/channel/permission` experimental
  capabilities in the MCP initialize handshake
- Permission notification now uses `notifications/claude/channel/permission`
  method with `behavior` field instead of generic channel notification
- Add `DIRECT_MESSAGE_REACTIONS` gateway intent so DM reactions are received
- Reaction handler falls back to Discord API fetch when message ID is not in
  the in-memory sent set, surviving bot restarts

## [0.1.1] - 2026-05-17


### Added
- Discord MCP channel server for Claude Code via `--channels`
- Manual JSON-RPC MCP server with `notifications/claude/channel` protocol
- 21 MCP tools across 5 categories:
  - Messaging: reply (chunked, threaded), react, edit_message, fetch_messages,
    download_attachment, get_message
  - Introspection: list_guilds, list_channels, get_channel, get_user,
    get_member, list_roles, list_emojis
  - Management: pin_message, unpin_message, create_thread, delete_message
  - Access: list_access_requests, approve_access, deny_access
  - Bot state: send_typing
- Access control gate with O(1) lookups (LoadedConfig with pre-parsed
  HashSet/HashMap, pre-compiled RegexSet for mention patterns)
- Access request queue for unknown senders (admin-gated, rate-limited
  notifications, 50-slot cap, 24h TTL, JSON persistence with atomic writes)
- Permission relay with Discord buttons routed to admins only
- TOML config with hot-reload (re-read per inbound message, file lock on
  correct fd)
- Message chunking with paragraph-aware splitting via `str::ceil_char_boundary`
- Custom emoji support in react tool (`<:name:id>` and `<a:name:id>`)
- Attachment downloads via reqwest with 25MB size limit (content-length
  pre-check + post-download validation)
- File send guard with symlink-resolving canonicalization
- Filename sanitization with basename extraction (path traversal prevention)
- Clean shutdown via CancellationToken (stdin EOF / SIGTERM / SIGINT)
- Periodic pruning of stale permissions and expired queue entries (60s timer)
- 75 tests (unit + integration + insta snapshots)
- Full CI pipeline: fmt, clippy, nextest, cross-compile, MSRV 1.95, cargo-deny
- Release pipeline: cargo-auditable, macOS universal via lipo, OIDC trusted
  publishing, git-cliff release notes
- Design spec in docs/design/ (problem, requirements, architecture, threat
  model, test plan)
