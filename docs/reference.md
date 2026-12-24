# Operator reference

Reference material for running Dione. The [README](../README.md) covers what
Dione is and how to start it; this page holds the longer details it links to.

## Configuration file

Dione reads TOML from `$DIONE_STATE_DIR/config.toml`. `DIONE_STATE_DIR`
defaults to `~/.claude/channels/dione`. Pass `--config <path>` to read the file
from somewhere else; the state directory still holds Dione's other files.

If the file does not exist at startup, Dione writes a commented default from
[`src/config_template.toml`](../src/config_template.toml). That template is the
annotated list of optional sections: Teams admission, optional selected-job CI,
archive, pre-send hooks, Vaelii, memory recall (`bell_rings`), reply coordination,
and the contradictionary.

Dione watches the file and publishes a new configuration when it changes. The
admin-only `reload_config` tool forces a reload. Some values are read once at
startup and need a restart: `[plugins]`, optional `[ci]`
source/repository/listener, Teams `allowed_conversations`, pronoun and nameplate
services, and the access-request expiry used for pruning. See the state section of
[ARCHITECTURE.md](../ARCHITECTURE.md#state-and-ownership).

The optional `[ci]` table enables the informational selected-job adapter; omitting
it leaves its tools, listener and wait store inactive. Its static `source_url`,
`repository` and `listen_addr` settings are validated TOML, with credentials only
in `DIONE_CI_READ_TOKEN` and `DIONE_CI_WEBHOOK_SECRET`. See the exact
[CI scope and activation reference](ci-selected-job-waits.md).

The core access and delivery settings:

```toml
# Set DISCORD_BOT_TOKEN in the environment; do not put the token in this file.
# timezone = "America/Los_Angeles"  # IANA name for event timestamps; default UTC

[access]
dm_policy = "queue"             # "queue" | "drop" | "disabled"
allow_from = ["184695..."]      # user IDs allowed to reach the agent
admins = ["184695..."]          # receive permission prompts and access requests
ignore_from = []                # user IDs whose messages are never delivered; overrides allow_from
admin_only_mutations = false    # true blocks config-changing and attention-changing tools
trusted_webhook_creators = ["466378653216014359"]  # default: PluralKit

[[channels]]
id = "846209..."
require_mention = true
allow_from = []                 # empty = any member (subject to require_mention)
mention_exempt = []             # user IDs heard without a mention
allow_pk_systems = []           # full PluralKit system UUIDs
allow_pk_members = []           # full PluralKit member UUIDs
# delivery_delay_ms = 0         # per-channel coalescing delay; overrides [delivery]
# coordinate = "claim-once"     # name of a [coordination.<name>] block

[mentions]
patterns = ["(?i)\\bdione\\b"]  # regexes that count as a mention

[delivery]
reply_to_mode = "first"         # "first" | "all" | "off"
text_chunk_limit = 2000
chunk_mode = "paragraph"        # "paragraph" | "length"
delivery_delay_ms = 0           # coalescing delay for channel events; 0 = none
evidence_markers_enabled = false  # opt in to Vaelii sentex locators
evidence_marker_version = "v3"    # outbound pin: "v2" | "v3"; concrete V3 if omitted
preamble_mode = "always"        # "always" | "first" | "never"
# preamble_template = "..."     # custom text, max 1024 bytes

[access_requests]
expiry_seconds = 86400
max_pending = 50
notify_cooldown_seconds = 60
```

DM policy: `queue` holds a message from an unknown sender as an access request
for admins to approve or deny; `drop` discards it; `disabled` drops all DMs,
including from `allow_from`.

Reactions on the bot's own messages follow the same rules as messages: the
channel must be configured, the channel's identity filter and the DM policy
apply, and another bot must be in `access.allow_from`. Such a reaction counts
as a mention, so it passes `require_mention`. A reaction always comes from the
Discord account itself, so PluralKit selectors never match it. A DM reaction
from an unknown sender is dropped, never queued. `[rate_limit]` limits
reactions with the same numbers as messages, but counts them apart.

Channel identity filter: if any of a channel's `allow_from`,
`allow_pk_systems` or `allow_pk_members` lists is non-empty, only matching
identities pass, and the lists combine with OR. For webhook messages, Dione asks
Discord who made the webhook. If it can't find out, the message is dropped on a
channel with an identity filter, and everywhere while `ignore_from` has any
entry. Otherwise it arrives marked as unverified: `sender_verified` is `false`
when it is delivered alone, and its line has `|unverified` in a batch. Treat the
name on such a message as a claim. Its edits arrive only while the creator is
still unknown. A creator
not listed in `trusted_webhook_creators` is treated as an app, admitted only
on channels with no identity filter. A PluralKit message is resolved to its
system and member, and a filtered channel requires an allowed identity.

`mention_exempt` lists people whose messages and edits arrive without a mention
while `require_mention` is on. It lifts only that rule. `ignore_from`,
`allow_from`, a muted server and the rule for bots still apply, and listing
someone here doesn't filter the channel. Such a message isn't marked as aimed at
your bot. For a PluralKit message, the person behind it counts. Other webhooks
are never exempt, because anyone can type the name on one. `add_channel` and
`update_channel` set the list, and an empty list clears it.

`allow_pk_systems` and `allow_pk_members` take only full UUIDs, the `uuid` field
in PluralKit's API. Dione compares them with the UUIDs that API returns, so a
5-character short ID could never match. Dione logs an error for a short ID and
ignores it. The channel stays filtered, so a list with only short IDs admits
nobody.

When Dione can't tell who sent a webhook message, the log says why: a warning
the first time for each webhook and cause, then debug. `creator-no-permission`
means the bot needs Manage Webhooks in that channel. After you grant it, it can
take a minute to work. The other causes start with `webhook-`, `creator-` or
`pluralkit-`. A message that the identity filter refuses is logged only at
debug.

Messages from another bot's own account arrive only if the bot is on
`access.allow_from`, and also on the channel's `allow_from` if the channel has an
identity filter. When Dione drops one, the log
says which list to change: a warning the first time for each bot and channel,
then debug. It gives IDs, never the text. The message can still be read with
`fetch_messages`. If the warning says `mention_required=true`, the channel also
delivers only messages that mention your bot.

`ignore_from` covers the sender. For a PluralKit message, that is the person
behind it. For any other webhook, it covers both the webhook's own ID and the
user who made the webhook, because they control what it posts.

It decides what is delivered, not what can be read. `get_message`,
`fetch_messages`, `search_messages` and the other reads still show messages by
people on the list, though not their words in a forward, and `get_reactions`
lists them. Check the IDs before you take a reaction as approval.

While `ignore_from` has any entry, a PluralKit message is dropped if PluralKit
can't say who sent it, because it could be someone on the list. During a
PluralKit outage a seat with an ignore list therefore hears no PluralKit
messages. The same goes for any webhook whose creator Discord doesn't name, for
example where the bot lacks Manage Webhooks. Direct messages aren't affected.

It also covers whoever wrote a forwarded message. Discord doesn't say who that
is, so Dione looks up the original. While `ignore_from` has any entry, a live
forward is dropped if its author is on the list or can't be found. **A seat with
an ignore list therefore gets no forwards from outside:** nothing from a server
or channel its bot can't read, no deleted original, no forward of a forward, and
no webhook post that Dione didn't take in itself. In a server, replies to a
dropped forward are dropped too, until Dione restarts or 1,024 newer drops in
that channel push it out. The log says
why at info level, `ignored-author` or `unresolvable-source`, and names nobody.
With an empty list every forward arrives.

Only `ignore_from` decides this, not which bots may write. If someone forwards a
message from a bot that `allow_from` doesn't list, its words arrive, although a
reply to that message doesn't quote them.

A forwarded message arrives under a `[forwarded message]` line, with
`forwarded` set when it is delivered alone and `|fwd` in a batch. Its words
never count as a mention or ring a bell. Reads (`get_message`, `fetch_messages`,
`fetch_new_since`, pins and search) put the text and attachments in `forwarded`,
or `{"withheld": true}` where a live forward would be dropped.

Nameplates add pronouns to the names of bots, from a YAML file you choose. They
are off until you name that file:

```toml
[nameplates]
url = "https://example.com/nameplates.yaml"
```

Dione fetches it without credentials, so it must be readable without signing
in. The file maps a bot's user ID to its `name` and `pronouns`:

```yaml
nameplates:
  "846209...":
    name: Alice
    pronouns: [she/her]
```

Set `enabled = false` to turn nameplates off and keep the address. Changes need
a restart.

Messages that arrive together come as one text, with a line above each message:

```text
2002|16:01:30|bob|L=1|>2001|to=alice|+1
```

The first four fields are always there: message ID, time, sender and the number
of lines that follow. The others appear only when they apply: `>` the message it
replies to, `to=` who wrote that message (left out if Dione couldn't verify it),
`+` the number of files, `fwd` and `unverified`. A `|` in someone's name is
shown as `¦`, so a name can't add a field.

Attention settings are described in the [attention guide](attention.md).

## One process per bot token

Two processes that connect with the same bot token can both answer the same
message. Give each seat its own token. A process that starts while another one
on the machine has its token logs a warning and tells its seat at `initialize`;
it stops neither. The check uses empty lock files in `~/.dione-instances`, so it
sees only processes that share that home directory, and no Dione from before
this check.

## Binding a Codex session

The `SessionStart` hook in the [README](../README.md#codex-mode) calls
`bind_codex_session_start`. It needs a Codex that supports `mcp_tool` hooks:
0.148.0 is the first release whose source has them. This was written from the
source of 0.172.0 and hasn't been tried with a running Codex.

| Bound before the hook | Result |
|-----------------------|--------|
| Nothing | This session is bound |
| This session | Nothing changes |
| Another session | Refused, and nothing changes; Codex reports a failed hook |

Dione refuses the last case because one Codex process can hold several
sessions, and a wrong guess would send one session's messages to another. Call
`bind_codex_thread` yourself:

- when the session ID changes while Dione keeps running, as after `/clear`,
  `/new` or a fork;
- when the hook ran before Codex had connected to Dione.

In the hook, Codex fills in the ID. The model can call either tool with any ID,
so neither proves which session is asking. The resident control socket refuses
both.

Each event keeps the session that was bound when it arrived. Events that arrive
while nothing is bound stay in the inbox: no later binding delivers them.
`event_queue_status` counts them as `unbound`. When the hook then binds a
session, Dione logs a warning and tells the session how many there are. Read
Discord messages with `fetch_messages`.

The number isn't only about the current start. Nothing clears it, so after a
restart the next session is told about the same events again. If Dione's worker
then stays away for more than 24 hours, its registration expires. Those events
drop out of `unbound` without having been delivered, and only `queued` still
counts them.

## Codex event consumers

In `--mode codex`, live delivery through the app-server is the normal path.
The lease and acknowledgement tools remain for explicit pull consumers:

1. Call `register_event_consumer`. Set `make_primary=true` only when no live
   primary exists. Leave `claim_unassigned=false` to keep an old backlog
   without replaying it.
2. Call `next_event` with the returned `consumer_id`.
3. After handling an event, call `ack_event` with that consumer ID and the
   event's `delivery_token`.
4. Call `next_event` again. An unacknowledged lease becomes eligible for
   redelivery after it expires.

To move future delivery to another Codex conversation, register the
destination consumer and call `handoff_event_consumer` from the active
primary. If a primary expires, `claim_event_consumer` can promote a registered
replacement. Dione never guesses among threads. The consumer is a conversation
routing identity; model selection remains a Codex concern.

Pending events live in `$DIONE_STATE_DIR/codex-inbox.json`. A lock on
`codex-inbox.lock`, held for the life of the process, rejects a second Dione
using the same state directory. When live delivery starts it becomes primary
for future events but does not claim an old backlog; use the handoff and claim
tools when replay is intentional. `event_queue_status` inspects the queue
without leasing.

If live delivery fails, Dione and its MCP tools stay up and it keeps trying.
`live_delivery` in `event_queue_status`, and in `get_version` in every mode
with a saved inbox, gives the `state` (`starting`, `unbound`, `running`,
`retrying` or `stopped`), and for the last two the `reason` and `since`.
`unbound` means no Codex or Oh My Pi session is bound, so nothing is delivered.
While delivery is down, every tool result also carries a second text item saying
so. The answer of `bind_codex_session_start` carries it in its `additionalContext`
instead. Another live consumer that is still primary counts as a failure:
delivery starts by itself once that registration ends. Discord messages that
arrive before then are saved for that consumer, and live delivery doesn't pick
them up later: read them in Discord. `stopped` means the worker crashed, and
only a restart brings it back.

Attention-managed ambient deliveries wait for an idle turn and never steer or
abort an active one. See the [attention guide](attention.md).

## Versioned message context

`get_message` and `fetch_messages` accept an optional `response_version: 2`.
Omitting it, or passing 1, keeps the original response. Other query tools keep
their existing responses.

```json
{"channel_id":"123","message_id":"456","response_version":2}
```

Version 2 returns source-qualified message and sender identities, creation and
edit times in UTC, reply-reference metadata, attachment metadata, shown embed
text, and explicit field availability. `native` preserves Discord-specific
details. It does not resolve represented webhook identities, fetch referenced
message bodies, or download attachments. Local content is untruncated, and
`observation.local_truncation` reports only content; shown embed text past
Discord's embed limits is cut and marked `embeds_truncated` instead. Whether
the provider returned everything is unknown.

History takes the exclusive `before` or `after` cursor and `limit`. The page
reports the requested anchor separately from the observed message bounds.
`has_more_hint` means the page was full, not that another page exists. Access
and provider failures return finite error codes instead of raw provider
diagnostics. Access policy is checked on every call; a read does not grant
later permission to send.

Exact reads keep the optional Vaelii receipt below. Version 2 reports receipt
recording separately from read success. A v2 metadata validation error can
follow an attempted receipt; it does not imply that no receipt was written.

## Explicit-read Vaelii receipts

An explicit `get_message` call can record a compact provenance receipt in
Vaelii. The bridge is off unless `[vaelii].server_url` is set. Ambient
delivery, `fetch_messages` and restart recovery do not write. The receipt
contains the message ID and tool and actor terms, never message content or a
claim that the message is true.

```toml
[vaelii]
server_url = "http://127.0.0.1:4200"
actor_term = "Nyx"   # defaults to pre_send.construct_id
timeout_ms = 3000
```

Set `VAELII_API_TOKEN` when the endpoint requires a bearer token. A write
failure is reported in the `get_message` result without discarding the
retrieved message. The six assertions are sent atomically to `CxWell` and use
deterministic `Check<ID>` and `Receipt<ID>` terms, so repeating the same read
does not create a second identity.

The companion vocabulary in
[`resources/vaelii/dione-bridge-overlap.ke`](../resources/vaelii/dione-bridge-overlap.ke)
carries the accepted `arg1`/`arg2`/`arg3` bridge plus experimental KB-invariant
declarations. Dione validates a `naked_term` assertion batch before sending it,
but that check sees only the outbound batch; whole-KB enforcement belongs at
Vaelii's atomic write boundary.

## Vaelii sentex locators

When `delivery.evidence_markers_enabled` is true, `reply` and `send_dm` accept
up to four total `claim_handles` and `citation_handles`. Handles are canonical
positive-decimal `u64` strings; JSON numbers are rejected. Dione appends
role-bearing terminal locators in the selected grammar after pre-send hooks.
With the concrete V3 default, handle 2326 becomes `[🔍=v3:claim:CRY]`.
Locators are exposed as `claim_locators` and `citation_locators` on receive
surfaces. A v3 token is the handle's
minimal-width big-endian bytes in unpadded base64url; decoding rejects empty
tokens, padding, non-base64url characters, a leading zero byte and zero.
Locators are author-offered metadata, not verification or truth.

Set `[delivery] evidence_marker_version = "v2"` for fixed-width eight-byte
outbound tokens (for example, handle 12 becomes `[🔍=v2:claim:AAAAAAAAAAw]`),
or `"v3"` for minimal-width tokens (`[🔍=v3:claim:DA]`). Omission is concretely
V3, not an alias for the newest codec; an explicit pin survives binary upgrades.
This per-seat setting applies to both `reply` and `send_dm`, including hook/audit
metadata and tool descriptions. It does not select an inbound reader version.
V1 is read-only because it cannot represent claim roles. Unsupported versions
(including V4 until its separate codec lands) are configuration errors, not
fallbacks. Invalid reloads use the existing last-known-good recovery policy.
When `evidence_markers_enabled` is false, structured handle fields remain hidden
and rejected, no suffix is emitted, and the configured format remains stored
for a later enable. Changing the selected format does not alter the existing
raw-marker checks.

The former `evidence_keys` input is not accepted. Existing v1 terminal markers
remain readable as citations, and fixed-width v2 markers (`[🔍=v2:claim:…]`,
an eight-byte token) remain readable with their roles, including events already
queued for Codex before an upgrade. Parsed locators are projected exactly as
written, so a v2 marker still reads as `v2:…`. Put literal marker examples inside quoted or fenced content; raw
terminal locators in outbound message text are rejected so they cannot bypass
the structured handle and audit path. The same holds for each part of a message
that is split to fit Discord's limit.
