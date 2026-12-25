# Slack

Dione connects to one Slack workspace over Socket Mode. It answers `@` mentions
in allowed channels and direct messages from its one DM user, and it replies in
the message's thread. Claude Code, Codex, and Oh My Pi (OMP) receive Slack
events through the same durable inbox contract that Teams uses.

Slack can run without Discord. If no Discord token is configured, Dione starts
without the Discord client and removes the Discord tools.

## Create the Slack app

Create an internal app for the sandbox workspace from this manifest, install it
to the workspace, and invite the bot to each channel it should answer in.

```yaml
display_information:
  name: Dione
features:
  bot_user:
    display_name: Dione
    always_online: true
  app_home:
    messages_tab_enabled: true
    messages_tab_read_only_enabled: false
oauth_config:
  scopes:
    bot:
      - app_mentions:read
      - chat:write
      - im:history
      - channels:history
      - groups:history
      - users:read
settings:
  event_subscriptions:
    bot_events:
      - app_mention
      - message.im
      - message.channels
      - message.groups
  socket_mode_enabled: true
  org_deploy_enabled: false
  token_rotation_enabled: false
```

`app_mention` and `message.im` carry new mentions and DMs. `message.channels`
and `message.groups` carry edits and deletions of channel mentions, and every
message in a free-response channel. `channels:history` and `groups:history`
let Slack send those events and let `slack_read_thread` read channel threads.
Drop them to run with mentions and DMs only; free response then admits
nothing. `users:read` lets Dione look up a sender's display name when an event
does not carry one; without it, such events carry `user_id` only.

Create an app-level token with the `connections:write` scope. It starts with
`xapp-`. The bot token from the installation starts with `xoxb-`.

## Configure Dione

Set the tokens in the environment of the Dione process. Never put them in the
config file.

| Variable | Value |
|----------|-------|
| `SLACK_APP_TOKEN` | The `xapp-` app-level token. Setting it enables Slack. |
| `SLACK_BOT_TOKEN` | The `xoxb-` bot token. Required when Slack is enabled. |

Then list where and to whom Dione answers in `config.toml`. Every list starts
empty, which denies every channel and every DM. Use Slack's native IDs, such
as `C0123ABCD` for a channel and `U0123ABCD` for a user or a bot's user.

Dione rereads `[slack]` when `config.toml` changes, as it does for Discord.
The next event and the next reply use the new lists; no restart is needed. A
reloaded config that would admit DMs from two users is refused, and Dione
keeps the previous Slack policy and logs an error. At startup the same config
stops Dione, as [Private conversations](#private-conversations) explains.

```toml
[slack]
allowed_channels = ["C0123ABCD", "C0789IJKL"]
free_response_channels = ["C0789IJKL"]
allowed_users = ["U0123ABCD", "U0789IJKL"]
admins = ["U0456EFGH"]
direct_message_users = ["U0123ABCD"]
dm_policy = "queue"
ignore_from = ["U0999XYZW"]
external_users = "deny"

[[slack.channels]]
id = "C0789IJKL"
allow_from = ["U0789IJKL"]
```

Like a Discord channel, an allowed channel answers every person in the
installing workspace unless a `[[slack.channels]]` entry names its senders.
Inviting the bot to a channel and listing the channel is the decision to
answer the people in it.

In a channel listed in `free_response_channels`, Dione admits every new,
edited or deleted message from a sender that channel admits, with or without
a mention. A mention there is admitted once, from its `message` event; Dione drops the
matching `app_mention`. Every entry must also be in `allowed_channels`, or
Dione refuses to load the config. Other allowed channels answer mentions only.

`allowed_users` lists the users who may be the DM user, and the bots and
external senders Dione answers in allowed channels. Admins count as allowed
users, and each event tells the host whether its sender is an admin.

`direct_message_users` names the one allowed user or admin whose DMs Dione
answers. Leave it out and it means every allowed user and admin. An entry
that is in neither list fails to load the config. An empty list turns DMs
off. If it names more than one user, Slack refuses to start, as
[Private conversations](#private-conversations) explains.

`dm_policy` takes Discord's `access.dm_policy` values and decides what
happens to a new DM from anyone but the DM user:

| Value | A DM from an unknown sender |
|-------|-----------------------------|
| `"queue"` (default) | Is recorded as an access request, and the admins are told, as on Discord. |
| `"drop"` | Is dropped. |
| `"disabled"` | Is dropped, and so is every DM from the DM user. |

`"disabled"` means the same as an empty `direct_message_users`, and either
turns DMs off whatever the other setting says. With DMs off, several allowed
users and admins do not stop Dione from starting. Every DM Dione does not
admit is acknowledged and never reaches the host.

### Access requests

Under `dm_policy = "queue"`, Dione records a new DM from an unknown sender in
the access-request queue that Discord uses, `queue.json` in the state
directory, with the sender's name and the first 100 characters of the
message. Edits, deletions, bots, and senders in `ignore_from` are never
queued. The `[access_requests]` settings apply to both platforms: at most
`max_pending` requests wait, each expires after `expiry_seconds`, and the
admins hear about new requests at most once per `notify_cooldown_seconds`.

Dione tells each `[slack] admins` user in a DM from the bot, after it has
acknowledged the event:

```text
*Access request* from `Ada` (<@U0789IJKL>)
Preview: hi, can you help?
Use the `list_access_requests` MCP tool to review and approve/deny.
```

The Discord tools `list_access_requests`, `approve_access`, and
`deny_access` handle Slack requests too. A listed request carries
`"platform": "slack"`, and its `user_id` is the Slack user ID, which
`approve_access` and `deny_access` take as `user_id`.

Approving a Slack user makes them this Dione's one DM user: Dione adds them
to `allowed_users` and sets `direct_message_users` to them in `config.toml`,
and the next event uses the new policy. Approving is refused when this Dione
already answers another Slack user's DMs, because their private conversations
would share one host context. Only Slack DM users are counted. The refusal names the current DM user and tells the
admin to run a separate Dione for the new user, as
[Private conversations](#private-conversations) describes. The request stays
queued until it is denied or expires. Approving is also refused while DMs
are off.

`ignore_from` lists users Dione never answers, as Discord's
`access.ignore_from` does. It overrides every other list, admins included, in
channels and DMs, and it stops replies on handles those users' messages
produced.

A `[[slack.channels]]` entry sets one allowed channel's senders, as a Discord
`[[channels]]` entry's `allow_from` does. When its `allow_from` is not empty,
that channel answers the users and bots it lists and no one else, admins
included. A listed sender need not be in `allowed_users`. An empty or absent
`allow_from` leaves the channel open to every person in the workspace. Each
entry's `id` must be in `allowed_channels`, or Dione refuses to load the
config. `allow_from` never admits DMs; only `direct_message_users` does.

Bots are denied unless listed by their Slack user ID, as Discord admits a bot
listed in `access.allow_from`. A bot whose user ID is in `allowed_users` or
`admins` is answered in every allowed channel without an `allow_from`, and a
bot in a channel's `allow_from` is answered in that channel. Find a bot's user
ID in its profile or in `bot_profile` of one of its messages. A bot message
must carry that user ID, and its `is_admin` is always false. A bot's DMs are
not answered unless that bot user is the DM user, and Dione never answers
itself.

`external_users` sets the Slack Connect policy. The default, `"deny"`, denies
every channel shared with another organization and every sender from another
workspace. `"allow_listed"` admits a shared channel listed in
`allowed_channels`, and a sender from another workspace listed in
`allowed_users`, `admins`, or the channel's `allow_from`. An open channel does
not admit unlisted external senders. Events from a workspace other than the
installation's are always denied.

### Mention patterns

The top-level `[mentions] patterns` regexes that Discord uses also direct a
Slack channel message at Dione without an `@` mention:

```toml
[mentions]
patterns = ["(?i)\\bdione\\b"]
```

In an allowed channel, a new message from a sender the channel admits that
matches a pattern is admitted as a `mention`, and so are edits and deletions of a
message that matched. A message that also `@` mentions Dione is admitted
once, from its `app_mention`. Free-response channels and DMs admit every
message already.

### Replies in Dione's threads

On Discord, a reply to the construct's message is directed at it. Slack
threads have no reply target, so on Slack a message in a thread Dione has
posted in is directed instead. In a mention-only channel, a new message from
a sender the channel admits, in a thread where Dione has replied, is admitted
as a `mention` without an `@` mention, and so are edits and deletions of such
a message.

Dione records each thread when `slack_reply` posts its first chunk there, in
`slack-threads.json` in the state directory, keyed by workspace, channel, and
the thread's root `thread_ts`. The record survives restarts. It keeps the
4096 threads Dione posted in most recently. Admission reads only this record:
Dione never reads the thread from Slack before it acknowledges an event.

## Private conversations

A Dione process gives the host one context: one bound Codex thread, one OMP
saved session, or one Claude Code session. Every admitted event goes into
that context. Mentions in allowed channels are visible to everyone in the
channel, so several users can share it. A DM is private, and the design
forbids putting two users' private conversations into one context.

Dione therefore admits Slack DMs from at most one Slack user per process. If
the config admits Slack DMs from two or more users, Dione exits at startup
with an error that names them:

```text
Slack DMs from U0123ABCD, U0789IJKL would share this Dione process's one host
context; set slack.direct_message_users to at most one user and run a separate
Dione, with its own DIONE_STATE_DIR, for each other user. This limit counts
Slack DM users only: Discord DMs and Teams personal chats on this Dione share
the same context
```

This guarantee covers Slack DMs only. Dione does not count Discord DMs or Teams
personal chats, and does not refuse a config that has them. On a seat that
also runs Discord or Teams, the Discord DMs that `access.allow_from` and
`access.dm_policy` admit, and the Teams personal chats in
`teams.allowed_conversations`, share the host context with the Slack DM
user's DMs. To keep a Slack DM user's conversations private, run their seat
with Slack only.

The check is the same for every host. No host today lets one Dione process
own several contexts: the durable inbox in a state directory binds one
endpoint, and a second Dione on the same state directory fails at startup.

To give several users private DMs, run one seat per user:

1. Create one Slack app for each DM user, as in
   [Create the Slack app](#create-the-slack-app). Each user DMs their own app.
2. Give each app a separate Dione process with that app's tokens, its own
   host session, and its own `DIONE_STATE_DIR`.
3. In each seat's `config.toml`, set `direct_message_users` to that one user.
4. List a channel in a seat's `allowed_channels` only if that seat's bot
   should answer mentions there.

Do not run two seats on one app. Slack spreads one app's Socket Mode events
across all of its open connections. A seat that receives another user's DM
denies it and acknowledges it, so that DM is lost.

The DM user's context also holds the channel mentions that seat admits. The
host can draw on that user's DMs when it answers in a channel. If that
matters, give the channels to a seat that admits no DMs.

## Policy

Dione admits an event only when all of these hold:

- It comes from the workspace the bot token belongs to.
- The channel is not shared with another organization through Slack Connect,
  and the sender belongs to the same workspace, unless `external_users` is
  `"allow_listed"`.
- Dione did not write it.
- It is a DM; a mention, a `[mentions]` pattern match, or a message in a
  thread Dione posted in, in a channel listed in `allowed_channels`; or any
  message in a channel listed in `free_response_channels`.
- The sender is not in `ignore_from`. In a channel with a
  `[[slack.channels]]` `allow_from`, the sender is on it. In another allowed
  channel, the sender is a person from the installing workspace, or a bot or
  external sender in `allowed_users` or `admins`. A DM's sender is the
  `direct_message_users` entry, and DMs are not off; `dm_policy` decides
  what happens to a DM from anyone else.

Dione acknowledges every Socket Mode envelope it denies, without storing the
message. It acknowledges an admitted event only after the host inbox has
committed it durably or already holds it. Otherwise, including when the event
was stored but its durability is uncertain, Slack redelivers the event, and the
inbox deduplicates it by workspace, channel, message timestamp, and revision.

A message edit or deletion reaches the host as its own event with the same
`message_ts` and a `revision` of `edited` or `deleted`. It does not change an
event the host has already received.

## Event metadata

Each event's `meta` holds `provider: "slack"`, `team_id`, `channel_id`,
`user_id`, `user`, `surface` (`mention` or `direct_message`), `message_ts`,
`thread_ts`, `revision`, `edited_ts` for an edit, `is_admin`, `timestamp`, and
`reply_handle`. The message text is the event content.

`user` names the sender as Discord events do, as `U0123ABCD=Ada`. It is
left out when no name is known, rather than sent as a bare ID, so a host can
tell a looked-up name from a missing one and the event frames of senders
without a name stay unchanged; `user_id` is always present. The name is the
sender's Slack display name, else
their real name, else their username. Dione takes it from the event's
`user_profile` when Slack sends one, and otherwise asks `users.info`, caching
each answer, including a failed lookup, for an hour. A lookup that fails or
takes over 1.5 seconds leaves the name out. The name never grants access.

`timestamp` is when the post, edit, or deletion happened, from the event's
own `event_ts`, not when Dione admitted it. It is an RFC 3339 time in the
top-level `timezone` that Discord events use, or UTC when that is unset. A
deletion that Slack did not date is dated when Dione admits it.

## Delivery delay

The `[delivery] delivery_delay_ms` setting that coalesces Discord events also
delays Slack events, and a `[[slack.channels]]` entry can override it for one
channel, as a Discord `[[channels]]` entry can:

```toml
[delivery]
delivery_delay_ms = 1500

[[slack.channels]]
id = "C0789IJKL"
delivery_delay_ms = 0   # this channel's events reach the host at once
```

The delay never slows the acknowledgement. Dione commits each event to the
durable inbox and acknowledges it first, then holds it from the host until
its conversation's window closes. As Discord's delivery buffer batches a
channel, the first event of a conversation (a channel thread, or a DM) opens
a window of the configured length, and every later event of that
conversation admitted before the window closes reaches the host with it, in
order. Events of other conversations are not held up. The inbox stores each
held event's release time, so a restart keeps the hold. With no delay
configured, events reach the host as soon as it asks, and Teams events are
never held.

## Rate limit

The top-level `[rate_limit]` table that limits Discord senders also limits
Slack ones, per sender and channel, and reloads with the config. When a
sender is over the limit, Dione acknowledges a new message and drops it, as
Discord drops it. Edits and deletions are not limited, as on Discord.

## Tools

| Tool | Does |
|------|------|
| `slack_reply` | Posts `text` in the thread the `reply_handle` came from. |
| `slack_read_thread` | Returns up to `limit` (1 to 100, default 20) messages of that thread. |
| `list_access_requests`, `approve_access`, `deny_access` | Review queued Slack DM senders, as [Access requests](#access-requests) describes. |

The reply handle fixes the workspace, channel, thread, and original sender. The
host cannot point it at another conversation. A handle stays valid for 24
hours and can be used for several replies. Before each use, Dione checks the
current policy again, so removing a channel or user from the config, or
adding the user to `ignore_from`, stops replies as soon as the config reloads.

Handles are sealed with a key in `slack-reply.key` in the Dione state
directory, so they survive restarts. Deleting the file invalidates every
outstanding handle.

`slack_reply` runs the same outbound checks as the Discord `reply` tool, in the
same order, before anything reaches Slack:

1. The contradictionary's `auto` entries rewrite the text, and the result lists
   each rewrite under `auto_rewrites`.
2. When `[pre_send] enabled` is true, the pre-send hooks run with
   `platform: "slack"` and the Slack channel and thread in their metadata. In
   the default observe mode they only record findings. `no_rly_hooks` names
   hooks to bypass for this send, as on the Discord `reply` tool; every
   bypass is audited, and naming a hook when no pipeline runs is an error.
3. A contradictionary block-tier match holds the reply under a single-use
   handle and posts nothing. `no_rly` posts the held text to the same thread,
   `rephrase` posts a re-checked replacement, and an ignored handle expires.

A sent reply writes the same diary records to `contradictionary.jsonl` as a
Discord send: one per `auto` rewrite, one per `log` and `celebrate` tier the
sent text matches, and the override when `no_rly` releases a held reply.
Discord and Slack write them by one rule: a complete send writes every
record, a partial send that a held handle resumes writes them when the rest
lands, and a partial direct `slack_reply` writes only its `auto` records.
Slack does not add the `celebrate` tier's ✨ reaction. The Slack design defers
reactions to a later extension, so Dione neither adds nor receives them on
Slack; the `celebrate` record is still written.

### Long replies

A reply longer than `text_chunk_limit` bytes posts as several messages in the
same thread, split as Discord splits a long reply:

```toml
[slack]
text_chunk_limit = 40000   # 1 to 40000; the default is Slack's limit
chunk_mode = "paragraph"   # or "length", as [delivery] chunk_mode
```

The chunk settings live under `[slack]`, not `[delivery]`, because Slack's
limit on one message, 40000 characters, is not Discord's 2000. Sharing
`[delivery] text_chunk_limit` would split Slack replies at Discord's size.

Code fences are closed and reopened across chunks. The result's
`message_ts` is the first chunk, and `chunk_ts` lists every chunk when there
is more than one. If a later chunk fails, the result lists the chunks that
posted, with `partially_delivered: true`, `unsent_chunks`, and the `error`.
When the failure was a transport error, the first unsent chunk may have
posted.

A held reply that `no_rly` or `rephrase` releases resumes as a Discord one
does when it only partly posts. The result keeps the handle live, as
`handle_still_live`, with `partially_delivered: true` and the posted
`chunk_ts`. The handle remembers which chunks posted and the exact text of
each unsent one, so the next `no_rly` on it posts only the unsent chunks,
and its result's `chunk_ts` lists every chunk. A chunk Slack accepted never
posts twice. If the handle expires first, the rest is not sent.

### Slack rate limits

When Slack answers a Web API call with HTTP 429, Dione waits the
`Retry-After` time Slack names and tries again, up to three times. Until that
time passes, other calls of the same method wait too, so Dione does not keep
calling a method Slack has paused. A `Retry-After` longer than 30 seconds
fails the call at once, and nothing posts.

## Run with Claude Code

Start Dione in the default `claude-code` mode with the Slack tokens set, and
enable it as a channel as the [README](../README.md#4-run-with-claude-code)
describes. Dione stores each admitted Slack or Teams event in
`claude-inbox.json` in its state directory before Slack gets its
acknowledgement. When Claude Code sends `notifications/initialized`, Dione
writes the stored events to it as `notifications/claude/channel`, oldest first.
Every `meta` value is a string, so `is_admin` arrives as `"true"` or `"false"`.

Claude Code does not acknowledge channel notifications. Dione counts an event
as delivered when its stdout write succeeds, and then removes it from the
inbox. Plan for these consequences:

- **The state directory owns the backlog.** If Dione or Claude Code stops, the
  next Claude Code session that starts Dione on the same state directory
  receives every pending event, even when that session belongs to another
  project. The default state directory, `~/.claude/channels/dione`, is shared
  by every session of the user. Give each seat that should receive Slack its
  own `DIONE_STATE_DIR`. The state directory holds one host context, so it
  holds at most one Slack user's DMs, as
  [Private conversations](#private-conversations) describes. Discord DMs and
  Teams personal chats on the same seat are not counted.
- **One process per state directory.** Dione holds a lock on the inbox for its
  whole life. A second Dione on the same state directory fails at startup, so
  two sessions never split one workspace's events.
- **Replayed events can outlive their reply handle.** An event replayed after
  a restart still reaches Claude Code, but a Slack reply handle expires 24
  hours after admission, and a Teams handle after 15 minutes. `slack_reply` or
  `teams_reply` then refuses it.
- **An event can arrive twice.** If Dione stops between the write and the
  removal, the next process sends that event again. The `team_id`,
  `channel_id`, `message_ts`, and `revision` keys together identify a message
  revision. `message_ts` alone is not unique across channels or edits.
- **Claude Code drops events when channels are off.** If the session was not
  started with Dione enabled as a channel, or an organization policy blocks
  channels, Claude Code discards each notification without an error. Dione
  cannot detect this and counts those events as delivered.
- **A storage failure pauses delivery.** If Dione cannot update the inbox, it
  tells the session, keeps trying, and goes on by itself once saving works
  again. Events already in the inbox stay there, also for the next process.
  Dione does not acknowledge a new event it could not store, so Slack sends it
  again: up to three times, the last about six minutes after the first try. If
  saving still fails then, that event is lost, unless **Delayed Events** is on
  in the Slack app's settings. Slack then tries hourly for another 24 hours.

## Run with Codex or OMP

Codex: start Dione with `--mode codex` as for Teams. Slack events go to the
bound Codex thread.

OMP: start Dione with `--mode oh-my-pi --resident-control-socket <path>` and
load the bundled extension with `DIONE_RESIDENT_CONTROL_SOCKET` and
`DIONE_RESIDENT_SESSION_STORAGE=file` set, as in
[saved-session Teams delivery](../extensions/oh-my-pi/README.md#saved-session-teams-delivery).
The `resident_*` saved-session controls serve Teams and Slack alike.

> **Upgrading an OMP host from 0.88 or earlier:** rename
> `DIONE_TEAMS_CONTROL_SOCKET` and `DIONE_TEAMS_SESSION_STORAGE` to the
> `DIONE_RESIDENT_*` names. There are no aliases. With only the old names set,
> the extension loads but stays inactive and reports nothing, and events wait
> undelivered in Dione's inbox.

## Not supported yet

Several workspaces in one process, HTTP event ingress, OAuth installation, the
Slack agent panel, files, reactions, and search.
