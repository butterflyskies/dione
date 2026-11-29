# Slack

Dione connects to one Slack workspace over Socket Mode. It answers `@` mentions
in allowed channels and direct messages from allowed users, and it replies in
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
nothing.

Create an app-level token with the `connections:write` scope. It starts with
`xapp-`. The bot token from the installation starts with `xoxb-`.

## Configure Dione

Set the tokens in the environment of the Dione process. Never put them in the
config file.

| Variable | Value |
|----------|-------|
| `SLACK_APP_TOKEN` | The `xapp-` app-level token. Setting it enables Slack. |
| `SLACK_BOT_TOKEN` | The `xoxb-` bot token. Required when Slack is enabled. |

Then list who Dione answers in `config.toml`. Every list starts empty, which
denies every sender. Use Slack's native IDs, such as `C0123ABCD` for a channel
and `U0123ABCD` for a user. Changes take effect when Dione restarts.

```toml
[slack]
allowed_channels = ["C0123ABCD", "C0789IJKL"]
free_response_channels = ["C0789IJKL"]
allowed_users = ["U0123ABCD", "U0789IJKL"]
admins = ["U0456EFGH"]
direct_message_users = ["U0123ABCD"]
```

In a channel listed in `free_response_channels`, Dione admits every new,
edited or deleted message from an allowed user, with or without a mention. A
mention there is admitted once, from its `message` event; Dione drops the
matching `app_mention`. Every entry must also be in `allowed_channels`, or
Dione refuses to load the config. Other allowed channels answer mentions only.

Admins are answered wherever allowed users are, and each event tells the host
whether its sender is an admin.

`direct_message_users` names the one allowed user or admin whose DMs Dione
answers. Leave it out and it means every allowed user and admin. An entry
that is in neither list fails to load the config. An empty list turns DMs
off. If it names more than one user, Slack refuses to start, as
[Private conversations](#private-conversations) explains.

## Private conversations

A Dione process gives the host one context: one bound Codex thread, one OMP
saved session, or one Claude Code session. Every admitted event goes into
that context. Mentions in allowed channels are visible to everyone in the
channel, so several users can share it. A DM is private, and the design
forbids putting two users' private conversations into one context.

Dione therefore admits DMs from at most one user per process. If the config
admits DMs from two or more users, Dione exits at startup with an error that
names them:

```text
Slack DMs from U0123ABCD, U0789IJKL would share this Dione process's one host
context; set slack.direct_message_users to at most one user and run a separate
Dione, with its own DIONE_STATE_DIR, for each other user
```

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
  and the sender belongs to the same workspace.
- No bot wrote it, including Dione itself.
- It is a DM, a mention in a channel listed in `allowed_channels`, or any
  message in a channel listed in `free_response_channels`.
- The sender is in `allowed_users` or `admins`. A DM's sender must also be
  the `direct_message_users` entry.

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
`user_id`, `surface` (`mention` or `direct_message`), `message_ts`,
`thread_ts`, `revision`, `edited_ts` for an edit, `is_admin`, `timestamp`, and
`reply_handle`. The message text is the event content.

## Tools

| Tool | Does |
|------|------|
| `slack_reply` | Posts `text` in the thread the `reply_handle` came from. |
| `slack_read_thread` | Returns up to `limit` (1 to 100, default 20) messages of that thread. |

The reply handle fixes the workspace, channel, thread, and original sender. The
host cannot point it at another conversation. A handle stays valid for 24
hours and can be used for several replies. Before each use, Dione checks the
current policy again, so removing a channel or user from the config stops
replies after the next restart.

Handles are sealed with a key in `slack-reply.key` in the Dione state
directory, so they survive restarts. Deleting the file invalidates every
outstanding handle.

`slack_reply` runs the same outbound checks as the Discord `reply` tool, in the
same order, before anything reaches Slack:

1. The contradictionary's `auto` entries rewrite the text, and the result lists
   each rewrite under `auto_rewrites`.
2. When `[pre_send] enabled` is true, the pre-send hooks run with
   `platform: "slack"` and the Slack channel and thread in their metadata. In
   the default observe mode they only record findings.
3. A contradictionary block-tier match holds the reply under a single-use
   handle and posts nothing. `no_rly` posts the held text to the same thread,
   `rephrase` posts a re-checked replacement, and an ignored handle expires.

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
  holds at most one user's DMs, as
  [Private conversations](#private-conversations) describes.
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
- **A storage failure stops Dione.** If Dione cannot update the inbox, it
  stops delivery and exits, and Slack redelivers what it has not
  acknowledged. Pending events stay in the inbox for the next process.

## Run with Codex or OMP

Codex: start Dione with `--mode codex` as for Teams. Slack events go to the
bound Codex thread.

OMP: start Dione with `--mode oh-my-pi --resident-control-socket <path>` and
load the bundled extension with `DIONE_RESIDENT_CONTROL_SOCKET` and
`DIONE_RESIDENT_SESSION_STORAGE=file` set, as in
[saved-session Teams delivery](../extensions/oh-my-pi/README.md#saved-session-teams-delivery).
The `resident_*` saved-session controls serve Teams and Slack alike.

## Not supported yet

Several workspaces in one process, HTTP event ingress, OAuth installation, the
Slack agent panel, files, reactions, and search.
