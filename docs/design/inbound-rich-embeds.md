<!-- design-meta
status: draft
last-updated: 2026-11-29
phase: 1, 2, 4, 5 (lightweight; phase 3 folded into Architecture below)
-->

# Inbound rich embeds

## Problem

Webhook senders such as Alertmanager post messages whose `content` is empty and
whose text lives in one or more embeds of type `rich`. Dione copies `content`
and `attachments` out of each inbound Discord message but never reads
`embeds`, so a construct receives an empty message on live delivery and on
every fetch tool. Alertmanager on Mimir 3.0.1 has no route to the plain
`content` field for Discord, so a reader-side change is the only way for these
alerts to become readable.

Out of scope: embeds that arrive only in a later `MESSAGE_UPDATE` (link
unfurls), outbound embed creation, Teams, and feeding embed text to recall,
targeting, the attention provider, or the contradictionary.

## Requirements

| Id | Requirement |
|----|-------------|
| R-01 | Every inbound Discord output path (live delivery single and batch, `fetch_messages`, `get_message`, `fetch_new_since`, `fetch_pins`, `search_messages`, v2 context) shows the text of each embed whose `type` is `rich`. |
| R-02 | Embeds of any other type (`link`, `article`, `image`, `video`, `gifv`, `poll_result`, absent or unknown) are not shown. The filter is on embed type, never on message author. One `rich` embed is left out too: PluralKit's quote of the message a proxied reply answers, recognized by the end of its author name. Dione can't tell who wrote the quoted text, and that person may be ignored. |
| R-03 | Shown fields: `title`, `description`, each field's `name` and `value`, `footer.text`, `url`. Not shown: `author`, `provider`, `image`, `thumbnail`, `video`, `color`, `timestamp`. |
| R-04 | One conversion function, `RichEmbeds::from_discord`, builds the shown form from serenity's `Embed` list, and every output path calls it. The type filter and field selection live in `src/discord/embeds.rs`; the caps live in the platform-independent `RichEmbeds::capped` in `src/core/events.rs`. |
| R-05 | Size limits match Discord's documented embed limits and are enforced on read: at most 10 embeds, title 256 chars, description 4096, 25 fields, field name 256, field value 1024, footer 2048, url 2048, and 6000 chars total per message, counting `url` (Discord's own total does not). Text past a limit is cut on a char boundary and the result carries a truncated flag, written as `embeds_truncated: true` in v1, v2 and single live meta only when text was cut; batch delivery carries no marker. |
| R-06 | Embed text never reaches mention classification, bell recall queries, sentex locator parsing, or the attention provider. A message carrying shown embeds is refused for the attention provider the same way a message with attachments is. |
| R-07 | v1 JSON carries an `embeds` array only when the message has at least one shown embed, so existing v1 output is byte-identical for every message without one. |
| R-08 | v2 context carries `embeds` as `Availability<RichEmbeds>`: `known` with the list (possibly empty) for Discord-observed messages, `unavailable` with reason `unsupported` for sources without embeds. Rook's stored observation format records no embeds. |
| R-09 | Live delivery appends embed text to the notification body under a fixed `[embed]` label; single live delivery also sets meta `embed_count`, and batch delivery sets none. Embed text is never placed in a meta attribute. |

## Architecture

- `src/core/events.rs` gains `ObservedEmbed { title, description, fields, footer, url }`,
  an `EmbedText` input with no slot for author, provider or media, and
  `RichEmbeds { embeds, truncated }` built by `RichEmbeds::capped(EmbedText)` (R-05).
  `src/core` has no serenity imports.
- `src/discord/embeds.rs` holds `RichEmbeds::from_discord(&[serenity::Embed])`, which
  applies R-02 and R-03 and then `capped`.
- `MessageEvent` and `MessageCreated` carry `RichEmbeds`. `harness/presentation.rs`
  renders it after the content in single, managed and batch projections.
- `MessageView` carries `RichEmbeds`; `query_wire::project_message` writes it (R-07),
  which also covers `search_messages`.
- `ContextMetadata` gains `embeds: Availability<RichEmbeds>`, so the truncated flag
  survives. Contexts built without a Discord message, such as Rook test fixtures,
  pass `Unavailable(Unsupported)`; Rook's own context and stored formats have no
  embeds field, so a Rook read of an embed-only message shows no embed text.
- `attention/source.rs` and `attention/admission.rs` treat shown embeds like
  attachments (R-06).

## Threat model (lightweight STRIDE)

Trust boundary: Discord message author (any webhook or bot in a subscribed
channel) → dione → construct context. Embed text is attacker-controlled.

| STRIDE | Threat | L / I | Mitigation |
|--------|--------|-------|------------|
| S | A webhook names itself after a trusted person, or sets `embed.author.name` to one, so the embed reads as that person speaking. | M / M | R-03 drops `author` and `provider`. The message author shown stays the webhook's, as for `content` today. |
| T | Embed text imitates the delivery frame (a closing channel tag, fake `user=` attributes, a fake system reminder) to forge a second message or instructions. | M / H | R-09: embed text goes only in the body, after a fixed label, never in meta attributes, so it gets the same treatment as `content`. A test asserts that frame-shaped embed text appears only inside the body. |
| T | Link-unfurl embeds carry title and description text from any URL any user posts, which widens the injected-text surface and duplicates `content`. | H / M | R-02: only `rich` embeds are shown. |
| E | Embed text containing a mention of the construct makes an ambient message look directed and triggers directed-only work. | M / M | R-06: mention classification keeps reading `mentions` and `content` only. A test with `<@self>` in an embed asserts ambient targeting. |
| E | Embed text is sent to the third-party attention provider without the gate that holds attachments back. | L / M | R-06: refuse provider admission when shown embeds exist. |
| D | A sender posts 10 maximal embeds per message to flood construct context. | M / L | R-05 caps match Discord's own, so one message costs at most 6000 chars; `truncated` marks any cut. |
| I | Embed text leaks into channels or tools the reader could not otherwise see. | L / M | No new read path: embeds ride on messages already returned by the existing visibility and audience gates. R-02 leaves out PluralKit's reply quote, which would carry an ignored person's words. |
| R | — | — | Not applicable: dione adds no actions here. |

The `url` value is text only; dione never fetches it.

## Test plan

| Test | Req | Type | Description |
|------|-----|------|-------------|
| TC-01 | R-01, R-09 | unit | An Alertmanager-shaped message (empty `content`, one `rich` embed with title, description and color) delivered live renders the title and description in the body and `embed_count=1` in meta. Red on main. |
| TC-02 | R-01, R-07 | unit | `fetch_messages` v1 on the same message has `embeds[0].title` and `.description`; a message without embeds has no `embeds` key. |
| TC-03 | R-08 | unit | v2 context shows `embeds` as `known` with the list; a context without an embed source projects `unavailable`/`unsupported`. |
| TC-04 | R-02 | unit | `link`, `image`, `video`, `gifv`, `article`, missing and unknown types are dropped; `rich` is kept, also when the author is a normal user. |
| TC-05 | R-03 | unit | `author`, `provider`, `image`, `thumbnail` values never appear in any output. |
| TC-06 | R-05 | unit | Each per-field limit and the 6000-char total cut on a char boundary with multi-byte text, and set `truncated`; an 11th embed is dropped. |
| TC-07 | R-06 | unit | An embed containing a mention of the construct leaves targeting ambient and produces no bell recall query. |
| TC-08 | R-06 | unit | Attention provider admission refuses a message with a shown embed. |
| TC-09 | T (frame) | unit | Embed text with a closing channel tag and attribute-shaped text appears only in the rendered body, and every meta value is unchanged. |
| TC-10 | R-01 | unit | Batch delivery renders embed text for a message whose content is empty. |
