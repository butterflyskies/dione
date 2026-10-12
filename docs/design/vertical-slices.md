# Vertical platform and harness slices

This plan moves Dione toward independent chat-platform and agent-harness adapters. The first tranche changes ownership while preserving the Teams wire format, queue format, and delivery behavior for valid state.

## First tranche

1. Move provider-qualified event identity out of the Codex queue module. Keep its validation and serialized form identical.
2. Give Teams admission one delivery operation with distinct committed, duplicate, and visibly committed but durability-uncertain receipts. A delivery error means no event was inserted.
3. Put Teams authentication, connector access, reply authority, and resident ingress under one Teams module. Keep the Codex delivery adapter outside that module.
4. Keep the exact startup order: restore reply authority, bind and start the Codex worker, then start the Teams listener.

The first tranche is done when all existing Teams and queue tests pass, the queue and notification fixtures retain their current shape, and `TeamsResidentBridge` no longer stores or calls `CodexEventQueue`. HTTP acceptance remains 202 only after a committed or duplicate event. A visible commit with uncertain durability remains a 503 response while retaining its reply authority.

PR review found that persisted provider IDs bypassed the live constructor's validation. The core slice now validates each ID on deserialization with the same shared validator. Malformed stored IDs fail inbox loading without rewriting the file. Valid historical state and unknown fields retain their existing behavior.

## Teams reply tool slice

`teams/tools.rs` owns the `teams_reply` definition, argument parsing, reply authority call, and receipt fields. MCP registers the definition and routes calls through the Teams facade. The resident allowlist and common MCP response wrapper remain in MCP.

The design comparison selected two module functions over a stateless tool descriptor. Both designs preserved behavior, but the descriptor added a type with no state. The request remains two borrowed strings, and authority availability is checked before either argument. Missing fields, wrong types, runtime errors, empty strings, and extra fields retain their existing behavior.

This slice is on `refactor/vertical-slices-teams-egress`, based on `refactor/vertical-slices-core`. One writer makes the code changes. Design exploration runs in parallel, followed by boundary tests and review before the final source freeze and release build.

## Discord ownership slice

The next unit moves `messaging.rs`, `bot_state.rs`, and `ids.rs` into `src/discord/` from MCP. Discord owns the complete messaging operations, presence commands, and external ID validation. This removes the production dependency from Discord gateway code to MCP. MCP still owns dispatch, argument parsing, schema registration, and response envelopes. Presence schema enum helpers remain with the Discord types.

The data shapes stay `MessagingCtx`, `BotStateCtx`, `DiscordCommand`, `Snowflake`, and Serenity's distinct ID types. Internal callers use the canonical Discord paths. Public aliases preserve `mcp::tools::messaging`, `mcp::tools::bot_state`, and `mcp::ids` as the same definitions. The `contradictionary_flow` integration test retains the published messaging path as compatibility coverage. The Discord event test retains its `IntoNotification` import to check the wire format across the boundary.

The design comparison chose the three-module move over messaging alone because presence commands and ID validation were the other production gateway dependencies on MCP. A wider move of every Discord tool would also relocate search, rendering, and management without removing another gateway dependency. Moving all tools would incorrectly assign process diagnostics and consent-journal operations to Discord. A typed service rewrite would change result contracts and lifecycle handling at the same time as ownership, so it is a later unit.

This move preserves existing type debt. `discord/messaging.rs` and `discord/bot_state.rs` still return JSON `Value` results and string errors. Their context fields remain public. Presence wiring and activity type/name remain independently optional, and existing presence booleans remain unchanged. The slice does not establish full compliance with the stricter type policy or a fully harness-independent Discord API. A later typed result migration must represent Held, Delivered, and partial delivery explicitly while preserving coordination completion and evidence semantics.

One writer makes the relocation and caller changes. Review can proceed independently after source freeze. Focused verification precedes the complete PR gate against the final commit. The expected costly step is the release build, so source changes and review findings must settle before that build starts.

Verification must compare the two moved snapshot payloads byte for byte and inspect the diff with rename detection. The isolated global-mute regression captures child output and requires the summary `test result: ok. 1 passed; 0 failed;`. Exit success alone can conceal a selector that runs zero tests. A deliberate stale-selector run must fail before the restored selector passes. Focused checks cover messaging snapshots, presence, IDs, protocol schemas, dispatch parsing, and the integration test through the compatibility alias. Full exact-commit checks and independent six-lens review remain required before opening the PR.

## Later slices

- Convert the remaining Discord tool contracts into typed operations and protocol adapters without moving identity or permission rules into the shared core.
- Split Claude Code and Codex delivery into harness adapters. Remove the process-wide harness choice after both adapters can use the shared route.
- Reduce `main.rs`, MCP dispatch, and MCP schema registration to assembly and protocol translation.

Do not add Slack or another harness to this refactor. Their adapters can be built against the boundaries after a concrete use case supplies their requirements.
