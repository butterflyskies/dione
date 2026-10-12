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

## Later slices

- Gather Discord ingress and egress under Discord ownership without moving its identity and permission rules into the shared core.
- Split Claude Code and Codex delivery into harness adapters. Remove the process-wide harness choice after both adapters can use the shared route.
- Reduce `main.rs`, MCP dispatch, and MCP schema registration to assembly and protocol translation.

Do not add Slack or another harness to this refactor. Their adapters can be built against the boundaries after a concrete use case supplies their requirements.
