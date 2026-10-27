# Slack implementation tasks

Status: proposed, not started. Read [the plan](plan.md) first. Tasks are local to the `slack` branch. File lists are prospective and must be refined before each implementation slice.

## Milestone 1. Resolve the risky contracts

- [ ] S1. Prove host lifecycle and privacy boundaries.
  - Accept when each worker binds an explicit distinct Codex thread, private conversations receive isolated contexts, completion is observable, and cancellation stops only the matching work. Reject isolation-requiring configurations if the host exposes only one usable context. Record worker allocation and cost.
  - Verify with fake host adapters, then a sandbox host session. Investigate Codex `turn/interrupt` and turn-completion events as unproven candidates. Record a blocker if unavailable. Claude Code and OMP need their own future lifecycle tasks. No Slack production actions.
  - Depends on none. Evidence targets `docs/design/slack-host-lifecycle.md` and one focused test or disposable probe. At most three files.
- [ ] S2. Define Slack identities and authorization contracts.
  - Accept when a module slot per installation proves actor, conversation, thread, message, and event retry identity cannot collide across workspace profiles. Add core identity types only if this mapping demonstrably fails. Persisted decoding enforces construction rules.
  - Verify equal local IDs in two installations, equal `ts` in two channels, thread-only access, and changed edit revisions.
  - Depends on S1. Likely `src/slack/mod.rs`, `src/slack/identity.rs`, `src/slack/identity_tests.rs`, and `src/lib.rs`.
- [ ] S3. Validate the manifest and credential lifecycle.
  - Accept when scopes match implemented features, tokens match expected app/workspace/bot, and replacement/revocation behavior is defined. No real credentials enter the repository.
  - Verify fixture-based token identity responses and a manually authorized sandbox agent feature check.
  - Depends on S2. Likely `src/slack/installation.rs`, its tests, `config/slack-app-manifest.json`, and `docs/slack.md`.

Checkpoint. Confirm the supported first host, private conversation boundary, app topology, and native panel lifecycle before building the transport.

## Milestone 2. Deliver a Slack-only vertical slice

- [ ] S4. Load a managed workspace profile.
  - Accept when Slack settings, secret references, policy, and private state paths validate independently of Discord settings. Existing configurations retain their behavior.
  - Verify missing or mismatched credentials, unknown config keys, and profile separation.
  - Depends on S3. Likely `src/slack/config.rs`, its tests, `src/config.rs`, and `src/config_template.toml`.
- [ ] S5. Make startup platform-selective.
  - Accept when Slack-only startup needs no Discord token or network, Discord-only behavior remains intact, and no-platform configuration fails clearly.
  - Verify startup with fake providers and MCP discovery. Exclude inactive platform tools and attention authorities.
  - Depends on S4. Likely `src/startup.rs`, `src/startup/error.rs`, `src/mcp/server.rs`, `src/startup/tests.rs`, and `tests/startup_cli.rs`.
- [ ] S6. Add bounded Socket Mode intake.
  - Accept when authenticated app connections decode supported events, reject unexpected app/workspace identity, reconnect, and acknowledge only after the injected acceptance contract succeeds.
  - Verify fake WebSocket hello, refresh, disconnect, malformed payloads, oversized events, denial, duplicates, and delayed acceptance. Do not wait for inference before acknowledgment.
  - Depends on S4. Likely `src/slack/socket.rs`, `src/slack/events.rs`, `src/slack/socket_tests.rs`, and `src/slack/client.rs`.
- [ ] S7. Persist Slack intake and replay identity.
  - Accept when accepted work and retry keys survive restart, concurrency creates one intake obligation, and uncertain commits and capacity exhaustion have explicit outcomes.
  - Verify crash boundaries, response loss, pending duplicates, retained duplicates, replay expiry, and a full queue with fake storage faults.
  - Depends on S2 and S6. Likely `src/slack/intake.rs`, its tests, `src/delivery.rs`, and `src/durable/codec.rs` or the actual owner-selected codec.
- [ ] S8. Deliver an admitted mention to Codex.
  - Accept when provider and installation identity survive projection, the existing session owner owns the consumer, and opaque Slack IDs bypass Discord-only encoding.
  - Verify one admitted event, retry/restart, stale binding, and absent route through the real chosen adapter with fake Slack.
  - Depends on S1, S5, and S7. Likely `src/composition/slack_admission.rs`, `src/composition/mod.rs`, the Codex payload codec, and two focused tests. Other hosts are separate future scope.
- [ ] S9. Reply using sealed Slack authority.
  - Accept when `slack_reply` owns its destination, checks current policy, preserves partial or uncertain outcomes, and cannot use another installation's handle. Startup combines Slack and Teams registrations into one optional tool list before its single `with_module_tools` call.
  - Verify a mention-to-host-to-reply flow, wrong handle, duplicate tool request, timeout after POST, and Slack plus Teams discovery.
  - Depends on S8. Likely `src/slack/reply.rs`, `src/slack/tools.rs`, `src/slack/reply_tests.rs`, `src/startup.rs`, and registry tests.

Checkpoint. One managed installation works end to end without Discord. Duplicate/restart tests and ambiguous-send tests pass. Run the repository code checks before expanding surfaces.

## Milestone 3. Complete the first-release experience

- [ ] S10. Enforce Slack output policy.
  - Accept when configured consent and pre-send behavior applies to Slack replies with typed outcomes. Approval requests retain a real host approval path.
  - Verify allowed output, held output, release, rephrase, partial send, and policy change. Verify Observe mode retains its existing meaning.
  - Depends on S9. Likely `src/slack/reply.rs`, `src/slack/policy.rs`, its tests, and the smallest shared consent/output owner change.
- [ ] S11a. Add DM and channel admission.
  - Accept when admission follows each profile's sender and channel policy, private conversations retain isolated host bindings, and self messages do not loop.
  - Verify roots/replies, unknown users, unmentioned allowed traffic, and external principals.
  - Depends on S9 and S10. Likely `src/slack/admission.rs`, its tests, and `src/slack/events.rs`.
- [ ] S11b. Add authorized thread context.
  - Accept when thread reads cannot expand to other threads or channels and access loss prevents disclosure.
  - Verify policy revocation during a blocked read, cursor binding, pagination, and inaccessible history distinct from empty history.
  - Depends on S11a. Likely `src/slack/context.rs`, `src/slack/context_tests.rs`, and `src/slack/tools.rs`.
- [ ] S11c. Apply message edits and deletions.
  - Accept when exact occurrence identities survive updates, deleted sources lose retained read/reply authority, and replay does not restore revoked content grants.
  - Verify duplicate edits, out-of-order edits, equal timestamps in different channels, deletion before handling, and restart after deletion.
  - Depends on S11b. Likely `src/slack/events.rs`, `src/slack/intake.rs`, and lifecycle tests.
- [ ] S12a. Integrate correlated Codex job lifecycle.
  - Accept when running, completion, waiting, and cancellation are tied to the correct host turn and stale work cannot publish.
  - Verify queued/running cancellation, completion races, unrelated active turns, and stop versus reply dispatch. Preserve uncertain sends already in flight.
  - Depends on S1 and S11c. Likely `src/slack/jobs.rs`, its tests, the Codex lifecycle adapter, and one adapter test file.
- [ ] S12b. Implement native panel sessions.
  - Accept when onboarding, suggested prompts, title, processing, waiting, completion, and stop reflect the actual correlated job. Active-view hints never grant content access.
  - Verify native agent events, empty/stale context, session restart, and user-visible status after cancellation.
  - Depends on S12a. Likely `src/slack/sessions.rs`, its tests, and `src/slack/tools.rs`.
- [ ] S13. Add fair rate limits and owned shutdown.
  - Accept when one workspace or method cannot starve another, `Retry-After` is honored, and intake stops before accepted replies and session ownership drain.
  - Verify 429s with virtual time, queue saturation, reconnect, revocation, and shutdown during uncertain sends.
  - Depends on S12b. Likely `src/slack/client.rs`, `src/slack/runtime.rs`, `src/slack/runtime_tests.rs`, `src/startup.rs`, and `src/startup/tests.rs`.
- [ ] S14. Verify two managed workspaces and document operation.
  - Accept when two profiles run concurrently with separate host contexts and storage, all four requested surfaces work, and no cross-profile handle, context, credential, or backlog reuse succeeds.
  - Verify the full acceptance matrix, installation disable/revoke, restart, and rollback in two authorized sandbox workspaces. Record the actual supported host matrix.
  - Depends on S13. Likely `tests/slack_integration.rs`, `docs/slack.md`, `ARCHITECTURE.md`, `README.md`, and `CHANGELOG.md`.

Checkpoint. First release requires all four surfaces and two managed workspaces. Run format, clippy, nextest, and release build. Obtain the repository's independent six-lens review. Do not silently replace a required surface with a future-work note.

## Milestone 4. Add self-service installs

- [ ] S15. Add shared-app authenticated HTTP ingress.
  - Accept when signature and timestamp validation precede installation routing, challenges work, accepted work reaches the correct isolated intake before HTTP acknowledgment, and unknown installations are denied.
  - Verify raw-body signatures, replay windows, app/workspace mismatch, two concurrent installations, and intake deadlines with fake peers.
  - Depends on S14. Likely `src/slack/http.rs`, `src/slack/installation_router.rs`, their tests, and startup wiring. Refine the ingress process boundary before implementation.
- [ ] S16. Add OAuth installation and lifecycle.
  - Accept when state/redirect validation, bot-token exchange, reinstall, optional refresh rotation, uninstall, and revocation update the same installation owner used by managed profiles.
  - Verify state reuse, incorrect workspace, concurrent refresh, failed credential replacement, revoked sessions, private storage, and no secrets in logs.
  - Depends on S15. Likely `src/slack/oauth.rs`, `src/slack/install_store.rs`, their tests, and the installation facade. Split callback and rotation if necessary.
- [ ] S17. Verify shared-app distribution.
  - Accept when two OAuth-installed workspaces remain isolated and app distribution, actual API quotas, and entitlement requirements are documented accurately.
  - Verify staged installs/reinstalls and revocation in authorized sandboxes, plus local regression checks for managed installs.
  - Depends on S16. Likely `tests/slack_oauth.rs`, `docs/slack.md`, the manifest, and release notes.

Checkpoint. Self-service OAuth is a follow-on milestone. Marketplace submission and production installation are separate operator actions. Streaming, file transfer, search, reactions, ambient attention, Slack approval relay, and MCP extensions need their own acceptance criteria before scheduling.
