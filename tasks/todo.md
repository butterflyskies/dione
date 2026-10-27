# Check Slack slice readiness

Read the [execution plan](plan.md) for work and acceptance evidence. Use the [canonical live coordination index](../docs/design/slack-coordination.md) for verified issue links, adoption, custody, and status. This file is a compact readiness index, not an independent status tracker. No implementation or live verification is claimed.

Default to the V01 through V10 chain. Only the designated coordinator may relax dependencies after recording independence, revised bases, and affected evidence on the issues. Keep implementation issues in backlog until actual adoption and implementation. A documentation PR does not close an implementation issue. Current publication and coordination links belong to the live issue index.

| Slice | Readiness to establish before handoff | Plan |
| --- | --- | --- |
| V01 host-proof | Approved plan and authorized host probe. Cancellation, isolation, and allocation remain unproven. | [Acceptance](plan.md#prove-one-host-job-lifecycle-and-isolation-v01) |
| V02 mention-reply | V01 verified. Adopt the complete Slack-only mention, durable intake, policy, sealed reply, and registry outcome together. | [Acceptance](plan.md#reply-to-one-allowed-slack-mention-end-to-end-v02) |
| V03 source-lifecycle | V02 verified. Preserve revision and invalidation through queues, running work, and restart. | [Acceptance](plan.md#make-edits-and-deletions-affect-pending-work-v03) |
| V04 channel-participation | V03 verified. Confirm invitations, allowlists, external denial, and explicit unmentioned policy. | [Acceptance](plan.md#participate-in-explicitly-authorized-channels-v04) |
| V05 private-dms | V04 verified. Prove distinct private contexts and reject unsafe allocation before intake. | [Acceptance](plan.md#converse-privately-through-dms-v05) |
| V06 thread-context | V05 verified. Bound reads and reauthorize blocked results with scoped cursors. | [Acceptance](plan.md#answer-with-bounded-authorized-thread-context-v06) |
| V07 agent-panel | V06 verified. Resolve real entitlement and correlated native stop before enabling status. | [Acceptance](plan.md#use-the-native-panel-with-actual-stop-and-completion-v07) |
| V08 managed-workspaces | V07 verified. Qualify all four interactions in two workspaces with fairness and shutdown. | [Acceptance](plan.md#operate-two-managed-workspaces-and-qualify-release-v08) |
| V09 http-ingress | V08 verified. Route signed HTTP for two preprovisioned installations with durable acknowledgments. | [Acceptance](plan.md#serve-managed-installations-through-signed-http-ingress-v09) |
| V10 oauth | V09 verified. Prove two OAuth installs, lifecycle and rotation, and managed compatibility. | [Acceptance](plan.md#install-and-maintain-the-shared-app-through-oauth-v10) |

Before adopting, re-read the current issue and branch. Record issue URL, branch, SHA, changed files, checks, blockers, unknown effects, next exact action, owner, and release at handoff. Assignee alone does not prove custody. Read the complete S1 through S17 definitions and variants in [the original committed checklist](https://forgejo.svc.echoes/lacuna/dione/src/commit/1e3b3f270efd9cb7c6c31c687820e96861ce2358/tasks/todo.md). [Appendix E](plan.md#appendix-e-preserve-the-original-task-mapping-and-branch-chain) maps them to vertical slices.

Implementation requires separate authorization. Real Slack requires exact sandbox authorization and operator screenshot and video review. No automatic merge, force push, schedule, timer, or implementation starts from this planning request. Use proposed evidence paths and budgets in the plan. Retain raw protocol transcripts as behavior proof.
