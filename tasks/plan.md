# Deliver Slack integration in ten verifiable slices

Deliver isolated Slack conversations through a proven host contract.
Keep the complete first mention flow in V02, then expand behavior through V10.
Default to the V01 through V10 chain. The designated coordinator may relax edges under the Program checklist. Evidence paths and budgets below are proposed.
No implementation, runtime, live probe, or benchmark result is claimed by this plan.

## How to read this

One box is one unit of work. Every box names the evidence that checks it. Check a box only when its evidence exists at the candidate SHA. Keep boxes unchecked during planning. The body is a how-to. The appendices explain and record.

Use the installed pstack-codex `skills/poteto-mode/playbooks/autopilot-stack.md` when available, adapted to this host and user scope. Its required execution rules are written in the Program checklist below, so another team can follow the published contract without this author's local skill cache. The integration coordinator named on the umbrella owns topology and retargeting. Owners stop at merge-ready. An authorized human merger lands the stack after review. Do not enable automatic merge, force pushes, or scheduling. No implementation begins from this planning request.

Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked.

Read the archived [architecture](../docs/design/slack-integration.md) for context and the [canonical live coordination index](../docs/design/slack-coordination.md) for verified issue links, adoption, custody, and status. Keep implementation issues in backlog until actual adoption and implementation. A documentation PR does not close an implementation issue.

Syne opened [Trundle coordination lane #59](https://forgejo.svc.echoes/lacuna/trundle/issues/59), linked both ways with Dione #566. It is queued and reuses the ten existing implementation cards. Source plan approval, integration coordinator designation, and gated V01 adoption remain pending. Stable construct/team identity is separate from its replaceable session. Every team follows the same issue adoption and handoff protocol. No team may infer exclusive custody or topology authority from a label or shared forge account.

## Program checklist

### Arm the program

- [ ] Present this plan and unresolved prerequisites to the operator. Record explicit implementation authorization on the umbrella issue before starting code.
- [ ] Re-read trunk guidance with `git show origin/main:CODING_STANDARDS.md` and `git show origin/main:ARCHITECTURE.md`. Read current `docs/pr-ready.md` and installed playbooks and leaf skills from Appendix D. Record SHAs and plugin version on the issue.
- [ ] Treat `/loop 1h` as mnemonic only. No schedule or timer is requested or created. Future scheduling requires separate authorization. During authorized active work, send a status message only for changed evidence, head, verdict, blocker, custody, or next action.
- [ ] Stop owner writes on an operator hold. Record unknown external effects before releasing custody. Never infer runtime progress from planning activity.
- [ ] Read the pinned principles referenced by the architecture and apply the independent six-lens review at the candidate SHA. Keep host cancellation, private allocation, and Slack entitlement open until observed.

### Spawn owners

- [ ] After implementation authorization, require explicit adoption by one named owner per PR on its canonical issue. This checklist does not dispatch implementation owners.
- [ ] Follow Appendix E. V01 depends only on the approved plan. Each later slice initially depends on its immediate predecessor. This conservative chain is a proposal, not a requirement to serialize independent teams. The designated coordinator may relax an edge only after recording independence, contract compatibility, new PR bases, and affected evidence on the relevant issues. Build only from committed and verified parent work.
- [ ] Keep root planning branch `slack` as the documentation base. Target V01 at `slack`, V02 at `slack-v01-host-proof`, and each later PR at its predecessor. Never use uncommitted parent work.
- [ ] Split implementation into tasks touching at most five files each. This guideline applies per task, not per vertical PR. Reconfirm prospective file boundaries at adoption. Keep runtime interfaces and private state work inside behavior PRs.
- [ ] Hold V01 through V10 at the operator media gate. Obtain exact sandbox workspace and action authorization before real Slack activity, installation, scope changes, or credential use.

### PR mechanics, for every PR

- [ ] Use `fj` or authenticated Forgejo REST for Forgejo operations. Do not use `gh`. Read current issues before adoption. Record observed failure or requirement, applicable verified Trundle lesson, inherited S tasks, dependencies, file boundaries, acceptance scenarios, evidence commands, and unresolved blockers.
- [ ] Open a ready PR only during authorized implementation. Keep tests and implementation together in independently green atomic commits. Never commit failing-test-only work. Separate preparatory refactors only if working behavior remains intact and checks pass.
- [ ] For each commit run `cargo xfmt`, `cargo clippy -- -W clippy::all`, `cargo nextest run`, and `cargo build --release`. Run the exact current `docs/pr-ready.md` gate at the candidate SHA in a clean native Linux checkout. Native Windows cannot run Dione's Unix gate.
- [ ] Apply installed deslop and no-comments guidance within authorized scope. Keep hooks enabled. Resolve findings and rerun affected verification. Use non-force updates or an operator-directed replacement branch when topology drifts.
- [ ] Record handoff checkpoints with issue URL, branch, SHA, changed files, checks, blockers, unknown effects, next exact action, owner, and explicit release. Require fresh agents to re-read the current issue and branch before adopting. Assignee alone is not custody evidence.

### Verdict and merge, for every PR

- [ ] At the final head collect repo checks, all ten live receipts, perf receipts, and independent six-lens review. Resolve P1-P3 findings. Obtain eligible independent official approval of the exact head and base under `docs/pr-ready.md`.
- [ ] Have the designated integration coordinator inspect raw receipts, current CI, and operator media approval. A new head or base invalidates stale conclusions. Rerun base-sensitive checks and renew review for the candidate being merged.
- [ ] Stop at merge-ready. Do not auto-merge or arm a merge timer. The authorized human merger follows repository team restrictions and verifies actual branch protection and current approvals.
- [ ] Let only the designated integration coordinator change topology. After an ancestor merges, retarget its direct child to `slack` and rerun checks. Update later descendants as predecessors land. If `slack` itself lands or moves, record the chosen root before proceeding. Never force push.

### Boot recipe, for every live lane

- [ ] Use an isolated native Linux lane environment at the exact head SHA with private state copies and explicit host bindings. Record unavailable infrastructure as a blocker. Automated tests use fake Slack and host peers and never call real Slack.
- [ ] Drive host and local protocol probes through installed control-cli guidance. For separately authorized real Slack, use available host-supported browser control with installed control-ui guidance. Record actual client input and output. Missing drivers or APIs block affected lanes.
- [ ] Wait at most 30 seconds for local readiness. Bound non-perf lanes at 120 seconds unless a tighter deadline applies. Preserve intake, job, reply, session, and client IDs. A timeout is failure or an unknown outcome.
- [ ] Save screenshots at proposed lane paths below. Beside each retain sanitized raw protocol events in `protocol.jsonl`, literal assertions in `assertions.json`, and command output in `commands.log`. Preserve event order and correlation. Remove credentials and unnecessary private bodies. Screenshots alone do not prove behavior.
- [ ] Execute ten distinct live scenarios per PR at the exact head. Resolve future worker model `inherit-parent` against the live catalog at execution. If parallel resources are unavailable, run sequentially and disclose the limitation. No implementation worker starts from this planning publication.
- [ ] Record exact trunk `origin/main`, immediate stack parent, and candidate SHAs. Probe trunk first. For absent features, record absence and gate added work plus the user-visible end state. Never invent trunk results or ratios between unlike scenarios. Also verify inherited behavior against the immediate parent.
- [ ] For every perf probe retain per-sample CSV, hardware, tool versions, fixtures, and protocol timestamps. After the first trunk baseline, alternate trunk, head, trunk, and head on the same hardware. Separate diff-added local work from host and network latency.
- [ ] Run twenty common inactive-provider or existing-provider startup samples per build, each with a 30-second deadline. Measure startup-to-ready milliseconds and RSS MiB on both builds. Fail if head p95 exceeds trunk by more than both 20 percent and 100 ms, RSS exceeds trunk by 64 MiB, or any startup exceeds 30 seconds. Apply each slice's added-work and user-visible budgets separately.

## Prove one host job lifecycle and isolation (V01)

**Depends on.** None beyond the approved plan. Branch `slack-v01-host-proof` targets `slack`. Inherit S1 and investigative S12a.

**Files.**

- [ ] Bound task V01.1 to src/codex/app_server.rs, src/harness/connection.rs, src/harness/codex.rs, and focused adapter tests. Confirm actual paths at adoption and split again if the task exceeds five files.
- [ ] Bound task V01.2 to a bounded host probe, probe tests, and docs/design/slack-host-lifecycle.md. Confirm actual paths at adoption and split again if the task exceeds five files.

**Build.**

- [ ] Adopt V01 explicitly on its issue in the [canonical index](../docs/design/slack-coordination.md). Name one owner and record prerequisite evidence, boundaries, blockers, and next exact action. Keep status backlog until actual adoption and implementation.
- [ ] Bind two explicit Codex threads through the existing session owner. Probe identifiable jobs with correlated acceptance, running, waiting, completion, failure, disconnect, and cancellation before selecting the host contract. Record implementation and focused tests at the same passing commit.
- [ ] Investigate interrupt dispatch and confirmation independently. Fence stale publication even if cancellation remains unknown. Prove private isolation and record additional-worker allocation cost and unsupported host configurations. Record implementation and focused tests at the same passing commit.

**You see.**

- [ ] Retain correlated receipts for completed job A and cancelled job B. Show that interrupting B leaves A running and neither private transcript contains the other's harmless marker. Save evidence at the final head.

**Verify, unit.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked.

- [ ] Add focused `host_lifecycle` tests covering adapter and probe cases for acceptance without completion, wrong turn IDs, waiting, disconnect, cancellation races, and private markers. Pair rejections with allowed cases. Run `cargo nextest run -E 'test(host_lifecycle)'` and retain literal assertions and command output.
- [ ] Run all per-commit checks and the clean native Linux PR-ready gate from the program checklist. Temporarily break the highest-risk protected boundary and confirm its targeted test fails for that reason, then restore before committing.

**Verify, live.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked. Ten lanes on `inherit-parent` at the PR head, per the boot recipe. Paths are proposed evidence destinations, not claims of completed runs.

- [ ] Lane 1. Regression lane against trunk. Complete one identifiable job through an explicit thread. Run the same scenario on trunk and head. If trunk lacks it, record absence and gate head-added behavior plus the stated end state. Save `/tmp/swarm-V01/worker-1/host-proof-1.png`. Pass when head shows correlated acceptance followed by actual completion and expected output. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 2. Start A and B and interrupt B. Save `/tmp/swarm-V01/worker-2/host-proof-2.png`. Pass when B confirms cancellation while A completes without an interrupt. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 3. Hold a job at a tool or approval wait. Save `/tmp/swarm-V01/worker-3/host-proof-3.png`. Pass when waiting stays distinct from accepted and completed. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 4. Disconnect after request acceptance. Save `/tmp/swarm-V01/worker-4/host-proof-4.png`. Pass when the outcome stays unknown until correlated reconciliation rather than false success. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 5. Race interrupt and completion at a barrier. Save `/tmp/swarm-V01/worker-5/host-proof-5.png`. Pass when one terminal outcome wins and later events cannot replace it. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 6. Give two private contexts distinct harmless markers. Save `/tmp/swarm-V01/worker-6/host-proof-6.png`. Pass when neither transcript nor output contains the other marker. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 7. Cancel the second queued job before dispatch. Save `/tmp/swarm-V01/worker-7/host-proof-7.png`. Pass when it never reaches inference and the first job completes. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 8. Interrupt an unrelated turn ID. Save `/tmp/swarm-V01/worker-8/host-proof-8.png`. Pass when mapping rejects it and the unrelated turn continues. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 9. Restart after a waiting job. Save `/tmp/swarm-V01/worker-9/host-proof-9.png`. Pass when the original binding recovers or unsafe resumption explicitly blocks. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 10. Allocate a second worker and try unsupported host configurations. Save `/tmp/swarm-V01/worker-10/host-proof-10.png`. Pass when allocation cost is recorded and unsafe configurations reject before traffic. Retain sanitized raw protocol events and asserted counts beside the screenshot.

**Verify, perf.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked.

- [ ] Metric. Measure common startup and RSS on both builds under the boot recipe. Also measure dispatch-to-correlated-terminal milliseconds, interrupt-to-confirmation milliseconds, and incremental second-worker RSS MiB.
- [ ] Probe. Alternate ten bounded completion and interrupt pairs per supported build and one second-worker allocation. Bound every job at 30 seconds. Isolate adapter bookkeeping from inference. Use the interleaved procedure and raw sample format from the boot recipe.
- [ ] Baseline. Measure trunk first and retain its SHA, fixtures, and raw samples. Record missing behavior as absent rather than zero latency. Capture the immediate parent separately. No baseline has been measured by this plan.
- [ ] Rule. Apply the numeric common startup and RSS gates from the boot recipe. For absent trunk behavior require head-added bookkeeping p95 below 50 ms, cancellation confirmation below five seconds, each terminal outcome below 30 seconds, and incremental second-worker RSS below 512 MiB. Failure blocks host selection. Keep proposed limits until the operator explicitly revises them with evidence.

**Review gate.** The operator reviews before merge.

- [ ] Obtain exact authorization before real Slack actions. Present representative lane screenshots, sanitized raw receipts, and a 30 to 60 second video at `/tmp/swarm-V01/review/host-proof.mp4` to the operator in chat. Wait for explicit media approval at the candidate SHA and stop at merge-ready.

**Merge.**

- [ ] Record the designated integration coordinator's clean verdict, exact head and base, passing repo checks and required CI, independent six-lens approval, resolved findings, and operator media approval on the PR and issue. Hand the PR to the authorized human merger. Only the designated integration coordinator retargets the child after merge and reruns checks. Close V01 only after implementation evidence passes. Documentation alone does not close it.

## Reply to one allowed Slack mention end to end (V02)

**Depends on.** V01. Branch `slack-v02-mention-reply` targets `slack-v01-host-proof`. Inherit S2-S10, minimum S12a, and essential S13 safeguards.

**Files.**

- [ ] Bound task V02.1 to src/slack/identity.rs, src/slack/config.rs, src/slack/installation.rs, config/slack-app-manifest.json, and config tests. Confirm actual paths at adoption and split again if the task exceeds five files.
- [ ] Bound task V02.2 to src/startup.rs, src/startup/error.rs, src/mcp/server.rs, src/startup/tests.rs, and tests/startup_cli.rs. Confirm actual paths at adoption and split again if the task exceeds five files.
- [ ] Bound task V02.3 to src/slack/socket.rs, src/slack/events.rs, src/slack/intake.rs, the actual durable codec owner, and intake tests. Confirm actual paths at adoption and split again if the task exceeds five files.
- [ ] Bound task V02.4 to src/composition/slack_admission.rs, src/composition/mod.rs, the Codex payload owner, host codec tests, and delivery tests. Confirm actual paths at adoption and split again if the task exceeds five files.
- [ ] Bound task V02.5 to src/slack/reply.rs, src/slack/policy.rs, src/no_rly/consent.rs, src/pre_send.rs, and policy tests. Confirm actual paths at adoption and split again if the task exceeds five files.
- [ ] Bound task V02.6 to src/slack/tools.rs, src/startup.rs, registry tests, reply tests, and docs/slack.md. Confirm actual paths at adoption and split again if the task exceeds five files.

**Build.**

- [ ] Adopt V02 explicitly on its issue in the [canonical index](../docs/design/slack-coordination.md). Name one owner and record prerequisite evidence, boundaries, blockers, and next exact action. Keep status backlog until actual adoption and implementation.
- [ ] Validate app, workspace, bot identity, secret references, private state, and minimum scopes. Start one managed Socket Mode installation without Discord credentials. Bound payloads, queue capacity, dedupe retention, retries, scheduling, and shutdown before admission. Record implementation and focused tests at the same passing commit.
- [ ] Default-deny unlisted senders, unlisted channels, external Slack Connect principals, and the bot's own messages before host admission. V04 extends channel participation but does not supply this initial safety boundary. Persist eligible events before acknowledgment. Preserve committed, duplicate, uncertain durability, and unknown completion outcomes across restart. Feed only admitted mentions to the proven isolated host context. Record implementation and focused tests at the same passing commit.
- [ ] Implement sealed event-bound reply handles with current installation, source, recipient, access, consent, and pre-send checks. Migrate Discord-specific policy ownership with all affected callers. Preserve Observe semantics and a real host approval path. Record implementation and focused tests at the same passing commit.
- [ ] Separate intake, host-job, and reply outcomes. Combine Slack and Teams registrations before the single optional tool registration call. Never automatically retry a POST whose effect is uncertain. Record implementation and focused tests at the same passing commit.

**You see.**

- [ ] Start Slack alone, mention Dione in an allowed channel, and observe one threaded text reply. Retain separate receipts for durable intake, host completion, and Slack reply success. Save evidence at the final head.

**Verify, unit.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked.

- [ ] Add focused `slack_mention` tests covering config, admission, durable-fault, projection, sealed-handle compile-fail, consent, pre-send, and registry cases with existing startup regressions. Pair rejections with allowed cases. Run `cargo nextest run -E 'test(slack_mention)'` and retain literal assertions and command output.
- [ ] Run all per-commit checks and the clean native Linux PR-ready gate from the program checklist. Temporarily break the highest-risk protected boundary and confirm its targeted test fails for that reason, then restore before committing.

**Verify, live.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked. Ten lanes on `inherit-parent` at the PR head, per the boot recipe. Paths are proposed evidence destinations, not claims of completed runs.

- [ ] Lane 1. Regression lane against trunk. Start without Discord credentials and send an allowed mention. Run the same scenario on trunk and head. If trunk lacks it, record absence and gate head-added behavior plus the stated end state. Save `/tmp/swarm-V02/worker-1/mention-reply-1.png`. Pass when head has one durable intake, completed job, and confirmed threaded reply with matching correlation. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 2. Redeliver an envelope before and after restart. Save `/tmp/swarm-V02/worker-2/mention-reply-2.png`. Pass when one intake obligation survives and no duplicate reply appears. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 3. Inject uncertain persistence before acknowledgment. Save `/tmp/swarm-V02/worker-3/mention-reply-3.png`. Pass when no successful acknowledgment precedes proven admission and retry reuses identity. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 4. Fill the bounded queue and submit another mention. Save `/tmp/swarm-V02/worker-4/mention-reply-4.png`. Pass when exhaustion is explicit and uncommitted eligible work receives no success acknowledgment. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 5. Submit an unlisted sender, unlisted channel, external principal, and the bot's own message. Also use workspace B credentials or reply handle in A. Save `/tmp/swarm-V02/worker-5/mention-reply-5.png`. Pass when admission produces zero host jobs and zero POSTs for each denied source, and wrong-workspace credential or handle use denies before dispatch. Retain an allowed mention as the control case. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 6. Revoke access while inference runs. Save `/tmp/swarm-V02/worker-6/mention-reply-6.png`. Pass when current pre-send authorization blocks publication. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 7. Exercise consent hold, authorized release, rephrase, and Observe. Save `/tmp/swarm-V02/worker-7/mention-reply-7.png`. Pass when held output produces zero POSTs until real authorization and each configured outcome retains its meaning. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 8. Fail the host after acceptance and restart. Save `/tmp/swarm-V02/worker-8/mention-reply-8.png`. Pass when failure stays distinct from completion and recovery invents no successful reply. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 9. Accept a POST at the peer but drop its response and repeat the tool call. Save `/tmp/swarm-V02/worker-9/mention-reply-9.png`. Pass when reply remains uncertain and automatic POST count stays one. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 10. Enable Slack with Teams, then run Discord-only startup. Save `/tmp/swarm-V02/worker-10/mention-reply-10.png`. Pass when both optional tool sets coexist and existing Discord startup reaches readiness. Retain sanitized raw protocol events and asserted counts beside the screenshot.

**Verify, perf.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked.

- [ ] Metric. Measure common startup and RSS on both builds under the boot recipe. Also measure durable-admission milliseconds, admission-to-confirmed-reply milliseconds, and pending queue count.
- [ ] Probe. Alternate twenty fake-peer mentions per supported build with fixed 100 ms host and 50 ms Slack latency. Set queue capacity 64. Run one separately authorized real mention with a 60-second reply deadline. Use the interleaved procedure and raw sample format from the boot recipe.
- [ ] Baseline. Measure trunk first and retain its SHA, fixtures, and raw samples. Record missing behavior as absent rather than zero latency. Capture the immediate parent separately. No baseline has been measured by this plan.
- [ ] Rule. Apply the numeric common startup and RSS gates from the boot recipe. For absent trunk behavior require head-added admission p95 below 500 ms, local end-to-end p95 below two seconds, pending count at most 64, and authorized real reply within 60 seconds. Uncertain sends do not count as confirmed replies. Keep proposed limits until the operator explicitly revises them with evidence.

**Review gate.** The operator reviews before merge.

- [ ] Obtain exact authorization before real Slack actions. Present representative lane screenshots, sanitized raw receipts, and a 30 to 60 second video at `/tmp/swarm-V02/review/mention-reply.mp4` to the operator in chat. Wait for explicit media approval at the candidate SHA and stop at merge-ready.

**Merge.**

- [ ] Record the designated integration coordinator's clean verdict, exact head and base, passing repo checks and required CI, independent six-lens approval, resolved findings, and operator media approval on the PR and issue. Hand the PR to the authorized human merger. Only the designated integration coordinator retargets the child after merge and reruns checks. Close V02 only after implementation evidence passes. Documentation alone does not close it.

## Make edits and deletions affect pending work (V03)

**Depends on.** V02. Branch `slack-v03-source-lifecycle` targets `slack-v02-mention-reply`. Inherit S11c.

**Files.**

- [ ] Bound task V03.1 to src/slack/events.rs, src/slack/intake.rs, src/slack/reply.rs, lifecycle tests, and replay tests. Confirm actual paths at adoption and split again if the task exceeds five files.

**Build.**

- [ ] Adopt V03 explicitly on its issue in the [canonical index](../docs/design/slack-coordination.md). Name one owner and record prerequisite evidence, boundaries, blockers, and next exact action. Keep status backlog until actual adoption and implementation.
- [ ] Track source occurrences by installation, channel, message, and revision. Apply monotone edits and deletion tombstones. Record implementation and focused tests at the same passing commit.
- [ ] Invalidate stale context and reply authority on source change. Prevent queued deleted work from running and fence running stale work before publication. Persist invalidation across restart. Record implementation and focused tests at the same passing commit.

**You see.**

- [ ] Edit queued text A to B and observe only B execute. Delete pending or running work and observe no stale publication, with raw authority receipts. Save evidence at the final head.

**Verify, unit.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked.

- [ ] Add focused `slack_source` tests covering revision, duplicate, tombstone, equal-timestamp, replay, and stale-handle cases. Pair rejections with allowed cases. Run `cargo nextest run -E 'test(slack_source)'` and retain literal assertions and command output.
- [ ] Run all per-commit checks and the clean native Linux PR-ready gate from the program checklist. Temporarily break the highest-risk protected boundary and confirm its targeted test fails for that reason, then restore before committing.

**Verify, live.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked. Ten lanes on `inherit-parent` at the PR head, per the boot recipe. Paths are proposed evidence destinations, not claims of completed runs.

- [ ] Lane 1. Regression lane against trunk. Delete a queued mention before host dispatch. Run the same scenario on trunk and head. If trunk lacks it, record absence and gate head-added behavior plus the stated end state. Save `/tmp/swarm-V03/worker-1/source-lifecycle-1.png`. Pass when head executes no deleted job and retains a tombstone. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 2. Edit queued A to B. Save `/tmp/swarm-V03/worker-2/source-lifecycle-2.png`. Pass when only B reaches the host and A authority fails. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 3. Deliver revision 3 then revision 2. Save `/tmp/swarm-V03/worker-3/source-lifecycle-3.png`. Pass when revision 3 remains current. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 4. Repeat the same edit. Save `/tmp/swarm-V03/worker-4/source-lifecycle-4.png`. Pass when one transition and at most one replacement job occur. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 5. Delete during inference. Save `/tmp/swarm-V03/worker-5/source-lifecycle-5.png`. Pass when the old handle cannot publish even if interrupt fails. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 6. Restart after deletion and replay the original. Save `/tmp/swarm-V03/worker-6/source-lifecycle-6.png`. Pass when no authority or content grant returns. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 7. Delete A with equal message timestamps in channels A and B. Save `/tmp/swarm-V03/worker-7/source-lifecycle-7.png`. Pass when only A loses authority. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 8. Edit after sealing a reply handle. Save `/tmp/swarm-V03/worker-8/source-lifecycle-8.png`. Pass when the old handle fails and any replacement binds the new revision. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 9. Race deletion with a POST already accepted by Slack. Save `/tmp/swarm-V03/worker-9/source-lifecycle-9.png`. Pass when sent or uncertain remains explicit and no automatic repost occurs. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 10. Deliver a tombstone before the delayed original. Save `/tmp/swarm-V03/worker-10/source-lifecycle-10.png`. Pass when no job or content grant appears. Retain sanitized raw protocol events and asserted counts beside the screenshot.

**Verify, perf.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked.

- [ ] Metric. Measure common startup and RSS on both builds under the boot recipe. Also measure source-transition-to-fence milliseconds and stale POST count.
- [ ] Probe. Alternate 100 blocked-host edit or delete races per supported build. Use deterministic barriers before send and a five-second case deadline. Use the interleaved procedure and raw sample format from the boot recipe.
- [ ] Baseline. Measure trunk first and retain its SHA, fixtures, and raw samples. Record missing behavior as absent rather than zero latency. Capture the immediate parent separately. No baseline has been measured by this plan.
- [ ] Rule. Apply the numeric common startup and RSS gates from the boot recipe. For absent trunk behavior require head-added fence p95 below 100 ms, reconciliation below five seconds, and zero stale POSTs except explicitly recorded sends already in flight. Keep proposed limits until the operator explicitly revises them with evidence.

**Review gate.** The operator reviews before merge.

- [ ] Obtain exact authorization before real Slack actions. Present representative lane screenshots, sanitized raw receipts, and a 30 to 60 second video at `/tmp/swarm-V03/review/source-lifecycle.mp4` to the operator in chat. Wait for explicit media approval at the candidate SHA and stop at merge-ready.

**Merge.**

- [ ] Record the designated integration coordinator's clean verdict, exact head and base, passing repo checks and required CI, independent six-lens approval, resolved findings, and operator media approval on the PR and issue. Hand the PR to the authorized human merger. Only the designated integration coordinator retargets the child after merge and reruns checks. Close V03 only after implementation evidence passes. Documentation alone does not close it.

## Participate in explicitly authorized channels (V04)

**Depends on.** V03. Branch `slack-v04-channel-participation` targets `slack-v03-source-lifecycle`. Inherit channel portions of S11a and S3.

**Files.**

- [ ] Bound task V04.1 to src/slack/admission.rs, src/slack/events.rs, src/slack/config.rs, admission tests, and config/slack-app-manifest.json. Confirm actual paths at adoption and split again if the task exceeds five files.

**Build.**

- [ ] Adopt V04 explicitly on its issue in the [canonical index](../docs/design/slack-coordination.md). Name one owner and record prerequisite evidence, boundaries, blockers, and next exact action. Keep status backlog until actual adoption and implementation.
- [ ] Apply invitations and allowlists to roots, threads, mentions, and explicitly configured unmentioned traffic. Validate only required scopes. Record implementation and focused tests at the same passing commit.
- [ ] Deny external principals by default. Suppress self-message loops. Recheck sender and channel policy before host execution and publication. Record implementation and focused tests at the same passing commit.

**You see.**

- [ ] Observe authorized roots and replies reach the intended thread while unauthorized and self-authored traffic creates no job. Retain admission and send receipts. Save evidence at the final head.

**Verify, unit.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked.

- [ ] Add focused `slack_channel` tests covering policy matrix cases for roots, threads, unmentioned text, self messages, and Slack Connect. Pair rejections with allowed cases. Run `cargo nextest run -E 'test(slack_channel)'` and retain literal assertions and command output.
- [ ] Run all per-commit checks and the clean native Linux PR-ready gate from the program checklist. Temporarily break the highest-risk protected boundary and confirm its targeted test fails for that reason, then restore before committing.

**Verify, live.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked. Ten lanes on `inherit-parent` at the PR head, per the boot recipe. Paths are proposed evidence destinations, not claims of completed runs.

- [ ] Lane 1. Regression lane against trunk. Send an allowed root mention. Run the same scenario on trunk and head. If trunk lacks it, record absence and gate head-added behavior plus the stated end state. Save `/tmp/swarm-V04/worker-1/channel-participation-1.png`. Pass when head runs one job and replies on that root. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 2. Mention Dione inside an allowed thread. Save `/tmp/swarm-V04/worker-2/channel-participation-2.png`. Pass when the reply stays in the thread. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 3. Send unmentioned text with explicit participation enabled. Save `/tmp/swarm-V04/worker-3/channel-participation-3.png`. Pass when one authorized job runs. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 4. Disable unmentioned participation and repeat. Save `/tmp/swarm-V04/worker-4/channel-participation-4.png`. Pass when no job or reply occurs. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 5. Send as an unauthorized local principal. Save `/tmp/swarm-V04/worker-5/channel-participation-5.png`. Pass when admission denies without retaining an unnecessary body. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 6. Send as a Slack Connect external principal. Save `/tmp/swarm-V04/worker-6/channel-participation-6.png`. Pass when default policy denies before host dispatch. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 7. Revoke channel policy during inference. Save `/tmp/swarm-V04/worker-7/channel-participation-7.png`. Pass when current policy prevents publication. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 8. Deliver Dione's own messages and bot retry variants. Save `/tmp/swarm-V04/worker-8/channel-participation-8.png`. Pass when no recursive job starts. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 9. Invite Dione outside the allowlist, then authorize explicitly. Save `/tmp/swarm-V04/worker-9/channel-participation-9.png`. Pass when invitation alone denies and explicit authorization enables the allowed case. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 10. Exercise a private channel with and without scope and invitation. Save `/tmp/swarm-V04/worker-10/channel-participation-10.png`. Pass when missing access rejects and fully authorized traffic replies correctly. Retain sanitized raw protocol events and asserted counts beside the screenshot.

**Verify, perf.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked.

- [ ] Metric. Measure common startup and RSS on both builds under the boot recipe. Also measure policy-evaluation milliseconds, admission milliseconds, and recursive job count.
- [ ] Probe. Alternate 100 allowed and denied events per supported build with queue capacity 64. Run separately authorized real root and thread replies with 60-second deadlines. Use the interleaved procedure and raw sample format from the boot recipe.
- [ ] Baseline. Measure trunk first and retain its SHA, fixtures, and raw samples. Record missing behavior as absent rather than zero latency. Capture the immediate parent separately. No baseline has been measured by this plan.
- [ ] Rule. Apply the numeric common startup and RSS gates from the boot recipe. For absent trunk behavior require head-added policy p95 below 10 ms, admission p95 below 500 ms, zero recursive jobs, and each authorized real reply within 60 seconds. Keep proposed limits until the operator explicitly revises them with evidence.

**Review gate.** The operator reviews before merge.

- [ ] Obtain exact authorization before real Slack actions. Present representative lane screenshots, sanitized raw receipts, and a 30 to 60 second video at `/tmp/swarm-V04/review/channel-participation.mp4` to the operator in chat. Wait for explicit media approval at the candidate SHA and stop at merge-ready.

**Merge.**

- [ ] Record the designated integration coordinator's clean verdict, exact head and base, passing repo checks and required CI, independent six-lens approval, resolved findings, and operator media approval on the PR and issue. Hand the PR to the authorized human merger. Only the designated integration coordinator retargets the child after merge and reruns checks. Close V04 only after implementation evidence passes. Documentation alone does not close it.

## Converse privately through DMs (V05)

**Depends on.** V04. Branch `slack-v05-private-dms` targets `slack-v04-channel-participation`. Inherit DM portions of S11a, S1, and S4.

**Files.**

- [ ] Bound task V05.1 to src/slack/admission.rs, src/slack/config.rs, src/slack/runtime.rs, DM tests, and allocation tests. Confirm actual paths at adoption and split again if the task exceeds five files.

**Build.**

- [ ] Adopt V05 explicitly on its issue in the [canonical index](../docs/design/slack-coordination.md). Name one owner and record prerequisite evidence, boundaries, blockers, and next exact action. Keep status backlog until actual adoption and implementation.
- [ ] Bind each authorized DM to a distinct proven private context. Allocate another worker where V01 requires it. Record implementation and focused tests at the same passing commit.
- [ ] Reject unsafe sharing before intake. Scope state, retention, sender identity, and reply authority to the private conversation across restart. Never reuse another private context when allocation fails. Record implementation and focused tests at the same passing commit.

**You see.**

- [ ] Complete two private conversations and a simultaneous channel job without shared markers, handles, or transcripts. Retain context allocation and destination receipts. Save evidence at the final head.

**Verify, unit.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked.

- [ ] Add focused `slack_dm` tests covering isolation, allocation-failure, configuration, recovery, and cross-context handle cases. Pair rejections with allowed cases. Run `cargo nextest run -E 'test(slack_dm)'` and retain literal assertions and command output.
- [ ] Run all per-commit checks and the clean native Linux PR-ready gate from the program checklist. Temporarily break the highest-risk protected boundary and confirm its targeted test fails for that reason, then restore before committing.

**Verify, live.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked. Ten lanes on `inherit-parent` at the PR head, per the boot recipe. Paths are proposed evidence destinations, not claims of completed runs.

- [ ] Lane 1. Regression lane against trunk. Send one authorized DM. Run the same scenario on trunk and head. If trunk lacks it, record absence and gate head-added behavior plus the stated end state. Save `/tmp/swarm-V05/worker-1/private-dms-1.png`. Pass when head returns a private reply through an isolated context. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 2. Send distinct harmless markers in two DMs. Save `/tmp/swarm-V05/worker-2/private-dms-2.png`. Pass when neither transcript nor reply contains the other marker. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 3. Run a channel job while both DMs wait. Save `/tmp/swarm-V05/worker-3/private-dms-3.png`. Pass when all three contexts remain distinct and each reply reaches its own destination. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 4. Send a DM from an unknown sender. Save `/tmp/swarm-V05/worker-4/private-dms-4.png`. Pass when no context or host job is allocated. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 5. Configure one non-isolating context for two DMs. Save `/tmp/swarm-V05/worker-5/private-dms-5.png`. Pass when startup rejects before traffic. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 6. Use DM A's handle in DM B. Save `/tmp/swarm-V05/worker-6/private-dms-6.png`. Pass when dispatch denies and no message is sent to B. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 7. Restart with queued work in both private state directories. Save `/tmp/swarm-V05/worker-7/private-dms-7.png`. Pass when each job resumes only in its original context. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 8. Revoke one sender during inference. Save `/tmp/swarm-V05/worker-8/private-dms-8.png`. Pass when that reply is denied while the other DM completes. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 9. Fail second-worker allocation. Save `/tmp/swarm-V05/worker-9/private-dms-9.png`. Pass when the new DM reports unavailable and no existing context is reused. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 10. Inspect diagnostics after two private conversations. Save `/tmp/swarm-V05/worker-10/private-dms-10.png`. Pass when sanitized logs preserve correlation without tokens or private message bodies. Retain sanitized raw protocol events and asserted counts beside the screenshot.

**Verify, perf.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked.

- [ ] Metric. Measure common startup and RSS on both builds under the boot recipe. Also measure private allocation milliseconds, incremental worker RSS MiB, and confirmed DM reply milliseconds.
- [ ] Probe. Alternate ten two-DM plus channel trials per supported build. Bound allocation at 30 seconds and replies at 60 seconds. Record per-worker and total memory. Use the interleaved procedure and raw sample format from the boot recipe.
- [ ] Baseline. Measure trunk first and retain its SHA, fixtures, and raw samples. Record missing behavior as absent rather than zero latency. Capture the immediate parent separately. No baseline has been measured by this plan.
- [ ] Rule. Apply the numeric common startup and RSS gates from the boot recipe. For absent trunk behavior require head-added allocation within 30 seconds, incremental worker memory below the proposed V01 512 MiB budget, each DM reply within 60 seconds, and zero context reuse. Keep proposed limits until the operator explicitly revises them with evidence.

**Review gate.** The operator reviews before merge.

- [ ] Obtain exact authorization before real Slack actions. Present representative lane screenshots, sanitized raw receipts, and a 30 to 60 second video at `/tmp/swarm-V05/review/private-dms.mp4` to the operator in chat. Wait for explicit media approval at the candidate SHA and stop at merge-ready.

**Merge.**

- [ ] Record the designated integration coordinator's clean verdict, exact head and base, passing repo checks and required CI, independent six-lens approval, resolved findings, and operator media approval on the PR and issue. Hand the PR to the authorized human merger. Only the designated integration coordinator retargets the child after merge and reruns checks. Close V05 only after implementation evidence passes. Documentation alone does not close it.

## Answer with bounded authorized thread context (V06)

**Depends on.** V05. Branch `slack-v06-thread-context` targets `slack-v05-private-dms`. Inherit S11b.

**Files.**

- [ ] Bound task V06.1 to src/slack/context.rs, src/slack/tools.rs, src/slack/policy.rs, and context tests. Confirm actual paths at adoption and split again if the task exceeds five files.

**Build.**

- [ ] Adopt V06 explicitly on its issue in the [canonical index](../docs/design/slack-coordination.md). Name one owner and record prerequisite evidence, boundaries, blockers, and next exact action. Keep status backlog until actual adoption and implementation.
- [ ] Bind reads and cursors to installation, recipient, channel, thread, and current policy. Distinguish inaccessible history from accessible empty history. Record implementation and focused tests at the same passing commit.
- [ ] Limit each read to three pages, 100 messages, and 32 KiB projected context. Reauthorize blocked responses before exposing content. Mark truncation explicitly. Record implementation and focused tests at the same passing commit.

**You see.**

- [ ] Ask about a permitted thread and observe an answer based only on bounded history. Observe inaccessible rather than empty success after access loss, with read and projection receipts. Save evidence at the final head.

**Verify, unit.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked.

- [ ] Add focused `slack_context` tests covering cursor, pagination, empty-versus-denied, payload-limit, and blocked-read revocation cases. Pair rejections with allowed cases. Run `cargo nextest run -E 'test(slack_context)'` and retain literal assertions and command output.
- [ ] Run all per-commit checks and the clean native Linux PR-ready gate from the program checklist. Temporarily break the highest-risk protected boundary and confirm its targeted test fails for that reason, then restore before committing.

**Verify, live.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked. Ten lanes on `inherit-parent` at the PR head, per the boot recipe. Paths are proposed evidence destinations, not claims of completed runs.

- [ ] Lane 1. Regression lane against trunk. Summarize a permitted thread. Run the same scenario on trunk and head. If trunk lacks it, record absence and gate head-added behavior plus the stated end state. Save `/tmp/swarm-V06/worker-1/thread-context-1.png`. Pass when head receives only that thread and replies using its permitted marker. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 2. Read an accessible empty thread. Save `/tmp/swarm-V06/worker-2/thread-context-2.png`. Pass when the outcome is empty history without an access error. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 3. Read an inaccessible thread. Save `/tmp/swarm-V06/worker-3/thread-context-3.png`. Pass when inaccessible stays distinct from empty success. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 4. Present a cursor from another thread. Save `/tmp/swarm-V06/worker-4/thread-context-4.png`. Pass when rejection occurs before a history request. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 5. Present B's cursor to workspace A. Save `/tmp/swarm-V06/worker-5/thread-context-5.png`. Pass when no API request occurs. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 6. Revoke access during a blocked history read. Save `/tmp/swarm-V06/worker-6/thread-context-6.png`. Pass when the released response is discarded before host disclosure. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 7. Populate more than three pages and 100 messages. Save `/tmp/swarm-V06/worker-7/thread-context-7.png`. Pass when limits hold and truncation is explicit. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 8. Populate more than 32 KiB of thread content. Save `/tmp/swarm-V06/worker-8/thread-context-8.png`. Pass when projection stays at most 32768 bytes and marks truncation. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 9. Replay an expired cursor after restart. Save `/tmp/swarm-V06/worker-9/thread-context-9.png`. Pass when fresh traversal requires authorization and access cannot expand. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 10. Delete the source during a pending context read. Save `/tmp/swarm-V06/worker-10/thread-context-10.png`. Pass when the stale read cannot restore source authority. Retain sanitized raw protocol events and asserted counts beside the screenshot.

**Verify, perf.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked.

- [ ] Metric. Measure common startup and RSS on both builds under the boot recipe. Also measure read and projection milliseconds, page count, message count, projected bytes, and summary completion milliseconds.
- [ ] Probe. Alternate twenty three-page reads per supported build with 50 ms fake-peer latency per page. Bound local reads at two seconds. Run one authorized real summary with a 60-second deadline. Use the interleaved procedure and raw sample format from the boot recipe.
- [ ] Baseline. Measure trunk first and retain its SHA, fixtures, and raw samples. Record missing behavior as absent rather than zero latency. Capture the immediate parent separately. No baseline has been measured by this plan.
- [ ] Rule. Apply the numeric common startup and RSS gates from the boot recipe. For absent trunk behavior require head-added authorization and projection p95 below 50 ms, local read p95 below 500 ms, at most three pages, 100 messages, and 32768 bytes, plus a confirmed real answer within 60 seconds. Keep proposed limits until the operator explicitly revises them with evidence.

**Review gate.** The operator reviews before merge.

- [ ] Obtain exact authorization before real Slack actions. Present representative lane screenshots, sanitized raw receipts, and a 30 to 60 second video at `/tmp/swarm-V06/review/thread-context.mp4` to the operator in chat. Wait for explicit media approval at the candidate SHA and stop at merge-ready.

**Merge.**

- [ ] Record the designated integration coordinator's clean verdict, exact head and base, passing repo checks and required CI, independent six-lens approval, resolved findings, and operator media approval on the PR and issue. Hand the PR to the authorized human merger. Only the designated integration coordinator retargets the child after merge and reruns checks. Close V06 only after implementation evidence passes. Documentation alone does not close it.

## Use the native panel with actual stop and completion (V07)

**Depends on.** V06. Branch `slack-v07-agent-panel` targets `slack-v06-thread-context`. Inherit S12b, remaining S12a, and agent-feature S3.

**Files.**

- [ ] Bound task V07.1 to src/slack/sessions.rs, src/slack/jobs.rs, src/slack/tools.rs, session tests, and config/slack-app-manifest.json. Confirm actual paths at adoption and split again if the task exceeds five files.
- [ ] Bound task V07.2 to src/codex/app_server.rs, lifecycle adapter tests, and docs/slack.md. Confirm actual paths at adoption and split again if the task exceeds five files.

**Build.**

- [ ] Adopt V07 explicitly on its issue in the [canonical index](../docs/design/slack-coordination.md). Name one owner and record prerequisite evidence, boundaries, blockers, and next exact action. Keep status backlog until actual adoption and implementation.
- [ ] Verify current native APIs and target-workspace entitlement before enabling onboarding, suggested prompts, title, and status. Unknown entitlement remains a blocker. Record implementation and focused tests at the same passing commit.
- [ ] Correlate stop to the exact queued or running host job. Require confirmed cancellation for cancelled status and independently fence stale publication. Authorize active-view content reads separately from hints. Send complete replies initially. Record implementation and focused tests at the same passing commit.

**You see.**

- [ ] Open the panel, select a prompt, observe real waiting or running status, and stop only its job. Observe actual completion clear the matching session. Retain host and panel correlation. Save evidence at the final head.

**Verify, unit.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked.

- [ ] Add focused `slack_panel` tests covering event, stop race, reconnect, active-view, and uncertain-send cases. Pair rejections with allowed cases. Run `cargo nextest run -E 'test(slack_panel)'` and retain literal assertions and command output.
- [ ] Run all per-commit checks and the clean native Linux PR-ready gate from the program checklist. Temporarily break the highest-risk protected boundary and confirm its targeted test fails for that reason, then restore before committing.

**Verify, live.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked. Ten lanes on `inherit-parent` at the PR head, per the boot recipe. Paths are proposed evidence destinations, not claims of completed runs.

- [ ] Lane 1. Regression lane against trunk. Open the panel and select a suggested prompt. Run the same scenario on trunk and head. If trunk lacks it, record absence and gate head-added behavior plus the stated end state. Save `/tmp/swarm-V07/worker-1/agent-panel-1.png`. Pass when head shows onboarding and title and completes one job with a full reply. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 2. Stop a queued request. Save `/tmp/swarm-V07/worker-2/agent-panel-2.png`. Pass when it never reaches the host and its cancellation appears. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 3. Stop a running request. Save `/tmp/swarm-V07/worker-3/agent-panel-3.png`. Pass when the exact host job confirms cancellation and later unsent output cannot publish. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 4. Keep an unrelated host turn active while stopping the panel job. Save `/tmp/swarm-V07/worker-4/agent-panel-4.png`. Pass when the unrelated turn continues without interruption. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 5. Race stop with completion. Save `/tmp/swarm-V07/worker-5/agent-panel-5.png`. Pass when one terminal status wins without a false cancellation claim. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 6. Reconnect while a job waits. Save `/tmp/swarm-V07/worker-6/agent-panel-6.png`. Pass when the same waiting job recovers without duplication. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 7. Provide an active-view hint for an unauthorized channel. Save `/tmp/swarm-V07/worker-7/agent-panel-7.png`. Pass when the hint alone causes zero content reads. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 8. Open without required entitlement. Save `/tmp/swarm-V07/worker-8/agent-panel-8.png`. Pass when unavailability is explicit and release stays blocked until entitlement is proven. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 9. Stop after POST acceptance but before its response. Save `/tmp/swarm-V07/worker-9/agent-panel-9.png`. Pass when sent or uncertain stays explicit and stop does not claim retraction. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 10. Complete an old job after session replacement. Save `/tmp/swarm-V07/worker-10/agent-panel-10.png`. Pass when the old event cannot rename or clear the new session. Retain sanitized raw protocol events and asserted counts beside the screenshot.

**Verify, perf.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked.

- [ ] Metric. Measure common startup and RSS on both builds under the boot recipe. Also measure stop-to-confirmed-terminal milliseconds, host-completion-to-panel milliseconds, and unauthorized read count.
- [ ] Probe. Alternate ten queued-stop, running-stop, and completion trials per supported build. Record actual host and client timestamps. Bound each trial at ten seconds. Use the interleaved procedure and raw sample format from the boot recipe.
- [ ] Baseline. Measure trunk first and retain its SHA, fixtures, and raw samples. Record missing behavior as absent rather than zero latency. Capture the immediate parent separately. No baseline has been measured by this plan.
- [ ] Rule. Apply the numeric common startup and RSS gates from the boot recipe. For absent trunk behavior require head-added correlation p95 below 50 ms, running cancellation confirmation below five seconds, terminal panel update below two seconds after the host event, and zero unauthorized reads. Missing cancellation or entitlement blocks V07. Keep proposed limits until the operator explicitly revises them with evidence.

**Review gate.** The operator reviews before merge.

- [ ] Obtain exact authorization before real Slack actions. Present representative lane screenshots, sanitized raw receipts, and a 30 to 60 second video at `/tmp/swarm-V07/review/agent-panel.mp4` to the operator in chat. Wait for explicit media approval at the candidate SHA and stop at merge-ready.

**Merge.**

- [ ] Record the designated integration coordinator's clean verdict, exact head and base, passing repo checks and required CI, independent six-lens approval, resolved findings, and operator media approval on the PR and issue. Hand the PR to the authorized human merger. Only the designated integration coordinator retargets the child after merge and reruns checks. Close V07 only after implementation evidence passes. Documentation alone does not close it.

## Operate two managed workspaces and qualify release (V08)

**Depends on.** V07. Branch `slack-v08-managed-workspaces` targets `slack-v07-agent-panel`. Inherit S13-S14 and remaining S3-S4.

**Files.**

- [ ] Bound task V08.1 to src/slack/client.rs, src/slack/runtime.rs, src/startup.rs, rate tests, and shutdown tests. Confirm actual paths at adoption and split again if the task exceeds five files.
- [ ] Bound task V08.2 to tests/slack_integration.rs, docs/slack.md, ARCHITECTURE.md, README.md, and CHANGELOG.md. Confirm actual paths at adoption and split again if the task exceeds five files.

**Build.**

- [ ] Adopt V08 explicitly on its issue in the [canonical index](../docs/design/slack-coordination.md). Name one owner and record prerequisite evidence, boundaries, blockers, and next exact action. Keep status backlog until actual adoption and implementation.
- [ ] Operate separate credentials, state, host contexts, handles, and backlogs. Complete per-installation, method, and channel scheduling with Retry-After. Record implementation and focused tests at the same passing commit.
- [ ] Complete retention, credential replacement, disable and revoke, owned shutdown, prior-state restart, rollback, supported-host matrix, and operating procedures. Qualify channels, mentions, DMs, and panel in both workspaces. Treat this as the managed-release gate. Record implementation and focused tests at the same passing commit.

**You see.**

- [ ] Run all four interactions in both workspaces concurrently. Demonstrate that saturation, revocation, and shutdown in one do not leak data or strand the other. Retain installation-scoped receipts. Save evidence at the final head.

**Verify, unit.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked.

- [ ] Add focused `slack_managed` tests covering multi-installation, virtual-time 429, retention, replacement, prior-state, and shutdown cases. Pair rejections with allowed cases. Run `cargo nextest run -E 'test(slack_managed)'` and retain literal assertions and command output.
- [ ] Run all per-commit checks and the clean native Linux PR-ready gate from the program checklist. Temporarily break the highest-risk protected boundary and confirm its targeted test fails for that reason, then restore before committing.

**Verify, live.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked. Ten lanes on `inherit-parent` at the PR head, per the boot recipe. Paths are proposed evidence destinations, not claims of completed runs.

- [ ] Lane 1. Regression lane against trunk. Run all four interactions in both workspaces. Run the same scenario on trunk and head. If trunk lacks it, record absence and gate head-added behavior plus the stated end state. Save `/tmp/swarm-V08/worker-1/managed-workspaces-1.png`. Pass when head completes all eight interactions in their proper contexts. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 2. Reuse equal native IDs across both fixtures. Save `/tmp/swarm-V08/worker-2/managed-workspaces-2.png`. Pass when state, handles, credentials, and contexts remain distinct. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 3. Saturate A and send a mention to B. Save `/tmp/swarm-V08/worker-3/managed-workspaces-3.png`. Pass when B completes within its deadline without waiting for A to drain. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 4. Return 429 with Retry-After for A's chat method. Save `/tmp/swarm-V08/worker-4/managed-workspaces-4.png`. Pass when A honors the delay and B and unrelated methods continue. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 5. Replace A credentials while B runs. Save `/tmp/swarm-V08/worker-5/managed-workspaces-5.png`. Pass when A validates replacement before use and B remains unchanged. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 6. Disable or revoke A during inference. Save `/tmp/swarm-V08/worker-6/managed-workspaces-6.png`. Pass when A cannot admit or publish and B completes. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 7. Shut down during one accepted and one uncertain send. Save `/tmp/swarm-V08/worker-7/managed-workspaces-7.png`. Pass when owned tasks join or expose bounded unresolved outcomes and uncertain sends are not blindly retried. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 8. Restart from prior-release state copies. Save `/tmp/swarm-V08/worker-8/managed-workspaces-8.png`. Pass when pending and terminal identities retain meaning without cross-workspace replay. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 9. Advance retention expiry over queued, terminal, and tombstoned work. Save `/tmp/swarm-V08/worker-9/managed-workspaces-9.png`. Pass when invalidation survives and replay follows the documented bound. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 10. Run rollback and unsupported-host configuration drills. Save `/tmp/swarm-V08/worker-10/managed-workspaces-10.png`. Pass when the operating guide matches observations and unsupported combinations fail clearly. Retain sanitized raw protocol events and asserted counts beside the screenshot.

**Verify, perf.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked.

- [ ] Metric. Measure common startup and RSS on both builds under the boot recipe. Also measure B admission and reply p95 under A saturation, queue size, shutdown seconds, and post-drain RSS growth.
- [ ] Probe. Alternate ten 64-event A bursts with one B request per supported build at fixed fake-host latency. Run a ten-minute two-workspace soak and bound shutdown at ten seconds. Use the interleaved procedure and raw sample format from the boot recipe.
- [ ] Baseline. Measure trunk first and retain its SHA, fixtures, and raw samples. Record missing behavior as absent rather than zero latency. Capture the immediate parent separately. No baseline has been measured by this plan.
- [ ] Rule. Apply the numeric common startup and RSS gates from the boot recipe. For shared existing paths fail above 20 percent p95 regression. For absent trunk behavior require head B admission below 500 ms and local reply below two seconds, queues at most 64 each, shutdown below ten seconds, and post-drain RSS growth below 64 MiB over the soak. Keep proposed limits until the operator explicitly revises them with evidence.

**Review gate.** The operator reviews before merge.

- [ ] Obtain exact authorization before real Slack actions. Present representative lane screenshots, sanitized raw receipts, and a 30 to 60 second video at `/tmp/swarm-V08/review/managed-workspaces.mp4` to the operator in chat. Wait for explicit media approval at the candidate SHA and stop at merge-ready.

**Merge.**

- [ ] Record the designated integration coordinator's clean verdict, exact head and base, passing repo checks and required CI, independent six-lens approval, resolved findings, and operator media approval on the PR and issue. Hand the PR to the authorized human merger. Only the designated integration coordinator retargets the child after merge and reruns checks. Close V08 only after implementation evidence passes. Documentation alone does not close it.

## Serve managed installations through signed HTTP ingress (V09)

**Depends on.** V08. Branch `slack-v09-http-ingress` targets `slack-v08-managed-workspaces`. Inherit S15.

**Files.**

- [ ] Bound task V09.1 to src/slack/http.rs, src/slack/installation_router.rs, src/startup.rs, HTTP tests, and routing tests. Confirm actual paths at adoption and split again if the task exceeds five files.

**Build.**

- [ ] Adopt V09 explicitly on its issue in the [canonical index](../docs/design/slack-coordination.md). Name one owner and record prerequisite evidence, boundaries, blockers, and next exact action. Keep status backlog until actual adoption and implementation.
- [ ] Authenticate raw bodies and timestamps before routing. Serve challenges and events for two preprovisioned managed installations through one shared-app gateway. Record implementation and focused tests at the same passing commit.
- [ ] Reuse isolated durable runtimes. Preserve admission-before-acknowledgment within Slack deadlines. Deny unknown installations. Bound bodies and concurrency. Preserve managed Socket Mode behavior before OAuth arrives. Record implementation and focused tests at the same passing commit.

**You see.**

- [ ] Deliver two signed events to one gateway and observe threaded replies only in their corresponding preprovisioned workspaces without OAuth. Retain signature, admission, routing, and reply receipts. Save evidence at the final head.

**Verify, unit.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked.

- [ ] Add focused `slack_http` tests covering raw-signature, timestamp, challenge, mismatch, unknown-installation, body-limit, deadline, and concurrency cases. Pair rejections with allowed cases. Run `cargo nextest run -E 'test(slack_http)'` and retain literal assertions and command output.
- [ ] Run all per-commit checks and the clean native Linux PR-ready gate from the program checklist. Temporarily break the highest-risk protected boundary and confirm its targeted test fails for that reason, then restore before committing.

**Verify, live.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked. Ten lanes on `inherit-parent` at the PR head, per the boot recipe. Paths are proposed evidence destinations, not claims of completed runs.

- [ ] Lane 1. Regression lane against trunk. Send signed events for two preprovisioned installations through one gateway. Run the same scenario on trunk and head. If trunk lacks it, record absence and gate head-added behavior plus the stated end state. Save `/tmp/swarm-V09/worker-1/http-ingress-1.png`. Pass when head durably admits and replies in the matching workspaces. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 2. Change one signed raw-body byte. Save `/tmp/swarm-V09/worker-2/http-ingress-2.png`. Pass when rejection precedes intake. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 3. Send a valid signature outside the timestamp window. Save `/tmp/swarm-V09/worker-3/http-ingress-3.png`. Pass when replay rejects before routing. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 4. Send an authenticated verification challenge. Save `/tmp/swarm-V09/worker-4/http-ingress-4.png`. Pass when the exact challenge returns without a host job. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 5. Send an event for an unknown installation. Save `/tmp/swarm-V09/worker-5/http-ingress-5.png`. Pass when no runtime or intake is created. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 6. Send a signed app or workspace mismatch. Save `/tmp/swarm-V09/worker-6/http-ingress-6.png`. Pass when no other installation receives it. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 7. Delay durable commit beyond the acknowledgment budget. Save `/tmp/swarm-V09/worker-7/http-ingress-7.png`. Pass when no false admission success occurs and retry reuses identity. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 8. Send concurrent equal event IDs to both workspaces. Save `/tmp/swarm-V09/worker-8/http-ingress-8.png`. Pass when each has exactly one separate obligation. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 9. Exceed body size and concurrent-request capacity. Save `/tmp/swarm-V09/worker-9/http-ingress-9.png`. Pass when bounded rejection precedes unbounded buffering and B remains serviceable. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 10. Restart HTTP while managed Socket Mode traffic continues. Save `/tmp/swarm-V09/worker-10/http-ingress-10.png`. Pass when existing delivery completes and HTTP retries cause no duplicate reply. Retain sanitized raw protocol events and asserted counts beside the screenshot.

**Verify, perf.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked.

- [ ] Metric. Measure common startup and RSS on both builds under the boot recipe. Also measure signature milliseconds, durable acknowledgment milliseconds, active request count, and confirmed reply milliseconds.
- [ ] Probe. Alternate 100 signed requests per supported build at concurrency 16 and a 256 KiB body limit. Bound local requests at three seconds. Run two separately authorized real mentions with 60-second reply deadlines. Use the interleaved procedure and raw sample format from the boot recipe.
- [ ] Baseline. Measure trunk first and retain its SHA, fixtures, and raw samples. Record missing behavior as absent rather than zero latency. Capture the immediate parent separately. No baseline has been measured by this plan.
- [ ] Rule. Apply the numeric common startup and RSS gates from the boot recipe. For absent trunk behavior require head-added signature p95 below 10 ms, durable acknowledgment p95 below two seconds and every accepted request below three seconds, active requests at most 16, and real replies below 60 seconds. Denials are not successful admission samples. Keep proposed limits until the operator explicitly revises them with evidence.

**Review gate.** The operator reviews before merge.

- [ ] Obtain exact authorization before real Slack actions. Present representative lane screenshots, sanitized raw receipts, and a 30 to 60 second video at `/tmp/swarm-V09/review/http-ingress.mp4` to the operator in chat. Wait for explicit media approval at the candidate SHA and stop at merge-ready.

**Merge.**

- [ ] Record the designated integration coordinator's clean verdict, exact head and base, passing repo checks and required CI, independent six-lens approval, resolved findings, and operator media approval on the PR and issue. Hand the PR to the authorized human merger. Only the designated integration coordinator retargets the child after merge and reruns checks. Close V09 only after implementation evidence passes. Documentation alone does not close it.

## Install and maintain the shared app through OAuth (V10)

**Depends on.** V09. Branch `slack-v10-oauth` targets `slack-v09-http-ingress`. Inherit S16-S17.

**Files.**

- [ ] Bound task V10.1 to src/slack/oauth.rs, src/slack/install_store.rs, src/slack/installation.rs, callback tests, and lifecycle tests. Confirm actual paths at adoption and split again if the task exceeds five files.
- [ ] Bound task V10.2 to tests/slack_oauth.rs, docs/slack.md, config/slack-app-manifest.json, and CHANGELOG.md. Confirm actual paths at adoption and split again if the task exceeds five files.

**Build.**

- [ ] Adopt V10 explicitly on its issue in the [canonical index](../docs/design/slack-coordination.md). Name one owner and record prerequisite evidence, boundaries, blockers, and next exact action. Keep status backlog until actual adoption and implementation.
- [ ] Validate single-use state, redirect, expected workspace, and bot-token exchange. Provision the existing isolated installation owner only after credential validation. Record implementation and focused tests at the same passing commit.
- [ ] Implement reinstall, uninstall, revocation, and serialized refresh rotation when enabled. Prove two OAuth workspaces plus managed compatibility. Document observed quotas and entitlement without unsupported distribution claims. Keep OAuth as committed follow-on scope. Record implementation and focused tests at the same passing commit.

**You see.**

- [ ] Install in two authorized workspaces and complete a mention reply in each. Reinstall or revoke one while the other and a managed installation continue. Retain callback, credential-version, runtime, and reply correlation. Save evidence at the final head.

**Verify, unit.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked.

- [ ] Add focused `slack_oauth` tests covering state, redirect, exchange, refresh race, failed replacement, uninstall, private-storage, redaction, and managed regression cases. Pair rejections with allowed cases. Run `cargo nextest run -E 'test(slack_oauth)'` and retain literal assertions and command output.
- [ ] Run all per-commit checks and the clean native Linux PR-ready gate from the program checklist. Temporarily break the highest-risk protected boundary and confirm its targeted test fails for that reason, then restore before committing.

**Verify, live.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked. Ten lanes on `inherit-parent` at the PR head, per the boot recipe. Paths are proposed evidence destinations, not claims of completed runs.

- [ ] Lane 1. Regression lane against trunk. Install A through the authorized callback and mention Dione. Run the same scenario on trunk and head. If trunk lacks it, record absence and gate head-added behavior plus the stated end state. Save `/tmp/swarm-V10/worker-1/oauth-1.png`. Pass when head validates credentials, provisions A, and completes one threaded reply. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 2. Install B while A remains active. Save `/tmp/swarm-V10/worker-2/oauth-2.png`. Pass when both complete with separate state and host contexts. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 3. Reuse state or supply a wrong redirect. Save `/tmp/swarm-V10/worker-3/oauth-3.png`. Pass when no exchange or provisioning occurs. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 4. Return credentials for a workspace different from expected state. Save `/tmp/swarm-V10/worker-4/oauth-4.png`. Pass when rejection precedes runtime activation. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 5. Fail token exchange after authorization. Save `/tmp/swarm-V10/worker-5/oauth-5.png`. Pass when no partial active runtime appears and the failure is recoverable. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 6. Reinstall A with changed scopes. Save `/tmp/swarm-V10/worker-6/oauth-6.png`. Pass when validated replacement updates A atomically while B continues. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 7. Race two refreshes with rotation enabled. Save `/tmp/swarm-V10/worker-7/oauth-7.png`. Pass when one serialized credential transition wins and stale material cannot overwrite it. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 8. Fail persistence during credential replacement. Save `/tmp/swarm-V10/worker-8/oauth-8.png`. Pass when the installation holds or retains only its last proven credential without token exposure. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 9. Uninstall or revoke A during inference. Save `/tmp/swarm-V10/worker-9/oauth-9.png`. Pass when A cannot admit or publish and B still replies. Retain sanitized raw protocol events and asserted counts beside the screenshot.
- [ ] Lane 10. Run a managed profile beside both OAuth workspaces and inspect logs. Save `/tmp/swarm-V10/worker-10/oauth-10.png`. Pass when managed replies work and retained diagnostics contain no secret token or OAuth code. Retain sanitized raw protocol events and asserted counts beside the screenshot.

**Verify, perf.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked.

- [ ] Metric. Measure common startup and RSS on both builds under the boot recipe. Also measure state-validation milliseconds, credential-persistence milliseconds, callback-to-ready milliseconds, and first confirmed reply milliseconds.
- [ ] Probe. Alternate twenty callback and rotation trials per supported build at fixed 100 ms exchange latency. Then authorize two real installs and one managed mention. Exclude human consent time from callback timing and record it separately. Bound local trials at five seconds. Use the interleaved procedure and raw sample format from the boot recipe.
- [ ] Baseline. Measure trunk first and retain its SHA, fixtures, and raw samples. Record missing behavior as absent rather than zero latency. Capture the immediate parent separately. No baseline has been measured by this plan.
- [ ] Rule. Apply the numeric common startup and RSS gates from the boot recipe. For absent trunk behavior require head-added validation p95 below 10 ms, persistence p95 below 250 ms, local callback-to-ready p95 below two seconds, real callback-to-ready below 30 seconds, and confirmed first reply below 60 seconds. Any credential leak or cross-workspace replacement fails regardless of timing. Keep proposed limits until the operator explicitly revises them with evidence.

**Review gate.** The operator reviews before merge.

- [ ] Obtain exact authorization before real Slack actions. Present representative lane screenshots, sanitized raw receipts, and a 30 to 60 second video at `/tmp/swarm-V10/review/oauth.mp4` to the operator in chat. Wait for explicit media approval at the candidate SHA and stop at merge-ready.

**Merge.**

- [ ] Record the designated integration coordinator's clean verdict, exact head and base, passing repo checks and required CI, independent six-lens approval, resolved findings, and operator media approval on the PR and issue. Hand the PR to the authorized human merger. Only the designated integration coordinator retargets the child after merge and reruns checks. Close V10 only after implementation evidence passes. Documentation alone does not close it.

## Close the program

- [ ] Check every acceptance box against retained evidence, including two managed workspaces at V08 and two OAuth workspaces at V10. Do not waive missing cancellation or entitlement by rewriting a requirement.
- [ ] Reconcile canonical issues, merged SHAs, supported host matrix, unknown effects, rollback procedure, and owner release. Keep unsupported hosts and excluded capabilities explicit.
- [ ] Return stack root and tip URLs, verdict per slice, blockers, and approved media paths. Stop at operator handback. No background schedule belongs to this plan.

## Appendix A. Prototype evidence

The parent reported a read-only checkout on `slack` at `1e3b3f270efd9cb7c6c31c687820e96861ce2358`. This is planning context, not runtime proof. This design task runs no host or Slack prototype. Every evidence path above is proposed.

V01 must establish host completion, interrupt confirmation, races, private isolation, and allocation cost. Codex remains a proposal until it passes. Supplied research identifies transport acknowledgment in `src/codex/app_server.rs` and no generic stop capability in `src/harness/connection.rs`. Acceptance does not prove inference completion.

V02 must establish Slack-only startup and real shared policy ownership. Supplied research identifies Discord IDs in `src/no_rly/consent.rs` and `src/pre_send.rs` and Discord services in startup and MCP construction. Preserve existing distinctions in `src/durable/queue.rs`. Re-read actual owners at adoption.

V07 and V08 must establish current panel APIs and entitlement in each authorized workspace. Unknown cancellation and entitlement remain unresolved prerequisites. Settings visibility and prose cannot settle them.

## Appendix B. Alternatives rejected

Horizontal identity, configuration, transport, and tool PRs postpone the first observable reply. V02 keeps these crosscutting tasks with the complete behavior despite its larger size.

A shared private transcript risks disclosure. V01 and V05 require proven isolation or separate workers. Failed allocation cannot justify context reuse.

Statuses inferred from request acceptance or interrupt dispatch misstate actual work. Require correlated lifecycle evidence and an independent stale-publication fence.

Sequence Work into Verifiable Units shapes the vertical PR boundaries and per-commit checks. The user's independently green commit rule overrides the leaf's illustrative failing-test-first delivery order. Keep tests and implementation together.

Automatic merge, force pushes, and hourly scheduling in the installed playbook exceed this scope. Apply the explicit checklist adaptations. OAuth remains committed V10 scope.

## Appendix C. Risks

V01 cancellation, disconnect reconciliation, allocation cost, and unsupported hosts remain unknown. Failure blocks the dependent chain. Codex-only proof does not qualify Claude Code or OMP panel support.

Use separate proposed intake outcomes for committed, duplicate, denied, exhausted, durability-uncertain, and completion-unknown. Use job states queued, running, waiting, completed, failed, cancellation-requested, cancelled, and outcome-unknown. Use reply outcomes held, denied, sent, partial, failed-before-send, and uncertain. Finalize typed contracts with actual owners during implementation. Interrupt dispatch is not cancellation confirmation. Fence stale publication independently.

V02 owns durability uncertainty, POST uncertainty, scope coverage, policy migration, and registry coexistence. V03 owns source invalidation. V04 owns channel and external-principal policy. V05 owns private allocation. V06 owns bounded reads and response reauthorization. V07 owns actual stop and entitlement.

V08 owns managed-release qualification, retention, fairness, credentials, and shutdown. V09 owns signed raw bodies and durable acknowledgment deadlines. V10 owns state, rotation, secret hygiene, and managed compatibility.

Authenticated Forgejo API reads resolved the earlier anonymous-access gap. The pinned index, six review lenses, and vertical-before-horizontal, compaction-safe-external-effects, and rust-cancellation-is-a-correctness-path rules were read for this revision. See the linked architecture for sources. These reads do not constitute official implementation approval.

Missing native Linux infrastructure, approved sandboxes, driver support, or video capture blocks evidence. Screenshots cannot replace protocol receipts. Budgets are proposed gates, not measurements. Explicit operator revision requires evidence and a recorded decision.

## Appendix D. Links and reading list

Read [standards](../CODING_STANDARDS.md), [architecture](../ARCHITECTURE.md), [PR-ready guidance](../docs/pr-ready.md), [archived Slack design](../docs/design/slack-integration.md), and [canonical live coordination index](../docs/design/slack-coordination.md). Read current publication and verified issue URLs in the coordination index.

The authoring checkout's installed plugin root is `C:/Users/Jaycee/.codex/plugins/cache/pstack-codex-local/pstack-codex/0.15.6-codex.2`. That path records this publication's tool version and is not a shared execution prerequisite. Other teams resolve the named pstack-codex skills and the same reviewed playbooks from their own host's skill catalog, record the actual version/path, and adapt platform commands through CODEX.md. Missing required skills or a materially different version must be recorded before adoption. Read `CODEX.md`, `agents/poteto-agent.md`, `skills/poteto-mode/SKILL.md`, `skills/technical-writing/SKILL.md`, `skills/unslop/SKILL.md`, and `skills/principle-sequence-verifiable-units/SKILL.md` beneath that root. Planning uses `skills/poteto-mode/playbooks/multi-phase-plan.md`. Execution uses `skills/poteto-mode/playbooks/autopilot-stack.md` only after authorization. No repository-local pstack directory is assumed.

Validate with `node C:/Users/Jaycee/.codex/plugins/cache/pstack-codex-local/pstack-codex/0.15.6-codex.2/skills/poteto-mode/scripts/check-plan.mjs tasks/plan.md`.

During implementation consult installed `skills/how/SKILL.md` and `skills/interrogate/SKILL.md` for V01 and V02 contracts and V08 and V10 release verdicts. Use `skills/show-me-your-work/SKILL.md` for an execution trail. The published planning history is [slack-planning-decisions.tsv](../docs/design/slack-planning-decisions.tsv). Historical checks there apply to their recorded revision; they are not evidence for a later candidate. Read `skills/control-cli/SKILL.md` and `skills/control-ui/SKILL.md` before lane drivers. Do not start execution workflows from this planning request.

This planning session verified the Trundle live convention at [issue 31 comment 11893](https://forgejo.svc.echoes/lacuna/trundle/issues/31#issuecomment-11893) and issue 43. Trundle uses `trundle-next`. Dione uses `slack` with `status/backlog` or `status/in-progress`. The issue is canonical for outcome, boundary, dependencies, and handoff. No new live Trundle findings are claimed. Put future verified issue links in the coordination index and omit invented numbers.

## Appendix E. Preserve the original task mapping and branch chain

Read [the complete original S-task definitions](https://forgejo.svc.echoes/lacuna/dione/src/commit/1e3b3f270efd9cb7c6c31c687820e96861ce2358/tasks/todo.md) at commit `1e3b3f270efd9cb7c6c31c687820e96861ce2358`. Locally, run `git show 1e3b3f270efd9cb7c6c31c687820e96861ce2358:tasks/todo.md`. The mapping below preserves provenance; the vertical acceptance sections and current issues govern execution.

| Slice | Branch | Initial PR target | Inherited tasks |
| --- | --- | --- | --- |
| V01 | `slack-v01-host-proof` | `slack` | S1 and investigative S12a |
| V02 | `slack-v02-mention-reply` | `slack-v01-host-proof` | S2-S10, minimum S12a, and essential S13 safeguards |
| V03 | `slack-v03-source-lifecycle` | `slack-v02-mention-reply` | S11c |
| V04 | `slack-v04-channel-participation` | `slack-v03-source-lifecycle` | channel portions of S11a and S3 |
| V05 | `slack-v05-private-dms` | `slack-v04-channel-participation` | DM portions of S11a, S1, and S4 |
| V06 | `slack-v06-thread-context` | `slack-v05-private-dms` | S11b |
| V07 | `slack-v07-agent-panel` | `slack-v06-thread-context` | S12b, remaining S12a, and agent-feature S3 |
| V08 | `slack-v08-managed-workspaces` | `slack-v07-agent-panel` | S13-S14 and remaining S3-S4 |
| V09 | `slack-v09-http-ingress` | `slack-v08-managed-workspaces` | S15 |
| V10 | `slack-v10-oauth` | `slack-v09-http-ingress` | S16-S17 |

The full set remains covered. S1 maps to V01 and V05. S2 maps to V02. S3 maps to V02, V04, V07, and V08. S4 maps to V02, V05, and V08. S5, S6, S7, S8, S9, and S10 map to V02. S11a splits between V04 channels and V05 DMs. S11b maps to V06. S11c maps to V03. S12a splits between V01 investigation, V02 minimum outcomes, and V07 remaining lifecycle. S12b maps to V07. S13 splits between essential V02 bounds and complete V08 scheduling and shutdown. S14 maps to V08. S15 maps to V09. S16 and S17 map to V10. Preserve all variants in handoffs.

Only the designated integration coordinator changes topology. After an ancestor merges, retarget its direct child to `slack` and rerun checks before the next merge. Never derive live topology from a stale table.
