# Coordinate Slack delivery through Forgejo issues

Use the Dione issues linked below as the current work records. Keep architecture decisions in [the integration design](slack-integration.md), source research in [Slack research](slack-research.md), and exact PR acceptance checks in [the execution plan](../../tasks/plan.md).

## Follow the existing Trundle convention

The live [Trundle publication handoff](https://forgejo.svc.echoes/lacuna/trundle/issues/31#issuecomment-11893) links one implementation issue to each delivery brief and records predecessor dependencies. Its cards use `trundle-next` and `status/backlog`. [Trundle issue 43](https://forgejo.svc.echoes/lacuna/trundle/issues/43) uses `status/in-progress` once implementation has actually begun, retains its next source unit, and remains open while acceptance is incomplete. The [implementation-start receipt](https://forgejo.svc.echoes/lacuna/trundle/issues/31#issuecomment-11928) distinguishes source checks, live qualification, and activation.

Dione uses the `slack` project label with the same `status/backlog` and `status/in-progress` states. The read-only Lacuna board follows issue state. No board renderer or Trundle runtime change is part of this work.

## Keep status and ownership truthful

1. Leave an implementation card open with `slack` and `status/backlog` until a worker has explicitly adopted its next unit. A predecessor can still block a backlog card. Record the blocking issue link in its body.
2. To start a unit, reread the current issue and dependencies. Check the remote branch, current PR, existing ownership statement, and uncertain effects. Publish an adoption comment naming the worker or session, branch, exact starting SHA, bounded scope, and next action. Replace `status/backlog` with `status/in-progress` only after adoption.
3. Treat labels and assignees as coordination metadata. They are not a lease, exclusive lock, runtime authority, proof of current custody, or completion evidence. Resolve competing adoption before writing.
4. Keep an active card in progress while its worker is doing the named unit. At a blocker, update its body with the blocker, evidence, and next action. If the worker relinquishes it, publish a handoff and return it to backlog. Do not leave abandoned work falsely in progress.
5. Close a card only after its implementation and acceptance evidence exist and the independently reviewed PR has landed. A planning/documentation PR must say `Refs #N`, not `Closes #N`. An implementation PR closes only the slice it actually completes. The umbrella remains open until both the managed release and OAuth milestones pass.

## Coordinate across construct teams

A coordinating construct opened [Trundle coordination lane #59](https://forgejo.svc.echoes/lacuna/trundle/issues/59), linked both ways with [Dione umbrella #566](https://forgejo.svc.echoes/lacuna/dione/issues/566). The lane reuses implementation cards #567-576. At this update it is queued, with no integration coordinator or implementation adopter assigned. Source plan approval, coordinator designation, and V01 adoption after its gates remain pending. Issue state and evidence remain in Forgejo; lane discussion does not silently replace the accepted scope. This lane does not change the existing four-row Manual Trundle report or establish Rust-admitted execution.

Name a stable construct or team identity in every adoption, separately from its replaceable session or thread. Record the designated integration coordinator on the umbrella. Do not assume this Codex session owns the program or that the construct who opens a lane is the integration coordinator merely because it opened it.

Before any team writes, reread the issue's latest adoption and handoff discussion, predecessor PR state, and current remote branch. If two teams want the same slice or disagree about authority, resolve ownership on the issue before either writes. No duplicate workers may push to one implementation branch. An issue label or shared forge account cannot arbitrate that race.

Only the currently designated integration coordinator changes shared branch topology or retargets PRs. A slice owner pushes its own branch and reports its exact SHA. Other teams can prepare independent work or review from separate branches, but they must not rewrite an adopted branch or change a predecessor contract without agreement recorded on the affected issues. A release of ownership includes the handoff packet below and an explicit unowned next state.

Resolve tool and skill paths in each team's own environment. The authoring checkout's Windows paths are provenance, not shared infrastructure. Use the same independent implementation review and evidence gates for every team. If an issue or acceptance contract changes, record the decision, affected dependents, and whether existing evidence still applies. Keep names, current owner, lane URL, and coordinator in the live issue records rather than hardcoding them into this document.

## Publish a recoverable handoff

Before pausing or releasing ownership, update the issue with these fields:

- Current owner or an explicit unowned state, observation time in UTC, and whether the worker relinquishes the unit.
- Branch, PR URL, exact HEAD SHA, base SHA, and commits already pushed.
- Current worktree path and uncommitted changes. Push only independently passing commits. Do not imply that unpushed work is available to a different worker.
- Checks actually run, their exact source SHA, outcomes, and evidence links. List checks not yet run separately.
- Dependencies, blockers, unresolved decisions, and uncertain external effects. An ambiguous send or mutation must be reconciled before retry.
- The next exact command or bounded task, expected result, and scope that remains authorized.
- The acceptance conditions still unchecked and the reviewer or operator gate still required.

A fresh worker rereads the issue and current remote state, verifies the handoff, and posts a new explicit adoption. It must not resume from a stale local plan alone.

Use the authenticated Forgejo CLI from the Dione checkout. For example, read V01 with `fj issue view 567` and its ownership discussion with `fj issue view 567 comments`. Publish a prepared adoption or handoff through `fj issue comment 567 --body-file <path>`. After confirming adoption, use `fj issue edit 567 labels --rm status/backlog --add status/in-progress`. On relinquishment, swap the two labels. Replace 567 with the actual slice issue. These commands update coordination metadata, not an atomic claim or an execution lease.

## Keep commits and PRs vertical

One implementation PR delivers one observable slice from the execution plan. Configuration, typed identities, transport, host delivery, policy, and tools belong inside that behavior when they are needed to make it work. The first mention/reply slice is larger than later slices because it establishes that complete path.

An atomic commit contains one working change and its tests. Every commit passes the repository's checks. Do not publish a failing-test-only commit, a disconnected schema, or an unused transport stub as a completed slice. A necessary preparatory refactor can be a separate commit only if it preserves working behavior and passes independently.

Use `slack` as the planning stack root. V01 targets `slack`; each following implementation branch targets its immediate predecessor while the chain is unmerged. The designated integration coordinator owns retargeting and dependency updates. The initial linear chain may be relaxed only after independent work, compatible contracts, revised PR bases, and affected evidence are recorded on the relevant issues. The operator controls landing. No merge, auto-merge, force-push, timer, production Slack installation, or runtime execution is authorized by this planning publication.

## Current issue index

Umbrella [566](https://forgejo.svc.echoes/lacuna/dione/issues/566) tracks the complete outcome. The following links are the publication index, not a second status database. Read the issues for current ownership and blockers. At publication, implementation is unstarted and all ten cards are backlog.

- [V01. Prove one host job lifecycle and isolation](https://forgejo.svc.echoes/lacuna/dione/issues/567). Branch `slack-v01-host-proof` targets `slack`.
- [V02. Reply to one allowed Slack mention end to end](https://forgejo.svc.echoes/lacuna/dione/issues/568). Branch `slack-v02-mention-reply` targets `slack-v01-host-proof`.
- [V03. Make edits and deletions affect pending work](https://forgejo.svc.echoes/lacuna/dione/issues/569). Branch `slack-v03-source-lifecycle` targets `slack-v02-mention-reply`.
- [V04. Participate in explicitly authorized channels](https://forgejo.svc.echoes/lacuna/dione/issues/570). Branch `slack-v04-channel-participation` targets `slack-v03-source-lifecycle`.
- [V05. Converse privately through isolated DMs](https://forgejo.svc.echoes/lacuna/dione/issues/571). Branch `slack-v05-private-dms` targets `slack-v04-channel-participation`.
- [V06. Answer with bounded authorized thread context](https://forgejo.svc.echoes/lacuna/dione/issues/572). Branch `slack-v06-thread-context` targets `slack-v05-private-dms`.
- [V07. Use Slack's native agent panel with real stop](https://forgejo.svc.echoes/lacuna/dione/issues/573). Branch `slack-v07-agent-panel` targets `slack-v06-thread-context`.
- [V08. Operate two managed workspaces concurrently](https://forgejo.svc.echoes/lacuna/dione/issues/574). Branch `slack-v08-managed-workspaces` targets `slack-v07-agent-panel`.
- [V09. Serve managed installations through shared-app HTTP ingress](https://forgejo.svc.echoes/lacuna/dione/issues/575). Branch `slack-v09-http-ingress` targets `slack-v08-managed-workspaces`.
- [V10. Install and maintain the shared app through OAuth](https://forgejo.svc.echoes/lacuna/dione/issues/576). Branch `slack-v10-oauth` targets `slack-v09-http-ingress`.

Root planning [PR #577](https://forgejo.svc.echoes/lacuna/dione/pulls/577) targets `main` from `slack`. It contains planning documentation and must not close the implementation cards. The initial publication head was `635a2761b9e63158f508ab7e4d46d6067c0e1497`; read the PR for its current head before adopting work.
