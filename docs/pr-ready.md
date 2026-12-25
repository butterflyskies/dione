# Check a Dione PR before submission

Run these steps from a clean native Linux worktree at the exact commit you plan
to submit. On WSL, keep the checkout under the Linux home directory rather
than using a Windows Git worktree under `/mnt/c`: Cargo can assemble a different
package from the latter. The application uses Unix APIs, so Windows Rust
cannot run this gate.

1. Fetch the current base with `git fetch origin develop`. For a release PR,
   fetch both `main` and `develop`. Until `develop` exists use `origin/main`.
2. Commit the proposed change. The gate rejects an uncommitted worktree so its
   result identifies one reproducible commit.
3. Run `sh scripts/pr-ready.sh origin/develop`. For a release PR, run
   `sh scripts/pr-ready.sh origin/main`. The script passes the base branch to
   release hygiene, which applies that branch's version and changelog rule.
4. Review that commit with the group's pinned design principles and review
   lenses linked below. Resolve actionable findings before opening the PR.
5. Attach the commit ID and command result to the PR. Obtain independent
   review and approval of the final commit, then let the full CI run on that
   commit. Reviewers don't wait for CI: see
   [Review before the long CI jobs](#review-before-the-long-ci-jobs).
   A member of `lacuna-blinkers` performs the final merge.
   [Merging](../CODING_STANDARDS.md#merging) lists the PRs into `develop` that
   can merge without waiting for the repository owner. Every merge into `main`
   waits for the repository owner.

The command requires Rust 1.98, `cargo-nextest`, `cargo-deny`, and Python 3.9 or newer. It
fails if a tool is missing. It runs release hygiene, formatting, Clippy with and
without the test seam and again built without Periapsis, the full Nextest suite,
the one-shot tests without the test seam, the startup, config and plugin tests
built without Periapsis, the minimum Rust version check, the public package
boundary, review receipt tests, dependency policy, a release build, and a binary
launch check. CI
remains the authoritative check because its PR base and build
environment may differ from the local worktree.

The Forgejo `main` and `develop` branch rules must each require every PR job, the
`Forgejo Linux CI / Required checks (pull_request)` aggregate, and the
`Dione review / Six lenses` receipt status once that trusted workflow is on
`main`. Require that status, which the checker writes on the PR head, not the
job status Forgejo names after each triggering event, such as
`Dione review receipt / Six lenses (pull_request_target)`. A dispatched run
posts its job status on `main`'s commit, and a run that the concurrency group
cancels leaves its job status failed until the same event recurs. So that a
checker error about one PR cannot turn `main` red, a dispatched run logs the
error, marks `Dione review / Six lenses` as `error` on the PR head if it has
read that head, and exits successfully. Any member
of `lacuna-constructs`, `friends-of-lacuna`, or `lacuna-blinkers` is an
official reviewer and may review and approve a PR.
Require one approval from one of these teams, never from the PR author, and
allow only `lacuna-blinkers` to merge. The author of a PR cannot review or
approve it. Membership grants merge access, not blanket permission. The author
or reviewer may perform the merge if a blinker, subject to the
[owner approval rules](../CODING_STANDARDS.md#merging).
Keep blocking on rejected reviews enabled. The six-lens receipt status checks
the official approval body for a complete receipt, but Forgejo lets repository
writers publish a status with the same context. The status alone cannot prove
who ran the check. Before merging, the blinker verifies the official approval
body, the trusted `main` workflow run, and the status at the PR head.
The aggregate rejects failed or skipped prerequisites, but its workflow
and script come from the PR checkout. It must not be the sole required status.
Keep the existing required statuses while adding the release build and receipt
statuses. Prove that a failed or skipped job, a changed aggregate script, and a
missing or stale receipt block disposable PRs before removing any older status.
Keep the legacy `Release Hygiene / Version + changelog accompany source changes`
workflow until its required branch-rule context has been retired.
The disposable PR must also prove that the workflow token can read official PR
reviews and publish a status, and that rebasing the PR revokes a stale receipt.
Keep `block_on_outdated_branch` and stale-approval dismissal enabled. The
`Dione integration / Candidate merge` status alone does not make it safe to
turn off; see [Candidate merge status](#candidate-merge-status).
Repository files cannot prove the server rule is enabled.

## Review before the long CI jobs

The jobs that compile Dione take over half an hour. On a PR into `main` or
`develop` they run only once its newest commit has a six-lens approval (#1181),
so no long run is spent on code that review still changes.

- **At once:** release hygiene, formatting, the dependency audit, the OMP
  extension tests and the scan for known identities. They don't compile Dione.
- **After the approval:** Clippy, the tests, the package boundary, the minimum
  Rust version, the release binaries and the candidate merge.

The `Six-lens approval` job decides, by the same rules as the receipt status.
Without the approval it fails, and each long job fails in its first step, before
it compiles anything. That is expected on a PR nobody has approved yet, and it
keeps the PR from merging until the long jobs have really run.

**Starting the long jobs.** A review doesn't start them, and Forgejo 16.0.3 has
no API call that re-runs a job. Once the receipt is there:

| PR | What to do |
| --- | --- |
| From a branch in this repository | Someone with write access to Actions presses **Re-run** on the `Six-lens approval` job. The waiting jobs follow. Closing and reopening the PR starts a new run as well, also through the API. |
| From a fork or through `refs/for/` | This workflow waits until someone chooses **Approve once** for the run. Do that once the receipt is there, and it starts everything. If it was done earlier, use **Re-run** as above. Don't choose **Approve always**: from then on, everything that author sends runs without asking. A push by a trusted person to such a PR also runs without asking. Don't close and reopen such a PR: when a trusted person does, Forgejo runs it without asking for the approval. |

Approving the run and approving the PR are two different things. The first lets
an outsider's code run on our runners, so look at the workflow and script
changes first. This order doesn't replace that look.

**What changes the answer:**

- **A new commit** needs a new review, and its long jobs wait again. A re-run of
  an older commit's run doesn't use the newer approval.
- **Red CI after the approval:** the fix is a new commit, so it is reviewed
  again. The reviewer can keep to what changed, but the receipt names the new
  head. If a job failed for a reason outside the code, re-run that job; the
  approval stands.
- **A push to `main` or `develop`** has been reviewed, so every job runs.

For the Tests lens, say what you read or ran yourself. There is no CI result to
point to yet.

This saves runner time and is not a merge gate. A PR runs its own copy of
`linux.yml`, so it could drop the check. Before merging, the blinker still
verifies the approval and the `Dione review / Six lenses` status, which main's
checker writes. The long jobs
fail and aren't skipped because Forgejo's branch rule lets a skipped check pass:
an approved PR could then merge with no test run.

## Collect evidence without running the candidate

From a trusted checkout, use the manual CLI with the seat's existing `tea`
login. It makes bounded GET requests to Forgejo metadata endpoints; it does not
check out a candidate, execute fetched scripts or tests, request an OIDC token,
publish a status, or submit a review.

```sh
python3 -B .forgejo/scripts/review_packet.py --repo lacuna/dione --pull 123 > packet.json
python3 -B .forgejo/scripts/review_packet.py --repo lacuna/dione --pull 123 --previous packet.json > next-packet.json
```

The versioned JSON binds the PR head and base, hashes the named base repository
rules, lists changed rule files, and records changed-file statistics, outgoing
commits, Forgejo signature observations, statuses and review metadata.
`pins.base` is the current target-branch tip. `pins.merge_base` is the merge base
as Forgejo reports it, and that is the commit the
[review receipt](#review-before-opening-a-pr) calls `Base`. If Forgejo doesn't
report one, or reports something that isn't a commit ID, the packet says so and
never uses the tip instead. File statistics are attributed to Forgejo's
PR changed-files endpoint, not asserted to be a diff against that target tip.
The comparison link is Forgejo's comparison view, not a measured diff basis.
Exact status contexts stay separate, including event job contexts and the stable
receipt context. It hashes review bodies rather than exporting their prose or
synthesizing lens evidence. These named repository files are not the caller's
complete governing instructions. Signature metadata is Forgejo's observation,
not local cryptographic verification or reviewer authorization.

An observed empty list differs from missing, unavailable, malformed or partial
evidence. Branch protection and live team authority remain explicitly unknown;
this tool requires no admin access and does not collect those settings. Repeated
pin, review and status reads can expose movement but cannot establish an atomic
snapshot or reveal hidden drafts. Inspect section coverage and consistency,
not just the command's zero exit status. A core identity/read failure or invalid
previous packet exits nonzero without a packet. Each request has a deadline and
byte cap, and a collection has a two-minute request budget. Identical evidence
produces identical bytes; there is no collection-time freshness certificate.
`--previous` accepts a bounded local v2 packet for evidence-digest comparisons
only; its authenticity is unverified and no prior verdict is carried forward. A
v1 packet, which has no merge base, is refused: collect a new one.

**A packet is evidence, not review, approval or merge readiness.** Independently
review the exact final artifact, verify outgoing signatures locally, and have
the authorized human merger check live rules, reviewers, checks and the trusted
receipt workflow. Packet generation does not refresh or repair any gate.

## Forgejo review status integration

The receipt status applies to PRs targeting `main` or `develop`. For PR events
targeting another branch, the checker exits before requesting an integration
token. Restrict the integration to `refs/heads/main` and `refs/heads/develop`.
A run for a PR into `develop` carries the `develop` reference. After `develop`
becomes the default branch, comment runs carry it too. Every run checks out
the checker from `main`. PRs into older integration branches still need source
review, but they do not receive this status. Comments still use the
authenticated API to determine the current PR target.

Configure this before merging the receipt workflow. Forgejo does not apply
GitHub-style `permissions:` keys; [Forgejo v16 introduced Authorized Integrations][forgejo-v16]
as the alternative. The review job requests a short-lived JWT
for a Forgejo Actions (Local) Authorized Integration instead of using the
automatic workflow token for its API calls. Forgejo still supplies that
automatic token to the job; this change does not remove it from the runner.
The checker validates the public API URL and sends both its OIDC and API
requests through Forgejo's internal service with the public Host header.
The disposable PR must still prove that the runner can reach this service and
validate its TLS certificate.

1. Use a dedicated review-status account with access to `lacuna/dione`. Do not put this account in
   `lacuna-blinkers` or allow it to merge `main` or create protected release tags.
2. Under that account's Settings → Authorized Integrations, create a Forgejo
   Actions (Local) integration. Limit its source repository to `lacuna/dione`,
   workflow file to `review-receipt.yml`, and references to `refs/heads/main`
   and `refs/heads/develop`.
   Leave Event unselected: Forgejo 16.0.3 does not offer `issue_comment` in
   this form, and an empty selection permits a PR comment to refresh the
   receipt status after an approval review is submitted. It also permits the
   `workflow_dispatch` run that `review-nudge.yml` starts at `main` when a
   review is submitted. The nudge job's automatic token acts as Forgejo's
   Actions user, so any rule on the triggering user must allow that account.
   If a rule refuses that account, the dispatched run logs the error and posts
   no status.
3. Select **Specific repositories**, add only `lacuna/dione`, and grant
   `read:issue` and `write:repository` API scopes. The job reads Forgejo's
   `official` PR review flag, which reflects whether an approval counts under
   the protected branch's `lacuna-constructs`, `friends-of-lacuna`, or
   `lacuna-blinkers` approval whitelist. It does not need access to the teams'
   member lists. The same scopes let it read the PR's changed files, the
   repository's Actions tasks and activity feed, and the base branch for the
   candidate-merge status.
4. Copy the integration's generated Audience into the repository Actions
   variable `DIONE_REVIEW_AUDIENCE`. It is a public identifier. Check that no
   organization variable with the same name overrides it.
5. After the workflow reaches `main`, use a disposable PR to verify that a
   qualifying approval from each of the three teams with a receipt in its review
   body produces a success status once the review is submitted, without a
   PR comment. Confirm that
   Forgejo refuses the PR author's own approval. An outsider's approval, a
   receipt in a PR comment instead of an official review, an official request
   for changes, and a missing or stale receipt must produce a failure status. Check that an
   unrelated workflow or reference cannot use this integration. Then add the
   status to the required branch rule. The source tests mock Forgejo's
   `official` flag; this live check must prove that the updated approval
   whitelist marks each eligible team's submitted review official. Also prove
   that a forged success status cannot substitute for an official approval or
   the blinker's live check of the trusted workflow run and review body.

The release-tag job uses a separate integration and account described in
[Forgejo release tag writer](release-tagger.md). Its audience is already a
different repository variable. Neither integration gives the review-status
account merge authority.

## Candidate merge status

`Dione integration / Candidate merge` on a PR head means CI's `Candidate merge`
job passed Clippy and the full Nextest suite on that head merged with its base
branch's current tip. The job runs on `pull_request` events into `main` or
`develop` once the PR's newest commit has its six-lens approval. It merges `origin/<base>` into the head without committing or
pushing; a merge conflict fails it. The job is not a prerequisite of
`Forgejo Linux CI / Required checks`.

`review-receipt.yml` writes this status on every run, after the six-lens
status, from records only Forgejo writes. A same-repository token can post any
commit status, so the checker never reads one as evidence. In order:

1. If the PR changes a path under `.forgejo/workflows/`, `.forgejo/scripts/`
   or `scripts/`, including a rename's old path, the status stays `pending`:
   "workflow change needs a blinker's eyes". Under `pull_request` the PR runs
   its own copy of these files, so it could rewrite the job that tests it. A
   blinker reviews the job's run before merging such a PR.
2. The newest Actions task named `Candidate merge` from `linux.yml` for a
   `pull_request` event at the PR head must have succeeded. Otherwise:
   "candidate merge has not passed at this head".
3. The newest `commit_repo` push to the base branch in the repository's
   activity feed must name the branch's current tip, and the task must have
   been created after Forgejo recorded that push. Otherwise: "candidate merge
   is behind <base>; re-run the PR's CI". The job fetches the base after
   Forgejo creates its task, so a task created after the push merged that tip.
   No commit date is compared: a rebased or fast-forwarded tip can carry an
   older one. The checker reads at most 20 pages of tasks and of feed
   entries; evidence older than that reads as missing.
4. Otherwise the status is `success`: "tested merged with <base> at <sha>".

Each run first marks the status `pending`, and a failed check leaves it
`pending`, or `error` after a dispatched run. After writing success the
checker reads the base tip again and retracts the success if it moved. When
the `Candidate merge` job finishes, linux.yml's `Re-check candidate merge` job
dispatches `review-receipt.yml` at `main` for the PR, as `review-nudge.yml`
does for reviews, with no authority of its own. A push to `main` or `develop`
re-checks every open PR into that branch, so their candidate merges turn
`pending` until each PR's CI runs again. Re-run the PR's CI, then let its
nudge or a PR comment refresh the status.

Forgejo hides the activity of a user who keeps it private from accounts that
are not site administrators. If the review-status account cannot see the push
that made the base tip, the status stays `pending` until a visible push. A run
does not record which base it merged, so after changing a PR's target branch,
re-run its CI before relying on this status.

Keep `block_on_outdated_branch` enabled. This status is not a merge-time
guarantee: a `success` stays posted until a base push's re-check gets a
runner, so for that window a PR can show green against a base that has since
moved. Only Forgejo's outdated-branch rule runs inside the merge itself.
Turning the rule off needs a check that is atomic with the merge and refuses
it when the base's old tip differs from the PR's tested target, plus this
status required by the `main` and `develop` branch rules (#1040). A manual
check of the named `<sha>` is not a substitute: another merge can land
between the read and the merge.

## Review before opening a PR

Consult the group's pinned [design principles][principles] and
[six review lenses][lenses] when reviewing the proposed commit. The principle
index identifies the rules relevant to the change. Keep review findings and
their evidence with the PR; the [risk levels](design/pr-quality-plan.md#risk-levels)
define which findings block merge. Review again if the head changes.

Resolve contradictory project guidance under
[Guidance precedence](../CODING_STANDARDS.md#guidance-precedence). Record the
sources and resolution in the review, and reconcile the affected documents.

An independent member of any of the three eligible teams submits a Forgejo
**Approve** review with this receipt as its review body. The body is tied to
the official review, rather than to an issue comment another repository writer
could edit. Each lens needs specific evidence or a reason it does not apply;
the explanation after `pass -` or `n/a -` must have at least eight characters.
The `Head` field is the full reviewed commit ID and `Base` is the PR's merge
base, which Forgejo's API reports as `merge_base`, not `base.sha` (the base
branch's current tip). Replace every
placeholder and paste the lines without the Markdown fence. Submitting the
review refreshes the status once the PR branch contains `review-nudge.yml`.
On an older branch, or if the nudge run warns that it could not dispatch the
check, post a PR comment to refresh the status; the comment's text is not used
as the receipt.

```text
DIONE-SIX-LENS-RECEIPT v1
Head: <40-character PR head SHA>
Base: <40-character base SHA>
Decision: approve
Safety: pass - <evidence or finding disposition>
Design: pass - <evidence or finding disposition>
Security: pass - <evidence or finding disposition>
Privacy: pass - <evidence or finding disposition>
Idiomacy: pass - <evidence or finding disposition>
Tests: pass - <evidence or finding disposition>
Unresolved P1-P3: none
```

Use `n/a - <specific reason>` for a lens with no applicable path. The workflow
on `main` reads the latest official approval review from each reviewer. At least
one current official approval is required, and every current official approver
must include a valid receipt in that approval body. A current-head official
request for changes fails the status even without a receipt; the branch rule
also blocks rejected reviews from earlier heads. A reviewer with a blocking finding must use
Forgejo's **Request changes** review action. On this Forgejo instance, COMMENT
reviews are not marked official, so their bodies do not control the receipt
status. One reviewer's later approval cannot erase another's unresolved
finding. Forgejo refuses a PR author's own approval. The workflow then writes
the `Dione review / Six lenses` commit status. It checks the receipt's structure
and commit IDs; it does not perform the six-lens review or judge the evidence.
A new head or base needs a new approval review with a new receipt body. Each
refresh first marks the current head pending; failed review reads leave that
required context pending, or `error` after a review-triggered refresh, instead
of preserving an earlier success. After writing success, the checker reads the
PR and review state again and retries a pending status if either changed during
the write.
If Forgejo cannot issue a token, read the PR, or accept any status write, an
earlier success can remain visible. A failed receipt workflow on a `main` push
means open PR statuses need a fresh check before merge; the blinker must check
the live review state and workflow run. Forgejo's review-list total also counts
drafts hidden from the integration, so the checker cannot independently inspect
those omitted records. The status
refreshes when the PR or any PR comment changes, when a review is submitted,
and when its base branch, `main` or `develop`, advances. A push to either branch
re-checks the open PRs into it. [Forgejo v16's review notifier][forgejo-review-notifier]
addresses the reviewed commit, and [workflow selection][forgejo-workflow-selection]
does not move this event to the default branch, so this privileged status
workflow does not listen for the review event itself. Instead
`review-nudge.yml`, which Forgejo loads from the PR head and which requests no
integration token, uses its automatic token to dispatch `review-receipt.yml`
at `main` with only the PR number. The checker validates that number and reads the PR, head, base and
reviews from the API as it does for any PR event. A PR that changes or removes
its copy of the nudge can only delay a refresh or request extra ones. If
Forgejo refuses or fails the dispatch, for example for a fork PR's read-only
token, the nudge logs a warning and succeeds without a failed check on the PR,
and the status stays as it was until the next comment, review or push. Dismissing
a review fires no event, so an earlier receipt status may stay green until the
next comment, review or push. The `main` branch rule's
**block rejected reviews** setting is the merge authority for rejected reviews;
the merger must check the live review state. A reviewer can post a PR comment
after changing a review to refresh the status. `Base` is the PR's merge base,
so the base branch advancing leaves a receipt valid and only a rebase or a new
head makes it stale (#1038). Keep `block_on_outdated_branch` enabled so an
untested combination cannot merge; the
[candidate merge status](#candidate-merge-status) does not replace it on its
own. After a reviewer leaves an eligible
team, dismiss that person's pending approvals and refresh affected PR statuses
with a new comment before another merge. The `lacuna-blinkers` merger confirms
the reviewer is still authorized and all required approvals and checks cover
the final commit.
This workflow cannot enforce the current PR until it lands on
`main`; [issue #479](https://forgejo.svc.echoes/lacuna/dione/issues/479)
tracks that rollout.

## Review type contracts

Apply the [type policy](../CODING_STANDARDS.md#type-system-patterns) during the
six-lens review. Record the following evidence for each affected contract.
If no type contract changes, state why this checklist does not apply.

- Identify domain values in fields and signatures. Confirm that distinct
  meanings use distinct types and that the contract has one authoritative owner.
- Inspect constructors, conversions, mutation, and deserialization. Confirm that
  callers cannot construct invalid values or incompatible state combinations.
- Trace external input through parsing into the domain model, including stored
  state. Check that raw representations stay in adapters and that changing
  authorization or expiry still gets checked when required.
- Inspect enum matches, numeric conversions, and error translation. Confirm that
  new variants require handling, conversions preserve meaning, and errors retain
  their types until the protocol or presentation boundary.
- Exercise valid and rejected input at changed parsing boundaries. Use
  compile-fail checks for important guarantees about forbidden construction or
  interchange. Verify serialized compatibility when a representation changes.
- Record unchanged preexisting violations with paths and scope. Confirm that the
  change does not extend them and that altered semantic contracts migrate with
  their callers. Do not report repository-wide compliance from a scoped review.

## Choose behavior tests from the change

Use this table when writing or reviewing the PR. Include both a normal case
and a failure case when the changed path can fail. Before counting a regression
test as coverage, temporarily break the protected behavior and verify the
targeted test fails for that reason. Restore the implementation afterward.

| If the change touches | Prove this behavior |
| --- | --- |
| Stored state or config | Load data written by the prior release; preserve meaning after a write and restart; reject corrupt data without silent loss. |
| Startup or shutdown | Reach readiness or return a clear error within a deadline; stop owned tasks and release resources. |
| Queue or concurrency | Preserve ordering and ownership across restart; retry partial commits without loss or duplicate delivery; test competing actors. |
| External delivery | Use a fake peer to test success, timeout, rejection, retry, and ambiguous acknowledgment. |
| Permissions or identity | Accept the intended principal and reject a nearby unauthorized principal at the public boundary. |
| Wire format or public API | Check the exact serialized shape or a consumer build, including the previous supported format. |
| Packaging or release | Check the package contents, version and changelog, and a reversible deployment plan. |

For every PR, inspect the diff's callers and data writers. Record any P1, P2,
or P3 finding with a reproducible failure path. Fix actionable findings and
review the final commit again. A green command alone does not close a review
finding.

## Startup release drill

When a change touches startup, the Codex inbox, or live delivery, run this
before deployment with a dedicated test bot and Codex thread. Put a copy of
prior-release state in an isolated `DIONE_STATE_DIR`; never point the drill at
the running bot's state. Start the candidate binary in Codex mode with that
state directory and the test app-server socket and thread binding.

Within a fixed 30-second window, observe the `Discord gateway ready` log and
send one new test message through the configured test channel. Confirm the
message reaches the Codex thread and the old inbox entries remain readable or
are consumed only by an intentional pull/acknowledgement. If readiness or
delivery misses the deadline, treat the drill as failed and retain the state
copy and logs for diagnosis. Stop the process with SIGTERM and reopen the state
before considering deployment. Record the candidate commit, prior-release
fixture/version, timings, and observed message IDs with the release evidence.

The automated historical-inbox tests cover the loader and local delivery
worker. This drill covers the Discord gateway and real Codex process boundary
that those tests do not start.

[principles]: https://forgejo.svc.echoes/lacuna/lacuna-marketplace/src/commit/d999379d1e62d6dfc9ff24086149503f51313bac/plugins/lacuna/design-principles/v2/INDEX.md
[lenses]: https://forgejo.svc.echoes/lacuna/lacuna-marketplace/src/commit/d999379d1e62d6dfc9ff24086149503f51313bac/plugins/lacuna-core/skills/elbow-grease/references/lenses.md
[forgejo-v16]: https://forgejo.org/2026-07-release-v16-0/
[forgejo-review-notifier]: https://codeberg.org/forgejo/forgejo/src/tag/v16.0.3/services/actions/notifier.go
[forgejo-workflow-selection]: https://codeberg.org/forgejo/forgejo/src/tag/v16.0.3/modules/actions/github.go
