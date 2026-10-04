# Audit 1 attachment collisions

## Final candidate

Commit: 61c1567a32fc862ffda7104dcf7361175dcf10b1.
Base: 68e6da5efbbb59546abb5acd682ba6fa13a44350.
Branch: fix/audit-01-attachment-collisions.
Version: 0.48.1.
Committed files: src/mcp/tools/messaging.rs, Cargo.toml, Cargo.lock, CHANGELOG.md.
Product working tree is clean. Injected AGENTS.md and .openrig remain uncommitted.
No push, PR, merge, or tag was performed by this worker. Owner handles publication.

| Check | Result |
| --- | --- |
| Baseline production-path regression tests | 1 passed, 4 failed |
| Fixed production-path regression tests | 5 passed |
| cargo xfmt | Ran, unrelated coordination.rs changes recorded and removed |
| cargo xfmt --check | FAIL, exact measured baseline-only coordination.rs mismatch |
| cargo fmt -- --check | PASS |
| cargo clippy -- -W clippy::all | PASS, no warnings |
| cargo nextest run | PASS, 1467 passed, 1 skipped |
| cargo build --release | PASS |
| CI Clippy all-targets, locked, -D warnings | PASS |
| CI Clippy with oneshot-test-seam | PASS |
| CI nextest with oneshot-test-seam | PASS, 1479 passed, 1 skipped |
| Production oneshot tests | PASS, 4 passed |
| Release hygiene against exact audit base | PASS, 0.48.0 to 0.48.1 with changelog |
| git diff --check | PASS |

Commands and logs are in audit-01-checks.sh, audit-01-checks.tsv and audit-01-*.log alongside this report. Release hygiene ran after committing with EVENT_NAME=pull_request PR_BASE=68e6da5efbbb59546abb5acd682ba6fa13a44350 PR_HEAD=HEAD sh .forgejo/scripts/release-hygiene.sh. All Cargo builds used CARGO_BUILD_JOBS=2 and this clone's default target directory.

Review still required. A subsequent remaining-gates assignment passed clean exact-SHA cargo package compilation, archive privacy, and cargo-deny 0.20.2. See audit-01-remaining/report.txt for commands, artifact identity, inherited dependency warnings, and runner-parity limits. No external downstream build inventory or power-loss/disk-full injection is claimed. The formatter mismatch is an existing failing check, explicitly retained rather than called green. Human review belongs to the finished PR and has not occurred here.

## Work record

Base: 68e6da5efbbb59546abb5acd682ba6fa13a44350 (v0.48.0).
Branch: fix/audit-01-attachment-collisions.
Initial allowed changes: src/mcp/tools/messaging.rs and directly relevant attachment tests. Owner later authorized the three release metadata files listed above.
Preserved state: injected AGENTS.md and .openrig; no reset or remote publication.

## Contract and scope

Every successful download gets its own path; repeated downloads of the same attachment produce independent copies. Previously returned paths must keep their bytes. Keep sanitized names, flat inbox storage, saved-array response, outbound authorization, and per-attachment tracing warnings. Failed attachments are omitted from saved while other attachments continue. No streamed byte-limit work, new dependencies, release metadata edits, or other audit items.

Consumer trace: MCP dispatch calls download_attachment; protocol describes saved inbox paths. send_file accepts explicit paths and checks OutboundGate::check_file_send; descendants of inbox are allowed. Repository search found no consumer requiring deterministic attachment basenames. No public Rust signatures change. External consumers remain uninspected.

## Plan

1. Reproduce it yourself on the matching surface via the control skill (Non-negotiables), even when a debug or instrumentation protocol says to ask the user to reproduce. Ask the user only with a stated, specific reason the control surface cannot reach the target, and only after driving it as far as it goes. If it won't reproduce directly, synthesize the trigger, tighten conditions, or instrument until it fires.
2. Binary-search the cause. Form the candidate hypotheses, then rule them out until one survives. Seed them with `how` over the affected subsystem and the **why** skill for regression history. Each pass, take the split that cuts the most remaining problem space, get runtime evidence, eliminate. When program state is unclear, add instrumentation or logging and read it as the code runs. Don't guess. Drive a long or stubborn hunt with Codex current-session iteration. Confirm the surviving *mechanism* with runtime evidence before the step-3 architect/interrogate fan-out.
3. Plan the fix. If it crosses a function boundary, `architect` first. Delegate implementation to a subagent using your configured bug-fix model (default `inherit-parent`) with a specific scope.
4. Verify on the same surface. The original repro now passes. "Inconclusive" or wrong-surface is not a pass. Flag it. Unit tests show branch behavior, not bug absence.
5. Stage the commits so the failing repro lands before the fix in git history. See the **tdd** skill for the failing-test-first cadence when the bug has a cheap local test path. Skip it when the test would be expensive, integration-heavy, or unclear.
6. Run **Opening a PR**.

Workflow adaptations: no new agents per assignment; perform scoped design exploration sequentially and retain independent existing checker review. Keep failing repro evidence locally and commit a passing unit, per repository bisectable-commit requirement. Owner coordinates PR publication and release metadata. No live Discord services or credentials.

## Design exploration

Ground: current existence test occurs before HTTP download; fallback is unchecked; tokio::fs::write truncates existing files. HTTP content errors cannot alone explain overwriting an earlier path.
Sketch A: exclusive file creation with numeric filename retries; write and flush the owned handle before returning its path. Private helper accepts inbox path, sanitized filename, bytes and returns io::Result<Utf8PathBuf>. No public interface changes.
Sketch B: reserve a unique directory per download and retain basenames beneath it. More directory lifecycle state; duplicate sanitized names in one message still need unique publication. Rejected as unnecessary.
Decision: A preserves flat inbox and familiar names, resolves both fallback reuse and time-of-check races without shared locks. Existing files and symlinks yield AlreadyExists and are skipped. Handle write failure must never report a successful path; remove only the new partial destination on ordinary write failure. Crash/cancellation may leave an unreturned partial file; future exclusive creation will skip it.

Throughput checkpoint: one bounded product file and local fixture tests. Critical path is cold Cargo compilation. CARGO_BUILD_JOBS=2; focused tests first, owner capacity coordination before full checks.

Acceptance: sequential and concurrent same-name downloads retain every returned file; repeated same attachment produces independent paths; sanitized collisions remain in inbox and usable by send-file gate; HTTP/write failures do not suppress other successes; symlinks are not followed for publication. Full required checks recorded after owner capacity coordination.

Release recommendation: patch bump 0.48.0 -> 0.48.1, changelog Fixed entry for attachment downloads overwriting prior same-name inbox files. Owner owns metadata.

## Failure reporting decision

Preserve the saved-only response. An additive errors field is outside the collision bug and could affect exact-shape clients. Existing warnings identify HTTP failures by attachment URL and write failures by sanitized filename, with error text. Add explicit warning capture for an HTTP 404 and a filename-too-long write failure while verifying that later attachments still succeed. This meets operator-facing diagnosis while retaining compatibility. Limitation: MCP callers still receive only successful paths and cannot inspect individual failure reasons in the response. This is not a claim that collision tests prove failure reporting.

History: git blame traces the existence check, unchecked index fallback and truncating write to initial implementation 8212b41f, rather than a recent regression. Historical docs mention curl, while the actual baseline uses reqwest; current code is authoritative. No evidence supports a downstream contract for deterministic basename reuse.

Principles used: Prove It Works selected the actual download_attachment HTTP/filesystem route rather than a copied filename algorithm. Laziness Protocol selected one private file-publication helper rather than per-call directories or a generalized storage service. Independent design exploration was not performed; two alternatives were assessed sequentially within the assigned seat and shared with owner, who endorsed exclusive creation.

Owner updates: full checks authorized after focused pass, CARGO_BUILD_JOBS=2. Release metadata scope expanded to Cargo.toml, Cargo.lock root package version, and focused CHANGELOG.md entry for 0.48.1. Owner verified authoritative Forgejo main equals the audit base. Publication remains owner-owned and merging forbidden.

Checker preflight read: /home/USER/code/dione-refactor-checker/.openrig/audit-design-preflight.txt. Added occupied directories and dangling symlink cases, and file-send guard checks on returned paths. Write-failure fixture currently tests an OS filename-too-long create failure, not disk-full failure after a successful open; do not overstate that coverage. The existing tracing decision is accepted by owner.

## Reproduction and focused verification

Initial sandbox run could not bind loopback sockets. It is environment evidence only, not a bug reproduction. Log audit-01-before.log also includes unrelated GAIE tests selected by the original broad substring filter. Refined the filter to this module and reran with authorized loopback access.

Repro command: CARGO_BUILD_JOBS=2 cargo nextest run --lib -E 'test(mcp::tools::messaging::tests::attachment_download_)'.
Baseline log audit-01-before-unsandboxed.log: 5 tests run, 1 passed, 4 failed. Repro-only source patch audit-01-repro.patch applies to the audit base.

Verbatim failure excerpts:
    assertion `left == right` failed: previously returned /tmp/.tmp9j0qbF/inbox/0-image.png was overwritten
      left: "/bytes/3/0"
     right: "/bytes/1/0"
    assertion `left == right` failed: previously returned /tmp/.tmpkWvkpB/inbox/0-image.png was overwritten
      left: "/bytes/1/0"
     right: "/bytes/2/0"
    publication must not follow a dangling symlink
    assertion `left == right` failed: {"saved":[]}
      left: 0
     right: 1

After publication fix and 0.48.1 metadata, same command passed. Log audit-01-after.log:
     Summary [   0.038s] 5 tests run: 5 passed, 1238 skipped

Implementation: save_attachment privately creates a fresh destination with create_new, retries only AlreadyExists with numeric filename prefixes, writes through that handle, and flushes before returning. It removes its own newly created partial file on ordinary write/flush error; cleanup failures do not produce saved paths. It does not promise crash durability or cleanup after cancellation/process death. No download-byte-limit behavior changed.

Formatting: cargo xfmt ran successfully and changed coordination.rs as expected. Its unrelated patch is preserved in audit-01-xfmt-unrelated.patch, and coordination.rs was restored to exact baseline bytes. cargo fmt -- --check passed. cargo xfmt --check exited 1; normalized output exactly equals worker3's measured baseline xfmt.log. This remains a failing baseline check, not a pass or waiver. Candidate product file adds no xfmt differences.

Full check sequence is running from audit-01-checks.sh. Exit statuses accumulate in audit-01-checks.tsv; each label has an audit-01-LABEL.log. The script proceeds after failures to preserve independent evidence; a completed script is not proof that every check passed.

Completed full-check stage: cargo clippy -- -W clippy::all exited 0 with no warnings. Default nextest has passed 1,466 tests and is waiting for verified_action_misuse_is_rejected's separate trybuild compilation. The test includes the required verified-action misuse cases and is not skipped. Public-package and release-hygiene integration tests in that suite have passed.

Default suite completed successfully. Verbatim summary:
     Summary [ 559.311s] 1467 tests run: 1467 passed (1 slow), 1 skipped
The verified-action compile-fail test passed after 537.708 seconds. Release compilation then started; CI Clippy and feature matrix remain in the same authorized sequential script.

Review limits: exclusive creation reserves the destination before writing. Arbitrary directory scanners can see an in-progress file; only flushed files are returned by the MCP tool. The fix does not promise atomic visibility to directory scanners, fsync durability, protection against an actor replacing the inbox directory itself, or cancellation cleanup. Numeric filename retry can perform more opens as identical names accumulate. Existing long-filename OS failures remain per-attachment warnings. No new public Rust signature, configuration field, dependency, or response key was added.

Release build completed: cargo build --release exited 0, optimized profile, 20m 37s. CI Clippy variants and feature matrix follow. A read-only host process check confirmed active rustc processes during the transition; no stalled-build condition was established.

CI lint matrix completed successfully. Both cargo clippy --workspace --all-targets --locked -- -D warnings and the same command with --features oneshot-test-seam exited 0. The current toolchain is Rust 1.98.0, matching the declared MSRV; no separate toolchain claim is made. Feature-enabled nextest and production oneshot tests remain in progress.

Delivery completed. Source row dione-audit-01 closed as handed_off_to, and review row qitem-20261003235809-ba575ed8 created for dev-checker@dione-refactoring. Owner notified with exact candidate SHA/base and report path. This records implementation delivery, not checker acceptance or human review.
