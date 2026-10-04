# Audit item 1 evidence for PR 463

Product candidate `61c1567a32fc862ffda7104dcf7361175dcf10b1`, base `68e6da5efbbb59546abb5acd682ba6fa13a44350`, version 0.48.1. This separate evidence branch does not alter the reviewed product commit.

## Reproduce the collision and verify the fix

The [baseline output](author/audit-01-before-unsandboxed.log) records the actual HTTP/filesystem regression. The [fixed output](author/audit-01-after.log) records the same five tests after the fix. Verbatim excerpts follow.

```text
    assertion `left == right` failed: previously returned /tmp/.tmp9j0qbF/inbox/0-image.png was overwritten
      left: "/bytes/3/0"
     right: "/bytes/1/0"
```

```text
     Summary [   0.041s] 5 tests run: 1 passed, 4 failed, 1238 skipped
```

```text
     Summary [   0.038s] 5 tests run: 5 passed, 1238 skipped
```

Command for both runs:

```sh
CARGO_BUILD_JOBS=2 cargo nextest run --lib -E 'test(mcp::tools::messaging::tests::attachment_download_)'
```

To repeat the red run, use a separate disposable checkout of the base and apply [the test-only reproduction patch](author/audit-01-repro.patch), then run that command. To repeat green, use the product candidate without the patch. Do not reset an existing checkout. Loopback fixture access is required. The initial [sandbox-denied attempt](author/audit-01-before.log) is retained as an environment failure, not a product reproduction.

## Inspect the checks

- [Author report](author/audit-01-report.md), [exact check script](author/audit-01-checks.sh), and [exit statuses](author/audit-01-checks.tsv).
- Full [default tests](author/audit-01-nextest.log), [feature tests](author/audit-01-nextest-feature.log), [production oneshot tests](author/audit-01-oneshot-production.log), and [release build](author/audit-01-release.log).
- [Standard Clippy](author/audit-01-clippy.log), [CI Clippy](author/audit-01-clippy-ci.log), and [feature Clippy](author/audit-01-clippy-feature.log).
- [Compiled package output](author/audit-01-remaining/package.log), [archive metadata](author/audit-01-remaining/artifact-metadata.json), [privacy output](author/audit-01-remaining/privacy.log), [dependency audit output](author/audit-01-remaining/deny-check.log), and [commands/tool provenance](author/audit-01-remaining/report.txt). The privacy output is empty on success; the report records its exit status.

The run environment was Linux under WSL, Rust/Cargo 1.98.0, cargo-nextest 0.9.144, two Cargo build jobs, separate targets, local HTTP fixtures and no production-service tests. CI pins nextest 0.9.136; exact runner parity is not claimed. cargo-deny 0.20.2 matches the pinned action version. Original execution logs predate the commit; their association with the final unchanged source comes from author records and reviewers' source comparisons, not cryptographic proof of source state at execution.

## Inspect independent review

- [Combined construct verdict and later gate addendum](checker/audit-01-combined-verdict.txt).
- [Checker inspection](checker/audit-01-checker-review.txt) and fresh owner exact-head release-hygiene [command record](owner/release-hygiene-command.json), [stdout](owner/release-hygiene.stdout.txt), and [stderr](owner/release-hygiene.stderr.txt). These new captures supplement the original review records.
- [Correctness review](correctness/audit-01-correctness-review.md), [probe source](correctness/audit-01-probe/src/main.rs), [exact-helper identity evidence](correctness/audit-01-probe/source-proof.json), and [captured probe output](correctness/audit-01-probe/results.json).
- [Verification review](verification/audit-01/review.md) and [independent five-test output](verification/audit-01-focused-unsandboxed.log).

To repeat the concurrency and flush-failure probe, copy `correctness/audit-01-probe` to a disposable directory, run `CARGO_BUILD_JOBS=2 cargo build --locked`, then `python3 run.py`. The child-only file-size limit does not modify the parent process limit. The captured output proves the write returned success before flush reported EFBIG, followed by cleanup and a successful later save.

[Publication decisions](decisions.tsv) record the evidence preparation and provenance correction. They are decision records, not test output.

## Limits and artifact handling

`cargo xfmt --check` still fails on unchanged `coordination.rs`. The [candidate output](verification/audit-01/xfmt-candidate.log), [base output](verification/audit-01/xfmt-baseline.log), and [comparison](verification/audit-01/xfmt-comparison.txt) retain this failure. Plain formatting passes. Yanked-crate and duplicate dependency warnings remain visible. Earlier reports retain their historical pending-check statements; the final gate report/addendum supersedes them.

Host account path prefixes were normalized to `USER`; diagnostics and temporary fixture names were retained. Source and published hashes are recorded in [manifest.json](manifest.json). Only explicitly selected evidence files were copied, with no credentials, environment dumps, private chat transcripts, build caches, or product configuration. Absolute local paths in historical reports are provenance, not accessible artifact links; use the links above and manifest paths.

No crash durability, cancellation cleanup, hostile directory replacement, external downstream compilation or non-Linux behavior is established. Human review remains required. DO NOT MERGE.
