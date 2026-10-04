# PR463 long-filename P3 follow-up evidence

Previous reviewed candidate 61c1567a32fc862ffda7104dcf7361175dcf10b1. Original PR base 68e6da5efbbb59546abb5acd682ba6fa13a44350. Final candidate is 64e3618913099745d4dcddb94988ff4dbac9b6f7. All statuses are recorded in report.txt and status.tsv.

The original HTTP regression is in red.log. Two new tests failed with saved[] for repeated and concurrent long names. Green.log runs those same tests plus the five prior attachment tests. The supplemental filesystem-mechanism.log confirms ENAMETOOLONG for the prefix-expanded filename, and does not replace HTTP evidence.

To reproduce red, use a disposable checkout of 61c1567, apply red-tests.patch, then run:
CARGO_BUILD_JOBS=2 cargo nextest run --lib -E 'test(mcp::tools::messaging::tests::attachment_download_long_names_)'
To reproduce green, use the final candidate without the patch and run the same command. Loopback fixture access is required. Filenames and message bytes are synthetic local test data.

run-checks.sh records the author standard and feature commands. Run it from a disposable final-candidate checkout after creating .openrig/house-p3. It unsets DIONE_LIVE_TEST_THREAD_ID. All Cargo commands use two jobs and this worker owns its target directory. Rust/Cargo and nextest versions are in environment.json. CI runner parity is not claimed.

The final plain formatter check is fmt-final.log. xfmt-check-final.log retains the unchanged baseline coordination.rs failure. formatting-correction.txt explains the earlier wrong preservation path and which final logs supersede preliminary statuses. No failed or preliminary result is relabeled green.

The historical run-remaining.py runner uses this worker's prior clean verification checkout and caches. For a portable package rerun, use a fresh clean clone at the final candidate, then run CARGO_BUILD_JOBS=2 cargo package -p dione --locked and sh scripts/verify-public-package-privacy.sh target/package/dione-0.48.1.crate. Run cargo-deny 0.20.2 with cargo deny --locked --all-features check. Exact argv/environment/exit records are in remaining-commands.json. Full package and audit logs are retained.

These are author records. Fresh independent review of the new SHA is required and is not represented by the old candidate's approval. The original release version remains 0.48.1; owner handles publication and release ordering. No merge authority.

Only account-path prefixes are normalized to USER. manifest.json records original and published hashes. No credentials, environment dumps, private chat, or build caches are included. Earlier immutable evidence remains separate. Inspectable remote publication and link verification belong to owner.

Verbatim red summary:

```text
     Summary [   0.045s] 2 tests run: 0 passed, 2 failed, 1243 skipped
```

Verbatim green summary:

```text
     Summary [   0.395s] 7 tests run: 7 passed, 1238 skipped
```
