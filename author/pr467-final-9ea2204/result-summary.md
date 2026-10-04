# PR467 exact-tree author gate result

Candidate `9ea2204ca18e90d2cb46c385f13e83efac5506f6` is a clean ordinary
merge of historical PR467 candidate `8b29193bad535b419fe970226dc399be6696d450`
and current main `6339319299711c7b87826fb943fee0dd3b8b511d`. The release
version is `0.50.0` by owner allocation. Published PR467 history remains an
ancestor. This record is an author gate, not an independent construct verdict,
PR410 composed verdict, publication or merge authorization.

The runner checked the exact HEAD, clean worktree and eight source hashes
before every step. It used `CARGO_BUILD_JOBS=2`, the author's isolated
`CARGO_TARGET_DIR`, and an unset `DIONE_LIVE_TEST_THREAD_ID`. Each sibling
JSON records its exact command, source SHA, start/end time, exit code and raw
log hash. `source-prep.json` records parents, base, changed paths and source
hashes. `SHA256SUMS` covers every file in this directory except itself.

- Focused retained-lease, live-worker and renewal probes passed.
- Plain `cargo fmt -- --check` and configured rustfmt on touched Rust files
  passed. Repository-wide configured rustfmt returned 1 only for unchanged
  `src/coordination.rs` import grouping; see its raw output. That existing
  mismatch is not presented as a pass.
- Strict all-target Clippy passed with default and `oneshot-test-seam` feature
  sets.
- Default nextest passed 1508/1508 with one configured skip. Feature
  nextest passed 1520/1520 with one configured skip. Production `oneshot_send`
  passed 4/4.
- Rust 1.98 workspace all-target check and locked release build passed.
- Locked package and public-package privacy checks passed. The
  `dione-0.50.0.crate` SHA256 is
  `541611e656e8ce46cd8e0e032c5aacdada53ebd2c55d9428ea31408cdb991226`.
- Checksum-verified official `cargo-deny 0.20.2 --locked --all-features check`
  exited 0. It reported advisories, bans, licenses and sources OK, with 57
  warnings: 56 duplicate-version warnings and one inherited yanked
  `yoke-derive 0.8.3`. The local advisory DB snapshot date was not emitted,
  so this local audit does not establish CI runner database parity.

After the runner exited, `/proc` showed zero own Cargo, rustc, nextest,
package or deny processes. Historical exact `8b29193` gates and its combined
construct PASS do not transfer to this changed SHA. A fresh independent
exact-`9ea2204` review remains required.
