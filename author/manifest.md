# PR468 review 2269 P3 local correction

- Existing PR: https://forgejo.svc.echoes/lacuna/dione/pulls/468
- Reviewed published head: `d85d8b52449dd0d6e12b7c0661c431bfc42db348`
- Current main/base: `6339319299711c7b87826fb943fee0dd3b8b511d`
- Corrected local branch/head: `audit/tooling-native-ci`, `94fb12d30905602be123e5bb2beb8a3c0bb323fb` (parent d85; clean checkout)
- Main-to-head changed paths: `.github/workflows/build.yml`, `docs/design/requirements.md`, `tests/public_package.rs` only. The workflow is unchanged from reviewed d85; this commit changes the test and two requirement rows only.

At d85, the published test used whole-file substring checks. Predicate-level baseline probe `old-predicate-probe.py` applied two workflow mutations in memory. The current assertions returned true for both a native `cargo build --release --target ...` line and a build step moved from `native-build` into `test`, demonstrating the review finding without touching the checkout. Raw `old-predicate-red.log` reports all three cases true; probe SHA256 `dd6155d19d3a1478adc4b0e138dff82c0eeba208049ef554fc14d3afa8e7d0b4`, log SHA256 `7d15801d01e72b88c885cb802087f9d6cadfcff6b0bac3c8de8384e536f0228b`. This is predicate-level source proof; compiled Rust red/green is pending a checker lane.

The correction scopes the contract to the `native-build` job up to `msrv`. It checks the native label, Linux/macOS OS matrix, `runs-on`, OS-specific cache key, exact `cargo build --release` step line, and absence of `--target` in that job. A new Rust mutation test checks both targeted and moved build steps are rejected. `docs/design/requirements.md` P-03 now calls the CI leg a native release build; P-13 attributes cross-compiled targets to release pipeline P-06. The separate release workflow and dated changelog remain unchanged.

At exact 94fb12d, `cargo fmt -- --check` and `git diff --check 6339319 94fb12d` exited 0; raw `fmt.log` and `diff-check.log` are empty with SHA256 `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855`. Exact-base release hygiene exited 0 and reported no `src/` diff; raw `hygiene.log` SHA256 `e5a79b3431f8f10aa5e47bc13205895ac645ef9d2158a2dacc6f8a5fe06b2a7b`.

Checker granted exact-94fb12d lane `qitem-20261004194635-97bb26ec`. Guard `build-guard.log` recorded clean HEAD/parent, test/docs/workflow Git blobs and Rust/Cargo 1.98.0; SHA256 `bb782204cdfb4769e48d145f1334dd10e880938b5cee1bae9bd49be93620fe09`. Both Cargo commands used `CARGO_BUILD_JOBS=2`, same-worktree dedicated `CARGO_TARGET_DIR=<DEDICATED_TARGET>`, `--locked --offline`, and no production service:

1. `cargo nextest run --locked --offline --test public_package --no-fail-fast` exited **0**, 19/19 passed, including `github_native_build_rejects_targeted_or_moved_build_steps`. Raw `public-package.log` SHA256 `4a38078138de839b78e99c48c297e58dddd3dd4bd9daa2227ebae886b31ebc08`.
2. `cargo clippy --locked --offline --workspace --all-targets -- -D warnings` exited **0**. Raw `clippy.log` SHA256 `fcc11252ce94e2851092d868489e3ec93012fc528b5e3c2a304a483f5fd32c47`.

After both commands, the checkout remained clean at 94fb12d. `ps` found no cargo/rustc/nextest/cc/linker process using the dedicated target; raw empty `process-scan.log` SHA256 `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855`. Independent assurance.contracts scoped SOURCE PASS at exact 94fb12d is `source-review/verdict.md`; its source-level probe also found old/new acceptance true/false on both mutants. This is focused and lint evidence, not a full-suite or Forgejo runner result. Checker construct and fresh house review are pending in `tooling-pr468-p3-94fb12d-construct-house`. The prior d85 Forgejo CI aggregate success and reviews do not transfer to 94fb12d. No push, PR publication, merge or production-service test was performed. Provisional item18b `1ee5b5a` and item19 `4265471` still use d85 as their second parent; both require later restack and renewed checks/reviews if this correction is published.
