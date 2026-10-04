# PR467 exact 9ea2204 final verification review

Queue: `dione-pr467-9ea2204-final-evidence-review`  
PR: https://forgejo.svc.echoes/lacuna/dione/pulls/467  
Candidate: `9ea2204ca18e90d2cb46c385f13e83efac5506f6`  
Base: `6339319299711c7b87826fb943fee0dd3b8b511d`  
Version: `0.50.0`

**Verification verdict: scoped PASS at this exact SHA; no new finding.** This combines the prior exact-head source review, independent focused 15/15 run, and this author-evidence/archive review. Checker owns the combined construct verdict; this is not PR merge or publication authorization.

The author's `pr467-final-9ea2204/SHA256SUMS` verified every listed file. My `check-evidence.py` checked all 16 command JSON records against their actual raw log byte lengths and SHA-256 hashes; all name the exact candidate, record `CARGO_BUILD_JOBS=2` and live-test thread ID unset, and have start/end times. All eight source hashes in `source-prep.json` match `git show` of exact `9ea2204`. The only nonzero gate is repository-wide configured fmt, exit 1. Its raw diff is confined to `src/coordination.rs`, which is unchanged from the assigned base; plain workspace fmt and configured fmt of touched Rust files both exit 0. This pre-existing configured fmt failure must remain visible as a failing gate, not be relabeled green.

Raw author gate endings and JSON exits agree: default nextest 1508/1508 plus one skip; `oneshot-test-seam` nextest 1520/1520 plus one skip; production `oneshot_send` 4/4; focused lease/worker/renewal probes pass; Rust 1.98 workspace all-target check, default and feature strict all-target Clippy, locked release build, locked `cargo package`, and package privacy script exit 0. Cargo-deny 0.20.2 locked/all-features exits 0 with advisories, bans, licenses, sources OK and 57 warnings (56 duplicate-version, one inherited yanked dependency). The local advisory DB snapshot date is absent from the log, so CI database parity is unverified.

I inspected the actual `dione-0.50.0.crate`, SHA-256 `541611e656e8ce46cd8e0e032c5aacdada53ebd2c55d9428ea31408cdb991226`, matching the author record. Its 227 regular-file members include 225 byte-identical Git files (`Cargo.toml.orig` matches the committed `Cargo.toml`) and two Cargo-generated files (`Cargo.toml`, `.cargo_vcs_info.json`). The VCS marker names exact `9ea2204` and an empty path-in-VCS. No archive path matched local `.openrig`, `.codex`, `.git`, target, environment, or credentials names; the exact-head privacy script also exits 0. The included `AGENTS.md` is a tracked Git-byte match and lacks an OpenRig managed block. Reproducible details are in `archive-check.json` and `check-archive.py`.

My own exact-head bounded nextest execution passed 15/15 with exit 0; raw SHA-256 `f57e7559875dd089baaf9f93654b7f9145ee3656e6a3c35e60fbb4fe3bfd9114`. See `focused-review.md` and `focused-run.json`. No new Cargo run was made for this evidence review. Source/blob and public API compatibility analysis remains in `source-review.md` and `source-check.json`.

Residual scope: no live Discord/production-service probe, no independent full-suite or release build, and no authenticated PR CI/job-status verification in this row. A new candidate SHA invalidates this verdict.
