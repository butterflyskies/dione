# PR467 review2270 correction: exact 70bec96 verification

Queue: `qitem-20261004201356-f9f237e8`  
Reviewer build grant: `qitem-20261004205724-a0af246a`  
PR: https://forgejo.svc.echoes/lacuna/dione/pulls/467  
Candidate: `70bec96f921266ab26da6fd163315b16c00243fb`  
Parent: published `9ea2204ca18e90d2cb46c385f13e83efac5506f6`  
Main: `6339319299711c7b87826fb943fee0dd3b8b511d`

**Verification verdict: scoped PASS at exact `70bec96`; no confirmed new finding.** Checker owns the combined construct verdict, current PR CI status, and any publication/merge decision. Previous `9ea` approvals are historical.

The three-file source diff, five review2270 P3 mappings, and staged red/mutant proof limits are detailed in `source-review.md`. The author-supplied exact-byte mutant files now hash to their logged values and differ from candidate Git source only in the described after-unlock publication and fatal-renewal arms. The pre-fix red source bytes were not retained, so the author-labeled test-only red remains limited by that provenance gap. Precommit staged green ran with Git HEAD `9ea` and uncommitted candidate bytes, and is not represented as an exact-commit test.

The finished author matrix has 14 stage metadata records. My `check-author-evidence.py` matched every stage's exact HEAD, parent, main, five source Git hashes, two-job/live-probe environment, command, recorded exit and raw log; `author-evidence-check.json` records raw log byte lengths and SHA-256 values, while `author-artifacts.json` hashes all 34 files in the final evidence directory. Raw endings and recorded exit 0 show default workspace nextest 1510/1510 plus one skip, `oneshot-test-seam` workspace nextest 1522/1522 plus one skip, production oneshot 4/4, strict default and feature all-target Clippy, Rust 1.98 locked all-target check, locked release build, locked package compile, public-package boundary tests 18/18, privacy script and cargo-deny. Cargo-deny 0.20.2 reports advisories/bans/licenses/sources OK with 56 duplicate-version warnings and one inherited yanked warning. The local advisory database freshness is not established.

Configured repository-wide fmt records exit 1 with two diffs only in `src/coordination.rs`, which is unchanged in this candidate; plain fmt and configured fmt of touched Rust files exit 0. The repository-wide failure remains a failed gate, not a green result.

I inspected the actual packaged `dione-0.50.0.crate` SHA-256 `7a9f5c0945b176e2db023e2a9efee7a38f7444eab3832f30387abc1494031ce6`. Its 227 regular-file members comprise 225 byte-identical Git source members (`Cargo.toml.orig` matches committed `Cargo.toml`) and two Cargo-generated files (`Cargo.toml`, `.cargo_vcs_info.json`). The VCS marker names exact `70bec96` and empty path-in-VCS; no `.openrig`, `.codex`, `.git`, target, environment or credentials path was found. `archive-check.json` preserves the independent member check. The author privacy script exit is separately recorded as 0.

My independent exact-HEAD, hash-guarded nextest run used the own default target, `CARGO_BUILD_JOBS=2`, and unset live-probe variables. It passed 5/5 binding publication, pending-sync renewal, retained uncertain deferral, invalidation retry, and binding recovery tests with exit 0; raw log SHA-256 `a60b0f530a74ac5ec89e9afb4cc59bba0f453e8602a2b52ce303abaa1ba14af5`. `focused-run.json` records command/environment/source hashes/times/exit. The wrapper exited, own worktree was clean, and no reviewer Cargo/rustc/nextest/linker process remained; checker was notified and the lane released.

Residual scope: no live Discord/production-service probe, no independent full suite or release build, no direct structured-log assertion for the uncertain invalidate warning, no dedicated no-notify test for binding change, and no authenticated current-head CI/review capture in this row. Any new candidate SHA requires fresh review.
