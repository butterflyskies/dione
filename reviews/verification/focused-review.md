# PR467 exact-head independent focused verification

Queue: `dione-pr467-9ea2204-reviewer-lane`  
PR: https://forgejo.svc.echoes/lacuna/dione/pulls/467  
Candidate: `9ea2204ca18e90d2cb46c385f13e83efac5506f6`  
Base: `6339319299711c7b87826fb943fee0dd3b8b511d`

Scoped result: PASS for the independent 15-test focused execution. This does not replace the exact-head author MSRV, release, package/privacy, deny, feature-matrix, or CI evidence.

The command was `python3 .openrig/pr467-9ea2204/run-focused.py` from this reviewer clone. Its wrapper executed `focused-command.sh` inside the clean detached reviewer worktree, guarded exact HEAD/base and four corrected-source SHA-256 values, unset `DIONE_LIVE_TEST_THREAD_ID` and `CARGO_TARGET_DIR`, set `CARGO_BUILD_JOBS=2`, and ran `cargo nextest run --locked --no-fail-fast --test-threads 2` with the recorded 15-test selection. The wrapper exit code is 0; raw nextest output says 15 run, 15 passed, 1494 skipped. It includes bind publication/recovery, persistence and lease uncertainty, live worker retry, acknowledgement sync, and public error exhaustive-match cases. After wrapper exit, a reviewer-path process scan found no remaining Cargo, rustc, linker, or nextest process. Checker was notified that the lane is released.

Raw output: `focused-raw.log` SHA-256 `f57e7559875dd089baaf9f93654b7f9145ee3656e6a3c35e60fbb4fe3bfd9114`. Command, environment, source hashes, timestamps, exit code, and raw hash are recorded in `focused-run.json`. Earlier source-only review and nine source checks are in `source-review.md` and `source-check.json`; this exact-head execution closes only the focused behavioral gap identified there.

Residual: live Discord and production service paths were excluded. The test filter exercises selected cases, not the full suite. Construct/publication verdict remains with checker/owner after remaining exact-head gates and package inspection.
