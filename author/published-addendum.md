# PR468 exact d85 publication addendum

PR: https://forgejo.svc.echoes/lacuna/dione/pulls/468

At 2026-10-04 17:11 UTC, dev.owner reported that an authenticated Forgejo reread of the existing PR and branch both matched `d85d8b52449dd0d6e12b7c0661c431bfc42db348` after a non-force update; main remained `6339319299711c7b87826fb943fee0dd3b8b511d`. The authenticated observation is the owner's report, not a network request or a new independent verification by this seat.

The published SHA matches this seat's clean local merge candidate exactly. See `handoff.md` for parents, tree, bounded diff, raw logs, command exits and SHA256s. Current-main-to-head paths are `.github/workflows/build.yml` and `tests/public_package.rs` only. This addendum does not change the source evidence or assert a new test result.

The owner later captured authenticated exact-`d85d8b5` Forgejo status in `<local-workspace>/dione-refactor/.openrig/ci/pr468-current-status.json` (SHA256 `1192e8b64b5c88653b3b30d81bc3fafd6fa79c2bf61984452daef9b8540524ae`). Its aggregate is **success**: run310 Formatting, Clippy, Tests, Public package boundary, Rust 1.98 MSRV and Dependency audit succeeded; Annotated release tag was skipped on the pull request; separate run311 Release Hygiene succeeded. The artifact records Tests as `/lacuna/dione/actions/runs/310/jobs/2`, updated 2026-10-04 17:17:17 UTC. It also records outstanding `lain-construct` review request id2259 with state `REQUEST_REVIEW`; checker exact-head construct verdict and house review remain pending.

Previous Tests run296/job4128 failed on the two-second attention fixture deadline. The old-head merged-tree focused test passed 10/10 locally under a checker grant. Neither the focused passes nor successful new full run identifies the cause of the old timeout; the historical failure remains part of the evidence. This seat made no PR468 source change after d85 and did not merge to main.
