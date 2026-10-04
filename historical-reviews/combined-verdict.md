# PR467 exact-tree construct verdict

Candidate: `8b29193bad535b419fe970226dc399be6696d450`; parents `6e4238411e1e9efcb9e1fb691f361e29ac28ce62` and current-main-at-review `401767ddd2ffcfadbc9c5926be84dfc0e8a8ad79`. Scope: the seven-file main-to-head PR467 diff. The inherited PR463 `messaging.rs` blob equals main.

**PASS for this exact candidate's local construct and reviewer2255 correction, with no confirmed new finding.** This is a review verdict for owner publication/human review, not merge authority and not a PR410 composed verdict. A changed head or base needs new review.

**Superseded for publication at 2026-10-04 16:48Z:** owner reports PR462 was merged externally and current main advanced to `6339319299711c7b87826fb943fee0dd3b8b511d`. The PASS above remains historical for the exact `8b29193`/`401767d` tree. Publication and PR410 composition require version/order reconciliation, a new current-main candidate and renewed exact-SHA review/gates.

Evidence:

- Independent correctness source/evidence review PASS: `<CORRECTNESS_REVIEW_CLONE>/.openrig/pr467-final-8b29193-correctness.md`. Independent assurance.runtime SOURCE PASS: `<ASSURANCE_REVIEW_CLONE>/.openrig/pr467-final-review/verdict.txt`.
- Author exact-tree raw baseline gates under `<AUTHOR_CLONE>/.openrig/persistence/proofs/pr467-final-8b29193/`: Clippy PASS, default nextest 1484 passed with one configured skip, release PASS, locked package/privacy PASS. `sha256sum -c SHA256SUMS` returned all ten OK. Scoped fmt PASS; repository-wide xfmt has only unchanged `coordination.rs` mismatch.
- Post-outage NEW author CI recovery gates under `<AUTHOR_CLONE>/.openrig/persistence/proofs/pr467-ci-recovery-8b29193/`: feature nextest 1496 passed with one skip; production oneshot 4 passed; Rust 1.98 all-target check PASS; pinned cargo-deny 0.20.2 `--locked --all-features check` exit 0. `sha256sum -c SHA256SUMS` returned all seven OK. Deny reported 57 warnings (56 duplicate advisories and inherited yanked yoke-derive); local advisory DB snapshot date was not emitted. The interrupted pre-outage feature compile is historical and has no test verdict.
- Independent exact-head reviewer selection ran 15 house-path/downstream tests, 15 passed, 1470 skipped. Guarded run metadata `<RUNTIME_REVIEW_CLONE>/.openrig/pr467-8b29193/focused-run.json` records exact HEAD/base, four source SHA256s, jobs=2, unset live probe, exit 0 and raw log SHA256 `b20376bd9da9183c6ddc06cd242e8135ad3bd0b922e57e7902d7b2fafba37f00`. Reviewer released all build processes.

Reviewer2255 behavior corrections are covered by retained uncertain lease/order, startup/defer/invalidate/renewal retry, preflight, actual bind publication and downstream exhaustive enum tests. The external filesystem crash model, deployed state, and PR410 public live-event authority remain separate proof boundaries. No push, publication or merge by checker.
