# PR467 exact-candidate evidence export

This export targets candidate `9ea2204ca18e90d2cb46c385f13e83efac5506f6`
on main `6339319299711c7b87826fb943fee0dd3b8b511d`, version `0.50.0`.
The owner's [existing PR467](https://forgejo.svc.echoes/lacuna/dione/pulls/467)
has not been updated by this seat. The independent exact-head review and
checker report under `reviews/` give a **scoped technical construct PASS** for
this candidate. Owner publication, human review, authenticated Forgejo CI
status and merge remain separate.

The package archive itself is not copied into this evidence export. Its
SHA256, privacy result and independent 227-member byte inspection are in the
author and reviewer records. No live Discord service test or authenticated
exact-head Forgejo CI verdict is claimed here.

`author/pr467-final-9ea2204/` contains the current author commands, source
hashes, raw results, archive hash and a result summary. Those files show
focused failure-path probes, default and feature test suites, strict Clippy,
release, locked package and privacy, production oneshot, Rust 1.98, and pinned
cargo-deny outcomes. The repository-wide configured formatter result is an
honest exit 1 for unchanged `src/coordination.rs`; plain fmt and touched-file
configured fmt passed. The local cargo-deny advisory database date was not
emitted.

`reviews/verification/` contains the exact-head independent source review,
15/15 focused runtime run and raw log, author-evidence verification, package
archive check, metadata, allowlists and rerunnable scripts. The independent
correctness source review and checker combined verdict are also under
`reviews/`. Source-only reviews are labeled as such; the checker verdict
describes the separate runtime evidence and its limits.

`author/pr467-red-*` contains actual failure reproductions against published
`ac1220bb06d6544316b26fee75ad49ff764a98bd`. The `pr467-green-*` paths
contain corrected focused probes on the historical `6e42384` source. All
`author/*8b29193/` and `historical-reviews/` files are evidence for prior
candidate `8b29193bad535b419fe970226dc399be6696d450` on old main
`401767ddd2ffcfadbc9c5926be84dfc0e8a8ad79`. They do not approve the
new candidate. The pre-outage feature test log has no exit or test summary;
the fresh post-outage `8b29193` run is kept separately.

`manifest.json` allowlists every copied file and records original and
export SHA256 values and byte counts. Originals remain at their source
locations. Export copies only normalize local absolute paths and text line
endings. A scan rejected credential assignments, long API-key shapes,
private-key headers, email addresses, Windows user paths and residual local
home paths; no hits were found. `EXPORT_SHA256SUMS` verifies every export file
except itself.
