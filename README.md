# PR466 — source snapshot LF correction at 0f0163d

[Existing PR466](https://forgejo.svc.echoes/lacuna/dione/pulls/466) now has exact head `0f0163dc0ca718630ce8cf830374f18e118834c0` on main `6339319299711c7b87826fb943fee0dd3b8b511d`. The [Callisto finding](https://forgejo.svc.echoes/lacuna/dione/pulls/466#issuecomment-7992) identified source-tree `.snap` files missed by the earlier LF rule.

[Author raw baseline](author/baseline-red.log) and [reproduction script](author/check-snapshot-bytes.py) show four byte mismatches among 21 tracked snapshots in a fresh `core.autocrlf=true` checkout of the prior published `9a391f6` head. The [corrective commit output](author/candidate-green.log) and [final merged-head output](author/merged-green.log) each show 21 paths and zero byte mismatches. [Author provenance](author/manifest.md), [release hygiene output](author/release-hygiene.log), and the [exact current-main diff](current-main.diff) record the scope and commands.

Independent [correctness](correctness/source-review.md) and [contracts](contracts/source-review.md) source reviews passed; contracts independently reproduced the red and green fresh-checkout behavior. The [checker verdict](checker/scoped-construct.md) passes this source/checkout correction only. These reports were authored before the non-force branch update; the source SHA is unchanged and the published PR/branch were authenticated afterward.

The separate old-head Forgejo Tests run 302/job 4153 failed an attention fixture timeout. Current-head Forgejo CI and final house/human review remain open. No Rust test or merge is claimed by this checkout evidence. **DO NOT MERGE.**
