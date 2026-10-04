# PR466 CAS index-byte exact-candidate compiled proof

Task `dione-pr466-cas-index-regression`; checker grant `qitem-20261004201058-8f9d02ad`. Existing [PR466](https://forgejo.svc.echoes/lacuna/dione/pulls/466), original [PR414](https://forgejo.svc.echoes/lacuna/dione/pulls/414). Poteto Investigation + Bug Fix + Prove It Works + Show Me Your Work.

Exact clean candidate `9f535646b83b5131d03adc705bc67ffbbf0e64ef`, parent published PR466 `0f0163dc0ca718630ce8cf830374f18e118834c0`, assigned main `6339319299711c7b87826fb943fee0dd3b8b511d`. The candidate worktree remained clean after all checks. The separate red checkout remained at the same HEAD with exactly one working-tree mutation: deletion of `/tests/fixtures/** -text` from `.gitattributes`. Both use committed test blob `0b98b791e16935e3c3234430a98f6a4bcdc354ef`; green attributes SHA256 is `dbe5f18a36ad3e05792810d8b8121da9efbbcda45ea05b618bbc746955cb35ce`, mutant attributes SHA256 `4a1a995ef9ab02ffd5e39a5e48da0c334d291ba03c9de0854744e5404ba7fb1d`.

The checker granted one two-job own-target lane. `run-gate.py` recorded exact commands, a limited environment inventory, source guards, timestamps, raw-output hashes and exit codes in `red.json`, `green.json`, `clippy.json`. It ran red and green sequentially with distinct dedicated targets under `evidence/pr466-cas-index/target/`, preventing a test binary with the red checkout's embedded `CARGO_MANIFEST_DIR` from being reused for green. Every command used `CARGO_BUILD_JOBS=2`, `--locked --offline`; no production service was accessed.

| Gate | Exact command | Result | Raw log SHA256 |
|---|---|---|---|
| Mutant red | `cargo test --locked --offline --test gaie_oracle_parity autocrlf_staging_preserves_newline_bearing_cas_bytes -- --exact --nocapture` | exit **101**; one test failed at `tests/gaie_oracle_parity.rs:86` for `Git changed CAS bytes while staging`; staged LF differs from original CRLF | `red.log` `98c0895fb346752a80b8c642de39325a12005ed583e019f6b8c837da0fd6e069` |
| Clean green | same single-test command | exit **0**; **1 passed, 0 failed**, 3 filtered | `green.log` `596f4c492b6baef54b6522b1668562d36be7f2b29ee7486b0dd8a36064e63a8c` |
| Clean strict lint | `cargo clippy --locked --offline --workspace --all-targets -- -D warnings` | exit **0** | `clippy.log` `f54b656e09787ea83c16a0d14e28425801354415ba279efe551c8a08c80193cd` |

An independent post-run verifier rehashed all three raw logs against their JSON records, checked intended red assertion and green summary, confirmed the exact same test blob and expected attributes hashes, and rechecked both worktree states. The `process-scan.log` is empty (SHA256 `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855`): no own Cargo, rustc, test or linker process remained using the dedicated target. Earlier exact-candidate formatting, diff check and release hygiene passed; independent assurance.contracts [source/Git-behavior verdict](source-review/verdict.md) is scoped PASS.

This proves the focused mutation and candidate Rust test plus strict lint. Fresh Forgejo CI, checker construct, house/human review, owner publication and merge remain open. No push or PR update was performed under this grant.
