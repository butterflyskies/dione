# PR414 CAS checkout coverage assessment

Task `dione-pr414-cas-assessment`; read-only comparison of [PR414](https://forgejo.svc.echoes/lacuna/dione/pulls/414) at `5523d28e0e1da8174d6fd144d57070b3df11b953`, [PR466](https://forgejo.svc.echoes/lacuna/dione/pulls/466) local exact published correction `0f0163dc0ca718630ce8cf830374f18e118834c0`, and assigned canonical main `6339319299711c7b87826fb943fee0dd3b8b511d`. Poteto Investigation + Prove It Works + Show Me Your Work. No product checkout, PR or build was changed.

PR414 commit `6961066` adds `autocrlf_checkout_preserves_lf_text_and_newline_bearing_cas_bytes` to `tests/gaie_oracle_parity.rs`. It creates a synthetic CRLF-bearing payload whose filename is its SHA256, stages it under `tests/fixtures/gaie-v11/cas-blobs/`, verifies the **Git index bytes** remain identical, then checks checkout bytes and filename digest. PR466 changes only `.gitattributes` and README relative to main, with `/tests/fixtures/** -text` in attributes; it has no corresponding synthetic CAS test. Its prior fresh-checkout evidence verifies existing fixture and snapshot bytes, but the only committed CAS blob has **35 bytes, zero LF bytes**. The current main and PR466 `tests/gaie_oracle_parity.rs` are byte-identical and their existing CAS test checks that newline-free blob's filename digest.

The isolated `core.autocrlf=true` Git probe used Git-object attributes from the three exact heads, with `GIT_CONFIG_NOSYSTEM=1`, empty global config, no system attributes, and no inherited `GIT_*` variables. It staged the PR414-style CRLF payload, removed the working files, and ran `checkout-index --all --force`:

| Attributes | CAS index exact | CAS checkout exact | Script LF exact |
|---|---:|---:|---:|
| main633 (none) | false | true | false |
| PR414 `5523d28` | true | true | true |
| PR466 `0f0163d` | true | true | true |
| PR466 with only `/tests/fixtures/** -text` removed | false | true | true |

The index check is the discriminating behavior. Without the fixture rule, Git normalizes the CRLF-bearing CAS object **while staging it**; checkout can re-expand CRLF and appear correct, so a checkout-only comparison misses the corrupted committed object. PR466's rule prevents the issue, but its current evidence does not guard that rule against removal for future newline-bearing CAS objects. The smallest useful followup is one synthetic newline-bearing CAS staging test that asserts `git show :path` equals the original bytes, using the repository's `.gitattributes`. PR414's full test provides a starting point; no LF-policy changes or existing-fixture duplication is needed. A separate scoped handoff, final-head review and CI are required before adding it to PR466.

Raw result: `probe.log` (SHA256 `253a605b70f4417ee8cd4253b7c09e21c8e2d4bc7c9bfecccb3a5bbc5e9d926a`), script `probe.py` (SHA256 `46500ce2d13a10b5b5a059dd992ce536b4672670a2c1b91dca771d2a8bf2960e`); exit 0. Direct source SHA256: PR414 `tests/gaie_oracle_parity.rs` `abfc9737bc13204a2d4a9a9583086067c3fdbb15288c2df7da6759c203955b02`; PR466 `.gitattributes` `dbe5f18a36ad3e05792810d8b8121da9efbbcda45ea05b618bbc746955cb35ce`; main and PR466 `tests/gaie_oracle_parity.rs` both `555f69a1bb01b598de808914e7fb031ff1c77bcae746c16fdb94d5fba42564c9`. This is a local Git behavior probe, not a compiled Rust test or CI result for a new candidate. No push, merge or PR closure.
