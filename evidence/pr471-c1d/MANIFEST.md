# PR471 exact-candidate author evidence

Published successor: https://forgejo.svc.echoes/lacuna/dione/pulls/471.
Original PR410 remains open and owner-linked. This packet contains existing
author raw logs and falsifiable controls; it does not contain a new build,
independent reviewer result, protected QA grade, or merge authorization.

Candidate source SHA: `c1d9692b6dffb216f081e3a095d86bea12cd59f0`.
Canonical main ancestor: `b724e148f7977e21d7a166a44e9ae405f63af098`.
Original PR410 ancestor: `7bbf079383660d4f789b05ffd96b44d1f88c4c79`.
Local branch `repair/pr410-composed` and the clean dependency trial checkout
both pointed at this exact SHA at packet creation. The source-byte allowlist
`c1d9692-allowlist.sha256` covers 23 product paths and itself has SHA-256
`0c238e884c429e1c7438213201fe27568d187f97a7bdfcabfafbf2d68a3cb115`.

Each raw gate is paired with its exact-head command/environment record and
exit record where present. `SHA256SUMS` hashes every included file. Summary:

| Gate/control | Result | Raw SHA-256 |
| --- | --- | --- |
| Signed JWT/JWK and local HTTPS fixtures | 10/10 pass | `0b0a45ec58c91b829d19db1e31fefbe78eac810b9b40b64bb8a472faf7b0488b` |
| Default strict Clippy | exit 0 | `658990b06f93f15fcffa6f082526b945c62d094f58357980165b53c7355e00de` |
| Full default Nextest | 1554/1554 pass, 1 skip | `d8e2647f0cf583f1b1498b1a89d14f1e2ba73695eafdbd75a1852a5451707a18` |
| Feature strict Clippy | exit 0 | `f67db3048046023d46cc7bca11d74e48e2b0b46f3037a129984292a99e8c88a0` |
| Full feature Nextest | 1566/1566 pass, 1 skip | `0b6475ec3be92caa5ab47876d4bc054c2d4463a11edad2c52a046265cf2d0f44` |
| Production oneshot | 4/4 pass | `0ff6712d823348207895520ff9ad4c3c60dbf216f6ec68075e17c5839d9e7f00` |
| Rust 1.98 all-target check | exit 0 | `18d96a5c6c27f0857614e5cc674331e5b8038b0aff21df9967bab9a98b8dd497` |
| Release build | exit 0 | `3183cccc38c6d854060acc495c33fa7959a363697e49fc5ab98d473d02331540` |
| Locked package | exit 0 | `5969d97488123475e8b2abd8451477cbf2590a55cdd596e142fa7fdbb457319c` |
| Package privacy | exit 0, empty raw output | `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855` |
| Pinned deny | exit 0; advisories, bans, licenses, sources OK | `e2add2bd35817ce8444df69daa90c4cdd80534e1323edddba41316c613ecf106` |
| Missing accepted-task wait mutant | intentional post-acceptance red, exit 100 | `ccc9217a0a132e5c35485e2f9ae04586747b722c39d80339669b695e87c43c36` |
| Restored shutdown wait on ancestor 5794026 | green 1/1 | `e60032290e0a39c9a1c136dbb2db2a53a898e3bad6ca21338e8da41687ece3b9` |

The local package archive SHA-256 is
`a0611998af66423b0632d11248ca837c4b5c37b55fd96c8d50eb4cae1d70bde1`;
`c1d9692-package-info.txt` records exact VCS SHA and five archive/worktree
source-byte comparisons. The archive itself is omitted to keep this packet
small. The pinned deny output retains duplicate-version and inherited yanked
`yoke-derive` 0.8.3 warnings; it does not establish advisory DB freshness.
The shutdown mutant and green logs are historical source SHAs with identical
production `src/mcp/server.rs` bytes through `c1d9692`; the named test also
passed in the exact-candidate full suites. The first invalid pre-acceptance
socket-fixture red is documented in `behavior-evidence-c1d9692.md` and is
not presented as the intentional red.

The selected raw logs and command records were scanned for PEM private-key
blocks, Authorization headers, token-like values, and secret assignments;
none were found. They retain local build paths and fixture names as raw
provenance. No private configuration, `.openrig` runtime state, production
credentials, or source tree is included.
