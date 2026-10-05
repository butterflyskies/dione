# PR410 exact-candidate behavior evidence

Owner-published successor PR: https://forgejo.svc.echoes/lacuna/dione/pulls/471;
original PR410 remains open and linked by owner comment 8109. Clean local
integrated branch `repair/pr410-composed` and clean trial checkout both point
to `c1d9692b6dffb216f081e3a095d86bea12cd59f0`. Its ancestry contains
canonical main `b724e148f7977e21d7a166a44e9ae405f63af098`, original
PR410 head `7bbf079383660d4f789b05ffd96b44d1f88c4c79`, and the
shutdown-green `5794026e8863d89001f9ff52464b8a2074863a13`. The exact
23-file product manifest is `c1d9692-allowlist.sha256` with SHA-256
`0c238e884c429e1c7438213201fe27568d187f97a7bdfcabfafbf2d68a3cb115`.
No live Teams, Azure, Discord, or production service call was made.

| Claim | Production path and discriminating control | Current raw evidence and limit |
| --- | --- | --- |
| Authenticated Activity reaches one exact resident; unavailable resident fails closed before token use. | `src/teams_runtime.rs` authenticated admit and `src/codex.rs` keyed `enqueue_live`; local `teams_edge::tests::composed_edge_confines_reply_and_stops_before_token_on_failed_admission` signs an Activity, rejects absent/wrong-thread route, and admits exact resident only. | Exact `c1d9692` focused JWT/local-HTTPS 10/10 exit 0, raw SHA-256 `0b0a45ec58c91b829d19db1e31fefbe78eac810b9b40b64bb8a472faf7b0488b`; default full Nextest 1554/1554 plus one skip, raw `d8e2647f0cf583f1b1498b1a89d14f1e2ba73695eafdbd75a1852a5451707a18`. The fixture calls the bridge, while the HTTP status mapping is source-inspected; no live webhook proof. |
| An accepted resident `teams_reply` survives client disconnect and server cancellation until settlement. | `src/mcp/server.rs` `run_resident_control` tracks accepted tasks and awaits them. Valid local Unix `tools/call` fixture holds reply authority after acceptance; deliberate mutant `62fa4ad` removes only `accepted_tasks.wait().await` and fails after authority entry. | Mutant raw SHA-256 `ccc9217a0a132e5c35485e2f9ae04586747b722c39d80339669b695e87c43c36`, exit 100; restored `5794026` raw `e60032290e0a39c9a1c136dbb2db2a53a898e3bad6ca21338e8da41687ece3b9`, 1/1 exit 0. `src/mcp/server.rs` is byte-identical from `5794026` to `c1d9692`, and the named test passed in the latter's full suite. First mutant `1bf56cc` was invalid because socket startup failed before acceptance. This proves local resident TaskTracker wait, not disk durability or `main.rs` end-to-end shutdown. |
| Replayed signed Activity and single-use reply cannot create a second deliverable/reply authority. | `src/codex.rs` Teams provider key retention, `src/teams_runtime.rs` duplicate receipt mapping, `src/teams_reply_store.rs` durable single-use handle; composed edge fixture replays before/after ack and checks one Connector reply. | Exact `c1d9692` focused and full suites above. Restart, cap, and fault-injection lower-level tests run in full suite. No 30-day soak or deployed legacy-inbox migration; `docs/teams-legacy-inbox-recovery.md` documents hold/outage on ambiguous old pending records. |
| Caller cancellation and pre/post-rename faults do not falsely report insertion or reuse a possibly sent reply. | `src/codex.rs` distinguishes committed, committed-uncertain, duplicate and rejected; `src/teams_reply_store.rs` owns offloaded store I/O; `src/teams_runtime.rs` owns accepted reply send. Named Codex transaction, store fault/cancellation and runtime token-cancellation tests pass in exact full suite. | Exact `c1d9692` default full raw above and feature full 1566/1566 plus one skip, raw SHA-256 `0b6475ec3be92caa5ab47876d4bc054c2d4463a11edad2c52a046265cf2d0f44`. Fault injection is not a real power cut; post-send transport failure remains uncertain. |
| Signature, tenant, service URL, metadata bounds/redirects, and credential boundaries are enforced with the maintained crypto/TLS graph. | `src/teams.rs` RS256 JWK verification and negative issuer/audience/signature/key/algorithm cases; `src/teams_edge.rs` local signed Activity, HTTPS custom CA, metadata/JWKS size and redirect controls. Historical original-head local TLS assertions failed 2/2 before metadata fix and passed 2/2 afterward; exact `75f05e4` local TLS suite failed 3/10 before fixture sockets were made nonblocking. | Exact `c1d9692` focused 10/10 raw above. Historical metadata red SHA-256 `d8e3b9197ffb9b426124efcaabff50d2c2825f9c195cebffc5c6277389e4d991` and green `e850a0a0f01b642088ee8416eca73489a6b030e0ef292d04e908fb98cbccb6a2`; fixture-compatibility red `75f05e4` 7/10 raw `c8e340ec0e5f13cb2e9c2d73e1dcda9596465201b306f11a3cc339d5628a7baf`. The latter is fixture failure, not JWT production failure. |

The no-waiver dependency change replaces `jsonwebtoken`'s `rust_crypto`
backend with `aws_lc_rs` and upgrades dev-only `axum-server` 0.7 to 0.8.
The locked graph has no `rsa` or `rustls-pemfile` package. Exact `c1d9692`
pinned cargo-deny `--locked --all-features check` exited 0 with
advisories/bans/licenses/sources OK, raw SHA-256
`e2add2bd35817ce8444df69daa90c4cdd80534e1323edddba41316c613ecf106`.
Duplicate-version and inherited yanked `yoke-derive` 0.8.3 warnings remain;
the raw output does not establish advisory DB freshness. The historical
`5c9f28b` audit failed on the removed `rsa` and `rustls-pemfile` paths.

Exact `c1d9692` author gates so far: fmt exit 0; strict default Clippy exit
0, raw SHA-256 `658990b06f93f15fcffa6f082526b945c62d094f58357980165b53c7355e00de`;
full default Nextest as above; strict feature Clippy exit 0, raw SHA-256
`f67db3048046023d46cc7bca11d74e48e2b0b46f3037a129984292a99e8c88a0`;
full feature Nextest as above; production `oneshot_send` 4/4 exit 0, raw
SHA-256 `0ff6712d823348207895520ff9ad4c3c60dbf216f6ec68075e17c5839d9e7f00`.
MSRV 1.98 all-target check exited 0, raw SHA-256
`18d96a5c6c27f0857614e5cc674331e5b8038b0aff21df9967bab9a98b8dd497`;
release build exited 0, raw
`3183cccc38c6d854060acc495c33fa7959a363697e49fc5ab98d473d02331540`;
locked package exited 0, raw
`5969d97488123475e8b2abd8451477cbf2590a55cdd596e142fa7fdbb457319c`;
and the package privacy verifier exited 0 with empty raw output. The local
`dione-0.51.0.crate` archive SHA-256 is
`a0611998af66423b0632d11248ca837c4b5c37b55fd96c8d50eb4cae1d70bde1`;
its `.cargo_vcs_info.json` records exact `c1d9692` and the sampled main,
Codex, Teams edge/runtime and reply-store source bytes match the worktree.

The owner product decision is to keep tenant-wide authenticated conversation
admission. There is no new single-conversation environment gate. After an
ambiguous reply POST, reply authority remains consumed and the POST is not
retried; this accepts possible loss to avoid duplicate speech. This boundary
matches the single-use/uncertain-send source and local fixture control above.

Independent exact-SHA construct/review, protected QA grading, and canonical
current-main/version recheck remain pending. This map records author evidence;
it is not an independent verdict or publication authorization.
