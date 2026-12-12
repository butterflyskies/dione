# Voice transport decision

Card [#854](https://forgejo.svc.echoes/lacuna/dione/issues/854), part of epic [#853](https://forgejo.svc.echoes/lacuna/dione/issues/853).

Status: decided 2026-12-07. Dione uses the patched songbird fork. One-on-one calls are proven live; calls with three or more people wait until they come up.

## The question

Discord has required DAVE end-to-end encryption on voice since 2026-03-01. The planned Dione voice module needs a transport that can join a DAVE call, decode what members say, and send audio. songbird 0.6.1 claims to do this, but its DAVE receive path is broken upstream:

- [serenity-rs/songbird#310](https://github.com/serenity-rs/songbird/issues/310), open. Receive stalls after an MLS transition. Send stalls before the session is ready. One member's audio fails to decrypt after an MLS Append commit.
- [#314](https://github.com/serenity-rs/songbird/pull/314), closed unmerged. Fixes the RTP extension header offset and MAC alignment on receive.
- [#322](https://github.com/serenity-rs/songbird/pull/322), open. Bounds checks on the receive payload.
- [#323](https://github.com/serenity-rs/songbird/pull/323), open. Lost or stuttering audio at the start of received speech.
- [#319](https://github.com/serenity-rs/songbird/pull/319), open. Moves `davey` to 0.2.0.

Two options exist. This note records which one the receipts support.

1. **Patched songbird fork.** Keep songbird and carry the four PRs ourselves.
2. **Thin transport on `davey`.** Write a small voice transport in Dione and use `davey` for DAVE directly. An earlier Python sidecar already showed that `davey` through discord.py works.

## The fork

- Repository: <https://forgejo.svc.echoes/lacuna/songbird>. Reading it needs a Forgejo sign-in.
- Branch: `dione/dave-receive`, based on upstream `current` at `957e17fc` (v0.6.1).
- Pinned rev: `9e788e642800ff43bfd8fb6084e242d9b2d77cbd`. `tools/voice-probe/Cargo.toml` pins this exact rev.

### What went in

| PR | How | Notes |
|----|-----|-------|
| #314 | Merged | No conflict. |
| #322 | Merged | No conflict, including the `ssrc_state.rs` edits #314 also touches. |
| #323 | Merged | Conflict in `src/driver/tasks/udp_rx/mod.rs`, resolved by hand. See below. |
| #319 | Top commit cherry-picked | The PR branch carries the whole serenity-next history. Only `24598621`, the davey bump, is taken. See below. |

Resolution of #323. #314 rewrites the DAVE decrypt block, and #323 edits the old block. The fork keeps #314's decrypt and re-applies three #323 behaviours on top of it:

- A packet that holds only RTP padding is marked skipped in the playout buffer. #314 no longer builds the `body` slice #323 measured, so the test is now `payload_len - (rtp_body_start + rtp_body_tail) == 0`.
- A DAVE frame from an SSRC with no known user is held for up to one second and processed again when the `Speaking` event names the user.
- The held copy is taken before transport decryption, so a replay starts from the packet as received.

The merge also fixes a #323 test helper that did not set the two `StoredPacket` fields #314 adds.

Resolution of #319. The commit's `Cargo.toml` context assumes dependency bumps from #316 that `current` lacks, so only `davey = "0.2"` is applied. Its change to `udp_rx/mod.rs` renames a `davey` error variant in the old decrypt block. That block no longer matches on variants after #314 and #323, so the hunk is dropped. The changes to `mixer/mod.rs` (stop sending until `can_encrypt()`) and `ws.rs` applied cleanly.

### Fork-only changes

Four changes exist only in the fork. The first is a fix; the other three let the probe see failures that stock songbird hides:

- The fork applies DAVE transition 0 as soon as a welcome or commit carries it. Discord uses transition 0 when the group forms, as in a one-on-one call, and sends no execute message for it. Stock songbird waits for one, so the session never becomes ready and every frame is dropped in both directions. Found and fixed on 2026-12-07: before the fix a one-on-one call never became ready; after it, DAVE was ready in 816 ms, 1426 frames were decoded with no errors, and the listener heard the clip.

- The fork logs every DAVE decrypt failure and every dropped frame at `debug`. #314 had removed the failure paths' logging entirely.
- The fork restores the Opus decode `error!` and `warn!` lines that #314 deleted.
- The fork emits two events on target `songbird::dave`. `DAVE negotiated` carries the protocol version from the session description. `DAVE state` carries `protocol_version`, `ready`, and `can_encrypt` after each DAVE gateway message. songbird has no other signal for "DAVE is ready".

### Keeping up with upstream

Decision (2026-12-12): lacuna keeps its own forks of the serenity-rs crates it needs to change, makes the changes there, and follows upstream as closely as it can. It does not depend on changes being accepted upstream. Today the only fork is songbird. A fork of serenity or twilight is made only when a change to it is needed.

- `current` is an exact copy of upstream `current`. It only ever fast-forwards.
- `dione/dave-receive` is upstream plus the changes above.
- When upstream `current` moves, fast-forward `current`, then merge `current` into `dione/dave-receive`. Never rebase or force-push `dione/dave-receive`: Dione pins commits on it by rev, and rewriting the branch would orphan them.
- When upstream gains its own version of one of the fork's changes, the merge takes upstream's version, and the tables above say so.
- After each merge, run the fork's tests and a one-on-one probe run before moving the pin in `tools/voice-probe/Cargo.toml`.
- Check upstream when a voice card starts and whenever upstream publishes a release.

### Tests

`cargo test --features receive --lib` in the fork gives 37 passed and 4 failed. The same four tests fail on unmodified `current`. Three are the `ytdl` tests, which need `yt-dlp` and network. The fourth is `tracks::state::tests::times_unchanged_while_not_ready`. The four new playout-buffer tests from #323 pass.

## Where the probe lives

The probe is the crate `tools/voice-probe`. It has its own `[workspace]` and its own `Cargo.lock`, and it does not depend on the `dione` crate. The root `Cargo.toml` has no `voice` feature and no songbird dependency.

The fork cannot sit in the root manifest, for two reasons:

- A git dependency in the root manifest makes `cargo tree --locked` fail for anyone who cannot read the fork, even with default features. Cargo loads every dependency's source, including optional ones. The fork needs a Forgejo sign-in.
- `tests/public_package.rs` rejects git sources in the public package. The guard skips `tools/voice-probe/Cargo.toml` and nothing else.

Card #855 will put voice into `dione` itself. That card needs a way to ship the fork that the public package accepts, such as publishing the patched crate to a registry. This note does not decide that.

## Run the probe

The probe joins one voice channel, so it needs the bot token and a person in that channel.

Prerequisites:

- The channel is private. The bot has Connect and Speak there.
- Windows, Linux, or WSL. The probe builds on all three.
- Cargo can reach `forgejo.svc.echoes` with credentials, because the fork is a git dependency. Git credentials for that host are enough.
- `cmake` and a C compiler, because `libopus_sys` builds Opus from source. On Windows, the Visual Studio Build Tools bring `cmake`. Put it on `PATH`.
- At least two people. One is the authorized speaker. The other joins mid-call.

Run this from the repository root:

```sh
cargo run --release --manifest-path tools/voice-probe/Cargo.toml -- \
	--token-file "$DIONE_TOKEN_FILE" \
	--channel "$VOICE_CHANNEL_ID" \
	--authorized-user "$SPEAKER_USER_ID" \
	--joins 10 --window-secs 45 \
	--out ../dione-854-receipts
```

`--guild` is optional. When you omit it, the probe asks Discord (`GET /channels/{id}`) which guild owns the channel, and writes the answer into every receipt as `guild_id` with `guild_resolved_from_channel: true`. `$DIONE_TOKEN_FILE` is a file that holds the bot token. The probe reads it once and never prints it. `$VOICE_CHANNEL_ID` is the private test channel. `$SPEAKER_USER_ID` is the authorized speaker's Discord user ID. Repeat `--authorized-user` for more speakers. `--clip <wav>` replaces the default three 440 Hz beeps with a 16-bit PCM WAV file.

For each of the ten joins, do this while the probe prompts in its log:

1. Keep the second person out of the channel until the bot has joined. If they are still in it from the last join, they must leave before the next one starts.
2. When the log says `DAVE wait over`, speak for several seconds as the authorized user. Listen for the three beeps.
3. Have the second person join the channel after the bot, and speak.
4. Wait for the next join. The probe leaves at the end of the window, pauses for five seconds (`--pause-secs`), and joins again.

After the run, open each `join-NN.json` and set `heard_by_human` to `true` if you heard the clip, or `false` if you did not. Then run:

```sh
cargo run --release --manifest-path tools/voice-probe/Cargo.toml -- --summarize --out ../dione-854-receipts
```

That command rewrites `summary.json` and prints it. The receipts hold user IDs, so keep them out of the repository. The commands above write them next to it.

## What the probe records

The probe writes one `join-NN.json` per join and one `summary.json`. A `JoinReceipt` has these fields:

- `join_index`, `started_at`, `ended_at`, `guild_id`, `channel_id`.
- `join_error` and `join_ms`. A failed join leaves the rest empty.
- `dave.protocol_version`, the version Discord negotiated. `dave.ready_after_ms`, the time from join start to the first state with `ready` and `can_encrypt`. `dave.timeline`, every DAVE state change.
- `ssrc_user`, the SSRC to user map from speaking events.
- `speakers`, one row per user (or per unnamed SSRC): `decoded_frames`, `undecoded_frames`, `first_decoded_ms`, and `pcm_bytes`. `pcm_bytes` is `null` for users outside `--authorized-user`, which keep only frame counts.
- `errors`: `count`, `count_after_dave_ready`, `by_message`, and the first ten distinct messages. They come from songbird and `davey` warn and error events, plus each dropped DAVE frame.
- `clip_sent` and `clip_error`. `clip_sent` is true when the track played to its end.
- `mid_call_joiners`: each member who entered the channel after the bot, and whether any of their audio was decoded.
- `leave_ok`, `rejoin_ok` (join 2 onward: did this join reach DAVE ready after a leave), and `heard_by_human`, which starts as `null`.

The probe decodes audio only to count frames and bytes. It keeps no samples. It redacts the bot token from captured log text.

## Pass rule

The probe passes when all ten joins are clean. A join is clean when every item holds:

- DAVE reached ready (`dave.ready_after_ms` is set).
- An authorized user was decoded (`decoded_frames > 0`).
- The clip was sent (`clip_sent`) and heard (`heard_by_human` is `true`).
- A member who joined mid-call was decoded. A join where nobody joined mid-call does not count, because the MLS Append path went untested.
- The rejoin worked (`rejoin_ok` is not `false`) and the bot left (`leave_ok`).

`summary.json` reports `pass`, `clean_joins`, and a per-join verdict. A run with fewer than ten joins cannot pass.

Reading a failure against #310:

- Receive stall after an MLS transition. `decoded_frames` for a speaker stops growing partway through the window, after a `commit` or `execute_transition` entry in `dave.timeline`.
- Send stall before ready. `clip_sent` is `false` with `dave.ready_after_ms` set, or `dave.ready_after_ms` is `null`.
- Per-member decrypt failure after an Append commit. A `mid_call_joiners` row has `decoded: false`, and `errors.by_message` holds `DAVE decryption failed; frame dropped`.

## Decision

| | |
|---|---|
| Run date | 2026-12-07 |
| Joins run, clean joins | 10 one-on-one joins: all decoded the listener's audio with no errors, all sent the clip, and the listener heard it each time. The pass rule's mid-call joiner clause was not run (see Scope). |
| #310 modes seen | Send stall before ready and receive stall, both caused by transition 0 never being applied. Fixed in the fork (see Fork-only changes). Neither showed again after the fix. |
| Choice | Patched songbird fork |
| Reason | The one failure was a fix of a few lines in the fork. Owning a transport on `davey` would cost far more than carrying it. |

Scope. Decided 2026-12-07: the work targets one person talking to a construct, so one-on-one evidence is enough to build on. A member joining a call of three or more partway through (the MLS Append path, #310's third mode) is not tested. If it fails in use, the probe reproduces it and #889 adds a scripted joiner.

Earlier smoke runs (2026-12-06) did show a call of three working with the fork before the fix: DAVE was ready in 849 ms, and audio decoded.
