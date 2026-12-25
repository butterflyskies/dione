# Previous-release inbox fixtures

Persisted Codex inbox files exactly as a shipped Dione release wrote them. Tests
start the current build on these bytes.

Do not hand-edit these files. Regenerate them with the recorded writer.

`tests/upgrade_0465_inbox.rs` checks the bytes by hash and runs the live
delivery worker on them, offline, in default CI. It pins what the build does
today under the decision in lacuna/dione#640, which has no adoption rules for
these records:

- While the old registration is unexpired, live delivery refuses to start and
  the inbox stays as it was. The old consumer is never promoted.
- Once it has expired, live delivery starts under a new consumer. The old
  messages stay in the inbox, undelivered. lacuna/dione#659 decides whether
  that is enough.
- A message that was delivered before the upgrade is not accepted again.

Starting the real binary on these files is not covered yet. It needs an
offline executor and belongs with lacuna/dione#657. The closed pull request
lacuna/dione#475 has a version that uses `unshare -Urn`.

## `0.46.5/`

The writer is tag `v0.46.5` (`7f9cce2db17d6d1de1a583011c581a31d9c0f98d`).

| File | Writer path | sha256 |
|------|-------------|--------|
| `live-resident.codex-inbox.json` | `DurableInbox::register_live_consumer`, the live worker's own registration | `8f1fb58cafe96ef7f68bd1a53157ccf448620627feb3098250655680065b2498` |
| `same-label-pull.codex-inbox.json` | `DurableInbox::register_consumer` with the reserved label, primary, and the maximum TTL. This is what the public `register_event_consumer` tool allowed in 0.46.5. | same as above |
| `expired-probe.codex-inbox.json` | An independent released-writer probe from lacuna/dione#472 (`original/old-writer-fixture.json`), copied unchanged | `2ff1df1f972358f44a50629aecd0427975926997ac33422be75b6f51c5fed134` |

The first two files are byte-identical. 0.46.5 stored no consumer provenance,
so its genuine live worker and a pull consumer that picked the reserved label
look the same on disk. A repair cannot tell them apart from the file alone and
has to rely on something the label can't forge.

### Regenerating the evergreen fixtures

`0.46.5/generator.patch` adds an ignored test to `src/codex.rs` at `v0.46.5`.
The test drives the shipped writer and copies the inbox it persists. It only
adds the test and does not change the queue code or the serialized schema.

```sh
git worktree add --detach ../dione-v0465 v0.46.5
cd ../dione-v0465
git apply ../dione/tests/fixtures/upgrade/0.46.5/generator.patch
mkdir -p out   # the generator copies into this directory; it does not create it
FIXTURE_OUT=$PWD/out cargo test --lib generate_upgrade_fixtures -- --ignored
```

The steps the test drives, in order:

1. Load the inbox and bind live thread `019a4b2c-0465-7000-8000-0000000c0de5`.
2. Register the consumer at `t0 = 2099-12-31T00:00:00Z`.
3. Enqueue Discord message `…001`, lease it at `t0+1s`, and acknowledge it at `t0+2s`. This leaves it in `processed_message_ids`.
4. Enqueue `…002` and `…003`, then lease `…002` at `t0+3s` for one hour. That lease belongs to a predecessor process that is now gone.

Registration, leasing, and acknowledgement go through the writer's own
`DurableInbox` methods, which take `now` as a parameter. Pinning `t0` keeps
the reservation unexpired until 2100. Without that, the fixture would stop
showing an unexpired reservation 24 hours after it was generated. The public
queue API has no clock seam, so the tests cannot move time instead.

### The probe fixture has expired

Its consumer reservation expired at `2026-10-06T23:21:56.916957055Z`, so the
current build drops that consumer and registers a fresh live one. The pending
entries stay assigned to the expired consumer. That makes it the fixture for
an upgrade after the 24 hours, and an independent cross-check of the writer's
output.

The probe and `live-resident.codex-inbox.json` have the same schema: the same
top-level keys in the same order, the same consumer keys (no `kind`), and the
same entry keys. The values differ:

- The probe's payloads have no `chat_id`.
- The probe's `processed_message_ids` is empty. The generated fixture acknowledged one message first.
- The ids, timestamps, and thread differ.
