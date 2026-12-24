<!-- Copied from lacuna/cardputer-periapsis, bridge/tests/contract/, at commit 327402f8 (develop).
The scripts are unchanged; change them there and copy them again. Dione replays them in
src/periapsis/contract_tests.rs, so `../contract.rs` below is that repository's file. A script's
`waits_for` is that repository's note and Dione's replay ignores it. -->

# Voice endpoint scripts

Each file is one exchange under `docs/voice-endpoint.md` in `lacuna/periapsis`. A bridge and an endpoint can each replay
the same file against their own code. `../contract.rs` replays them against the bridge. When you copy them to another
repository, name the commit that you copied.

A replayer does the steps that its own side does not control, and checks the steps that it does. It also checks `spoken`,
the replies that started to play, in order.

| Step | Meaning |
|---|---|
| `link` `opens` | The bridge connects with the right token. `hello` and `ready` pass for the body `test-body` |
| `link` `drops` | The connection ends without a warning |
| `person` `says` | The person holds the key, says this, and releases. It interrupts a turn that is still open |
| `bridge` `sends` | A frame from the bridge. `at` is left out |
| `endpoint` `sends` | A frame from the endpoint. The `message` of an `error` is left out |
| `endpoint` `closes` | The endpoint closes the connection |
| `seat` `answers` | The construct answers this turn. `result` says whether the endpoint accepts it |
| `other_seat` `answers` | A seat that the turn was not sent to tries to answer it |
| `inbox` `fails`, `works` | From here on, the endpoint cannot, or can, pass a turn to its seat |
| `inbox` `holds the next turn` | The endpoint's inbox already has the turn that comes next, as after a resend |
| `body` `plays` | The body plays this reply to its end, or to `cut_at`, a fraction, where the person talks over it |
| `clock` | This many seconds pass |

- `c1` and `c2` stand for conversation ids. A name means the same id for the whole file.
- `endpoint` gives settings that the endpoint needs. Otherwise its defaults apply.
- `endpoint_only` marks a script about something that the bridge never sends. The bridge does not replay it.
- `waits_for` says why an endpoint does not pass the script yet.
- A bridge frame just before the endpoint closes may be lost. An endpoint must not wait for it.
- Either side may send `ping` at any time. A replayer ignores it.
