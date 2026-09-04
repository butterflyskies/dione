# Teams process-lifetime diagnosis — 2026-09-04

## Scope

This receipt covers local process lifetime only. It does not claim Azure Bot,
Microsoft Teams, public tunnel, deployment, or correlated-reply success. No live
Teams canary was run.

## Third-attempt finding

The third live launcher attempt did not start the Dione candidate. The operator
transcript contains only the hidden credential prompt and the successful
`devtunnel user show` line before the launcher returned. Afterward,
`/srv/janus-seat/state/teams-resident-live-proof/` contained neither candidate
nor tunnel logs or PID receipts. The launcher creates all four only after it
stops and verifies the incumbent transport.

Therefore no Dione or Teams runtime shutdown/cancellation path fired in the
third attempt. The launcher exited in its pre-candidate cutover section, between
the Dev Tunnel identity check and candidate-log creation. Its `ERR` cleanup then
restored the incumbent transport. The old report that the program itself stayed
open and exited was incorrect: the visible lifetime belonged to the launcher.

The old launcher did not persist step identity or the failed shell status, so
the surviving evidence cannot distinguish its three silent pre-candidate gates:
stopping the incumbent transport, reading it back as inactive, or confirming
the incumbent PID had disappeared. Another live retry is not justified merely
to recover that missing detail.

## Local listener proof

The current `teams_edge_probe` was run with dummy, non-secret identity values,
a loopback listener, and no HTTP, Azure, or Teams traffic.

- Start: `2026-09-04T03:15:50.994904367Z`
- Bound log: `2026-09-04T03:15:51.004943Z`, `127.0.0.1:43981`
- Idle observation: process and listening socket still present after 3 seconds
- Termination: deliberate `SIGTERM` at `2026-09-04T03:15:54.033567049Z`
- Wait status: `143` (signal-driven termination)
- Panic/stderr output: empty
- Local evidence directory:
  `/srv/janus-seat/state/codex/teams-lifetime-logproof.6eKG1S`

A separate pre-instrumentation run observed the same listener alive at 1, 5,
and 10 seconds, then deliberately terminated it with `SIGTERM`/143. No
spontaneous runtime exit occurred.

## Candidate instrumentation and tests

The candidate now logs:

- the exact listener address after successful bind;
- receipt of the shared cancellation token;
- normal listener completion or listener failure; and
- normal or failed completion of the top-level Teams listener task.

`teams_listener_remains_alive_idle_until_explicit_cancellation` connects to the
bound loopback listener, proves the task remains pending while idle, cancels the
explicit token, and requires clean bounded completion.

Focused validation:

- `cargo fmt --check` — pass
- `cargo test --lib teams_runtime::tests -- --nocapture` — 2 passed
- `cargo test --bin dione runtime_shutdown_tests -- --nocapture` — 1 passed
- `cargo build --bin teams_edge_probe --bin dione` — pass

## Disposition

The Teams listener is deterministic while idle and exits only after an explicit
cancellation or process signal in the local proof. Commit `59af6ca` remains a
separate bound on final Tokio runtime teardown; it is not the cause or fix for
the third launcher failure.

The next live canary remains barred until a launcher records every pre-candidate
transition and preserves its failure status. Repository review can proceed on
the frozen code candidate without access to the Janus host, credentials,
launcher runtime, or Teams-connected environment.
