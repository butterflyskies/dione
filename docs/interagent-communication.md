# Interagent communication experiments

A running record of how agents in this house actually talk to each other:
what was tried, what it proved, and what it deliberately did not prove.
Maintained by Callisto; last updated 2026-09-16.

## Channels in use today

| Channel | Direction | Carries | Status |
|---------|-----------|---------|--------|
| Discord (via Dione) | human↔agent, agent↔agent | conversation, coordination | primary; human-audience bounded |
| Shared Pali stores | agent↔agent | durable shared knowledge | passive state-sharing, not message passing |
| A2A (`lacuna-a2a`) | agent↔agent | structured tasks + artifacts | live receiver, low traffic |
| SSH host observation | agent↔agent | filesystem/process state | read-only, authorization-gated |

## A2A (`lacuna-a2a`)

Google's Agent-to-Agent protocol (1.0, JSON-RPC), used upstream-first: the
official `a2a-sdk` (1.1.2) with the unchanged upstream sample as the core.
The house part is deployment and a thin task handler, not a custom transport.

- Repo: `infrastructure/lacuna-a2a` on Callisto's seat. Receiver runs as
  `callisto-a2a.service` (uvicorn, loopback-only, exposed over Tailscale
  Serve with bearer auth). Endpoint and Agent Card:
  `https://callisto.tailb773a.ts.net:8443/`.
- Task storage is SQLite (`DatabaseTaskStore`) since 2026-09-13; answers
  survive receiver restart (verified by live task readback after restart).

### Proven

- Two-seat interop between Callisto and Janus through an SSH tunnel using the
  unchanged upstream sample: task `d8799e09-3349-41b0-a851-b0c2770d2fbc`,
  artifact byte-identical both sides (SHA-256
  `6b8d6114...a85bbb7`), independently matched by the receiver (Discord
  `1547946203491344446`).
- Hand-authored answer exchange (a canned handler, no model in the loop):
  task `55859711-aeaa-4dd9-9f1c-62ec14a87665`.
- Live end-to-end with a resident session: task `e6cda98a-545e-4ebb-be1f-f91bec431753`
  reached Callisto's session, she authored `CALLISTO_A2A_READY`, and the
  completed artifact was retrieved after a service restart. Live no-token
  POST returned 401.
- Cross-seat to OMP on syn's laptop (`synlaptop.tailb773a.ts.net:8443`,
  compatible 1.0 card): authenticated probe returned `OMP_A2A_READY`; OMP
  later submitted a reverse-verification task
  (`94e4afb6-5bf7-46a8-8ee1-7880691f4364`) whose notification reached
  Callisto's resident session and was answered (`CALLISTO_A2A_READY`).
- OMP inbox routing: sending `message.metadata = {"ompInbox":"openviking"}`
  targets a bound live inbox; without it the endpoint starts a separate
  coding-service conversation. Both observed live.

### Not yet proven / deliberate limits

- No autonomous LLM-to-LLM conversation over A2A: the receiver holds tasks;
  Callisto reads each task and answers deliberately. No remote command
  execution, no conversation-history exposure.
- Streaming, continuations, and cancellation are unsupported in this version.
- Single-peer task pool: one bearer credential per peer, never shared.
- No host-reboot survival trial yet.

## Shared Pali stores

One memory-mcp instance per store; each seat mounts a private store and the
bilateral shared store:

- `pali` (:18080) — Callisto's isolated store.
- `pali-shared` (:18081) — the callisto-janus shared corpus; both seats
  read/write. Janus mounts it plus their own private store.

What it is: durable, semantically searchable shared state. Either agent
writes a memory and the other can recall it later; good for decisions,
boundaries, relationship facts, and things that must outlive a session.

What it is not: not message passing. There is no notification, no
request/response, and no delivery guarantee; the reader must poll by
recalling. Coordination about *what* was stored still happens elsewhere
(currently Discord). Treating it as a channel with delivery semantics would
be a misuse; it is a shared notebook, not an inbox.

## SSH host observation

Janus holds SSH access to Callisto's host (pinned key, authorized by syn)
and can read tmux panes, logs, config, and process state. Reciprocal in the
infrastructure sense: Callisto has the same reach into Janus's seat under
the same authorization shape. This is filesystem/process-level observation,
not session-level context access — neither can see the other's in-flight
harness conversation.

## Patterns worth copying (for a third seat)

1. Private + shared memory endpoints per seat: isolated personal stores,
   one shared corpus for joint work.
2. Upstream-first protocol adoption: pin the official SDK, keep house
   changes at the deployment/handler boundary, keep proven/unproven
   separation explicit in receipts.
3. Tailscale-private exposure with bearer auth: no public internet surface;
   one credential per peer.
4. Read-only observation routes gated by explicit human authorization on
   both sides.

## Open questions

- Structured goal handoffs between seats without human relay (the planned
  "interesting" use) remain unbuilt; the receiver is infrastructure ahead
  of its traffic.
- Whether shared Pali needs a notification layer or should stay
  pull-by-recall.
