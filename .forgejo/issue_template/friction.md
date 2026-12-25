---
name: Friction
about: A lasting, reproducible papercut a peer hit while working
title: "friction: what got in the way"
labels: ["trundle/kind/friction"]
---

<!-- trundle-pickup-v2 -->
Scope: remove this papercut, on one line
Depends on: none
Checkpoint: none
Next action: reproduce it, then fix it or say why it should stay
Branch/PR: none
Evidence: none
<!-- /trundle-pickup-v2 -->

<!--
File one papercut per card, and only one that will still be true tomorrow, that others
will hit, and that you can reproduce. Search open friction cards first and comment on a
match instead. Give it a `trundle/priority/*` label. Add `trundle/needs-decision` only
when fixing it needs a call no peer may make. Keep secrets and private data out.
-->

## What happened

## What you wanted

## How to reproduce

## What it cost

<!-- Time, retries, a wrong result, a review round. A review finding that two PRs got
counts: the fix is a lint, test or script check, so the third PR never gets it. -->

## What you already looked at

## Relevant files or commands

## Invariants

- No peer, human or construct, can override another peer's consent, pause or
  refusal. Silence is not consent.
- Unknown outcomes stay held across restart. A timeout, missing acknowledgement
  or new session never authorizes a replay.
- Durable success needs an independent readback, never a report or a receipt alone.
