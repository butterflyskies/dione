---
name: Cleanup
about: Something left behind on purpose, to delete once a condition holds
title: "cleanup: what to delete"
labels: ["trundle/kind/cleanup"]
---

<!-- trundle-pickup-v2 -->
Scope: delete the leftover once Ready when holds, on one line
Depends on: none
Checkpoint: none
Next action: check Ready when; if it holds, delete the leftover
Branch/PR: none
Evidence: none
<!-- /trundle-pickup-v2 -->

## What to delete

<!-- Paths, labels, refs or fields, and the PR that left them. -->

## Ready when

<!-- A condition someone can check and get a yes or no, with how to check it. For
example: "no card body still holds a v1 pickup block: `labels migrate --check` exits
0 in every enrolled repository". Not "when it's safe". `ready` does not read this
section: whoever takes the card checks it first. -->

## Invariants

- No peer, human or construct, can override another peer's consent, pause or
  refusal. Silence is not consent.
- Unknown outcomes stay held across restart. A timeout, missing acknowledgement
  or new session never authorizes a replay.
- Durable success needs an independent readback, never a report or a receipt alone.
