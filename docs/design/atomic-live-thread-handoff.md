# Atomic live-thread handoff

Issue: <https://forgejo.svc.echoes/lacuna/dione/issues/345>

## Status quo

Codex queue enqueue and live-thread binding serialize through the same queue
mutex and persistence transaction, but `bind_codex_thread` can replace the
binding without checking the expected predecessor or old-thread backlog. A
stale resident can therefore reverse a promotion, and a drain check performed
outside the bind transaction has an admission race.

## Required outcome

Dione exposes one typed, persisted compare-and-swap handoff that, under the
same queue lock used by enqueue, verifies the expected old thread, rejects any
queued or leased old-thread event, and switches future admission to the new
thread. Ordinary binding cannot replace a different live thread.

## Requirements

1. Preserve initial binding and idempotent rebinding to the same thread.
2. Reject an ordinary bind that would replace a different live thread;
   rollover must use the handoff operation.
3. Validate distinct `expected_old_thread` and `new_thread` identities.
4. Under one queue mutex and one persistence transaction, compare the current
   binding with `expected_old_thread`, require zero entries stamped for that
   old thread (leased or unleased), switch to `new_thread`, and advance a
   monotonic binding generation.
5. Return a receipt containing old thread, new thread, generation, and the
   observed zero pending/leased counts. Do not claim resident promotion.
6. A stale second handoff or stale ordinary bind cannot restore the old thread
   after promotion.
7. An event admitted before the handoff transaction makes it fail; an event
   admitted after success is stamped for the new thread.
8. Existing queue files remain readable with a default binding generation.

## Acceptance probes

- Initial bind and same-thread bind pass; direct cross-thread bind fails.
- Expected-old mismatch and equal-thread handoff fail without changing state.
- Handoff fails for both unleased and leased old-thread entries.
- A drained handoff persists the new thread and incremented generation.
- Post-handoff enqueue is deliverable only to the new thread.
- A stale old-thread bind and stale handoff both fail after promotion.
- Existing Codex queue tests, formatting, Clippy, and focused tests pass on the
  exact candidate head.
- Independent exact-head review reports zero confirmed findings before merge.

## Stop conditions and non-goals

Stop if the implementation requires moving or replaying queued events,
modifying the resident promoter, restarting a live service, or changing generic
consumer ownership. Starting or seeding a successor, promotion journaling,
rollback, live canary, Cingulate gating, and self-delete are separate work.

No deployment is authorized by this design.
