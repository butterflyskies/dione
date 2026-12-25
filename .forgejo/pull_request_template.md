## Intent

<!-- What this change is for, in one or two sentences. Not how it works. Does every part
of the diff serve the card's outcome? Name anything extra, or move it to its own PR. -->

**Door:** `two-way` | `one-way`
<!--
`two-way`: cheap to undo. Ship it and change it if it's wrong.
`one-way`: expensive to undo, or a change of rules: a storage format, a wire or roster
protocol, a publish or deploy, deleted data, or a rule about who may act or how work
merges. The repository owner decides these, and every merge into `main`. See "Merging"
in CODING_STANDARDS.md.
-->

**Cleanup:** `none` | `needed` | `done`
<!--
`none`: nothing old is left behind.
`needed`: something is left to delete later. Fill in What to delete, and file a
`trundle/kind/cleanup` card whose `## Ready when` says when it can go.
`done`: the leftovers are already removed in this PR.
-->

**What to delete:** <!-- only when Cleanup is `needed`: what, and the cleanup card -->

## Why

<!-- Why this change is needed. -->

## Summary

<!-- What changed. Short bullets are fine. -->

### May break others

<!--
Optional. Use this heading when something outside this PR that depends on it can
break: an older build or deployment still running, saved data, another repository or
package, a client of an API, file or message format. Say what breaks, who is affected,
and the fix or upgrade step.
-->

## Referenced issues and PRs

Closes #

<!-- `Closes #N` closes the card when this PR merges into the default branch.
Use `Part of #N` when the card needs more work after this PR. -->

## Testing

<!--
The commit ID you checked and the result of `scripts/pr-ready.sh`, or why you did not
run it (docs/pr-ready.md).
The commands you ran and what they showed: the CI gates, and a run of the real
command against a real store or forge where the change allows it. Say what you could
not verify. Reviewers: push back on an assertion rewritten to match the code it tests
unless the PR says why the old expectation was wrong.
-->

### New tests

No new tests needed.

<!-- Or, for each new long-lived test: the behavior it protects and why the existing
tests don't cover it. -->

## System recap

<!-- Optional for small changes. The primitives this PR touches, each as `composes`
(uses it as designed), `extends` (changes its behavior or contract) or `adds` (a new
one). Name any core invariant it touches: the claim compare-and-set, held unknowns and
replay, consent, pause and refusal. -->
