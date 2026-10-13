# Pre-send contract standards

Pipeline and construct-validation errors now carry exhaustive typed kinds.
Known hook context uses HookName; invalid input preserves its original spelling.
Existing validation rules, literal messages, hook ordering, and policy remain.

Sink failures preserve the concrete returned SinkError or an explicit panic
classification. Aggregates retain each failure without inventing one primary
cause. Seven non-exhaustive attributes are removed while private validated
fields remain private. Public contracts have documentation and a module-level
missing-docs warning. Version 0.73.0 reflects the public API changes.

Native Linux formatting, feature Clippy with warnings denied, and 353 focused
Nextest tests passed on this checkout's exclusive target. Rustdoc completed with
seven inherited warnings outside pre_send: six private CONFIG_WRITER links and
one unescaped channels table spelling in dione-send. These remain assigned to
the final documentation unit; no warning-free rustdoc result is claimed.

Independent local source and release-metadata review found no actionable
findings. Reclassifying a returned sink error as a panic made the exact
fail-closed regression fail its preserved-message assertion; restoring the
original bytes made the test pass.

The complete signed-head gate remains pending. Local review is not official
Forgejo approval. No deployment or live host acceptance was performed.
