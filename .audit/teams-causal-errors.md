# Teams causal errors

This unit preserves concrete causes across authentication, reply authority,
durable admission, and runtime boundaries. Struct errors and exhaustive kind
enums replace flattened strings. One dynamic-source seam lets the Codex adapter
retain its actual cause without introducing a Teams dependency on Codex types.

Authority mint, consume, discard, and cleanup distinguish a visible mutation
with uncertain durability from rejection before the current mutation. Admission
and cleanup failures retain both causes. Public error text excludes underlying
URLs, paths, identifiers, and panic payloads.

All affected production callers and test fixtures migrate together. Version
0.71.0 reflects the public Rust error API changes. Reply preparation, authority
consumption, cancellation-resistant tasks, drain order, and wire status behavior
remain covered by the existing composed tests.

Native Linux verification on the checkout-exclusive target passed formatting,
feature Clippy with warnings denied, and 231 focused Nextest tests. These include
real TLS bridge and filesystem persistence faults, concrete-source downcasts,
sanitized MCP errors, and paired recovery cases. The source correction review
found no remaining actionable findings. This is local review, not official
Forgejo approval.

After the final exhaustive-match and variant-documentation corrections, feature
Clippy and a focused selection of 218 tests passed. Replacing the actual adapter
cause with a synthetic I/O error made the concrete-source assertion fail;
restoring the exact source made the same test pass.

The complete signed-head gate remains pending. No deployment or live host
acceptance was performed.
