# Rook secure prerequisite assembly

This candidate joins the published Rook ingress history at 1588ba1 with the
signed security history at a03c799. It adds no new Rook functionality and does
not replace any published PR. The intended merge parents are ingress first,
security second. No merge commit has been created during source preparation.

The resolution starts with independently reviewed secure-query R2 source
c8f9b088, which carries accepted integration, TLS, partial receipts, typed live
delivery, reply ownership, introspection and query. Exact semantic atoms restore
scoped Teams identities (43d..1f5), causal errors (1f5..c5cc), typed pre-send
(43d..2456), and published observation/context/ingress (987..1588). Metadata is
resolved separately. No substitute prerequisite commits are manufactured.
The only content overlap in that reconstruction is concurrent MCP registration
tests. Both are already present in the published ingress test file, retained
byte-for-byte along with its matching constructor arguments and imports.

Accepted integration audit:

- #518 aa71d8b: Claude's typed metadata match converts Text, Flag, and Locators
  to JSON strings, retains message content, and preserves permission envelopes.
  The channel_metadata_uses_strings_without_changing_content regression from
  reviewed secure delivery is retained. Presentation types continue preserving
  their native values for other harnesses.
- #524 6a0ef6d: review_receipt.py, test_review_receipt.py, review-receipt.yml,
  docs/pr-ready.md and scripts/pr-ready.sh are byte-identical to security's
  accepted integration ancestry. No old receipt scripts are restored.
- #520 09a4d81: module tool registry and typed ReplyHandle remain, including
  names_and_collisions_are_rejected_before_serving,
  teams_discovery_and_authority_cross_the_request_route, and
  teams_reply_rejects_non_object_arguments_before_consuming_authority.
  Later scoped Teams identities and causal-error contracts are retained, not
  replaced by the older unscoped implementation. Both exact-success receipt
  and public-error-redaction registration tests remain.
- #519 43d2e5b: attention source, record-id and store-access implementation stays
  accepted integration's implementation; the security HTTP builder adds Rustls.
  Module-qualified scheduling and checked deadlines remain, including
  discord_items_keep_the_module_scope_attached_to_their_channel,
  rejected_deadline_returns_the_original_discord_event,
  construction_and_deserialization_share_exact_byte_limits, and
  receipt_errors_preserve_store_and_initialization_causes. Typed live delivery
  remains layered over those contracts. The module() accessor and typed trace
  fixture are later delivery additions, not replacement scheduling behavior.

The complete per-commit path/hash comparison and the 32-path real-merge conflict
resolution map are retained in the handoff, with references to the reviewed
source and exact atoms. Final source hashes bind this audit to the candidate.

The package remains 0.79.0. Cargo.toml and Cargo.lock equal signed security except
Dione's version. Both parent changelog histories are retained. Existing feature
audit documents remain historical records, not claims that this candidate has
passed their old gates. The security fixes retain native Serenity TLS, vendored
OpenSSL, Rustls 0.23.46, explicit Rustls HTTP builders, and TLS verification tests.
Typed DownloadError and SearchTransport stay intact during builder integration.

Windows formatting and source/manifest checks passed. Native compilation,
Clippy, behavior tests, full signed-head verification and independent review
remain pending. This file does not claim runtime acceptance or PR approval.
