# House P3 correction

Parent candidate 61c1567a32fc862ffda7104dcf7361175dcf10b1; original PR base 68e6da5efbbb59546abb5acd682ba6fa13a44350.
Allowed product files src/mcp/tools/messaging.rs and existing 0.48.1 CHANGELOG.md entry. Preserve version, published history, AGENTS.md changes, and prior evidence.

## Bug-fix workflow
1. Reproduce it yourself on the matching surface via the control skill.
2. Binary-search the cause. Form the candidate hypotheses, then rule them out until one survives.
3. Plan the fix.
4. Verify on the same surface.
5. Stage the commits so the failing repro lands before the fix in git history.
   Skip separate failing commit because repository requires bisectable passing commits and owner requests passing follow-up commit. Retain test-only patch and actual red log instead.
6. Run Opening a PR.
   Owner publishes follow-up on existing PR463; worker returns local exact candidate for fresh review.

## Shape and scope
A collision filename consists of numeric prefix, UTF-8 filename stem, and optional extension, bounded to 255 bytes. Keep this logic local to save_attachment. Exclusive open handles continue to own writes and cleanup. Retry only AlreadyExists; saved-only response unchanged.
Preserve original name on first attempt. For collision candidates reserve actual decimal prefix bytes, truncate only at character boundaries, keep full final extension where feasible, otherwise truncate the full original name. Initial filenames exceeding255 bytes continue to fail normally, preserving per-attachment warning/partial-success proof.

## Throughput checkpoint
Only this seat edits messaging.rs. No new agents or shared targets. Prepare HTTP fixture regression tests while awaiting checker/owner build-lane grant; no heavy compilation before grant. Once granted run actual red tests, apply fix, green focused tests, standards/CI checks with CARGO_BUILD_JOBS=2. Record baseline xfmt mismatch and preserve coordination.rs bytes. Fresh exact-SHA reviews required.

## Acceptance
Repeated254/255-byte names, decimal prefix transition9 to10, UTF8 boundary, no extension, pathological extension, concurrent collisions, original bytes preserved, unique paths, every saved path accepted by check_file_send. Existing collision/symlink/directory and per-attachment failure tests remain passing. Keep raw logs, exact commands/environment and source patches; prepare sanitized manifest for owner publication.
