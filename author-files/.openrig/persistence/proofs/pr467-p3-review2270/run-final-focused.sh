#!/usr/bin/env bash
set -u
cd <LOCAL_HOME>/code/dione-audit-persistence/.openrig/persistence/pr467-worktree
proof=<LOCAL_HOME>/code/dione-audit-persistence/.openrig/persistence/proofs/pr467-p3-review2270
[[ $(git rev-parse HEAD) == 9ea2204ca18e90d2cb46c385f13e83efac5506f6 ]] || exit 91
[[ $(sha256sum CHANGELOG.md | cut -d' ' -f1) == 89dcc0161ea02b9676daf989605875545b3f925ba3dd01e401d043820f98c635 ]] || exit 92
[[ $(sha256sum src/codex.rs | cut -d' ' -f1) == ed2dbe6343a0de0a53f4470696ae31e395e6a0b45603550165dfa18cb8f59273 ]] || exit 93
[[ $(sha256sum src/codex/app_server.rs | cut -d' ' -f1) == 116ba9bee8652ec22d6d9e51f155cc578e5142c804d6821e6ff3216f1360dbb0 ]] || exit 94
printf 'HEAD=%s\nBASE=%s\n' "$(git rev-parse HEAD)" '6339319299711c7b87826fb943fee0dd3b8b511d' > "$proof/final-focused-metadata.txt"
sha256sum CHANGELOG.md src/codex.rs src/codex/app_server.rs >> "$proof/final-focused-metadata.txt"
printf '%s\n' 'env -u DIONE_LIVE_PROBE -u DIONE_TEST_LIVE_PROBE CARGO_BUILD_JOBS=2 CARGO_TARGET_DIR=<LOCAL_HOME>/code/dione-audit-persistence/.openrig/persistence/target-pr467-p3 cargo nextest run --lib -E "test(dispatch_binding_concurrent_publication_matches_commit_order) | test(pending_sync_live_renewal_keeps_first_event_ahead_of_second) | test(uncertain_deferral_keeps_attention_backoff_after_token_reconciliation)"' >> "$proof/final-focused-metadata.txt"
env -u DIONE_LIVE_PROBE -u DIONE_TEST_LIVE_PROBE CARGO_BUILD_JOBS=2 CARGO_TARGET_DIR=<LOCAL_HOME>/code/dione-audit-persistence/.openrig/persistence/target-pr467-p3 cargo nextest run --lib -E 'test(dispatch_binding_concurrent_publication_matches_commit_order) | test(pending_sync_live_renewal_keeps_first_event_ahead_of_second) | test(uncertain_deferral_keeps_attention_backoff_after_token_reconciliation)' > "$proof/final-focused-raw.log" 2>&1
rc=$?
printf 'EXIT=%s\n' "$rc" >> "$proof/final-focused-metadata.txt"
exit "$rc"
