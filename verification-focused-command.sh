#!/bin/sh
set -eu
test "$(git rev-parse HEAD)" = 70bec96f921266ab26da6fd163315b16c00243fb
test "$(git rev-parse HEAD^)" = 9ea2204ca18e90d2cb46c385f13e83efac5506f6
test "$(sha256sum CHANGELOG.md | cut -d' ' -f1)" = 89dcc0161ea02b9676daf989605875545b3f925ba3dd01e401d043820f98c635
test "$(sha256sum src/codex.rs | cut -d' ' -f1)" = ed2dbe6343a0de0a53f4470696ae31e395e6a0b45603550165dfa18cb8f59273
test "$(sha256sum src/codex/app_server.rs | cut -d' ' -f1)" = 116ba9bee8652ec22d6d9e51f155cc578e5142c804d6821e6ff3216f1360dbb0
unset DIONE_LIVE_TEST_THREAD_ID DIONE_LIVE_PROBE DIONE_TEST_LIVE_PROBE CARGO_TARGET_DIR
export CARGO_BUILD_JOBS=2
cargo nextest run --locked --no-fail-fast --test-threads 2 -E 'test(dispatch_binding_concurrent_publication_matches_commit_order) or test(pending_sync_live_renewal_keeps_first_event_ahead_of_second) or test(uncertain_deferral_keeps_attention_backoff_after_token_reconciliation) or test(live_worker_retries_invalidation_after_real_pending_sync) or test(dispatch_binding_recovery_barrier_publishes_actual_binding)'
