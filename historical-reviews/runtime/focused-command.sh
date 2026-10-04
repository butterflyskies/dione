#!/bin/sh
set -eu
test "$(git rev-parse HEAD)" = 8b29193bad535b419fe970226dc399be6696d450
test "$(git merge-base 401767ddd2ffcfadbc9c5926be84dfc0e8a8ad79 HEAD)" = 401767ddd2ffcfadbc9c5926be84dfc0e8a8ad79
test "$(sha256sum src/codex.rs | cut -d' ' -f1)" = 0af58dea4f8a95e8101e52950b8d1ce0e5fb62bc6415999a9026aefc65506e22
test "$(sha256sum src/codex/app_server.rs | cut -d' ' -f1)" = 6164dc161508ca5fd17f6903075076f14b1ee599b66a7723a1f49858d931a31c
test "$(sha256sum src/mcp/dispatch.rs | cut -d' ' -f1)" = f025f71da384c1905de8d929a0a931b36299b61bdea0f253b441f55ed0b931e6
test "$(sha256sum tests/codex_error_exhaustive.rs | cut -d' ' -f1)" = 7b0832a9c4045fe4e7d0c7eb49cffb4c496359dcb3f3fa86b4fb8875a0c1a47c
unset DIONE_LIVE_TEST_THREAD_ID
unset CARGO_TARGET_DIR
export CARGO_BUILD_JOBS=2
cargo nextest run --locked --no-fail-fast --test-threads 2 -E 'test(dispatch_binding_) or test(post_rename_enqueue_keeps_memory_consistent_with_disk) or test(uncertain_lease_does_not_hide_first_event_behind_second) or test(pending_directory_sync_rejects_lease_before_mutation) or test(enqueue_persistence_failure_outcomes) or test(acknowledgement_persistence_failure_outcomes) or test(live_worker_waits_for_pending_sync_at_registration) or test(live_worker_retries_defer_after_real_pending_sync) or test(live_worker_retries_invalidation_after_real_pending_sync) or test(uncertain_live_renewal_keeps_first_event_ahead_of_second) or test(uncertain_enqueue_recovers_without_another_notification) or test(acknowledgement_retry_waits_for_committed_directory_sync) or test(codex_queue_error_can_be_matched_exhaustively)'
