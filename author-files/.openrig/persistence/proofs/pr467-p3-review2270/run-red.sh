#!/usr/bin/env bash
set -u
cd <LOCAL_HOME>/code/dione-audit-persistence/.openrig/persistence/pr467-worktree
proof=<LOCAL_HOME>/code/dione-audit-persistence/.openrig/persistence/proofs/pr467-p3-review2270
[[ $(git rev-parse HEAD) == 9ea2204ca18e90d2cb46c385f13e83efac5506f6 ]] || exit 91
[[ $(git status --short | sed -E 's/^...//' | sort) == $'src/codex.rs\nsrc/codex/app_server.rs' ]] || exit 92
[[ $(sha256sum src/codex.rs | cut -d' ' -f1) == c7c97499f0de0579bf45ee4a408b8fa4ec60270f135df8415450039c5219d503 ]] || exit 93
[[ $(sha256sum src/codex/app_server.rs | cut -d' ' -f1) == 47fe03c7c7193baddb0ebf128bafd8b0a47994a89d264dd610d87de95a9b644a ]] || exit 94
printf 'HEAD=%s\nBASE=%s\nCODEX_SHA256=%s\nAPP_SERVER_SHA256=%s\nCARGO_BUILD_JOBS=2\nCARGO_TARGET_DIR=%s\n' "$(git rev-parse HEAD)" '6339319299711c7b87826fb943fee0dd3b8b511d' "$(sha256sum src/codex.rs | cut -d' ' -f1)" "$(sha256sum src/codex/app_server.rs | cut -d' ' -f1)" '<LOCAL_HOME>/code/dione-audit-persistence/.openrig/persistence/target-pr467-p3' > "$proof/red-metadata.txt"
printf '%s\n' 'env -u DIONE_LIVE_PROBE -u DIONE_TEST_LIVE_PROBE CARGO_BUILD_JOBS=2 CARGO_TARGET_DIR=<LOCAL_HOME>/code/dione-audit-persistence/.openrig/persistence/target-pr467-p3 cargo nextest run --lib -E "test(dispatch_binding_concurrent_publication_matches_commit_order) | test(pending_sync_live_renewal_keeps_first_event_ahead_of_second) | test(uncertain_deferral_keeps_attention_backoff_after_token_reconciliation)"' >> "$proof/red-metadata.txt"
env -u DIONE_LIVE_PROBE -u DIONE_TEST_LIVE_PROBE CARGO_BUILD_JOBS=2 CARGO_TARGET_DIR=<LOCAL_HOME>/code/dione-audit-persistence/.openrig/persistence/target-pr467-p3 cargo nextest run --lib -E 'test(dispatch_binding_concurrent_publication_matches_commit_order) | test(pending_sync_live_renewal_keeps_first_event_ahead_of_second) | test(uncertain_deferral_keeps_attention_backoff_after_token_reconciliation)' > "$proof/red-raw.log" 2>&1
rc=$?
printf 'EXIT=%s\n' "$rc" >> "$proof/red-metadata.txt"
exit "$rc"
