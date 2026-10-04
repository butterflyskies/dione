#!/usr/bin/env bash
set -u
cd <LOCAL_HOME>/code/dione-audit-persistence/.openrig/persistence/pr467-worktree
proof=<LOCAL_HOME>/code/dione-audit-persistence/.openrig/persistence/proofs/pr467-p3-review2270
[[ $(git rev-parse HEAD) == 9ea2204ca18e90d2cb46c385f13e83efac5506f6 ]] || exit 91
[[ $(sha256sum src/codex/app_server.rs | cut -d' ' -f1) == 116ba9bee8652ec22d6d9e51f155cc578e5142c804d6821e6ff3216f1360dbb0 ]] || exit 92
printf 'HEAD=%s\nBASE=%s\n' "$(git rev-parse HEAD)" '6339319299711c7b87826fb943fee0dd3b8b511d' > "$proof/renewal-corrected-metadata.txt"
sha256sum CHANGELOG.md src/codex.rs src/codex/app_server.rs >> "$proof/renewal-corrected-metadata.txt"
printf '%s\n' 'env -u DIONE_LIVE_PROBE -u DIONE_TEST_LIVE_PROBE CARGO_BUILD_JOBS=2 CARGO_TARGET_DIR=<LOCAL_HOME>/code/dione-audit-persistence/.openrig/persistence/target-pr467-p3 cargo nextest run --lib -E "test(pending_sync_live_renewal_keeps_first_event_ahead_of_second)"' >> "$proof/renewal-corrected-metadata.txt"
env -u DIONE_LIVE_PROBE -u DIONE_TEST_LIVE_PROBE CARGO_BUILD_JOBS=2 CARGO_TARGET_DIR=<LOCAL_HOME>/code/dione-audit-persistence/.openrig/persistence/target-pr467-p3 cargo nextest run --lib -E 'test(pending_sync_live_renewal_keeps_first_event_ahead_of_second)' > "$proof/renewal-corrected-raw.log" 2>&1
rc=$?
printf 'EXIT=%s\n' "$rc" >> "$proof/renewal-corrected-metadata.txt"
exit "$rc"
