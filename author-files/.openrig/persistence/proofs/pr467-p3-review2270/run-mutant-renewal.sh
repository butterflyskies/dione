#!/usr/bin/env bash
set -u
cd <LOCAL_HOME>/code/dione-audit-persistence/.openrig/persistence/pr467-worktree
proof=<LOCAL_HOME>/code/dione-audit-persistence/.openrig/persistence/proofs/pr467-p3-review2270
[[ $(git rev-parse HEAD) == 9ea2204ca18e90d2cb46c385f13e83efac5506f6 ]] || exit 91
[[ $(sha256sum src/codex/app_server.rs | cut -d' ' -f1) == 6e5c4eb4e97c3c3a542cb41d0478ba5bbabaa951168e46957529b121614fd96b ]] || exit 92
printf 'HEAD=%s\nBASE=%s\nMUTATION=fatal renewal on InboxDurabilityUncertain\n' "$(git rev-parse HEAD)" '6339319299711c7b87826fb943fee0dd3b8b511d' > "$proof/mutant-renewal-metadata.txt"
sha256sum CHANGELOG.md src/codex.rs src/codex/app_server.rs >> "$proof/mutant-renewal-metadata.txt"
printf '%s\n' 'env -u DIONE_LIVE_PROBE -u DIONE_TEST_LIVE_PROBE CARGO_BUILD_JOBS=2 CARGO_TARGET_DIR=<LOCAL_HOME>/code/dione-audit-persistence/.openrig/persistence/target-pr467-p3 cargo nextest run --lib -E "test(pending_sync_live_renewal_keeps_first_event_ahead_of_second)"' >> "$proof/mutant-renewal-metadata.txt"
env -u DIONE_LIVE_PROBE -u DIONE_TEST_LIVE_PROBE CARGO_BUILD_JOBS=2 CARGO_TARGET_DIR=<LOCAL_HOME>/code/dione-audit-persistence/.openrig/persistence/target-pr467-p3 cargo nextest run --lib -E 'test(pending_sync_live_renewal_keeps_first_event_ahead_of_second)' > "$proof/mutant-renewal-raw.log" 2>&1
rc=$?
printf 'EXIT=%s\n' "$rc" >> "$proof/mutant-renewal-metadata.txt"
exit "$rc"
