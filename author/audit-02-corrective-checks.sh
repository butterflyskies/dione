#!/bin/sh
set -eu
unset DIONE_LIVE_TEST_THREAD_ID
export CARGO_BUILD_JOBS=2
stage() { printf '%s\n' "$1" > .openrig/audit-02-corrective-stage.txt; }
stage clippy-standard
cargo clippy -- -W clippy::all > .openrig/audit-02-corrective-clippy-standard.log 2>&1
stage clippy-default
cargo clippy --workspace --all-targets --locked -- -D warnings > .openrig/audit-02-corrective-clippy-default.log 2>&1
stage tests-default
cargo nextest run --workspace --locked --no-fail-fast -E 'not test(live_app_server_probe_when_thread_is_configured)' > .openrig/audit-02-corrective-tests-default.log 2>&1
stage clippy-feature
cargo clippy --workspace --all-targets --locked --features oneshot-test-seam -- -D warnings > .openrig/audit-02-corrective-clippy-feature.log 2>&1
stage tests-feature
cargo nextest run --workspace --locked --no-fail-fast --features oneshot-test-seam -E 'not test(live_app_server_probe_when_thread_is_configured)' > .openrig/audit-02-corrective-tests-feature.log 2>&1
stage tests-oneshot-default
cargo nextest run --workspace --locked --no-fail-fast --test oneshot_send > .openrig/audit-02-corrective-tests-oneshot-default.log 2>&1
stage release
cargo build --release > .openrig/audit-02-corrective-release.log 2>&1
stage complete
