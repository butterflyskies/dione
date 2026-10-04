#!/bin/sh
set -eu
unset DIONE_LIVE_TEST_THREAD_ID
export CARGO_BUILD_JOBS=2
stage() { printf '%s\n' "$1" > .openrig/audit-02-reconciled-stage.txt; }
[ "$(git rev-parse HEAD)" = ac1220bb06d6544316b26fee75ad49ff764a98bd ]
stage focused
cargo nextest run --workspace --locked --no-fail-fast -E 'test(codex::) and not test(live_app_server_probe_when_thread_is_configured)' > .openrig/audit-02-reconciled-focused.log 2>&1
stage clippy-standard
cargo clippy -- -W clippy::all > .openrig/audit-02-reconciled-clippy-standard.log 2>&1
stage clippy-default
cargo clippy --workspace --all-targets --locked -- -D warnings > .openrig/audit-02-reconciled-clippy-default.log 2>&1
stage tests-default
cargo nextest run --workspace --locked --no-fail-fast -E 'not test(live_app_server_probe_when_thread_is_configured)' > .openrig/audit-02-reconciled-tests-default.log 2>&1
stage clippy-feature
cargo clippy --workspace --all-targets --locked --features oneshot-test-seam -- -D warnings > .openrig/audit-02-reconciled-clippy-feature.log 2>&1
stage tests-feature
cargo nextest run --workspace --locked --no-fail-fast --features oneshot-test-seam -E 'not test(live_app_server_probe_when_thread_is_configured)' > .openrig/audit-02-reconciled-tests-feature.log 2>&1
stage tests-oneshot-default
cargo nextest run --workspace --locked --no-fail-fast --test oneshot_send > .openrig/audit-02-reconciled-tests-oneshot-default.log 2>&1
stage msrv
cargo +1.98.0 check --workspace --all-targets --locked > .openrig/audit-02-reconciled-msrv.log 2>&1
stage deny
.openrig/audit-02-reconciled-tools/cargo-deny --locked --all-features check > .openrig/audit-02-reconciled-deny.log 2>&1
stage public-package-boundary
cargo nextest run --workspace --locked --no-fail-fast --test public_package > .openrig/audit-02-reconciled-public-package.log 2>&1
stage package
sh .openrig/audit-02-reconciled-package.sh > .openrig/audit-02-reconciled-package-run.log 2>&1
stage release
cargo build --release > .openrig/audit-02-reconciled-release.log 2>&1
stage complete
