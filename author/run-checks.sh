#!/bin/bash
set -u
export CARGO_BUILD_JOBS=2
unset DIONE_LIVE_TEST_THREAD_ID
run_check() {
    local label="$1"
    shift
    "$@" > ".openrig/janus-standards/${label}.log" 2>&1
    local result=$?
    printf '%s\t%s\n' "$label" "$result" >> .openrig/janus-standards/status.tsv
    printf '%s exited %s\n' "$label" "$result"
    return "$result"
}
run_check clippy cargo clippy -- -W clippy::all || exit $?
run_check nextest cargo nextest run || exit $?
run_check release cargo build --release || exit $?
run_check clippy-ci cargo clippy --workspace --all-targets --locked -- -D warnings || exit $?
run_check clippy-feature cargo clippy --workspace --all-targets --locked --features oneshot-test-seam -- -D warnings || exit $?
run_check nextest-feature cargo nextest run --workspace --locked --no-fail-fast --features oneshot-test-seam || exit $?
run_check oneshot-production cargo nextest run --workspace --locked --no-fail-fast --test oneshot_send || exit $?
run_check msrv cargo +1.98.0 check --workspace --all-targets --locked || exit $?
