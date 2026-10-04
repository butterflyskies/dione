#!/bin/bash
set -u
export CARGO_BUILD_JOBS=2
run_check() {
    local label="$1"
    shift
    "$@" > ".openrig/audit-01-${label}.log" 2>&1
    local result=$?
    printf '%s\t%s\n' "$label" "$result" >> .openrig/audit-01-checks.tsv
    printf '%s exited %s\n' "$label" "$result"
}
run_check clippy cargo clippy -- -W clippy::all
run_check nextest cargo nextest run
run_check release cargo build --release
run_check clippy-ci cargo clippy --workspace --all-targets --locked -- -D warnings
run_check clippy-feature cargo clippy --workspace --all-targets --locked --features oneshot-test-seam -- -D warnings
run_check nextest-feature cargo nextest run --workspace --locked --no-fail-fast --features oneshot-test-seam
run_check oneshot-production cargo nextest run --workspace --locked --no-fail-fast --test oneshot_send
