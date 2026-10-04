#!/bin/sh
set -eu
export CARGO_BUILD_JOBS=2
printf '%s\n' clippy-feature > .openrig/audit-02-verification-stage.txt
cargo clippy --workspace --all-targets --locked --features oneshot-test-seam -- -D warnings > .openrig/audit-02-clippy-feature.log 2>&1
printf '%s\n' tests-feature > .openrig/audit-02-verification-stage.txt
cargo nextest run --workspace --locked --no-fail-fast --features oneshot-test-seam > .openrig/audit-02-tests-feature.log 2>&1
printf '%s\n' tests-oneshot-default > .openrig/audit-02-verification-stage.txt
cargo nextest run --workspace --locked --no-fail-fast --test oneshot_send > .openrig/audit-02-tests-oneshot-default.log 2>&1
printf '%s\n' release > .openrig/audit-02-verification-stage.txt
cargo build --release > .openrig/audit-02-release.log 2>&1
printf '%s\n' complete > .openrig/audit-02-verification-stage.txt
