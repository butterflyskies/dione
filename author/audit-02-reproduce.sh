#!/bin/sh
set -eu
# Run only with an allocated build slot. Arguments: local source clone, evidence directory.
source_checkout=$(realpath "$1")
evidence_dir=$(realpath "$2")
probe=$(mktemp -d "$source_checkout/.openrig/item2-probe.XXXXXX")
unset DIONE_LIVE_TEST_THREAD_ID
export CARGO_BUILD_JOBS=2
git clone --no-hardlinks --no-checkout "$source_checkout" "$probe"
cd "$probe"
git checkout --detach 10d9ceaab40358c7e54cf9db3e660a82a27647e3
git apply "$evidence_dir/audit-02-corrective-repro.patch"
red_status=0
cargo nextest run --workspace --locked -E 'test(dispatch_binding_publishes_retained_commit_on_failure)' > "$probe/red.log" 2>&1 || red_status=$?
[ "$red_status" -eq 100 ]
grep -F 'assertion `left == right` failed' "$probe/red.log"
grep -F 'thread-a' "$probe/red.log"
grep -F 'thread-b' "$probe/red.log"
git apply -R "$evidence_dir/audit-02-corrective-repro.patch"
git checkout --detach c3f11f47c70c531a89865e855c94cfe62f25339e
cargo nextest run --workspace --locked --no-fail-fast -E 'test(codex::) and not test(live_app_server_probe_when_thread_is_configured)' > "$probe/green.log" 2>&1
printf 'Probe and raw output retained at %s\n' "$probe"
