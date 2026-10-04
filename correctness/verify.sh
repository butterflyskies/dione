#!/bin/sh
set -eu
probe_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
unset DIONE_LIVE_TEST_THREAD_ID
export CARGO_BUILD_JOBS=2
python3 "$probe_dir/regenerate.py"
cargo nextest run --offline --manifest-path "$probe_dir/Cargo.toml" --lib --success-output immediate > "$probe_dir/candidate-rerun.log" 2>&1
set +e
cargo nextest run --offline --locked --manifest-path "$probe_dir/Cargo.toml" --lib --features publication-outside-lock -E 'test(publication_holds_inbox_lock_until_watch_write_completes)' --failure-output immediate > "$probe_dir/mutant-rerun.log" 2>&1
mutant_exit=$?
set -e
test "$mutant_exit" -ne 0
rg -q 'inbox mutex released before blocked watch publication completed' "$probe_dir/mutant-rerun.log"
printf '%s\n' 'Candidate passed; explicit outside-lock mutant was rejected.'
