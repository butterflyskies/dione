#!/bin/bash
set -u
{
    printf 'phase=changed\n'
    printf 'cwd=%s\n' "$PWD"
    printf 'head=%s\n' "$(git rev-parse HEAD)"
    printf 'CARGO_BUILD_JOBS=2\n'
    printf 'CARGO_TARGET_DIR=unset; own checkout target default\n'
    printf 'DIONE_LIVE_TEST_THREAD_ID=unset\n'
    sha256sum src/mcp/tools/messaging.rs Cargo.toml Cargo.lock
    rustc --version
    cargo nextest --version
} > .openrig/janus-standards/changed-command.txt
env -u DIONE_LIVE_TEST_THREAD_ID CARGO_BUILD_JOBS=2 cargo nextest run --lib --locked -E 'test(mcp::tools::messaging::tests::attachment_download_)' > .openrig/janus-standards/changed-focused.log 2>&1
result=$?
printf 'changed-focused\t%s\n' "$result" >> .openrig/janus-standards/status.tsv
printf 'changed-focused exited %s\n' "$result"
exit "$result"
