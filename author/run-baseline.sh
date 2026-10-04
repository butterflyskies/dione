#!/bin/bash
set -u
source=src/mcp/tools/messaging.rs
draft=.openrig/janus-standards/messaging-draft.rs
cp "$source" "$draft"
trap 'cp "$draft" "$source"' EXIT
git show HEAD:src/mcp/tools/messaging.rs > "$source" || exit 2
{
    printf 'phase=baseline\n'
    printf 'cwd=%s\n' "$PWD"
    printf 'head=%s\n' "$(git rev-parse HEAD)"
    printf 'CARGO_BUILD_JOBS=2\n'
    printf 'CARGO_TARGET_DIR=unset; own checkout target default\n'
    printf 'DIONE_LIVE_TEST_THREAD_ID=unset\n'
    sha256sum "$source" Cargo.toml Cargo.lock
    rustc --version
    cargo nextest --version
} > .openrig/janus-standards/baseline-command.txt
env -u DIONE_LIVE_TEST_THREAD_ID CARGO_BUILD_JOBS=2 cargo nextest run --lib --locked -E 'test(mcp::tools::messaging::tests::attachment_download_)' > .openrig/janus-standards/baseline-focused.log 2>&1
result=$?
printf 'baseline-focused\t%s\n' "$result" >> .openrig/janus-standards/status.tsv
printf 'baseline-focused exited %s\n' "$result"
exit "$result"
