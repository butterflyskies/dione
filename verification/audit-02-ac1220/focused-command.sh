#!/bin/sh
set -eu
test "$(git rev-parse HEAD)" = ac1220bb06d6544316b26fee75ad49ff764a98bd
unset DIONE_LIVE_TEST_THREAD_ID
export CARGO_BUILD_JOBS=2
cargo nextest run --lib --locked --no-fail-fast -E '(test(codex::) or test(mcp::tools::messaging::tests::attachment_download_)) and not test(live_app_server_probe_when_thread_is_configured)'
