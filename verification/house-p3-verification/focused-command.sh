#!/bin/sh
set -eu
test "$(git rev-parse HEAD)" = 64e3618913099745d4dcddb94988ff4dbac9b6f7
unset DIONE_LIVE_TEST_THREAD_ID
export CARGO_BUILD_JOBS=2
cargo nextest run --lib --locked --no-fail-fast -E 'test(mcp::tools::messaging::tests::attachment_download_) and not test(live_app_server_probe_when_thread_is_configured)'
