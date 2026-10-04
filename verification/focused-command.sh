#!/bin/sh
set -eu
test "$(git rev-parse HEAD)" = badbcc1979948bf293cfa01b3dc09fc02f0f9137
test "$(git rev-parse HEAD^)" = 64e3618913099745d4dcddb94988ff4dbac9b6f7
test "$(sha256sum src/mcp/tools/messaging.rs | cut -d' ' -f1)" = 2dc8d188ca39d26bf0e031377b4fbcfd25b4dd495fc736fedf715b7147dbb441
unset DIONE_LIVE_TEST_THREAD_ID
unset CARGO_TARGET_DIR
export CARGO_BUILD_JOBS=2
cargo nextest run --lib --locked --no-fail-fast --test-threads 2 -E 'test(mcp::tools::messaging::tests::attachment_download_) and not test(live_app_server_probe_when_thread_is_configured)'
