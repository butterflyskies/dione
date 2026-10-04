#!/bin/bash
set -u
export CARGO_BUILD_JOBS=2
cargo nextest run --lib -E 'test(mcp::tools::messaging::tests::attachment_download_long_names_)' > .openrig/house-p3/red.log 2>&1
result=$?
printf 'red\t%s\n' "$result" >> .openrig/house-p3/status.tsv
printf 'red exited %s\n' "$result"
exit "$result"
