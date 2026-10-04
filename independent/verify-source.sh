#!/usr/bin/env bash
set -eu
base=6339319299711c7b87826fb943fee0dd3b8b511d
head=d735b0967c6e1f3475292f6e5fbd8e14f3b2865e
printf 'cwd=%s\n' "$PWD"
printf 'base=%s\nhead=%s\n' "$base" "$head"
printf 'env_whitelist=none (read-only Git and Python; no Cargo/network)\n'
git log -1 --format='commit=%H parent=%P subject=%s' "$head"
git diff --name-status "$base" "$head"
git diff --check "$base" "$head"
printf 'diff_check=PASS\n'
git diff "$base" "$head" -- ARCHITECTURE.md CLAUDE.md docs/design/README.md docs/design/architecture.md docs/design/refactor-plan.md > .openrig/pr414-d735-review/candidate.diff
sha256sum .openrig/pr414-d735-review/candidate.diff
python3 .openrig/pr414-d735-review/check_links.py
git show "$head":Cargo.toml | rg '^(version|edition|rust-version|license) =|^rmcp =|^serenity ='
git show "$head":src/mcp/server.rs | sed -n '1,9p'
git show "$head":src/mcp/tools/messaging.rs | rg -n 'enum TargetPolicy|CanonicalReplyOrReact\(own_send\)|IngressOrOwnSend\(own_send\)|async fn prepare_outbound|pub async fn (release_held|rephrase_held|edit_message|fetch_messages|fetch_pins|download_attachment|send_file|send_dm|get_message)'
git show "$head":src/mcp/tools/management.rs | rg -n 'verify_message_target|TargetPolicy::IngressOrOwnSend'
git show "$head":src/mcp/tools/render.rs | rg -n 'messaging::(MessagingCtx|send_attachment_with_hook_overrides|check_outbound)'
git show "$head":src/mcp/tools/search.rs | rg -n 'messaging::\{MessagingCtx, message_json\}'
git show "$head":src/discord/events.rs | rg -n 'messaging::create_dm_channel'
printf 'source_check=PASS\n'
