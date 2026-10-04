#!/usr/bin/env bash
set -u
repo=<LOCAL_HOME>/code/dione-audit-persistence/.openrig/persistence/pr467-worktree
proof=<LOCAL_HOME>/code/dione-audit-persistence/.openrig/persistence/proofs/pr467-p3-review2270/final-70bec96
archive=<LOCAL_HOME>/code/dione-audit-persistence/.openrig/persistence/target-pr467-p3/package/dione-0.50.0.crate
cd "$repo"
[[ $(git rev-parse HEAD) == 70bec96f921266ab26da6fd163315b16c00243fb ]] || exit 91
[[ -z $(git status --porcelain=v1) ]] || exit 92
[[ -f "$archive" ]] || exit 93
printf 'HEAD=%s\nARCHIVE=%s\n' "$(git rev-parse HEAD)" "$archive" > "$proof/package-source-bytes.meta"
sha256sum "$archive" >> "$proof/package-source-bytes.meta"
tar -tzf "$archive" > "$proof/package-members.raw.log"
for path in CHANGELOG.md src/codex.rs src/codex/app_server.rs; do
  original=$(sha256sum "$path" | cut -d' ' -f1)
  packed=$(tar -xOzf "$archive" "dione-0.50.0/$path" | sha256sum | cut -d' ' -f1)
  printf '%s original=%s packed=%s\n' "$path" "$original" "$packed" >> "$proof/package-source-bytes.meta"
  [[ $original == "$packed" ]] || exit 94
done
printf 'EXIT=0\n' >> "$proof/package-source-bytes.meta"
