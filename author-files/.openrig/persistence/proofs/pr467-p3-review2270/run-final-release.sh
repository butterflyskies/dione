#!/usr/bin/env bash
set -u
repo=<LOCAL_HOME>/code/dione-audit-persistence/.openrig/persistence/pr467-worktree
proof=<LOCAL_HOME>/code/dione-audit-persistence/.openrig/persistence/proofs/pr467-p3-review2270/final-70bec96
mkdir -p "$proof"
cd "$repo"
guard() {
  [[ $(git rev-parse HEAD) == 70bec96f921266ab26da6fd163315b16c00243fb ]] || return 91
  [[ $(git rev-parse HEAD^) == 9ea2204ca18e90d2cb46c385f13e83efac5506f6 ]] || return 92
  [[ -z $(git status --porcelain=v1) ]] || return 93
  [[ $(sha256sum CHANGELOG.md | cut -d' ' -f1) == 89dcc0161ea02b9676daf989605875545b3f925ba3dd01e401d043820f98c635 ]] || return 94
  [[ $(sha256sum src/codex.rs | cut -d' ' -f1) == ed2dbe6343a0de0a53f4470696ae31e395e6a0b45603550165dfa18cb8f59273 ]] || return 95
  [[ $(sha256sum src/codex/app_server.rs | cut -d' ' -f1) == 116ba9bee8652ec22d6d9e51f155cc578e5142c804d6821e6ff3216f1360dbb0 ]] || return 96
  [[ $(sed -n '6p' Cargo.toml) == 'version = "0.50.0"' ]] || return 97
}
run_stage() {
  name=$1
  shift
  guard || { rc=$?; printf 'GUARD_EXIT=%s\n' "$rc" > "$proof/$name.meta"; exit "$rc"; }
  {
    date -u '+UTC=%Y-%m-%dT%H:%M:%SZ'
    git rev-parse HEAD
    git rev-parse HEAD^
    git merge-base HEAD 6339319299711c7b87826fb943fee0dd3b8b511d
    sha256sum Cargo.toml Cargo.lock CHANGELOG.md src/codex.rs src/codex/app_server.rs
    printf 'CARGO_BUILD_JOBS=2\nCARGO_TARGET_DIR=<LOCAL_HOME>/code/dione-audit-persistence/.openrig/persistence/target-pr467-p3\nDIONE_LIVE_TEST_THREAD_ID=unset\nDIONE_LIVE_PROBE=unset\nDIONE_TEST_LIVE_PROBE=unset\nCOMMAND='
    printf '%q ' "$@"
    printf '\n'
  } > "$proof/$name.meta"
  env -u DIONE_LIVE_TEST_THREAD_ID -u DIONE_LIVE_PROBE -u DIONE_TEST_LIVE_PROBE CARGO_BUILD_JOBS=2 CARGO_TARGET_DIR=<LOCAL_HOME>/code/dione-audit-persistence/.openrig/persistence/target-pr467-p3 "$@" > "$proof/$name.raw.log" 2>&1
  rc=$?
  printf 'EXIT=%s\n' "$rc" >> "$proof/$name.meta"
  if [[ $rc -ne 0 ]]; then exit "$rc"; fi
}
run_stage msrv_check cargo +1.98.0 check --workspace --all-targets --locked
run_stage release_build cargo build --release --locked
run_stage package_compile cargo package -p dione --locked
run_stage package_privacy scripts/verify-public-package-privacy.sh <LOCAL_HOME>/code/dione-audit-persistence/.openrig/persistence/target-pr467-p3/package/dione-0.50.0.crate
run_stage dependency_audit <LOCAL_HOME>/code/dione-refactor-worker1/.openrig/audit-01-remaining/tools/bin/cargo-deny --locked --all-features check
