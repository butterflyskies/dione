//! Embed build provenance (git commit SHA and dirty flag) into the binary.
//!
//! Emits `DIONE_GIT_SHA` (full SHA, or "unknown"), `DIONE_GIT_SHA_SHORT`, and
//! `DIONE_GIT_DIRTY` ("true"/"false") as compile-time env vars.
//!
//! `git_dirty` means Git-observed uncommitted or untracked changes in the named
//! inputs (`GIT_DIRTY_INPUTS`: src, build_support, build.rs, Cargo.toml,
//! Cargo.lock). It is not an attestation of every compiled byte: git-ignored
//! and assume-unchanged files are not seen. If `.git` exists but `git rev-parse HEAD` or `git status`
//! fails, the build fails closed and reports dirty, with a cargo warning.
//!
//! Git runs with `-C <manifest dir>` and repo-selecting env vars (`GIT_DIR`,
//! `GIT_WORK_TREE`, ...) removed, so an inherited git env cannot redirect it.
//!
//! Outside a git checkout (for example the crates.io tarball that
//! `cargo install dione` builds), `DIONE_GIT_SHA` (a full 40-hex SHA; anything
//! else is ignored with a warning) / `DIONE_GIT_DIRTY` env vars set at build
//! time are used instead; otherwise the SHA is "unknown".
//!
//! Freshness: the script reruns when any input changes (Cargo scans the
//! input directories recursively by mtime, so unstaged edits and new
//! untracked files count) or when git metadata that moves HEAD changes
//! (`HEAD`, `index`, `packed-refs`, and the whole `refs/heads` directory, so
//! a loose ref appearing over a packed one is seen). Rerunning on every build
//! was measured and rejected: changed-or-not, Cargo recompiles the crate
//! after a build script run (~45s no-op rebuild), and a watch path that does
//! not exist has the same effect, so only existing paths are watched.

include!("build_support/git_state.rs");

fn main() {
    let manifest_dir =
        std::path::PathBuf::from(std::env::var("CARGO_MANIFEST_DIR").unwrap_or_default());
    emit_cargo_directives(&manifest_dir, GIT_DIRTY_INPUTS, "DIONE");
}
