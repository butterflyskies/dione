//! Embed build provenance (git commit SHA and dirty flag) into the binary.
//!
//! Emits `DIONE_GIT_SHA` (full SHA, or "unknown"), `DIONE_GIT_SHA_SHORT`, and
//! `DIONE_GIT_DIRTY` ("true"/"false") as compile-time env vars.
//!
//! `git_dirty` means uncommitted or untracked changes in the compiled inputs
//! (`GIT_DIRTY_INPUTS`: src, build_support, build.rs, Cargo.toml,
//! Cargo.lock). If `git status` fails while a SHA was found, the build fails
//! closed and reports dirty, with a cargo warning.
//!
//! Outside a git checkout (for example the crates.io tarball that
//! `cargo install dione` builds), `DIONE_GIT_SHA` / `DIONE_GIT_DIRTY` env
//! vars set at build time are used instead; otherwise the SHA is "unknown".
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
    println!("cargo:rerun-if-env-changed=DIONE_GIT_SHA");
    println!("cargo:rerun-if-env-changed=DIONE_GIT_DIRTY");
    // Watch the same inputs `git status` inspects, so an unstaged edit or a
    // new untracked file reruns this script and flips DIONE_GIT_DIRTY.
    for input in GIT_DIRTY_INPUTS {
        println!("cargo:rerun-if-changed={input}");
    }

    let manifest_dir =
        std::path::PathBuf::from(std::env::var("CARGO_MANIFEST_DIR").unwrap_or_default());
    watch_git_metadata(&manifest_dir);
    let env_sha = std::env::var("DIONE_GIT_SHA").ok();
    let env_dirty = std::env::var("DIONE_GIT_DIRTY").ok();
    let state = git_state(
        &manifest_dir,
        GIT_DIRTY_INPUTS,
        env_sha.as_deref(),
        env_dirty.as_deref(),
    );
    if state.status_failed {
        println!("cargo:warning=git status failed; reporting git_dirty=true");
    }

    let short: String = state.sha.chars().take(12).collect();
    println!("cargo:rustc-env=DIONE_GIT_SHA={}", state.sha);
    println!("cargo:rustc-env=DIONE_GIT_SHA_SHORT={short}");
    println!("cargo:rustc-env=DIONE_GIT_DIRTY={}", state.dirty);
}

/// Emit `rerun-if-changed` for git metadata that moves HEAD. Only existing
/// paths are emitted: Cargo treats a missing path as permanently stale.
fn watch_git_metadata(repo_dir: &std::path::Path) {
    if !repo_dir.join(".git").exists() {
        return;
    }
    let resolve = |args: &[&str]| {
        run_git(repo_dir, args).map(|d| {
            let p = std::path::PathBuf::from(d);
            if p.is_absolute() { p } else { repo_dir.join(p) }
        })
    };
    let mut watched = Vec::new();
    if let Some(git_dir) = resolve(&["rev-parse", "--git-dir"]) {
        watched.push(git_dir.join("HEAD"));
        watched.push(git_dir.join("index"));
    }
    // Worktrees keep branch refs in the common dir. Watching the refs/heads
    // directory (not just the loose ref) catches a loose ref being created
    // over a packed one.
    if let Some(common) = resolve(&["rev-parse", "--git-common-dir"]) {
        watched.push(common.join("packed-refs"));
        watched.push(common.join("refs").join("heads"));
    }
    for path in watched.iter().filter(|p| p.exists()) {
        println!("cargo:rerun-if-changed={}", path.display());
    }
}
