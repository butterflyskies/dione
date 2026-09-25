//! Embed build provenance (git commit SHA and dirty flag) into the binary.
//!
//! Emits `DIONE_GIT_SHA` (full SHA, or "unknown") and `DIONE_GIT_DIRTY`
//! ("true"/"false") as compile-time env vars. Outside a git checkout (for
//! example the crates.io tarball that `cargo install dione` builds), a
//! `DIONE_GIT_SHA` env var set at build time is used instead; otherwise the
//! SHA is "unknown".

use std::{
    path::{Path, PathBuf},
    process::Command,
};

fn main() {
    println!("cargo:rerun-if-env-changed=DIONE_GIT_SHA");
    println!("cargo:rerun-if-env-changed=DIONE_GIT_DIRTY");

    let manifest_dir = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR").unwrap_or_default());
    let (sha, dirty) = match from_git(&manifest_dir) {
        Some(found) => found,
        None => {
            let sha = std::env::var("DIONE_GIT_SHA")
                .ok()
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| "unknown".to_owned());
            let dirty = std::env::var("DIONE_GIT_DIRTY").is_ok_and(|v| v.trim() == "true");
            (sha, dirty)
        }
    };

    let short: String = sha.chars().take(12).collect();
    println!("cargo:rustc-env=DIONE_GIT_SHA={sha}");
    println!("cargo:rustc-env=DIONE_GIT_SHA_SHORT={short}");
    println!("cargo:rustc-env=DIONE_GIT_DIRTY={dirty}");
}

/// Read SHA and dirty state from the checkout that owns this crate. Returns
/// `None` when the crate is not the root of a git work tree, so an unrelated
/// enclosing repository never lends its SHA to a packaged build.
fn from_git(manifest_dir: &Path) -> Option<(String, bool)> {
    // `.git` is a directory in a normal clone and a file in a worktree.
    if !manifest_dir.join(".git").exists() {
        return None;
    }

    let git_dir = git(manifest_dir, &["rev-parse", "--git-dir"]).map(|d| {
        let p = PathBuf::from(d);
        if p.is_absolute() {
            p
        } else {
            manifest_dir.join(p)
        }
    });
    if let Some(git_dir) = &git_dir {
        rerun_if_exists(&git_dir.join("HEAD"));
        rerun_if_exists(&git_dir.join("index"));
        if let Some(head_ref) = git(manifest_dir, &["symbolic-ref", "-q", "HEAD"]) {
            rerun_if_exists(&git_dir.join(&head_ref));
            // Worktrees keep branch refs in the common dir.
            if let Some(common) = git(manifest_dir, &["rev-parse", "--git-common-dir"]) {
                let common = PathBuf::from(common);
                let common = if common.is_absolute() {
                    common
                } else {
                    manifest_dir.join(common)
                };
                rerun_if_exists(&common.join(&head_ref));
                rerun_if_exists(&common.join("packed-refs"));
            }
        }
    }

    let sha = git(manifest_dir, &["rev-parse", "HEAD"])?;
    let dirty = git(
        manifest_dir,
        &["status", "--porcelain", "--untracked-files=no"],
    )
    .is_some_and(|out| !out.is_empty());
    Some((sha, dirty))
}

fn git(dir: &Path, args: &[&str]) -> Option<String> {
    let out = Command::new("git")
        .args(args)
        .current_dir(dir)
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    Some(String::from_utf8(out.stdout).ok()?.trim().to_owned())
}

fn rerun_if_exists(path: &Path) {
    if path.exists() {
        println!("cargo:rerun-if-changed={}", path.display());
    }
}
