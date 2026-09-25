// Git provenance probing shared by `build.rs` and `tests/build_git_state.rs`
// (both pull it in with `include!`). Keep it free of `use` items and of
// Cargo-specific output so it stays a pure function of the repository.

/// Paths whose uncommitted or untracked changes make a build "dirty". This is
/// every input compiled into the binary; edits elsewhere in the checkout
/// (docs, CI, tests) do not flip the flag.
#[allow(dead_code)]
pub const GIT_DIRTY_INPUTS: &[&str] = &["src", "build_support", "build.rs", "Cargo.toml", "Cargo.lock"];

/// Build provenance for one checkout.
#[allow(dead_code)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GitState {
    /// Full commit SHA, the env override, or `"unknown"`.
    pub sha: String,
    /// Uncommitted or untracked changes in the inputs (or status failed).
    pub dirty: bool,
    /// `git status` failed while a SHA was found; `dirty` is forced true.
    pub status_failed: bool,
}

/// Probe `repo_dir` for its HEAD SHA and dirty state.
///
/// Only a directory that is itself the root of a work tree (has a `.git`
/// directory or worktree file) counts, so an unrelated enclosing repository
/// never lends its SHA to a packaged build. Outside a checkout, `env_sha`
/// (trimmed, non-empty) or `"unknown"` is used and `env_dirty == "true"`
/// sets the flag.
#[allow(dead_code)]
pub fn git_state(
    repo_dir: &std::path::Path,
    inputs: &[&str],
    env_sha: Option<&str>,
    env_dirty: Option<&str>,
) -> GitState {
    let sha = if repo_dir.join(".git").exists() {
        run_git(repo_dir, &["rev-parse", "HEAD"])
    } else {
        None
    };
    let Some(sha) = sha else {
        let sha = env_sha
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("unknown")
            .to_owned();
        let dirty = env_dirty.is_some_and(|v| v.trim() == "true");
        return GitState { sha, dirty, status_failed: false };
    };

    let mut args = vec!["status", "--porcelain", "--untracked-files=normal", "--"];
    args.extend_from_slice(inputs);
    let (dirty, status_failed) = dirty_from_status(run_git(repo_dir, &args).as_deref());
    GitState { sha, dirty, status_failed }
}

/// Map `git status --porcelain` output to `(dirty, status_failed)`. A failed
/// status (`None`) fails closed: the build is reported dirty, never clean.
#[allow(dead_code)]
pub fn dirty_from_status(status: Option<&str>) -> (bool, bool) {
    match status {
        Some(out) => (!out.trim().is_empty(), false),
        None => (true, true),
    }
}

/// Run git in `dir`; `None` on spawn failure, non-zero exit, or non-UTF-8.
fn run_git(dir: &std::path::Path, args: &[&str]) -> Option<String> {
    let out = std::process::Command::new("git")
        .args(args)
        .current_dir(dir)
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    Some(String::from_utf8(out.stdout).ok()?.trim().to_owned())
}
