// Git provenance probing shared by `build.rs` and `tests/build_git_state.rs`
// (both pull it in with `include!`). Keep it free of `use` items and of
// Cargo-specific output so it stays a pure function of the repository.

/// The named inputs for the dirty flag: Git-observed uncommitted or untracked
/// changes here make a build "dirty"; edits elsewhere in the checkout (docs,
/// CI, tests) do not. Not an attestation of every compiled byte: git-ignored
/// and assume-unchanged files are not seen.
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
    /// A `.git` exists but `rev-parse HEAD` or `git status` failed; `dirty`
    /// is forced true.
    pub status_failed: bool,
}

/// Probe `repo_dir` for its HEAD SHA and dirty state.
///
/// If `.git` exists but HEAD cannot be resolved, the SHA is `env_sha` or
/// `"unknown"` and the build is reported dirty with `status_failed` set.
///
/// Only a directory that is itself the root of a work tree (has a `.git`
/// directory or worktree file) counts, so an unrelated enclosing repository
/// never lends its SHA to a packaged build. Outside a checkout, `env_sha`
/// (a valid override per `normalize_sha`) or `"unknown"` is used and `env_dirty == "true"`
/// sets the flag.
#[allow(dead_code)]
pub fn git_state(
    repo_dir: &std::path::Path,
    inputs: &[&str],
    env_sha: Option<&str>,
    env_dirty: Option<&str>,
) -> GitState {
    let env_sha = env_sha.and_then(normalize_sha);
    let env_sha = env_sha.as_deref();
    if !repo_dir.join(".git").exists() {
        let sha = env_sha.unwrap_or("unknown").to_owned();
        let dirty = env_dirty.is_some_and(|v| v.trim() == "true");
        return GitState { sha, dirty, status_failed: false };
    }
    // A checkout whose HEAD cannot be read (unborn, corrupt, git missing)
    // fails closed: never claim a clean build we could not verify.
    let Some(sha) = run_git(repo_dir, &["rev-parse", "HEAD"]) else {
        let sha = env_sha.unwrap_or("unknown").to_owned();
        return GitState { sha, dirty: true, status_failed: true };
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

/// Accept a SHA override only if it is a full 40-hex SHA (either case);
/// returns it lowercased.
#[allow(dead_code)]
pub fn normalize_sha(raw: &str) -> Option<String> {
    let s = raw.trim();
    (s.len() == 40 && s.bytes().all(|b| b.is_ascii_hexdigit())).then(|| s.to_ascii_lowercase())
}

/// Environment variables that make git select a repository other than the
/// one in the working directory. Removed so an inherited git env (hooks,
/// `git rebase --exec`, wrappers) cannot lend another repo's SHA or status.
const GIT_REPO_SELECTING_VARS: &[&str] = &[
    "GIT_DIR",
    "GIT_WORK_TREE",
    "GIT_INDEX_FILE",
    "GIT_OBJECT_DIRECTORY",
    "GIT_ALTERNATE_OBJECT_DIRECTORIES",
    "GIT_COMMON_DIR",
    "GIT_NAMESPACE",
];

/// Paths whose change can move HEAD or the index. Only existing paths are
/// returned: Cargo treats a missing `rerun-if-changed` path as permanently
/// stale. The whole `refs/heads` directory is watched (not just the loose
/// ref) so a loose ref created over a packed one is seen; worktrees keep
/// branch refs in the common dir.
#[allow(dead_code)]
pub fn git_rerun_paths(repo_dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    if !repo_dir.join(".git").exists() {
        return Vec::new();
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
    if let Some(common) = resolve(&["rev-parse", "--git-common-dir"]) {
        watched.push(common.join("packed-refs"));
        watched.push(common.join("refs").join("heads"));
    }
    watched.retain(|p| p.exists());
    watched
}

/// The whole build-script body: print Cargo directives for `repo_dir` and
/// export `<prefix>_GIT_SHA`, `<prefix>_GIT_SHA_SHORT`, `<prefix>_GIT_DIRTY`.
/// `<prefix>_GIT_SHA` / `<prefix>_GIT_DIRTY` are read as overrides for builds
/// outside a checkout.
#[allow(dead_code)]
pub fn emit_cargo_directives(repo_dir: &std::path::Path, inputs: &[&str], prefix: &str) -> GitState {
    let sha_var = format!("{prefix}_GIT_SHA");
    let dirty_var = format!("{prefix}_GIT_DIRTY");
    println!("cargo:rerun-if-env-changed={sha_var}");
    println!("cargo:rerun-if-env-changed={dirty_var}");
    // Watch the same inputs `git status` inspects, so an unstaged edit or a
    // new untracked file reruns the script and flips the dirty flag.
    for input in inputs {
        println!("cargo:rerun-if-changed={input}");
    }
    for path in git_rerun_paths(repo_dir) {
        println!("cargo:rerun-if-changed={}", path.display());
    }

    let env_sha = std::env::var(&sha_var).ok();
    let env_dirty = std::env::var(&dirty_var).ok();
    let rejected = env_sha
        .as_deref()
        .is_some_and(|raw| !raw.trim().is_empty() && normalize_sha(raw).is_none());
    if rejected {
        println!("cargo:warning={sha_var} is not a 40-hex SHA; ignoring it");
    }
    let state = git_state(repo_dir, inputs, env_sha.as_deref(), env_dirty.as_deref());
    if state.status_failed {
        println!("cargo:warning=git probe failed in a checkout; reporting git_dirty=true");
    }

    let short: String = state.sha.chars().take(12).collect();
    println!("cargo:rustc-env={sha_var}={}", state.sha);
    println!("cargo:rustc-env={prefix}_GIT_SHA_SHORT={short}");
    println!("cargo:rustc-env={dirty_var}={}", state.dirty);
    state
}

/// Run git against `dir` (via `-C`, with repo-selecting env vars removed);
/// `None` on spawn failure, non-zero exit, or non-UTF-8.
fn run_git(dir: &std::path::Path, args: &[&str]) -> Option<String> {
    let mut cmd = std::process::Command::new("git");
    for var in GIT_REPO_SELECTING_VARS {
        cmd.env_remove(var);
    }
    let out = cmd
        .arg("-C")
        .arg(dir)
        .args(args)
        .current_dir(dir)
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    Some(String::from_utf8(out.stdout).ok()?.trim().to_owned())
}
