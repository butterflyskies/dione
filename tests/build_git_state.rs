//! Independent oracle for the build-provenance probe used by `build.rs`.
//!
//! Drives `git_state` against throwaway repositories and compares with what
//! git itself reports, rather than with the constants the build embedded.

include!("../build_support/git_state.rs");

use std::{fs, path::Path, process::Command};

const INPUTS: &[&str] = &["src", "Cargo.toml"];

fn git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .args(args)
        .current_dir(dir)
        .output()
        .expect("spawn git");
    assert!(out.status.success(), "git {args:?} failed: {out:?}");
    String::from_utf8(out.stdout).unwrap().trim().to_owned()
}

fn git_available() -> bool {
    Command::new("git")
        .arg("--version")
        .output()
        .is_ok_and(|o| o.status.success())
}

/// A committed repo with one input file, one input manifest, and one
/// non-input tracked file.
fn fixture() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    git(root, &["init", "-q"]);
    git(root, &["config", "user.email", "test@example.invalid"]);
    git(root, &["config", "user.name", "test"]);
    git(root, &["config", "commit.gpgsign", "false"]);
    fs::create_dir(root.join("src")).unwrap();
    fs::write(root.join("src/main.rs"), "fn main() {}\n").unwrap();
    fs::write(root.join("Cargo.toml"), "[package]\n").unwrap();
    fs::write(root.join("README.md"), "readme\n").unwrap();
    git(root, &["add", "."]);
    git(root, &["commit", "-q", "-m", "init"]);
    dir
}

fn probe(root: &Path) -> GitState {
    git_state(root, INPUTS, None, None)
}

#[test]
fn clean_checkout_reports_head_and_not_dirty() {
    if !git_available() {
        eprintln!("git not available; skipping");
        return;
    }
    let dir = fixture();
    let state = probe(dir.path());
    assert_eq!(state.sha, git(dir.path(), &["rev-parse", "HEAD"]));
    assert!(!state.dirty);
    assert!(!state.status_failed);
}

#[test]
fn unstaged_input_edit_is_dirty_and_revert_is_clean() {
    if !git_available() {
        return;
    }
    let dir = fixture();
    let file = dir.path().join("src/main.rs");
    fs::write(&file, "fn main() {} // edit\n").unwrap();
    assert!(probe(dir.path()).dirty);
    fs::write(&file, "fn main() {}\n").unwrap();
    assert!(!probe(dir.path()).dirty);
}

#[test]
fn untracked_file_under_input_is_dirty() {
    if !git_available() {
        return;
    }
    let dir = fixture();
    let extra = dir.path().join("src/tmp_probe.rs");
    fs::write(&extra, "").unwrap();
    assert!(probe(dir.path()).dirty);
    fs::remove_file(&extra).unwrap();
    assert!(!probe(dir.path()).dirty);
}

#[test]
fn non_input_edit_is_not_dirty() {
    if !git_available() {
        return;
    }
    let dir = fixture();
    fs::write(dir.path().join("README.md"), "changed\n").unwrap();
    fs::write(dir.path().join("notes.txt"), "untracked\n").unwrap();
    assert!(!probe(dir.path()).dirty);
}

#[test]
fn new_commit_moves_sha() {
    if !git_available() {
        return;
    }
    let dir = fixture();
    let before = probe(dir.path()).sha;
    git(
        dir.path(),
        &["commit", "-q", "--allow-empty", "-m", "empty"],
    );
    let after = probe(dir.path());
    assert_ne!(before, after.sha);
    assert_eq!(after.sha, git(dir.path(), &["rev-parse", "HEAD"]));
}

#[test]
fn failed_status_fails_closed() {
    if !git_available() {
        return;
    }
    let dir = fixture();
    // A corrupt index makes `git status` fail while `rev-parse HEAD` works.
    fs::write(dir.path().join(".git/index"), b"garbage").unwrap();
    let state = probe(dir.path());
    assert_eq!(state.sha, git(dir.path(), &["rev-parse", "HEAD"]));
    assert!(state.status_failed);
    assert!(state.dirty);
}

#[test]
fn status_mapping() {
    assert_eq!(dirty_from_status(Some("")), (false, false));
    assert_eq!(dirty_from_status(Some(" M src/main.rs")), (true, false));
    assert_eq!(dirty_from_status(None), (true, true));
}

#[test]
fn outside_checkout_uses_env_override_or_unknown() {
    let dir = tempfile::tempdir().unwrap();
    let none = git_state(dir.path(), INPUTS, None, None);
    assert_eq!(
        none,
        GitState {
            sha: "unknown".into(),
            dirty: false,
            status_failed: false
        }
    );
    let blank = git_state(dir.path(), INPUTS, Some("  "), None);
    assert_eq!(blank.sha, "unknown");
    let set = git_state(dir.path(), INPUTS, Some(" abc123 \n"), Some("true"));
    assert_eq!(
        set,
        GitState {
            sha: "abc123".into(),
            dirty: true,
            status_failed: false
        }
    );
}
