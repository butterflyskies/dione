//! `git_state` must ignore an inherited `GIT_DIR` (or similar) pointing at
//! another repository. Its own test binary, since it mutates process env.

include!("../build_support/git_state.rs");

use std::{fs, path::Path, process::Command};

fn git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .args(args)
        .current_dir(dir)
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .output()
        .expect("spawn git");
    assert!(out.status.success(), "git {args:?} failed: {out:?}");
    String::from_utf8(out.stdout).unwrap().trim().to_owned()
}

fn repo(contents: &str) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    git(root, &["init", "-q"]);
    git(root, &["config", "user.email", "test@example.invalid"]);
    git(root, &["config", "user.name", "test"]);
    git(root, &["config", "commit.gpgsign", "false"]);
    fs::create_dir(root.join("src")).unwrap();
    fs::write(root.join("src/main.rs"), contents).unwrap();
    git(root, &["add", "."]);
    git(root, &["commit", "-q", "-m", contents]);
    dir
}

#[test]
fn inherited_git_dir_does_not_redirect_probe() {
    if Command::new("git").arg("--version").output().is_err() {
        return;
    }
    let target = repo("target");
    let other = repo("other");
    // Dirty the other repo so a leaked GIT_DIR/GIT_WORK_TREE would also show.
    fs::write(other.path().join("src/main.rs"), "changed").unwrap();
    // SAFETY: this test binary has a single test, so no other thread reads
    // the environment concurrently.
    unsafe {
        std::env::set_var("GIT_DIR", other.path().join(".git"));
        std::env::set_var("GIT_WORK_TREE", other.path());
    }
    let state = git_state(target.path(), &["src"], None, None);
    assert_eq!(state.sha, git(target.path(), &["rev-parse", "HEAD"]));
    assert_ne!(state.sha, git(other.path(), &["rev-parse", "HEAD"]));
    assert!(!state.dirty);
}
