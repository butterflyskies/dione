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
    let set = git_state(
        dir.path(),
        INPUTS,
        Some(" 0123456789ABCDEF0123456789abcdef01234567 \n"),
        Some("true"),
    );
    assert_eq!(
        set,
        GitState {
            sha: "0123456789abcdef0123456789abcdef01234567".into(),
            dirty: true,
            status_failed: false
        }
    );
}

#[test]
fn unborn_head_in_checkout_fails_closed() {
    if !git_available() {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    git(dir.path(), &["init", "-q"]);
    let state = probe(dir.path());
    assert_eq!(
        state,
        GitState {
            sha: "unknown".into(),
            dirty: true,
            status_failed: true
        }
    );
    let with_env = git_state(
        dir.path(),
        INPUTS,
        Some("0123456789abcdef0123456789abcdef01234567"),
        Some("false"),
    );
    assert_eq!(
        with_env,
        GitState {
            sha: "0123456789abcdef0123456789abcdef01234567".into(),
            dirty: true,
            status_failed: true
        }
    );
}

#[test]
fn invalid_sha_override_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    for bad in [
        "abc123",
        "g123456789abcdef0123456789abcdef01234567",
        "0123456789abcdef0123456789abcdef012345678",
    ] {
        assert_eq!(normalize_sha(bad), None, "{bad}");
        assert_eq!(
            git_state(dir.path(), INPUTS, Some(bad), None).sha,
            "unknown"
        );
    }
}

/// End-to-end: a tiny crate whose build.rs uses the real directives must
/// re-embed the new SHA after a commit that touches no source file.
#[test]
fn cargo_rebuild_embeds_new_sha_after_empty_commit() {
    if !git_available() {
        return;
    }
    let dir = fixture();
    let root = dir.path();
    let support = concat!(env!("CARGO_MANIFEST_DIR"), "/build_support/git_state.rs");
    fs::write(
        root.join("Cargo.toml"),
        "[package]\nname = \"sha_fixture\"\nversion = \"0.0.0\"\nedition = \"2021\"\n\n[workspace]\n",
    )
    .unwrap();
    fs::write(
        root.join("build.rs"),
        format!(
            "include!({support:?});\nfn main() {{\n    let dir = std::path::PathBuf::from(std::env::var(\"CARGO_MANIFEST_DIR\").unwrap());\n    emit_cargo_directives(&dir, &[\"src\", \"build.rs\", \"Cargo.toml\"], \"FIXTURE\");\n}}\n"
        ),
    )
    .unwrap();
    fs::write(
        root.join("src/main.rs"),
        "fn main() { print!(\"{} {}\", env!(\"FIXTURE_GIT_SHA\"), env!(\"FIXTURE_GIT_DIRTY\")); }\n",
    )
    .unwrap();
    fs::write(root.join(".gitignore"), "/target\nCargo.lock\n").unwrap();
    git(root, &["add", "."]);
    git(root, &["commit", "-q", "-m", "fixture"]);

    // Build under Cargo's per-test scratch dir: /tmp may be mounted noexec.
    let target = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let run = || {
        let out = Command::new(env!("CARGO"))
            .args(["run", "-q", "--offline"])
            .current_dir(root)
            .env("CARGO_TARGET_DIR", target.path())
            .env_remove("FIXTURE_GIT_SHA")
            .env_remove("FIXTURE_GIT_DIRTY")
            .output()
            .expect("spawn cargo");
        assert!(out.status.success(), "cargo run failed: {out:?}");
        String::from_utf8(out.stdout).unwrap()
    };
    let first = run();
    assert_eq!(
        first,
        format!("{} false", git(root, &["rev-parse", "HEAD"]))
    );
    git(root, &["commit", "-q", "--allow-empty", "-m", "empty"]);
    let second = run();
    assert_eq!(
        second,
        format!("{} false", git(root, &["rev-parse", "HEAD"]))
    );
    assert_ne!(first, second);

    // Source edits must rerun the build script and flip the dirty flag.
    // Sleep past coarse mtime granularity so Cargo sees each rewrite.
    let head = git(root, &["rev-parse", "HEAD"]);
    let main_rs = root.join("src/main.rs");
    let original = fs::read_to_string(&main_rs).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(1100));
    fs::write(&main_rs, format!("{original}// edit\n")).unwrap();
    assert_eq!(run(), format!("{head} true"));
    std::thread::sleep(std::time::Duration::from_millis(1100));
    git(root, &["checkout", "--", "src/main.rs"]);
    assert_eq!(run(), format!("{head} false"));
}
