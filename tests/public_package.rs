use regex::{Regex, RegexBuilder};
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::{
    fs,
    path::{Path, PathBuf},
    process::{Command, Output},
};

fn assert_toml_has_no_git_sources(name: &str, contents: &str) {
    fn visit(value: &toml::Value, path: &str) {
        match value {
            toml::Value::Table(table) => {
                for (key, child) in table {
                    let child_path = format!("{path}.{key}");
                    assert_ne!(key, "git", "{child_path} declares a git dependency");
                    if key == "source" {
                        assert!(
                            !child
                                .as_str()
                                .is_some_and(|source| source.starts_with("git+")),
                            "{child_path} contains a git package source"
                        );
                    }
                    visit(child, &child_path);
                }
            }
            toml::Value::Array(values) => {
                for (index, child) in values.iter().enumerate() {
                    visit(child, &format!("{path}[{index}]"));
                }
            }
            _ => {}
        }
    }

    let document: toml::Value = toml::from_str(contents)
        .unwrap_or_else(|error| panic!("{name} must contain valid TOML: {error}"));
    visit(&document, name);
}

fn private_dependency_name() -> String {
    ["cingu", "late"].concat()
}

fn extracted_dependency_name() -> String {
    ["auspex", "-core"].concat()
}

fn git_output(root: &Path, args: &[&str]) -> Output {
    Command::new("git")
        .args(args)
        .current_dir(root)
        .output()
        .expect("git must execute")
}

fn commit_fixture(root: &Path, message: &str) -> String {
    assert!(git_output(root, &["add", "."]).status.success());
    let commit = Command::new("git")
        .args([
            "-c",
            "user.name=Dione Tests",
            "-c",
            "user.email=dione-tests@example.invalid",
            "-c",
            "commit.gpgsign=false",
            "commit",
            "--quiet",
            "-m",
            message,
        ])
        .current_dir(root)
        .output()
        .expect("git commit must execute");
    assert!(
        commit.status.success(),
        "fixture commit failed: {}",
        String::from_utf8_lossy(&commit.stderr)
    );
    let revision = git_output(root, &["rev-parse", "HEAD"]);
    assert!(revision.status.success());
    String::from_utf8(revision.stdout)
        .expect("git revision must be UTF-8")
        .trim()
        .to_owned()
}

/// Runs release hygiene for a PR into an integration branch, or for a push.
/// Existing integration branches keep their counters (CODING_STANDARDS.md,
/// "Branches, versions, and releases"). See
/// [`run_release_hygiene_into_main`] for the release rules on `main` (#1035).
fn run_release_hygiene(
    root: &Path,
    event_name: &str,
    pr_base: &str,
    pr_head: &str,
    push_before: &str,
    push_after: &str,
) -> Output {
    release_hygiene(
        root,
        &[
            ("EVENT_NAME", event_name),
            ("PR_BASE", pr_base),
            ("PR_BASE_REF", "teams"),
            ("PR_HEAD", pr_head),
            ("PUSH_BEFORE", push_before),
            ("PUSH_AFTER", push_after),
        ],
    )
}

fn run_release_hygiene_into_main(root: &Path, pr_base: &str, pr_head: &str) -> Output {
    release_hygiene(
        root,
        &[
            ("EVENT_NAME", "pull_request"),
            ("PR_BASE", pr_base),
            ("PR_BASE_REF", "main"),
            ("PR_HEAD", pr_head),
            ("PUSH_BEFORE", ""),
            ("PUSH_AFTER", ""),
        ],
    )
}

fn release_hygiene(root: &Path, env: &[(&str, &str)]) -> Output {
    Command::new("sh")
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/.forgejo/scripts/release-hygiene.sh"
        ))
        .envs(env.iter().copied())
        .current_dir(root)
        .output()
        .expect("release-hygiene script must execute")
}

fn run_prepare_release(root: &Path, version: &str) -> Output {
    Command::new("sh")
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/scripts/prepare-release.sh"
        ))
        .arg(version)
        .current_dir(root)
        .output()
        .expect("prepare-release script must execute")
}

fn compile_patterns(source: &str) -> Vec<(String, Regex)> {
    let private_name = private_dependency_name();
    let long_canary = ["Mir", "anda"].concat();
    let short_canary = ["Mi", "ra"].concat();
    source
        .lines()
        .map(|line| {
            let (rule, pattern) = line
                .split_once('\t')
                .expect("structural package rule must have an ID and pattern");
            let pattern = pattern
                .replace("{PRIVATE_DEP}", &private_name)
                .replace("{CANARY_LONG}", &long_canary)
                .replace("{CANARY_SHORT}", &short_canary);
            let regex = RegexBuilder::new(&pattern)
                .case_insensitive(true)
                .build()
                .unwrap_or_else(|error| {
                    panic!("structural package rule {rule} is invalid: {error}")
                });
            (rule.to_owned(), regex)
        })
        .collect()
}

fn structural_patterns() -> Vec<(String, Regex)> {
    compile_patterns(include_str!(
        "../scripts/public-package-structural-patterns.txt"
    ))
}

fn member_patterns() -> Vec<(String, Regex)> {
    compile_patterns(include_str!(
        "../scripts/public-package-member-patterns.txt"
    ))
}

fn assert_public_tree(
    directory: &Path,
    patterns: &[(String, Regex)],
    member_patterns: &[(String, Regex)],
) {
    for entry in fs::read_dir(directory).expect("source directory must be readable") {
        let path = entry.expect("source entry must be readable").path();
        if path.is_dir() {
            if path
                .file_name()
                .is_some_and(|name| name == ".git" || name == "target")
            {
                continue;
            }
            assert_public_tree(&path, patterns, member_patterns);
        } else {
            let relative = path
                .strip_prefix(env!("CARGO_MANIFEST_DIR"))
                .expect("public tree path must remain inside the manifest root")
                .to_string_lossy();
            for (rule, pattern) in patterns {
                assert!(
                    !pattern.is_match(&relative),
                    "public tree filename violates structural package rule {rule}"
                );
            }
            for (rule, pattern) in member_patterns {
                assert!(
                    !pattern.is_match(&relative),
                    "public tree filename violates member package rule {rule}"
                );
            }
            let bytes = fs::read(&path).expect("public tree file must be readable");
            if let Ok(contents) = std::str::from_utf8(&bytes) {
                for (rule, pattern) in patterns {
                    assert!(
                        !pattern.is_match(contents),
                        "public tree content violates structural package rule {rule}"
                    );
                }
                // tools/voice-probe is a separate workspace that is neither a member
                // of the root workspace nor part of the published package. It pins a
                // songbird fork by git rev and cannot enter the root dependency graph.
                if path.file_name().is_some_and(|name| name == "Cargo.toml")
                    && !relative.starts_with("tools/voice-probe/")
                {
                    assert_toml_has_no_git_sources(&relative, contents);
                }
            }
        }
    }
}

#[test]
fn public_package_graph_has_no_private_adapter_dependency() {
    for (name, contents) in [
        ("Cargo.toml", include_str!("../Cargo.toml")),
        ("Cargo.lock", include_str!("../Cargo.lock")),
    ] {
        assert!(
            !contents
                .to_ascii_lowercase()
                .contains(&private_dependency_name()),
            "{name} contains a private package-graph reference"
        );
    }
}

#[test]
fn dione_no_longer_resolves_or_packages_the_extracted_crate() {
    let extracted = extracted_dependency_name();
    for (name, contents) in [
        ("Cargo.toml", include_str!("../Cargo.toml")),
        ("Cargo.lock", include_str!("../Cargo.lock")),
        (
            ".forgejo/workflows/linux.yml",
            include_str!("../.forgejo/workflows/linux.yml"),
        ),
        (
            ".github/workflows/publish-crate.yml",
            include_str!("../.github/workflows/publish-crate.yml"),
        ),
    ] {
        assert!(
            !contents.contains(&extracted),
            "{name} still resolves or packages the extracted crate"
        );
    }

    let metadata = Command::new(std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into()))
        .args(["metadata", "--locked", "--format-version", "1"])
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .output()
        .expect("cargo metadata must execute");
    assert!(
        metadata.status.success(),
        "cargo metadata failed: {}",
        String::from_utf8_lossy(&metadata.stderr)
    );
    let graph: serde_json::Value =
        serde_json::from_slice(&metadata.stdout).expect("cargo metadata must be JSON");
    assert!(
        graph["packages"]
            .as_array()
            .expect("metadata packages must be an array")
            .iter()
            .all(|package| package["name"] != extracted),
        "the resolved package graph still contains the extracted crate"
    );

    let package = Command::new(std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into()))
        .args([
            "package",
            "-p",
            "dione",
            "--list",
            "--locked",
            "--allow-dirty",
        ])
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .output()
        .expect("cargo package --list must execute");
    assert!(
        package.status.success(),
        "cargo package --list failed: {}",
        String::from_utf8_lossy(&package.stderr)
    );
    let removed_path = ["crates/", &extracted].concat();
    assert!(
        !String::from_utf8_lossy(&package.stdout).contains(&removed_path),
        "Dione's package still contains the extracted crate"
    );
}

#[test]
fn public_package_graph_has_no_git_dependencies() {
    assert_public_tree(
        Path::new(env!("CARGO_MANIFEST_DIR")),
        &structural_patterns(),
        &member_patterns(),
    );
    assert_toml_has_no_git_sources("Cargo.lock", include_str!("../Cargo.lock"));
}

#[test]
fn public_rust_sources_have_no_private_adapter_or_wiring() {
    assert_public_tree(
        Path::new(env!("CARGO_MANIFEST_DIR")),
        &structural_patterns(),
        &member_patterns(),
    );
}

fn create_package_fixture(temp: &tempfile::TempDir, name: &str, contents: &[u8]) -> PathBuf {
    let package_root = temp.path().join(format!("{name}-1.0.0"));
    fs::create_dir(&package_root).expect("package fixture directory must be created");
    fs::write(package_root.join("payload"), contents).expect("package fixture must be written");

    let archive = temp.path().join(format!("{name}.crate"));
    let status = Command::new("tar")
        .args(["czf"])
        .arg(&archive)
        .args(["-C"])
        .arg(temp.path())
        .arg(format!("{name}-1.0.0"))
        .status()
        .expect("tar must execute");
    assert!(status.success(), "package fixture must be archived");
    archive
}

fn create_cargo_package_with_file(temp: &tempfile::TempDir, file_name: &str) -> PathBuf {
    let package_root = temp.path().join("package");
    fs::create_dir_all(package_root.join("src"))
        .expect("Cargo package fixture source directory must be created");
    fs::write(
        package_root.join("Cargo.toml"),
        "[workspace]\n\n[package]\nname = \"newline-fixture\"\nversion = \"0.1.0\"\nedition = \"2024\"\n",
    )
    .expect("Cargo package fixture manifest must be written");
    fs::write(package_root.join("src/lib.rs"), "pub fn fixture() {}\n")
        .expect("Cargo package fixture source must be written");
    let fixture_file = package_root.join(file_name);
    if let Some(parent) = fixture_file.parent() {
        fs::create_dir_all(parent).expect("Cargo package fixture parent must be created");
    }
    fs::write(fixture_file, "public payload\n").expect("newline-name fixture must be written");

    let target = temp.path().join("target");
    let status = Command::new(std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into()))
        .args(["package", "--allow-dirty", "--no-verify"])
        .arg("--manifest-path")
        .arg(package_root.join("Cargo.toml"))
        .arg("--target-dir")
        .arg(&target)
        .status()
        .expect("cargo package must execute");
    assert!(status.success(), "Cargo package fixture must be archived");
    target.join("package/newline-fixture-0.1.0.crate")
}

fn verify_package_privacy(archive: &Path, marker_file: Option<&Path>) -> std::process::Output {
    let mut command = Command::new("sh");
    command.arg("scripts/verify-public-package-privacy.sh");
    if let Some(marker_file) = marker_file {
        command.args(["--forbidden-markers", marker_file.to_str().unwrap()]);
    }
    command
        .arg(archive)
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .output()
        .expect("package privacy verifier must execute")
}

#[test]
fn package_privacy_verifier_allows_public_name_and_binary_payloads() {
    let temp = tempfile::tempdir().expect("temporary directory must be created");
    let private_name = private_dependency_name();
    let mut contents = format!(
        "Historical note: Cingulate was the public project name.\n{}",
        ["https://github.com/butterflyskies/", &private_name, ".git"].concat()
    )
    .into_bytes();
    contents.insert(0, 0);
    let archive = create_package_fixture(&temp, "allowed", &contents);

    let output = verify_package_privacy(&archive, None);
    assert!(
        output.status.success(),
        "public name or binary fixture was rejected: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let text_archive = create_package_fixture(
        &temp,
        "public-name",
        b"Historical note: Cingulate was the public project name. See https://example.org/projects/Cingulate/history.\n",
    );
    let output = verify_package_privacy(&text_archive, None);
    assert!(
        output.status.success(),
        "the public historical name must remain allowed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn package_privacy_verifier_rejects_consented_name_canaries_case_insensitively() {
    for (name, canary) in [
        ("long-name", ["Mir", "anda"].concat()),
        ("short-name", ["Mi", "ra"].concat()),
    ] {
        for spelling in [canary.to_lowercase(), canary.to_uppercase()] {
            let temp = tempfile::tempdir().expect("temporary directory must be created");
            let archive = create_package_fixture(&temp, name, spelling.as_bytes());
            let output = verify_package_privacy(&archive, None);
            assert!(
                !output.status.success(),
                "{name} negative canary must be rejected case-insensitively"
            );
            assert!(
                !String::from_utf8_lossy(&output.stderr).contains(&spelling),
                "negative canary must not be echoed"
            );
        }
    }
}

#[test]
fn package_privacy_verifier_rejects_each_private_material_class() {
    let private_name = private_dependency_name();
    let fixtures = [
        (
            "source-url",
            ["https://github.com/butterflyskies/", &private_name, ".git"].concat(),
        ),
        (
            "source-path",
            ["/home/operator/dev/", &private_name, "/patterns.toml"].concat(),
        ),
        (
            "relative-source-path",
            ["../", &private_name, "/patterns.toml"].concat(),
        ),
        (
            "cargo-bare-relative-path",
            ["path = \"", &private_name, "\""].concat(),
        ),
        (
            "cargo-nested-relative-path",
            ["path = \"vendor/", &private_name, "\""].concat(),
        ),
        (
            "cargo-renamed-relative-path",
            [
                "adapter = { package = \"",
                &private_name,
                "\", path = \"",
                &private_name,
                "\" }",
            ]
            .concat(),
        ),
        (
            "portable-absolute-path",
            ["/opt/private/", &private_name, "/patterns.toml"].concat(),
        ),
        (
            "endpoint",
            [&private_name, ".classifier.svc.echoes"].concat(),
        ),
        ("adapter", [&private_name, "::PatternSet"].concat()),
        ("module", ["mod ", &private_name, ";"].concat()),
        ("use", ["use ", &private_name, ";"].concat()),
        (
            "crate-module",
            ["crate::", &private_name, "::PatternSet"].concat(),
        ),
    ];

    for (name, contents) in fixtures {
        let temp = tempfile::tempdir().expect("temporary directory must be created");
        let archive = create_package_fixture(&temp, name, contents.as_bytes());
        let output = verify_package_privacy(&archive, None);
        assert!(
            !output.status.success(),
            "{name} private-material fixture must be rejected"
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("public package contains forbidden private material"),
            "{name} rejection must identify the package boundary"
        );
        assert!(
            !stderr.contains(&contents),
            "{name} rejection must not echo private material"
        );
    }
}

#[test]
fn package_privacy_verifier_rejects_private_source_with_crlf_pattern_files() {
    let temp = tempfile::tempdir().expect("temporary directory must be created");
    let scripts = temp.path().join("scripts");
    fs::create_dir(&scripts).expect("scripts directory must be created");
    let source_scripts = Path::new(env!("CARGO_MANIFEST_DIR")).join("scripts");
    fs::copy(
        source_scripts.join("verify-public-package-privacy.sh"),
        scripts.join("verify-public-package-privacy.sh"),
    )
    .expect("privacy verifier must be copied");
    for name in [
        "public-package-structural-patterns.txt",
        "public-package-member-patterns.txt",
    ] {
        let source = fs::read(source_scripts.join(name)).expect("pattern file must be read");
        let crlf = String::from_utf8(source)
            .expect("pattern file must be UTF-8")
            .replace("\r\n", "\n")
            .replace('\n', "\r\n");
        fs::write(scripts.join(name), crlf).expect("CRLF pattern file must be written");
    }

    let verify = |archive: &Path| {
        Command::new("sh")
            .arg("scripts/verify-public-package-privacy.sh")
            .arg(archive)
            .current_dir(temp.path())
            .output()
            .expect("privacy verifier must execute")
    };

    let public_archive =
        create_package_fixture(&temp, "public-crlf-patterns", b"use serde::Serialize;\n");
    let public_output = verify(&public_archive);
    assert!(
        public_output.status.success(),
        "CRLF pattern files must still allow public source: {}",
        String::from_utf8_lossy(&public_output.stderr)
    );

    let source = format!("use {}::PatternSet;\n", private_dependency_name());
    let archive = create_package_fixture(&temp, "private-crlf-patterns", source.as_bytes());
    let output = verify(&archive);
    assert!(
        !output.status.success(),
        "CRLF pattern files must still reject private source"
    );
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("rule=structural-content:rust-use"),
        "privacy verifier must identify the private use rule"
    );
}

#[test]
fn package_privacy_verifier_uses_external_forbidden_markers_without_echoing_them() {
    for (name, marker, line_ending) in [
        ("synthetic-marker", ["fixture", "8f13c2"].join(":"), "\r\n"),
        (
            "private-data",
            ["house-only", "payload-7f3a"].join("-"),
            "\n",
        ),
    ] {
        let temp = tempfile::tempdir().expect("temporary directory must be created");
        let marker_file = temp.path().join("forbidden-markers");
        fs::write(&marker_file, format!("{marker}{line_ending}"))
            .expect("external marker fixture must be written");
        let archive = create_package_fixture(&temp, name, marker.as_bytes());

        let output = verify_package_privacy(&archive, Some(&marker_file));
        assert!(!output.status.success(), "{name} marker must be rejected");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains("public package contains forbidden private material"));
        assert!(
            !stderr.contains(&marker),
            "private marker must not be echoed"
        );
    }
}

#[test]
fn package_privacy_verifier_scans_cargo_newline_member_names_without_logging_them() {
    let temp = tempfile::tempdir().expect("temporary directory must be created");
    let marker = ["newline", "private", "marker"].join("-");
    let file_name = format!("archive-controlled-prefix\n{marker}.txt");
    let archive = create_cargo_package_with_file(&temp, &file_name);
    let marker_file = temp.path().join("forbidden-markers");
    fs::write(&marker_file, format!("{marker}\n"))
        .expect("external marker fixture must be written");

    let output = verify_package_privacy(&archive, Some(&marker_file));
    assert!(
        !output.status.success(),
        "newline member marker must be rejected"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("rule=external-name"));
    assert!(
        !stderr.contains(&marker),
        "private marker must not be echoed"
    );
    assert!(
        !stderr.contains("archive-controlled-prefix"),
        "archive-controlled filename must not be echoed"
    );
}

#[test]
fn package_privacy_verifier_rejects_private_cargo_member_component_without_logging_it() {
    let benign_temp = tempfile::tempdir().expect("temporary directory must be created");
    let benign_archive =
        create_cargo_package_with_file(&benign_temp, "vendor/public-adapter/patterns.toml");
    let output = verify_package_privacy(&benign_archive, None);
    assert!(
        output.status.success(),
        "benign nested Cargo member must remain allowed: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let private_temp = tempfile::tempdir().expect("temporary directory must be created");
    let private_name = private_dependency_name();
    let private_member = ["vendor/", &private_name, "/patterns.toml"].concat();
    let private_archive = create_cargo_package_with_file(&private_temp, &private_member);
    let output = verify_package_privacy(&private_archive, None);
    assert!(
        !output.status.success(),
        "nested private Cargo member must be rejected"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("rule=structural-member:private-path-component"));
    assert!(
        !stderr.contains(&private_name),
        "private member component must not be logged"
    );
    assert!(
        !stderr.contains("vendor/"),
        "archive member path must not be logged"
    );
}

#[cfg(unix)]
#[test]
fn package_privacy_verifier_fails_closed_without_logging_on_grep_read_error() {
    let temp = tempfile::tempdir().expect("temporary directory must be created");
    let archive = create_package_fixture(&temp, "read-error", b"public payload");
    let bin = temp.path().join("bin");
    fs::create_dir(&bin).expect("test bin directory must be created");
    let real_grep = Command::new("sh")
        .args(["-c", "command -v grep"])
        .output()
        .expect("grep lookup must execute");
    assert!(real_grep.status.success(), "grep must be available");
    let real_grep = String::from_utf8(real_grep.stdout)
        .expect("grep path must be UTF-8")
        .trim()
        .to_owned();
    let wrapper = bin.join("grep");
    fs::write(
        &wrapper,
        format!("#!/bin/sh\ncase $* in *payload*) exit 2 ;; esac\nexec {real_grep} \"$@\"\n"),
    )
    .expect("grep wrapper must be written");
    fs::set_permissions(&wrapper, fs::Permissions::from_mode(0o755))
        .expect("grep wrapper must be executable");

    let path = std::env::var_os("PATH").unwrap_or_default();
    let output = Command::new("sh")
        .arg("scripts/verify-public-package-privacy.sh")
        .arg(&archive)
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .env(
            "PATH",
            format!("{}:{}", bin.display(), path.to_string_lossy()),
        )
        .output()
        .expect("package privacy verifier must execute");
    assert!(!output.status.success(), "grep read error must fail closed");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("rule=file-scan-error"));
    assert!(
        !stderr.contains("payload"),
        "scanned path must not be logged"
    );
}

#[test]
fn package_privacy_verifier_fails_closed_for_missing_or_empty_marker_source() {
    let temp = tempfile::tempdir().expect("temporary directory must be created");
    let archive = create_package_fixture(&temp, "marker-source", b"public payload");

    for marker_file in [
        temp.path().join("missing-markers"),
        temp.path().join("empty-markers"),
    ] {
        if marker_file.ends_with("empty-markers") {
            fs::write(&marker_file, []).expect("empty marker fixture must be written");
        }
        let output = verify_package_privacy(&archive, Some(&marker_file));
        assert_eq!(output.status.code(), Some(2));
        assert!(
            String::from_utf8_lossy(&output.stderr)
                .contains("forbidden-marker file must exist and be non-empty")
        );
    }

    let blank_marker_file = temp.path().join("blank-markers");
    fs::write(&blank_marker_file, b"valid-marker\r\n \t\r\n")
        .expect("blank marker fixture must be written");
    let output = verify_package_privacy(&archive, Some(&blank_marker_file));
    assert_eq!(output.status.code(), Some(2));
    assert!(
        String::from_utf8_lossy(&output.stderr)
            .contains("forbidden-marker file contains a blank marker")
    );
}

#[test]
fn release_version_helper_reads_dione_package() {
    let output = Command::new("sh")
        .arg("scripts/workspace-package-version.sh")
        .arg("dione")
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .output()
        .expect("version helper must execute");

    assert!(
        output.status.success(),
        "version helper failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&output.stdout).trim(),
        env!("CARGO_PKG_VERSION")
    );
}

#[test]
fn release_preserves_tokenless_dione_verification_and_reconciliation() {
    let workflow = include_str!("../.github/workflows/publish-crate.yml");
    let (verify_dione, remaining) = workflow
        .split_once("\n  publish-crate:")
        .expect("release workflow must separate Dione verification from publication");
    let (publish_dione, reconcile_dione) = remaining
        .split_once("\n  reconcile-dione:")
        .expect("release workflow must reconcile Dione outside the OIDC job");

    assert_eq!(
        workflow
            .matches("scripts/verify-public-package-privacy.sh")
            .count(),
        workflow.matches("cargo package -p").count(),
        "every exact package archive must cross the privacy verifier"
    );
    assert!(workflow.contains("scripts/crates-io-package-state.sh dione"));
    assert!(workflow.contains("scripts/verify-crates-io-owners.sh dione"));
    assert!(workflow.contains("github:butterflyskies:lacuna-blinkers"));
    assert!(workflow.contains("github:butterflyskies:superadmins"));
    assert!(!verify_dione.contains("CARGO_REGISTRY_TOKEN"));
    assert!(!verify_dione.contains("id-token: write"));
    assert!(!reconcile_dione.contains("CARGO_REGISTRY_TOKEN"));
    assert!(!reconcile_dione.contains("id-token: write"));
    assert!(reconcile_dione.contains("needs: [verify-dione, publish-crate]"));
    assert!(reconcile_dione.contains(
        "always() &&\n      needs.verify-dione.result == 'success' &&\n      (needs.publish-crate.result == 'success' || needs.publish-crate.result == 'skipped')"
    ));
    assert!(publish_dione.contains("id-token: write"));
    assert!(workflow.contains("group: publish-crate-${{ inputs.tag }}"));
    assert!(publish_dione.contains("cargo package -p dione --locked --no-verify"));
    assert!(!publish_dione.contains("cargo package -p dione --locked\n"));
    assert!(publish_dione.contains("cargo publish -p dione --locked --no-verify"));
    assert!(reconcile_dione.contains("Reconcile exact Dione registry state"));
    assert!(reconcile_dione.contains("cargo package -p dione --locked\n"));

    let upload_step = publish_dione
        .split_once("- name: Upload pre-verified")
        .expect("publish workflow must have a privileged upload step")
        .1;
    let (upload_command, upload_env) = upload_step
        .split_once("\n        env:")
        .expect("upload step must scope its token in an env block");
    assert!(upload_command.contains("continue-on-error: true"));
    assert!(upload_command.contains("run: cargo publish"));
    assert!(upload_env.contains("CARGO_REGISTRY_TOKEN"));
    assert!(!upload_command.contains("scripts/crates-io-package-state.sh"));
    assert!(!upload_command.contains("cargo package"));
    assert!(!upload_env.contains("scripts/crates-io-package-state.sh"));
    assert!(!upload_env.contains("cargo package"));
}

#[test]
fn forgejo_ci_gates_pull_requests_and_tags_only_qualified_trusted_main() {
    let workflow = include_str!("../.forgejo/workflows/linux.yml");
    let release_hygiene_script = include_str!("../.forgejo/scripts/release-hygiene.sh");
    let semver_helper = include_str!("../scripts/semver-is-greater.sh");
    let rust_toolchain = include_str!("../rust-toolchain.toml");
    let github_ci = include_str!("../.github/workflows/build.yml");
    let github_release = include_str!("../.github/workflows/release.yml");

    let forgejo_triggers = "on:\n  push:\n    branches: [main, develop]\n  pull_request:\n    branches:\n      - main\n      - develop\n      - refactor/vertical-slices\n      - refactor/teams-identities-publication\n      - fix/reply-secure-publication\n      - publication/secure-management-tools\n      - publication/secure-query-tools\n      - publication/secure-reply-teams-base\n      - refactor/owned-durable-admission\n      - refactor/discord-query-observation-errors\n      - refactor/generic-durable-store\n      - feat/rook-event-ingress\n";
    assert!(workflow.contains(forgejo_triggers));
    let protected_runs =
        "cancel-in-progress: ${{ forgejo.ref_name != 'main' && forgejo.ref_name != 'develop' }}";
    assert!(workflow.contains(protected_runs));
    assert!(!workflow.contains("\n  workflow_dispatch:"));
    assert_eq!(workflow.matches("toolchain: \"1.98.0\"").count(), 8);
    assert!(!workflow.contains("1.95.0"));
    assert!(workflow.contains("cargo +1.98.0 check --workspace --all-targets --locked"));
    assert!(!workflow.contains("toolchain: stable"));
    assert!(workflow.contains("run: cargo fmt -- --check"));
    assert!(!workflow.contains("--config imports_granularity"));
    assert!(rust_toolchain.contains("channel = \"1.98.0\""));
    assert!(rust_toolchain.contains("components = [\"clippy\", \"rustfmt\"]"));

    let hygiene = workflow
        .split_once("\n  hygiene:")
        .expect("release hygiene must be part of the required workflow")
        .1
        .split_once("\n  format:")
        .expect("format must follow release hygiene")
        .0;
    assert!(hygiene.contains("EVENT_NAME: ${{ forgejo.event_name }}"));
    assert!(hygiene.contains("PR_BASE: ${{ forgejo.event.pull_request.base.sha }}"));
    assert!(hygiene.contains("PR_HEAD: ${{ forgejo.event.pull_request.head.sha }}"));
    assert!(hygiene.contains("PUSH_BEFORE: ${{ forgejo.event.before }}"));
    assert!(hygiene.contains("PUSH_AFTER: ${{ forgejo.sha }}"));
    assert!(hygiene.contains("run: sh .forgejo/scripts/release-hygiene.sh"));
    assert!(release_hygiene_script.contains("git merge-base \"$PR_BASE\" \"$PR_HEAD\""));
    assert!(release_hygiene_script.contains("VERSION_BASE=\"$PR_BASE\""));
    assert!(release_hygiene_script.contains("AFTER=\"$PR_HEAD\""));
    assert!(release_hygiene_script.contains("CHANGE_BASE=\"$PUSH_BEFORE\""));
    assert!(release_hygiene_script.contains("VERSION_BASE=\"$CHANGE_BASE\""));
    assert!(release_hygiene_script.contains("AFTER=\"$PUSH_AFTER\""));
    assert!(release_hygiene_script.contains("sh scripts/semver-is-greater.sh"));
    assert!(semver_helper.contains("if (!valid_semver(left) || !valid_semver(right)) exit 2"));
    assert!(release_hygiene_script.contains("git diff --name-only \"$CHANGE_BASE\" \"$AFTER\""));
    assert!(release_hygiene_script.contains("git show \"${AFTER}:CHANGELOG.md\""));
    assert!(release_hygiene_script.contains("awk -v heading=\"## [${new_version}]\""));
    assert!(release_hygiene_script.contains("$0 == heading { found = 1 }"));
    assert!(release_hygiene_script.contains("index($0, heading \" - \") == 1"));

    let package = workflow
        .split_once("\n  package:")
        .expect("Forgejo CI must retain its public package boundary job")
        .1
        .split_once("\n  msrv:")
        .expect("the package boundary must remain separate from MSRV")
        .0;
    assert_eq!(
        package.matches("cargo package -p dione --locked\n").count(),
        1
    );
    let package_lines = package.lines().map(str::trim).collect::<Vec<_>>();
    let archive_package_calls = package_lines
        .iter()
        .enumerate()
        .filter(|(_, line)| line.starts_with("cargo package -p ") && !line.contains(" --list"))
        .collect::<Vec<_>>();
    assert_eq!(archive_package_calls.len(), 1);
    assert_eq!(
        package
            .matches("scripts/verify-public-package-privacy.sh")
            .count(),
        archive_package_calls.len(),
        "every archive-producing package call must cross the privacy verifier"
    );
    for (index, _) in archive_package_calls {
        assert!(
            package_lines
                .get(index + 2)
                .is_some_and(|line| line.contains("_crate=\"target/package/")),
            "each package archive must resolve to its exact versioned path"
        );
        assert!(
            package_lines
                .get(index + 3)
                .is_some_and(|line| line.starts_with("scripts/verify-public-package-privacy.sh")),
            "each resolved package archive must immediately cross the privacy verifier"
        );
    }
    assert!(package.contains(
        "cargo package -p dione --locked\n          dione_version=\"$(scripts/workspace-package-version.sh dione)\"\n          dione_crate=\"target/package/dione-${dione_version}.crate\"\n          scripts/verify-public-package-privacy.sh \"${dione_crate}\""
    ));

    let required = workflow
        .split_once("\n  required:")
        .expect("all PR checks must feed one required status")
        .1
        .split_once("\n  release-tag:")
        .expect("required checks must precede release tagging")
        .0;
    assert!(required.starts_with("\n    name: Required checks\n"));
    assert!(
        required.contains(
            "needs: [hygiene, format, lint, test, package, msrv, build, audit, extension]"
        )
    );
    assert!(required.contains("if: ${{ always() }}"));
    assert!(
        required.contains("run: |\n          sh .forgejo/scripts/require-successful-checks.sh")
    );
    for job in [
        "hygiene",
        "format",
        "lint",
        "test",
        "package",
        "msrv",
        "build",
        "audit",
        "extension",
    ] {
        assert_eq!(
            required
                .matches(&format!("\"{job}=${{{{ needs.{job}.result }}}}\""))
                .count(),
            1,
            "required status must inspect {job} exactly once"
        );
    }
    let legacy_hygiene = include_str!("../.forgejo/workflows/release-hygiene.yml");
    assert!(legacy_hygiene.contains("name: Release Hygiene"));
    assert!(legacy_hygiene.contains("name: Version + changelog accompany source changes"));
    assert!(legacy_hygiene.contains(forgejo_triggers));
    assert!(legacy_hygiene.contains(protected_runs));
    for gate in [hygiene, legacy_hygiene] {
        assert!(gate.contains("PUSH_REF: ${{ forgejo.ref }}"));
        assert!(gate.contains("PR_BASE_REF: ${{ forgejo.event.pull_request.base.ref }}"));
    }
    assert!(legacy_hygiene.contains("run: sh .forgejo/scripts/release-hygiene.sh"));

    let release_tag = workflow
        .split_once("\n  release-tag:")
        .expect("Forgejo CI must retain its trusted-main release tag job")
        .1;
    assert!(release_tag.starts_with(
        "\n    name: Annotated release tag\n    if: ${{ forgejo.event_name == 'push' && forgejo.ref == 'refs/heads/main' }}"
    ));
    assert!(release_tag.contains("needs: [required]"));
    assert!(release_tag.contains("fetch-depth: 0"));
    assert!(release_tag.contains("ref: ${{ forgejo.sha }}"));
    assert_eq!(workflow.matches("persist-credentials: true").count(), 0);
    assert_eq!(workflow.matches("persist-credentials: false").count(), 14);
    assert!(release_tag.contains("persist-credentials: false"));
    assert!(!release_tag.contains("token:"));
    assert!(!release_tag.contains("contents: write"));
    assert!(!workflow.contains("cargo publish"));
    assert!(!workflow.contains("release-artifact"));
    assert!(!workflow.contains("upload-artifact"));
    assert!(release_tag.contains("EXPECTED_COMMIT: ${{ forgejo.sha }}"));
    assert!(release_tag.contains("PUSH_BEFORE: ${{ forgejo.event.before }}"));
    assert!(release_tag.contains("run: sh scripts/tag-qualified-release.sh"));
    assert!(release_tag.contains(
        "uses: https://github.com/dtolnay/rust-toolchain@3c5f7ea28cd621ae0bf5283f0e981fb97b8a7af9"
    ));
    assert!(release_tag.contains("toolchain: \"1.98.0\""));

    let tagger = include_str!("../scripts/tag-qualified-release.sh");
    assert!(
        tagger.contains("git merge-base --is-ancestor \"${PUSH_BEFORE}\" \"${actual_commit}\"")
    );
    assert!(
        tagger.contains("git diff --quiet \"${PUSH_BEFORE}\" \"${actual_commit}\" -- Cargo.toml")
    );
    assert!(tagger.contains("sh scripts/semver-is-greater.sh"));
    assert!(tagger.contains("bootstrap_untagged_version=0.42.0"));
    assert!(tagger.contains("pre-automation untagged bootstrap version; not backfilling"));
    assert!(!tagger.contains("${PUSH_BEFORE}:scripts/tag-qualified-release.sh"));
    assert!(tagger.contains("awk -v heading=\"## [${version}]\""));
    assert!(tagger.contains("$0 == heading { found = 1 }"));
    assert!(tagger.contains("index($0, heading \" - \") == 1"));
    assert!(tagger.contains("git tag --annotate \"${tag}\""));
    let pushes = tagger
        .lines()
        .map(str::trim)
        .filter(|line| line.starts_with("release_git push"))
        .collect::<Vec<_>>();
    assert_eq!(
        pushes,
        ["release_git push \"$release_remote\" \"refs/tags/${tag}\""]
    );
    assert!(!tagger.contains("--force"));
    assert!(!tagger.contains("--tags"));
    assert!(!tagger.contains("+refs/"));

    assert!(!std::path::Path::new(".github/workflows/tag-release.yml").exists());
    assert!(github_release.contains("gh release create \"$TAG_NAME\" --verify-tag"));

    assert!(github_native_build_contract(github_ci));
    assert!(!github_ci.contains("universal-apple-darwin"));
    assert!(github_release.contains("dione-${TAG_NAME}-${{ matrix.target }}"));
    assert!(!workflow.contains("macos-latest"));
    assert!(!workflow.contains("universal-apple-darwin"));

    let msrv = workflow
        .split_once("\n  msrv:")
        .expect("Forgejo CI must preserve the GitHub MSRV gate")
        .1
        .split_once("\n  build:")
        .expect("MSRV must remain separate from the release build")
        .0;
    assert!(msrv.contains("toolchain: \"1.98.0\""));
    assert!(msrv.contains("cargo +1.98.0 check --workspace --all-targets --locked"));
    assert!(msrv.contains("persist-credentials: false"));
    let build = workflow
        .split_once("\n  build:")
        .expect("Forgejo CI must build release binaries")
        .1
        .split_once("\n  audit:")
        .expect("the release build must remain separate from the audit")
        .0;
    assert!(build.contains("cargo build --release --workspace --bins --locked"));
    assert!(build.contains("./target/release/dione --version"));
    assert!(build.contains("persist-credentials: false"));
    assert!(github_ci.contains("toolchain: \"1.98.0\""));
    assert!(github_ci.contains("key: msrv-1.98"));
    assert!(github_ci.contains("cargo +1.98.0 check --workspace --all-targets --locked"));
}

fn github_native_build_contract(workflow: &str) -> bool {
    let Some((_, native_build)) = workflow.split_once("\n  native-build:") else {
        return false;
    };
    let native_build = native_build
        .split_inclusive('\n')
        .take_while(|line| {
            let heading = line.split_once('#').map_or(*line, |(heading, _)| heading);
            !(line.starts_with("  ")
                && !line.starts_with("   ")
                && heading.trim_end().ends_with(':'))
        })
        .collect::<String>();

    native_build.contains("name: Native release build (${{ matrix.os }})")
        && native_build.contains("os: [ubuntu-latest, macos-latest]")
        && native_build.contains("runs-on: ${{ matrix.os }}")
        && native_build.contains("key: ${{ matrix.os }}")
        && native_build.contains("\n      - run: cargo build --release\n")
        && !native_build.contains("--target")
}

#[test]
fn github_native_build_rejects_targeted_or_moved_build_steps() {
    let workflow = include_str!("../.github/workflows/build.yml");
    let build_step = "      - run: cargo build --release\n";
    assert!(github_native_build_contract(workflow));

    let targeted = workflow.replacen(
        build_step,
        "      - run: cargo build --release --target aarch64-apple-darwin\n",
        1,
    );
    assert_ne!(targeted, workflow);
    assert!(!github_native_build_contract(&targeted));

    let moved = workflow.replacen(build_step, "", 1).replacen(
        "      - run: cargo nextest run --workspace --no-fail-fast\n",
        &format!("      - run: cargo nextest run --workspace --no-fail-fast\n{build_step}"),
        1,
    );
    assert_ne!(moved, workflow);
    let test_job = moved
        .split_once("\n  native-build:")
        .expect("mutated workflow must retain the native-build job")
        .0;
    assert!(test_job.contains(build_step));
    assert!(!github_native_build_contract(&moved));

    let intervening_sibling = workflow.replacen(build_step, "", 1).replacen(
        "\n  msrv:",
        &format!("\n  extra-build:\n    runs-on: ubuntu-latest\n    steps:\n{build_step}\n  msrv:"),
        1,
    );
    assert_ne!(intervening_sibling, workflow);
    assert!(intervening_sibling.contains("\n  extra-build:\n"));
    assert_eq!(intervening_sibling.matches(build_step).count(), 1);
    assert!(!github_native_build_contract(&intervening_sibling));

    let commented_sibling = intervening_sibling.replacen(
        "\n  extra-build:\n",
        "\n  extra-build: # separate sibling job\n",
        1,
    );
    assert_ne!(commented_sibling, intervening_sibling);
    assert_eq!(commented_sibling.matches(build_step).count(), 1);
    assert!(!github_native_build_contract(&commented_sibling));

    let msrv_step = "      - run: cargo +1.98.0 check --workspace --all-targets --locked\n";
    let commented_msrv = workflow
        .replacen(build_step, "", 1)
        .replacen("\n  msrv:\n", "\n  msrv: # separate job\n", 1)
        .replacen(msrv_step, &format!("{msrv_step}{build_step}"), 1);
    assert_ne!(commented_msrv, workflow);
    assert!(commented_msrv.contains("\n  msrv: # separate job\n"));
    assert_eq!(commented_msrv.matches(build_step).count(), 1);
    let msrv_job = commented_msrv
        .split_once("\n  msrv: # separate job\n")
        .expect("mutated workflow must retain the commented MSRV job")
        .1;
    assert!(msrv_job.contains(&format!("{msrv_step}{build_step}")));
    assert!(!github_native_build_contract(&commented_msrv));
}

/// #623: a pull request can't change what checks its release metadata.
#[test]
fn release_metadata_is_checked_by_the_base_branch() {
    let workflow = include_str!("../.forgejo/workflows/release-metadata.yml");
    assert!(workflow.contains("on:\n  pull_request_target:\n"));
    assert!(!workflow.contains("\n  pull_request:\n"));
    assert!(workflow.contains("ref: ${{ forgejo.event.pull_request.base.ref }}"));
    assert_eq!(workflow.matches("uses: ").count(), 1);
    assert_eq!(workflow.matches("run: ").count(), 1);
    assert!(workflow.contains("run: sh .forgejo/scripts/release-metadata.sh"));

    let script = include_str!("../.forgejo/scripts/release-metadata.sh");
    for command in ["git checkout", "git switch", "git reset", "git worktree"] {
        assert!(
            !script.contains(command),
            "the head must stay data: {command}"
        );
    }
}

#[test]
fn forgejo_workflows_reject_ignored_permissions_fields() {
    for entry in fs::read_dir(".forgejo/workflows").expect("Forgejo workflows must be readable") {
        let path = entry.expect("workflow entry must be readable").path();
        if !matches!(
            path.extension().and_then(|extension| extension.to_str()),
            Some("yml" | "yaml")
        ) {
            continue;
        }
        let workflow = fs::read_to_string(&path).expect("Forgejo workflow must be UTF-8");
        assert!(
            !workflow
                .lines()
                .any(|line| line.trim_start().starts_with("permissions:")),
            "{} declares a permissions field that Forgejo ignores",
            path.display()
        );
    }
}

#[test]
fn forgejo_required_check_rejects_failed_skipped_and_missing_jobs() {
    let script = ".forgejo/scripts/require-successful-checks.sh";
    let jobs = [
        "hygiene",
        "format",
        "lint",
        "test",
        "package",
        "msrv",
        "build",
        "audit",
        "extension",
    ];
    let mut results = jobs.map(|job| format!("{job}=success"));
    let run = |values: &[String]| {
        Command::new("sh")
            .arg(script)
            .args(values)
            .output()
            .expect("required-check script must execute")
    };

    assert!(run(&results).status.success());
    for (index, job) in jobs.iter().enumerate() {
        for outcome in ["failure", "skipped", "cancelled", ""] {
            results[index] = format!("{job}={outcome}");
            let output = run(&results);
            assert!(
                !output.status.success(),
                "a {outcome:?} {job} job must block the required status"
            );
            assert!(String::from_utf8_lossy(&output.stderr).contains(&format!("{job}=")));
        }
        results[index] = format!("{job}=success");
    }
    assert!(!run(&results[..8]).status.success());
    let unknown = jobs.map(|_| "x=success".to_owned());
    assert!(!run(&unknown).status.success(), "job names must be checked");
}

#[test]
fn every_ci_workflow_pins_rust_toolchains_exactly() {
    let floating_stable = Regex::new(r#"(?m)^\s*toolchain:\s*[\"']?stable[\"']?\s*$"#)
        .expect("floating-stable detector must compile");

    for directory in [".github/workflows", ".forgejo/workflows"] {
        for entry in fs::read_dir(directory).expect("workflow directory must be readable") {
            let path = entry.expect("workflow entry must be readable").path();
            if !matches!(
                path.extension().and_then(|extension| extension.to_str()),
                Some("yml" | "yaml")
            ) {
                continue;
            }
            let workflow = fs::read_to_string(&path).expect("workflow must be readable as UTF-8");
            assert!(
                !floating_stable.is_match(&workflow),
                "{} contains a floating stable Rust toolchain",
                path.display()
            );
        }
    }
}

#[test]
fn release_hygiene_checks_the_event_change_set_in_real_git_dags() {
    let temp = tempfile::tempdir().expect("temporary repository must be created");
    let root = temp.path();
    fs::create_dir(root.join("src")).expect("fixture source directory must be created");
    fs::create_dir(root.join("scripts")).expect("fixture scripts directory must be created");
    fs::write(
        root.join("scripts/semver-is-greater.sh"),
        include_str!("../scripts/semver-is-greater.sh"),
    )
    .expect("SemVer helper fixture must be written");
    fs::write(
        root.join("Cargo.toml"),
        "[package]\nname = \"fixture\"\nversion = \"0.1.0\"\n",
    )
    .expect("fixture manifest must be written");
    fs::write(root.join("CHANGELOG.md"), "## [0.1.0]\n\nInitial.\n")
        .expect("fixture changelog must be written");
    fs::write(root.join("src/lib.rs"), "pub fn initial() {}\n")
        .expect("fixture source must be written");
    fs::write(root.join("README.md"), "fixture\n").expect("fixture readme must be written");
    assert!(git_output(root, &["init", "--quiet"]).status.success());
    let common_base = commit_fixture(root, "base");

    assert!(
        git_output(
            root,
            &["checkout", "--quiet", "-b", "unbumped-pr", &common_base]
        )
        .status
        .success()
    );
    fs::write(root.join("src/lib.rs"), "pub fn unbumped() {}\n")
        .expect("unbumped source must be written");
    let unbumped_pr = commit_fixture(root, "unbumped source PR");

    assert!(
        git_output(
            root,
            &["checkout", "--quiet", "-b", "advanced-main", &common_base]
        )
        .status
        .success()
    );
    fs::write(
        root.join("Cargo.toml"),
        "[package]\nname = \"fixture\"\nversion = \"0.2.0\"\n",
    )
    .expect("advanced manifest must be written");
    fs::write(
        root.join("CHANGELOG.md"),
        "## [0.2.0]\n\nMain release.\n\n## [0.1.0]\n\nInitial.\n",
    )
    .expect("advanced changelog must be written");
    let advanced_main = commit_fixture(root, "main release");

    let behind_main =
        run_release_hygiene(root, "pull_request", &advanced_main, &unbumped_pr, "", "");
    assert_eq!(
        behind_main.status.code(),
        Some(1),
        "behind-main check returned stdout={} stderr={}",
        String::from_utf8_lossy(&behind_main.stdout),
        String::from_utf8_lossy(&behind_main.stderr)
    );
    assert!(String::from_utf8_lossy(&behind_main.stdout).contains(
        "without a version change, so CHANGELOG.md needs an entry added under '## [Unreleased]'"
    ));

    assert!(
        git_output(
            root,
            &["checkout", "--quiet", "-b", "colliding-pr", &common_base]
        )
        .status
        .success()
    );
    fs::write(root.join("src/lib.rs"), "pub fn colliding() {}\n")
        .expect("colliding source must be written");
    fs::write(
        root.join("Cargo.toml"),
        "[package]\nname = \"fixture\"\nversion = \"0.2.0\"\n",
    )
    .expect("colliding manifest must be written");
    fs::write(
        root.join("CHANGELOG.md"),
        "## [0.2.0]\n\nPR release.\n\n## [0.1.0]\n\nInitial.\n",
    )
    .expect("colliding changelog must be written");
    let colliding_pr = commit_fixture(root, "colliding source PR");
    let collision =
        run_release_hygiene(root, "pull_request", &advanced_main, &colliding_pr, "", "");
    assert_eq!(collision.status.code(), Some(1));
    assert!(
        String::from_utf8_lossy(&collision.stdout)
            .contains("version 0.2.0 is not greater than current base version 0.2.0")
    );

    assert!(
        git_output(
            root,
            &["checkout", "--quiet", "-b", "downgrade-pr", &advanced_main]
        )
        .status
        .success()
    );
    fs::write(root.join("src/lib.rs"), "pub fn downgraded() {}\n")
        .expect("downgraded source must be written");
    fs::write(
        root.join("Cargo.toml"),
        "[package]\nname = \"fixture\"\nversion = \"0.1.0\"\n",
    )
    .expect("downgraded manifest must be written");
    let downgrade_pr = commit_fixture(root, "downgraded source PR");
    let downgrade =
        run_release_hygiene(root, "pull_request", &advanced_main, &downgrade_pr, "", "");
    assert_eq!(downgrade.status.code(), Some(1));
    assert!(
        String::from_utf8_lossy(&downgrade.stdout)
            .contains("version 0.1.0 is not greater than current base version 0.2.0")
    );

    assert!(
        git_output(
            root,
            &["checkout", "--quiet", "-b", "invalid-pr", &advanced_main]
        )
        .status
        .success()
    );
    fs::write(root.join("src/lib.rs"), "pub fn invalid() {}\n")
        .expect("invalid-version source must be written");
    fs::write(
        root.join("Cargo.toml"),
        "[package]\nname = \"fixture\"\nversion = \"banana\"\n",
    )
    .expect("invalid manifest must be written");
    fs::write(
        root.join("CHANGELOG.md"),
        "## [banana]\n\nInvalid release.\n\n## [0.2.0]\n\nMain release.\n",
    )
    .expect("invalid-version changelog must be written");
    let invalid_pr = commit_fixture(root, "invalid-version source PR");
    let invalid = run_release_hygiene(root, "pull_request", &advanced_main, &invalid_pr, "", "");
    assert_eq!(invalid.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&invalid.stdout).contains("must be valid SemVer"));

    assert!(
        git_output(
            root,
            &["checkout", "--quiet", "-b", "near-match-pr", &advanced_main]
        )
        .status
        .success()
    );
    fs::write(root.join("src/lib.rs"), "pub fn near_match() {}\n")
        .expect("near-match source must be written");
    fs::write(
        root.join("Cargo.toml"),
        "[package]\nname = \"fixture\"\nversion = \"1.2.3\"\n",
    )
    .expect("near-match manifest must be written");
    fs::write(
        root.join("CHANGELOG.md"),
        "## [1x2y3]\n\nNot the requested release.\n\n## [0.2.0]\n\nMain release.\n",
    )
    .expect("near-match changelog must be written");
    let near_match_pr = commit_fixture(root, "near-match changelog PR");
    let near_match =
        run_release_hygiene(root, "pull_request", &advanced_main, &near_match_pr, "", "");
    assert_eq!(near_match.status.code(), Some(1));
    assert!(
        String::from_utf8_lossy(&near_match.stdout)
            .contains("CHANGELOG.md has no '## [1.2.3]' entry")
    );

    assert!(
        git_output(
            root,
            &[
                "checkout",
                "--quiet",
                "-b",
                "prerelease-near-match-pr",
                &advanced_main,
            ]
        )
        .status
        .success()
    );
    fs::write(
        root.join("src/lib.rs"),
        "pub fn prerelease_near_match() {}\n",
    )
    .expect("prerelease near-match source must be written");
    fs::write(
        root.join("Cargo.toml"),
        "[package]\nname = \"fixture\"\nversion = \"1.2.3-rc.1\"\n",
    )
    .expect("prerelease near-match manifest must be written");
    fs::write(
        root.join("CHANGELOG.md"),
        "## [1.2.3-rcX1]\n\nNot the requested prerelease.\n\n## [0.2.0]\n\nMain release.\n",
    )
    .expect("prerelease near-match changelog must be written");
    let prerelease_near_match_pr = commit_fixture(root, "prerelease near-match changelog PR");
    let prerelease_near_match = run_release_hygiene(
        root,
        "pull_request",
        &advanced_main,
        &prerelease_near_match_pr,
        "",
        "",
    );
    assert_eq!(prerelease_near_match.status.code(), Some(1));
    assert!(
        String::from_utf8_lossy(&prerelease_near_match.stdout)
            .contains("CHANGELOG.md has no '## [1.2.3-rc.1]' entry")
    );

    assert!(
        git_output(
            root,
            &[
                "checkout",
                "--quiet",
                "-b",
                "malformed-date-pr",
                &advanced_main,
            ]
        )
        .status
        .success()
    );
    fs::write(
        root.join("src/lib.rs"),
        "pub fn malformed_release_date() {}\n",
    )
    .expect("malformed release date source must be written");
    fs::write(
        root.join("Cargo.toml"),
        "[package]\nname = \"fixture\"\nversion = \"1.2.4\"\n",
    )
    .expect("malformed release date manifest must be written");
    fs::write(
        root.join("CHANGELOG.md"),
        "## [1.2.4] - eventually\n\nNot a canonical dated release.\n\n## [0.2.0]\n\nMain release.\n",
    )
    .expect("malformed release date changelog must be written");
    let malformed_date_pr = commit_fixture(root, "malformed release date PR");
    let malformed_date = run_release_hygiene(
        root,
        "pull_request",
        &advanced_main,
        &malformed_date_pr,
        "",
        "",
    );
    assert_eq!(malformed_date.status.code(), Some(1));
    assert!(
        String::from_utf8_lossy(&malformed_date.stdout)
            .contains("CHANGELOG.md has no '## [1.2.4]' entry")
    );

    assert!(
        git_output(
            root,
            &[
                "checkout",
                "--quiet",
                "-b",
                "dated-release-pr",
                &advanced_main,
            ]
        )
        .status
        .success()
    );
    fs::write(root.join("src/lib.rs"), "pub fn dated_release() {}\n")
        .expect("dated release source must be written");
    fs::write(
        root.join("Cargo.toml"),
        "[package]\nname = \"fixture\"\nversion = \"0.3.1\"\n",
    )
    .expect("dated release manifest must be written");
    fs::write(
        root.join("CHANGELOG.md"),
        "## [0.3.1] - 2026-09-14\n\nDated release.\n\n## [0.2.0]\n\nMain release.\n",
    )
    .expect("dated release changelog must be written");
    let dated_release_pr = commit_fixture(root, "dated release PR");
    assert!(
        run_release_hygiene(
            root,
            "pull_request",
            &advanced_main,
            &dated_release_pr,
            "",
            "",
        )
        .status
        .success()
    );

    assert!(
        git_output(
            root,
            &["checkout", "--quiet", "-b", "valid-pr", &advanced_main]
        )
        .status
        .success()
    );
    fs::write(root.join("src/lib.rs"), "pub fn valid() {}\n")
        .expect("valid source must be written");
    fs::write(
        root.join("Cargo.toml"),
        "[package]\nname = \"fixture\"\nversion = \"0.3.0\"\n",
    )
    .expect("valid manifest must be written");
    fs::write(
        root.join("CHANGELOG.md"),
        "## [0.3.0]\n\nPR release.\n\n## [0.2.0]\n\nMain release.\n",
    )
    .expect("valid changelog must be written");
    let valid_pr = commit_fixture(root, "valid source PR");
    assert!(
        run_release_hygiene(root, "pull_request", &advanced_main, &valid_pr, "", "")
            .status
            .success()
    );

    assert!(
        git_output(
            root,
            &["checkout", "--quiet", "-b", "metadata-pr", &advanced_main]
        )
        .status
        .success()
    );
    fs::write(root.join("README.md"), "metadata only\n")
        .expect("metadata-only change must be written");
    let metadata_pr = commit_fixture(root, "metadata-only PR");
    assert!(
        run_release_hygiene(root, "pull_request", &advanced_main, &metadata_pr, "", "")
            .status
            .success()
    );

    // #1035: a source change that leaves the version alone records itself
    // under `## [Unreleased]`; a later release PR turns that into a version.
    assert!(
        git_output(
            root,
            &["checkout", "--quiet", "-b", "unreleased-pr", &common_base]
        )
        .status
        .success()
    );
    fs::write(root.join("src/lib.rs"), "pub fn unreleased() {}\n")
        .expect("unreleased source must be written");
    fs::write(
        root.join("CHANGELOG.md"),
        "## [Unreleased]\n\n- Feature entry.\n\n## [0.1.0]\n\nInitial.\n",
    )
    .expect("unreleased changelog must be written");
    let unreleased_pr = commit_fixture(root, "unreleased source PR");
    let behind_with_entry =
        run_release_hygiene(root, "pull_request", &advanced_main, &unreleased_pr, "", "");
    assert!(
        behind_with_entry.status.success(),
        "an unbumped PR behind main passes on its Unreleased entry: stdout={}",
        String::from_utf8_lossy(&behind_with_entry.stdout)
    );
    assert!(
        run_release_hygiene(root, "push", "", "", &common_base, &unreleased_pr)
            .status
            .success()
    );

    fs::write(root.join("src/lib.rs"), "pub fn unreleased_again() {}\n")
        .expect("second unreleased source must be written");
    let no_new_entry = commit_fixture(root, "source change reusing the old entry");
    let reused = run_release_hygiene(root, "pull_request", &unreleased_pr, &no_new_entry, "", "");
    assert_eq!(
        reused.status.code(),
        Some(1),
        "an existing Unreleased entry does not cover a new source change"
    );
    assert!(
        String::from_utf8_lossy(&reused.stdout)
            .contains("needs an entry added under '## [Unreleased]'")
    );

    fs::write(
        root.join("CHANGELOG.md"),
        "## [Unreleased]\n\n- Feature entry.\n- Second entry.\n\n## [0.1.0]\n\nInitial.\n",
    )
    .expect("second unreleased entry must be written");
    let second_entry = commit_fixture(root, "second unreleased entry");
    assert!(
        run_release_hygiene(root, "pull_request", &unreleased_pr, &second_entry, "", "")
            .status
            .success()
    );

    assert!(
        !run_release_hygiene(root, "push", "", "", &common_base, &unbumped_pr)
            .status
            .success()
    );
    let pushed_bump = run_release_hygiene(root, "push", "", "", &advanced_main, &valid_pr);
    assert_eq!(
        pushed_bump.status.code(),
        Some(1),
        "main takes no src/ change that also moves the version (#1035)"
    );
    assert!(String::from_utf8_lossy(&pushed_bump.stdout).contains("leaves the version alone"));
}

#[test]
fn release_prs_into_main_move_unreleased_and_feature_prs_leave_the_version() {
    let temp = tempfile::tempdir().expect("temporary repository must be created");
    let root = temp.path();
    fs::create_dir(root.join("src")).expect("fixture source directory must be created");
    fs::create_dir(root.join("scripts")).expect("fixture scripts directory must be created");
    fs::write(
        root.join("scripts/semver-is-greater.sh"),
        include_str!("../scripts/semver-is-greater.sh"),
    )
    .expect("SemVer helper fixture must be written");
    fs::write(
        root.join("Cargo.toml"),
        "[package]\nname = \"fixture\"\nversion = \"0.1.0\"\n",
    )
    .expect("fixture manifest must be written");
    fs::write(
        root.join("Cargo.lock"),
        "version = 4\n\n[[package]]\nname = \"fixture\"\nversion = \"0.1.0\"\n",
    )
    .expect("fixture lockfile must be written");
    fs::write(
        root.join("CHANGELOG.md"),
        "# Changelog\n\n## [Unreleased]\n\n## [0.1.0]\n\nInitial.\n",
    )
    .expect("fixture changelog must be written");
    fs::write(root.join("src/lib.rs"), "pub fn initial() {}\n")
        .expect("fixture source must be written");
    assert!(git_output(root, &["init", "--quiet"]).status.success());
    let main = commit_fixture(root, "base");
    let stdout = |output: &Output| String::from_utf8_lossy(&output.stdout).into_owned();
    let checkout = |name: &str, from: &str| {
        assert!(
            git_output(root, &["checkout", "--quiet", "-b", name, from])
                .status
                .success()
        );
    };
    let changelog = |body: &str| {
        fs::write(root.join("CHANGELOG.md"), body).expect("changelog must be written");
    };

    // Nothing to release from an empty Unreleased.
    let empty = run_prepare_release(root, "0.2.0");
    assert_eq!(empty.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&empty.stderr).contains("nothing to release"));

    // A feature: src/ plus a new entry, version untouched.
    checkout("feature", &main);
    fs::write(root.join("src/lib.rs"), "pub fn feature() {}\n").expect("source must be written");
    changelog("# Changelog\n\n## [Unreleased]\n\n- Feature.\n\n## [0.1.0]\n\nInitial.\n");
    let feature = commit_fixture(root, "feature");
    let output = run_release_hygiene_into_main(root, &main, &feature);
    assert!(output.status.success(), "feature PR: {}", stdout(&output));

    // Deleting an entry or adding only a subheading is not an added entry.
    checkout("subheading-only", &feature);
    fs::write(root.join("src/lib.rs"), "pub fn subheading() {}\n").expect("source must be written");
    changelog(
        "# Changelog\n\n## [Unreleased]\n\n### Fixed\n\n- Feature.\n\n## [0.1.0]\n\nInitial.\n",
    );
    let subheading_only = commit_fixture(root, "subheading only");
    let output = run_release_hygiene_into_main(root, &feature, &subheading_only);
    assert_eq!(output.status.code(), Some(1), "{}", stdout(&output));
    checkout("whitespace-only", &feature);
    fs::write(root.join("src/lib.rs"), "pub fn whitespace() {}\n").expect("source must be written");
    changelog("# Changelog\n\n## [Unreleased]\n\n- Feature. \t\n\n## [0.1.0]\n\nInitial.\n");
    let whitespace_only = commit_fixture(root, "trailing whitespace only");
    assert_eq!(
        run_release_hygiene_into_main(root, &feature, &whitespace_only)
            .status
            .code(),
        Some(1),
        "trailing whitespace on an existing entry is not a new entry"
    );
    checkout("deletion-only", &feature);
    fs::write(root.join("src/lib.rs"), "pub fn deletion() {}\n").expect("source must be written");
    changelog("# Changelog\n\n## [Unreleased]\n\n## [0.1.0]\n\nInitial.\n");
    let deletion_only = commit_fixture(root, "deletion only");
    assert_eq!(
        run_release_hygiene_into_main(root, &feature, &deletion_only)
            .status
            .code(),
        Some(1)
    );
    checkout("second-unreleased", &feature);
    fs::write(root.join("src/lib.rs"), "pub fn second() {}\n").expect("source must be written");
    changelog(
        "# Changelog\n\n## [Unreleased]\n\n- Feature.\n\n## [0.1.0]\n\nInitial.\n\n## [Unreleased]\n\n- Hidden.\n",
    );
    let second_heading = commit_fixture(root, "second Unreleased heading");
    let output = run_release_hygiene_into_main(root, &feature, &second_heading);
    assert_eq!(output.status.code(), Some(1));
    assert!(stdout(&output).contains("exactly one '## [Unreleased]' heading"));

    // A feature PR into main may not bump the old way.
    checkout("bumping-feature", &main);
    fs::write(root.join("src/lib.rs"), "pub fn bumped() {}\n").expect("source must be written");
    fs::write(
        root.join("Cargo.toml"),
        "[package]\nname = \"fixture\"\nversion = \"0.2.0\"\n",
    )
    .expect("manifest must be written");
    changelog(
        "# Changelog\n\n## [Unreleased]\n\n## [0.2.0]\n\n- Bumped.\n\n## [0.1.0]\n\nInitial.\n",
    );
    let bumping = commit_fixture(root, "feature that bumps");
    let output = run_release_hygiene_into_main(root, &main, &bumping);
    assert_eq!(output.status.code(), Some(1));
    assert!(stdout(&output).contains("leaves the version alone"));

    // The release PR that prepare-release.sh makes passes the release rules.
    checkout("release", &feature);
    let prepared = run_prepare_release(root, "0.2.0");
    assert!(
        prepared.status.success(),
        "prepare-release: {}",
        String::from_utf8_lossy(&prepared.stderr)
    );
    assert_eq!(
        fs::read_to_string(root.join("CHANGELOG.md")).unwrap(),
        "# Changelog\n\n## [Unreleased]\n\n## [0.2.0]\n\n- Feature.\n\n## [0.1.0]\n\nInitial.\n"
    );
    assert!(
        fs::read_to_string(root.join("Cargo.toml"))
            .unwrap()
            .contains("version = \"0.2.0\"")
    );
    assert!(
        fs::read_to_string(root.join("Cargo.lock"))
            .unwrap()
            .contains("name = \"fixture\"\nversion = \"0.2.0\"")
    );
    let release = commit_fixture(root, "release 0.2.0");
    let output = run_release_hygiene_into_main(root, &feature, &release);
    assert!(output.status.success(), "release PR: {}", stdout(&output));
    assert!(
        run_release_hygiene(root, "push", "", "", &feature, &release)
            .status
            .success(),
        "the release push to main passes"
    );
    // The lockfile has to stay and give the root package the new version.
    for (name, lockfile, refusal) in [
        (
            "stale-lockfile",
            Some("version = 4\n\n[[package]]\nname = \"fixture\"\nversion = \"0.1.0\"\n"),
            "does not give the root package that version",
        ),
        (
            "deleted-lockfile",
            None,
            "a release can't remove Cargo.lock",
        ),
    ] {
        checkout(name, &release);
        match lockfile {
            Some(text) => fs::write(root.join("Cargo.lock"), text),
            None => fs::remove_file(root.join("Cargo.lock")),
        }
        .expect("fixture lockfile must change");
        let head = commit_fixture(root, name);
        let output = run_release_hygiene_into_main(root, &feature, &head);
        assert_eq!(output.status.code(), Some(1), "{name}: {}", stdout(&output));
        assert!(
            stdout(&output).contains(refusal),
            "{name}: {}",
            stdout(&output)
        );
    }
    for refused in ["0.2.0", "0.1.5", "v0.3.0", "banana"] {
        assert!(
            !run_prepare_release(root, refused).status.success(),
            "prepare-release must refuse {refused}"
        );
    }

    // Hand-made releases without src/ changes still get the release checks.
    let release_variant = |name: &str, version: &str, body: &str| {
        checkout(name, &feature);
        fs::write(
            root.join("Cargo.toml"),
            format!("[package]\nname = \"fixture\"\nversion = \"{version}\"\n"),
        )
        .expect("manifest must be written");
        changelog(body);
        let head = commit_fixture(root, name);
        run_release_hygiene_into_main(root, &feature, &head)
    };
    let downgrade = release_variant(
        "downgrade",
        "0.0.9",
        "# Changelog\n\n## [Unreleased]\n\n## [0.0.9]\n\n- Feature.\n\n## [0.1.0]\n\nInitial.\n",
    );
    assert_eq!(downgrade.status.code(), Some(1), "{}", stdout(&downgrade));
    assert!(stdout(&downgrade).contains("not greater than current base version 0.1.0"));
    let invalid = release_variant(
        "invalid",
        "banana",
        "# Changelog\n\n## [Unreleased]\n\n## [banana]\n\n- Feature.\n\n## [0.1.0]\n\nInitial.\n",
    );
    assert_eq!(invalid.status.code(), Some(2));
    let no_heading = release_variant(
        "no-heading",
        "0.2.0",
        "# Changelog\n\n## [Unreleased]\n\n- Feature.\n\n## [0.1.0]\n\nInitial.\n",
    );
    assert_eq!(no_heading.status.code(), Some(1));
    assert!(stdout(&no_heading).contains("no '## [0.2.0]' entry"));
    let left_entries = release_variant(
        "left-entries",
        "0.2.0",
        "# Changelog\n\n## [Unreleased]\n\n- Feature.\n\n## [0.2.0]\n\n- Feature.\n\n## [0.1.0]\n\nInitial.\n",
    );
    assert_eq!(left_entries.status.code(), Some(1));
    assert!(stdout(&left_entries).contains("Unreleased still has entries"));
    checkout("empty-release", &main);
    fs::write(
        root.join("Cargo.toml"),
        "[package]\nname = \"fixture\"\nversion = \"0.2.0\"\n",
    )
    .expect("manifest must be written");
    changelog("# Changelog\n\n## [Unreleased]\n\n## [0.2.0]\n\n## [0.1.0]\n\nInitial.\n");
    let empty_release = commit_fixture(root, "release from nothing");
    let output = run_release_hygiene_into_main(root, &main, &empty_release);
    assert_eq!(output.status.code(), Some(1));
    assert!(stdout(&output).contains("cut from an empty '## [Unreleased]' section"));

    // Roll out develop. A source change lands there, not directly on main.
    let update = |name: &str, commit: &str| {
        assert!(
            git_output(root, &["update-ref", name, commit])
                .status
                .success()
        );
    };
    let into_develop = |base: &str, head: &str| {
        release_hygiene(
            root,
            &[
                ("EVENT_NAME", "pull_request"),
                ("PR_BASE_REF", "develop"),
                ("PR_BASE", base),
                ("PR_HEAD", head),
            ],
        )
    };
    update("refs/remotes/origin/main", &main);
    update("refs/remotes/origin/develop", &feature);
    assert!(into_develop(&main, &feature).status.success());
    assert!(!into_develop(&feature, &subheading_only).status.success());
    assert!(!into_develop(&feature, &release).status.success());
    assert!(
        !run_release_hygiene_into_main(root, &main, &feature)
            .status
            .success()
    );
    assert!(
        !run_release_hygiene_into_main(root, &main, &bumping)
            .status
            .success()
    );

    // Only the final release commit must be metadata-only, even if develop advances.
    checkout("newer", &feature);
    changelog("# Changelog\n\n## [Unreleased]\n\n- Newer.\n- Feature.\n\n## [0.1.0]\n\nInitial.\n");
    let newer = commit_fixture(root, "newer work");
    update("refs/remotes/origin/develop", &newer);
    let output = run_release_hygiene_into_main(root, &main, &release);
    assert!(
        output.status.success(),
        "aggregate release: {}",
        stdout(&output)
    );
    assert!(
        run_release_hygiene(root, "push", "", "", &main, &release)
            .status
            .success()
    );
    // Squashing the release into main loses its develop parent. The back-merge
    // must still distinguish the released entries from newer work.
    checkout("squashed-release", &main);
    assert!(
        git_output(root, &["checkout", &release, "--", "."])
            .status
            .success()
    );
    let release = commit_fixture(root, "squash release into main");
    update("refs/remotes/origin/main", &release);
    checkout("back-merge", &newer);
    assert!(
        git_output(
            root,
            &[
                "-c",
                "user.name=Dione Tests",
                "-c",
                "user.email=dione-tests@example.invalid",
                "merge",
                "--no-commit",
                "-s",
                "ours",
                &release
            ]
        )
        .status
        .success()
    );
    assert!(
        git_output(
            root,
            &["checkout", &release, "--", "Cargo.toml", "Cargo.lock"]
        )
        .status
        .success()
    );
    changelog(
        "# Changelog\n\n## [Unreleased]\n\n- Newer.\n\n## [0.2.0]\n\n- Feature.\n\n## [0.1.0]\n\nInitial.\n",
    );
    let sync = commit_fixture(root, "import release");
    assert!(into_develop(&newer, &sync).status.success());
    let push_sync = |after: &str| {
        release_hygiene(
            root,
            &[
                ("EVENT_NAME", "push"),
                ("PUSH_REF", "refs/heads/develop"),
                ("PUSH_BEFORE", &newer),
                ("PUSH_AFTER", after),
            ],
        )
    };
    assert!(push_sync(&sync).status.success());

    // Taking main's copy in a changelog conflict loses the newer entry.
    assert!(
        git_output(root, &["checkout", &release, "--", "CHANGELOG.md"])
            .status
            .success()
    );
    let dropped = commit_fixture(root, "take main changelog");
    assert!(!into_develop(&newer, &dropped).status.success());
    assert!(!push_sync(&dropped).status.success());

    // The same tree without main ancestry breaks the next release cut.
    checkout("squashed-sync", &newer);
    assert!(
        git_output(root, &["checkout", &sync, "--", "."])
            .status
            .success()
    );
    let squashed = commit_fixture(root, "squash release sync");
    assert!(!push_sync(&squashed).status.success());
}

#[test]
fn source_stable_crate_comparison_ignores_only_generated_vcs_info() {
    let temp = tempfile::tempdir().expect("temporary directory must be created");
    let local_root = temp.path().join("local/example-1.0.0");
    let remote_root = temp.path().join("remote/example-1.0.0");
    fs::create_dir_all(&local_root).expect("local crate tree must be created");
    fs::create_dir_all(&remote_root).expect("remote crate tree must be created");

    for root in [&local_root, &remote_root] {
        fs::write(
            root.join("Cargo.toml"),
            "[package]\nname='example'\nversion='1.0.0'\n",
        )
        .expect("manifest fixture must be written");
        fs::create_dir(root.join("nested")).expect("nested fixture directory must be created");
        fs::write(root.join("nested/.cargo_vcs_info.json"), "domain content")
            .expect("nested fixture must be written");
    }
    fs::write(local_root.join(".cargo_vcs_info.json"), r#"{"sha1":"old"}"#)
        .expect("local VCS fixture must be written");
    fs::write(
        remote_root.join(".cargo_vcs_info.json"),
        r#"{"sha1":"new"}"#,
    )
    .expect("remote VCS fixture must be written");

    let local_crate = temp.path().join("local.crate");
    let remote_crate = temp.path().join("remote.crate");
    for (parent, archive) in [
        (local_root.parent().unwrap(), &local_crate),
        (remote_root.parent().unwrap(), &remote_crate),
    ] {
        let status = Command::new("tar")
            .args(["czf"])
            .arg(archive)
            .args(["-C"])
            .arg(parent)
            .arg("example-1.0.0")
            .status()
            .expect("tar must execute");
        assert!(status.success(), "crate fixture must be archived");
    }

    let compare = || {
        Command::new("sh")
            .arg("scripts/compare-crate-contents.sh")
            .arg(&local_crate)
            .arg(&remote_crate)
            .current_dir(env!("CARGO_MANIFEST_DIR"))
            .status()
            .expect("crate comparison must execute")
    };
    assert!(
        compare().success(),
        "VCS receipt differences must be ignored"
    );

    fs::write(
        remote_root.join("nested/.cargo_vcs_info.json"),
        "changed domain content",
    )
    .expect("changed nested fixture must be written");
    let status = Command::new("tar")
        .args(["czf"])
        .arg(&remote_crate)
        .args(["-C"])
        .arg(remote_root.parent().unwrap())
        .arg("example-1.0.0")
        .status()
        .expect("tar must execute");
    assert!(status.success(), "changed crate fixture must be archived");
    assert!(
        !compare().success(),
        "nested files named like the generated root receipt must remain protected"
    );

    fs::write(
        remote_root.join("nested/.cargo_vcs_info.json"),
        "domain content",
    )
    .expect("nested fixture must be restored");
    fs::write(
        remote_root.join("Cargo.toml"),
        "[package]\nname='example'\nversion='1.0.1'\n",
    )
    .expect("changed manifest fixture must be written");
    let status = Command::new("tar")
        .args(["czf"])
        .arg(&remote_crate)
        .args(["-C"])
        .arg(remote_root.parent().unwrap())
        .arg("example-1.0.0")
        .status()
        .expect("tar must execute");
    assert!(status.success(), "changed crate fixture must be archived");
    assert!(
        !compare().success(),
        "publishable source differences must still be rejected"
    );
}
