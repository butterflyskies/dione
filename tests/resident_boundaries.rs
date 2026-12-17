//! Platforms and hosts meet only at `src/delivery.rs` (#796).
//!
//! Production code in a platform module never names a host, and production
//! code in a host module never names a platform. Test code may name both,
//! because it wires real hosts to real platforms. The version 1 OMP inbox
//! reader is the one exemption: version 1 stored platform payloads.

use regex::Regex;
use std::{
    fs,
    path::{Path, PathBuf},
};

const PLATFORMS: [&str; 3] = ["src/periapsis", "src/slack", "src/teams"];
const HOSTS: [&str; 2] = ["src/codex", "src/harness"];
const EXEMPT: [&str; 1] = ["src/harness/omp_session/codec/v1.rs"];
/// Imports of a platform module, its types, and the platform variants of the
/// shared event key.
const PLATFORM_NAMES: &str = r"\b(periapsis::|slack::|teams::|Periapsis[A-Z]\w*|Slack[A-Z]\w*|Teams[A-Z]\w*|ProviderEventKey::(Periapsis|Slack|Teams|periapsis|slack|teams)\b)";

fn sources(root: &Path, directory: &str) -> Vec<PathBuf> {
    let mut pending = vec![root.join(directory)];
    let mut files = vec![root.join(format!("{directory}.rs"))];
    while let Some(directory) = pending.pop() {
        for entry in fs::read_dir(&directory).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                pending.push(path);
            } else if path.extension().is_some_and(|extension| extension == "rs") {
                files.push(path);
            }
        }
    }
    files.retain(|path| path.exists());
    files
}

/// The file's production code: no test files, inline test modules, comments
/// or string literals.
fn production(root: &Path, path: &Path) -> Option<String> {
    let relative = path
        .strip_prefix(root)
        .unwrap()
        .to_string_lossy()
        .replace('\\', "/");
    let name = path.file_name().unwrap().to_string_lossy();
    if EXEMPT.contains(&relative.as_str())
        || name.ends_with("tests.rs")
        || name == "test_support.rs"
    {
        return None;
    }
    let text = fs::read_to_string(path).unwrap();
    let tests = Regex::new(r"#\[cfg\(test\)\]\n(pub(\(\w+\))? )?mod tests \{").unwrap();
    let code = match tests.find(&text) {
        Some(start) => &text[..start.start()],
        None => &text,
    };
    let strings = Regex::new(r#""(\\.|[^"\\])*""#).unwrap();
    let code = code
        .lines()
        .filter(|line| !line.trim_start().starts_with("//"))
        .map(|line| strings.replace_all(line, "\"\"").into_owned())
        .collect::<Vec<_>>()
        .join("\n");
    Some(code)
}

fn violations(root: &Path, directories: &[&str], names: &Regex) -> Vec<String> {
    directories
        .iter()
        .flat_map(|directory| sources(root, directory))
        .filter_map(|path| production(root, &path).map(|code| (path, code)))
        .flat_map(|(path, code)| {
            names
                .find_iter(&code)
                .map(|name| format!("{}: {}", path.display(), name.as_str()))
                .collect::<Vec<_>>()
        })
        .collect()
}

#[test]
fn no_platform_module_names_a_host() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let hosts =
        Regex::new(r"\b(codex::|harness::|omp_session\b|Codex[A-Z]\w*|Omp[A-Z]\w*)").unwrap();
    let found = violations(root, &PLATFORMS, &hosts);
    assert!(found.is_empty(), "{found:#?}");
}

#[test]
fn no_host_module_names_a_platform() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let platforms = Regex::new(PLATFORM_NAMES).unwrap();
    let found = violations(root, &HOSTS, &platforms);
    assert!(found.is_empty(), "{found:#?}");
}

#[test]
fn the_checks_catch_a_platform_name_in_host_code() {
    let platforms = Regex::new(PLATFORM_NAMES).unwrap();
    let v1 = fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("src/harness/omp_session/codec/v1.rs"),
    )
    .unwrap();
    assert!(
        platforms.is_match(&v1),
        "the exempt reader should still name platforms"
    );
}
