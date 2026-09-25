//! Build provenance embedded at compile time by `build.rs`.

/// Crate version from `Cargo.toml`.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// Full git commit SHA the binary was built from, or `"unknown"` when built
/// outside a git checkout without a `DIONE_GIT_SHA` override.
pub const GIT_SHA: &str = env!("DIONE_GIT_SHA");

/// Git-observed uncommitted or untracked changes in the named inputs at build
/// time (see `build.rs`); also true if a git probe failed. Not an attestation
/// of every compiled byte: git-ignored and assume-unchanged files are not seen.
pub const GIT_DIRTY: bool = const_str_eq(env!("DIONE_GIT_DIRTY"), "true");

/// Length of the abbreviated SHA shown in human-facing output.
const SHORT_SHA_LEN: usize = 12;

/// Human-facing version string: `0.x.y (abcdef123456[-dirty])`.
pub const LONG_VERSION: &str = if GIT_DIRTY {
    concat!(
        env!("CARGO_PKG_VERSION"),
        " (",
        env!("DIONE_GIT_SHA_SHORT"),
        "-dirty)"
    )
} else {
    concat!(
        env!("CARGO_PKG_VERSION"),
        " (",
        env!("DIONE_GIT_SHA_SHORT"),
        ")"
    )
};

/// Abbreviated SHA (first 12 characters), or the whole value if shorter.
pub fn short_sha() -> &'static str {
    GIT_SHA.get(..SHORT_SHA_LEN).unwrap_or(GIT_SHA)
}

const fn const_str_eq(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    if a.len() != b.len() {
        return false;
    }
    let mut i = 0;
    while i < a.len() {
        if a[i] != b[i] {
            return false;
        }
        i += 1;
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn long_version_starts_with_package_version_and_short_sha() {
        assert!(LONG_VERSION.starts_with(VERSION));
        assert!(LONG_VERSION.contains(short_sha()));
        assert_eq!(LONG_VERSION.ends_with("-dirty)"), GIT_DIRTY);
    }

    #[test]
    fn short_sha_is_a_prefix_of_full_sha() {
        assert!(GIT_SHA.starts_with(short_sha()));
        assert!(short_sha().len() <= SHORT_SHA_LEN);
    }
}
