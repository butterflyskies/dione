//! Embed build provenance (git commit SHA and dirty flag) via `vergen-gitcl`.
//!
//! vergen emits `VERGEN_GIT_SHA` and `VERGEN_GIT_DIRTY` by shelling out to
//! the system `git`. This script maps them to `DIONE_GIT_SHA`,
//! `DIONE_GIT_SHA_SHORT`, and `DIONE_GIT_DIRTY`.
//!
//! - `git_dirty` is `git status --porcelain` over the whole work tree,
//!   untracked files included (vergen's definition), not a named-inputs list.
//! - Outside a git checkout vergen emits its `VERGEN_IDEMPOTENT_OUTPUT`
//!   placeholder; we map that to `"unknown"` / not dirty.
//! - Override: setting `VERGEN_GIT_SHA` / `VERGEN_GIT_DIRTY` at build time
//!   makes vergen skip git for that key and pass the value through (used for
//!   the crates.io tarball). `VERGEN_IDEMPOTENT=1` forces the placeholder.
//!
//! Freshness: vergen watches only `.git/HEAD` and the current ref. Its
//! `rerun-if-changed=build.rs` also disables Cargo's default "any package
//! file" rerun, so we add the inputs and the git index ourselves; otherwise
//! an unstaged edit would not flip `git_dirty`.

use vergen_gitcl::{Emitter, Gitcl};

const PLACEHOLDER: &str = "VERGEN_IDEMPOTENT_OUTPUT";

fn main() {
    let gitcl = Gitcl::builder()
        .sha(false)
        .dirty(true)
        .vcs_info_fallback(true)
        .build();
    let mut out = Vec::new();
    let ok = Emitter::default()
        .add_instructions(&gitcl)
        .and_then(|e| e.emit_to(&mut out))
        .is_ok();
    let out = String::from_utf8_lossy(&out);
    let mut sha = "unknown".to_owned();
    let mut dirty = !ok;
    for line in out.lines() {
        if let Some(v) = line.strip_prefix("cargo:rustc-env=VERGEN_GIT_SHA=") {
            if v != PLACEHOLDER {
                sha = v.to_owned();
            }
        } else if let Some(v) = line.strip_prefix("cargo:rustc-env=VERGEN_GIT_DIRTY=") {
            dirty |= v == "true";
        } else {
            println!("{line}");
        }
    }
    let short = sha.get(..12).unwrap_or(&sha);
    println!("cargo:rustc-env=DIONE_GIT_SHA={sha}");
    println!("cargo:rustc-env=DIONE_GIT_SHA_SHORT={short}");
    println!("cargo:rustc-env=DIONE_GIT_DIRTY={dirty}");
    for v in ["VERGEN_GIT_SHA", "VERGEN_GIT_DIRTY"] {
        println!("cargo:rerun-if-env-changed={v}");
    }
    for p in ["src", "Cargo.toml", "Cargo.lock"] {
        println!("cargo:rerun-if-changed={p}");
    }
    if let Ok(o) = std::process::Command::new("git")
        .args(["rev-parse", "--git-path", "index"])
        .output()
        && o.status.success()
    {
        println!(
            "cargo:rerun-if-changed={}",
            String::from_utf8_lossy(&o.stdout).trim()
        );
    }
}
