//! Diagnostics tools: runtime trace-level control and version info.

use crate::tracing_channel::TraceLevelController;
use serde_json::{Value, json};

/// Context for diagnostics tools.
pub struct DiagnosticsCtx<'a> {
    pub trace_controller: &'a TraceLevelController,
}

/// Set the trace filter for the channel-forwarding layer.
///
/// Accepts a tracing-subscriber `EnvFilter` string (e.g. "dione=debug",
/// "dione::discord=trace", "off"). The channel layer forwards matching events
/// as channel notifications with `type="trace"` metadata.
pub async fn set_trace_level(ctx: &DiagnosticsCtx<'_>, filter: &str) -> Value {
    match ctx.trace_controller.set_channel_filter(filter) {
        Ok(()) => json!({
            "ok": true,
            "channel_filter": filter,
        }),
        Err(e) => json!({ "error": e }),
    }
}

/// Set the trace filter for the stderr logging layer.
pub async fn set_stderr_level(ctx: &DiagnosticsCtx<'_>, filter: &str) -> Value {
    match ctx.trace_controller.set_stderr_filter(filter) {
        Ok(()) => json!({
            "ok": true,
            "stderr_filter": filter,
        }),
        Err(e) => json!({ "error": e }),
    }
}

/// Returns the dione version (from Cargo.toml at compile time) and the git
/// commit it was built from.
pub async fn get_version() -> Value {
    json!({
        "version": crate::build_info::VERSION,
        "name": "dione",
        "git_sha": crate::build_info::GIT_SHA,
        "git_dirty": crate::build_info::GIT_DIRTY,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn get_version_reports_git_provenance_alongside_existing_fields() {
        let v = get_version().await;
        assert_eq!(v["name"], "dione");
        assert_eq!(v["version"], env!("CARGO_PKG_VERSION"));
        let sha = v["git_sha"].as_str().expect("git_sha is a string");
        assert!(!sha.is_empty());
        assert_eq!(sha, crate::build_info::GIT_SHA);
        assert!(v["git_dirty"].is_boolean());
    }
}
