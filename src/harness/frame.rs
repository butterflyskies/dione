//! The JSON-RPC frames each host reads. serde_json sorts object keys in this
//! build, so equal values give equal bytes.

use crate::core::events::PermissionDecision;
use serde::Serialize;
use serde_json::{Map, Value, json};

/// The channel notification Claude Code reads and Codex stores.
pub(crate) fn channel(content: &str, meta: impl Serialize) -> Value {
    json!({"jsonrpc":"2.0","method":"notifications/claude/channel","params":{"content":content,"meta":meta}})
}

/// Claude Code accepts only string channel attributes.
pub(crate) fn claude_channel<K: Into<String>>(
    content: &str,
    meta: impl IntoIterator<Item = (K, Value)>,
) -> Value {
    let meta: Map<String, Value> = meta
        .into_iter()
        .map(|(key, value)| {
            let value = match value {
                Value::String(text) => text,
                other => other.to_string(),
            };
            (key.into(), Value::String(value))
        })
        .collect();
    channel(content, meta)
}

pub(crate) fn omp_event(content: &str, meta: impl Serialize) -> Value {
    json!({"jsonrpc":"2.0","method":"notifications/dione/event","params":{"version":1,"content":content,"meta":meta}})
}

pub(crate) fn permission(request: &str, decision: PermissionDecision) -> Value {
    let behavior = match decision {
        PermissionDecision::Granted => "allow",
        PermissionDecision::Denied => "deny",
    };
    json!({"jsonrpc":"2.0","method":"notifications/claude/channel/permission","params":{"request_id":request,"behavior":behavior}})
}
