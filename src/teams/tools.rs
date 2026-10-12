//! Teams reply tool schema and execution through single-use reply authority.

use super::runtime::TeamsReplyAuthority;
use serde_json::{Value, json};

pub(crate) fn reply_tool_definition() -> Value {
    json!({
        "name": "teams_reply",
        "description": "Reply once to an authenticated Microsoft Teams Activity using the opaque single-use authority handle delivered with that event.",
        "inputSchema": {
            "type": "object",
            "required": ["reply_handle", "content"],
            "properties": {
                "reply_handle": { "type": "string", "description": "Opaque single-use reply authority from a Teams inbound event" },
                "content": { "type": "string", "description": "Reply text" }
            }
        }
    })
}

pub(crate) async fn call_reply_tool(
    authority: Option<&dyn TeamsReplyAuthority>,
    args: &Value,
) -> Result<Value, String> {
    let authority = authority.ok_or_else(|| "Teams reply authority is unavailable".to_owned())?;
    let handle = args
        .get("reply_handle")
        .and_then(Value::as_str)
        .ok_or_else(|| "missing reply_handle".to_owned())?;
    let content = args
        .get("content")
        .and_then(Value::as_str)
        .ok_or_else(|| "missing content".to_owned())?;
    let receipt = authority
        .reply(handle, content)
        .await
        .map_err(|error| error.to_string())?;
    Ok(json!({
        "incoming_activity_id": receipt.incoming_activity_id,
        "outgoing_activity_id": receipt.outgoing_activity_id,
        "conversation_id": receipt.conversation_id,
    }))
}
