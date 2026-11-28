//! Slack MCP tools that act only through a sealed reply handle.

use super::{SlackReplyHandle, runtime::SlackBridge};
use crate::mcp::tool_registry::{
    McpTool, RegisteredTool, ToolCallError, ToolCallErrorKind, ToolDefinition, ToolName,
    ToolNameError,
};
use futures_util::future::BoxFuture;
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::sync::Arc;
use thiserror::Error;

/// Builds the Slack reply and thread-read tools. An absent bridge contributes none.
pub fn mcp_tools(bridge: Option<Arc<SlackBridge>>) -> Result<Vec<RegisteredTool>, ToolNameError> {
    let Some(bridge) = bridge else {
        return Ok(Vec::new());
    };
    let handle_schema =
        json!({ "type": "string", "description": "Reply handle from a Slack inbound event" });
    let reply = ToolDefinition::new(
        ToolName::new("slack_reply")?,
        "Post a threaded reply to the Slack conversation a reply handle came from. The handle fixes the channel and thread; it can be reused for later replies in the same thread until it expires.",
        json!({
            "type": "object",
            "required": ["reply_handle", "text"],
            "properties": {
                "reply_handle": handle_schema,
                "text": { "type": "string", "description": "Reply text in Slack mrkdwn, at most 40000 characters" }
            }
        }),
    );
    let read = ToolDefinition::new(
        ToolName::new("slack_read_thread")?,
        "Read the Slack thread a reply handle came from, oldest message first.",
        json!({
            "type": "object",
            "required": ["reply_handle"],
            "properties": {
                "reply_handle": handle_schema,
                "limit": { "type": "integer", "minimum": 1, "maximum": 100, "description": "Most messages to return (default 20)" }
            }
        }),
    );
    Ok(vec![
        RegisteredTool::new(
            reply,
            Arc::new(SlackReplyTool {
                bridge: bridge.clone(),
            }),
        )
        .with_resident_access(),
        RegisteredTool::new(read, Arc::new(SlackReadThreadTool { bridge })).with_resident_access(),
    ])
}

#[derive(Debug, Error)]
#[error("expected an object")]
struct ExpectedObject;

fn arguments<T: DeserializeOwned>(arguments: &Value) -> Result<T, ToolCallError> {
    if !arguments.is_object() {
        return Err(ToolCallError {
            kind: ToolCallErrorKind::Arguments(Box::new(ExpectedObject)),
        });
    }
    serde_path_to_error::deserialize(arguments).map_err(|error| ToolCallError {
        kind: ToolCallErrorKind::Arguments(Box::new(error)),
    })
}

fn execution(error: impl std::error::Error + Send + Sync + 'static) -> ToolCallError {
    ToolCallError {
        kind: ToolCallErrorKind::Execution(Box::new(error)),
    }
}

struct SlackReplyTool {
    bridge: Arc<SlackBridge>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReplyArguments {
    reply_handle: SlackReplyHandle,
    text: String,
}

impl McpTool for SlackReplyTool {
    fn call<'a>(&'a self, args: &'a Value) -> BoxFuture<'a, Result<Value, ToolCallError>> {
        Box::pin(async move {
            let request: ReplyArguments = arguments(args)?;
            let receipt = self
                .bridge
                .reply(&request.reply_handle, &request.text)
                .await
                .map_err(execution)?;
            Ok(json!({
                "channel_id": receipt.channel_id,
                "thread_ts": receipt.thread_ts,
                "message_ts": receipt.message_ts,
            }))
        })
    }
}

struct SlackReadThreadTool {
    bridge: Arc<SlackBridge>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReadArguments {
    reply_handle: SlackReplyHandle,
    #[serde(default = "default_limit")]
    limit: u16,
}

fn default_limit() -> u16 {
    20
}

impl McpTool for SlackReadThreadTool {
    fn call<'a>(&'a self, args: &'a Value) -> BoxFuture<'a, Result<Value, ToolCallError>> {
        Box::pin(async move {
            let request: ReadArguments = arguments(args)?;
            let messages = self
                .bridge
                .read_thread(&request.reply_handle, request.limit)
                .await
                .map_err(execution)?;
            Ok(json!({ "messages": messages }))
        })
    }
}
