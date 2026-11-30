//! Slack MCP tools that act only through a sealed reply handle.

use super::{
    SlackReplyHandle,
    outbound::{SlackOutbound, SlackOutboundError, SlackReplyOutcome},
    runtime::SlackBridge,
};
use crate::{
    discord::messaging_wire::{add_auto_rewrite_lines, bounce_json},
    mcp::tool_registry::{
        McpTool, RegisteredTool, ToolCallError, ToolCallErrorKind, ToolDefinition, ToolName,
        ToolNameError,
    },
    no_rly::ConsentGate,
    pre_send::HookName,
};
use camino::Utf8Path;
use futures_util::future::BoxFuture;
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::sync::Arc;
use thiserror::Error;

/// Builds the Slack reply and thread-read tools. An absent bridge contributes none.
///
/// `slack_reply` runs the configured consent and pre-send checks first, and
/// holds a bounced reply in `gate` for `no_rly` or `rephrase`.
pub fn mcp_tools(
    bridge: Option<Arc<SlackBridge>>,
    gate: Arc<ConsentGate>,
    state_dir: &Utf8Path,
) -> Result<Vec<RegisteredTool>, ToolNameError> {
    let Some(bridge) = bridge else {
        return Ok(Vec::new());
    };
    let handle_schema =
        json!({ "type": "string", "description": "Reply handle from a Slack inbound event" });
    let reply = ToolDefinition::new(
        ToolName::new("slack_reply")?,
        "Post a threaded reply to the Slack conversation a reply handle came from. The handle fixes the channel and thread; it can be reused for later replies in the same thread until it expires. A contradictionary block-tier match does not send: the reply is held under a single-use handle and the error names the matched pattern(s) plus the handle. Act on it with no_rly (send verbatim), rephrase (replacement, re-checked), or ignore it to let it expire. An auto-tier match is rewritten to its replacement and sent; the result lists each rewrite under auto_rewrites.",
        json!({
            "type": "object",
            "required": ["reply_handle", "text"],
            "properties": {
                "reply_handle": handle_schema,
                "no_rly_hooks": { "type": "array", "items": { "type": "string" }, "description": "Names individual pre-send hooks to bypass for this send. Every bypass is audited. This does not bypass the contradictionary; use the no_rly(handle) tool for that." },
                "text": { "type": "string", "description": "Reply text in Slack mrkdwn. Text longer than [slack] text_chunk_limit (default 40000 bytes) posts as several messages in the thread" }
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
                outbound: SlackOutbound::new(bridge.clone(), gate, state_dir),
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
    outbound: SlackOutbound,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReplyArguments {
    reply_handle: SlackReplyHandle,
    text: String,
    #[serde(default)]
    no_rly_hooks: Vec<String>,
}

impl McpTool for SlackReplyTool {
    fn call<'a>(&'a self, args: &'a Value) -> BoxFuture<'a, Result<Value, ToolCallError>> {
        Box::pin(async move {
            let request: ReplyArguments = arguments(args)?;
            let hooks = request
                .no_rly_hooks
                .into_iter()
                .map(HookName::parse)
                .collect::<Result<Vec<_>, _>>()
                .map_err(|error| ToolCallError {
                    kind: ToolCallErrorKind::Arguments(Box::new(error)),
                })?;
            let report = match self
                .outbound
                .reply(&request.reply_handle, &request.text, &hooks)
                .await
            {
                Ok(report) => report,
                Err(SlackOutboundError::HookHalted { reason, feedback }) => {
                    return Ok(json!({"error": reason, "pre_send_feedback": feedback}));
                }
                Err(error) => return Err(execution(error)),
            };
            let mut value = match report.outcome {
                SlackReplyOutcome::Sent(receipt) => receipt.to_json(),
                SlackReplyOutcome::Held(ticket) => bounce_json(&ticket),
            };
            add_auto_rewrite_lines(&mut value, &report.auto_rewrites);
            Ok(value)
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
