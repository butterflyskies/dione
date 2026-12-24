//! Harness-owned MCP capabilities and tool extensions.
use crate::{
    core::{MessageRef, delivery::Delivery},
    harness::{AttentionPolicy, CodexTool, HarnessError},
    mcp::tool_registry::ToolDefinition,
};
use futures_util::future::BoxFuture;
use serde_json::{Value, json};
use thiserror::Error;
pub(crate) const PRIVATE_CONTROL_TOOLS: &[&str] = &[
    "resident_bind_session",
    "resident_check_session",
    "resident_recover_session",
    "resident_unbind_session",
    "resident_ack_event",
];

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum RequestOrigin {
    Stdio,
    ResidentControl,
}

/// One harness adapter: how it receives deliveries and what it serves over MCP.
pub(crate) trait HarnessProtocol: Send + Sync {
    fn attention_policy(&self) -> AttentionPolicy;
    fn deliver<'a>(&'a self, value: &'a Delivery) -> BoxFuture<'a, Result<(), HarnessError>>;
    fn invalidate_attention(&self, source: MessageRef) -> BoxFuture<'_, Result<(), HarnessError>>;
    fn stdio_initialized(&self) -> BoxFuture<'_, Result<(), HarnessError>> {
        Box::pin(async { Ok(()) })
    }
    fn stdio_disconnected(&self) -> BoxFuture<'_, Result<(), HarnessError>> {
        Box::pin(async { Ok(()) })
    }
    fn private_control<'a>(
        &'a self,
        _name: &'a str,
        _args: &'a Value,
    ) -> BoxFuture<'a, Option<Result<Value, HarnessError>>> {
        Box::pin(async { None })
    }
    fn capabilities(&self) -> Value {
        json!({"tools": {}})
    }
    fn tools(&self) -> Vec<ToolDefinition>;
    fn resident_control(&self) -> bool;
    fn permission_relay(&self) -> bool;
    /// Runs a harness tool. By default a Codex tool is refused before its arguments are read.
    fn call<'a>(
        &'a self,
        name: &'a str,
        _args: &'a Value,
    ) -> BoxFuture<'a, Option<Result<Value, HarnessError>>> {
        Box::pin(async move {
            CodexTool::from_name(name)
                .map(|_| Err(HarnessError::source(CodexModeOnly(name.to_owned()))))
        })
    }
}

#[derive(Debug, Error)]
#[error("{0} is only available in Codex mode")]
struct CodexModeOnly(String);
