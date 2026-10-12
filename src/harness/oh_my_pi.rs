//! Oh My Pi event projection over the shared MCP writer.
use super::{
    AttentionPolicy, HarnessConnection, HarnessDelivery, HarnessError, ProtocolOutput,
    codex::{ToolArgumentError, recognizes},
};
use crate::{attention::types::SourceKey, mcp::harness_wire::HarnessProtocol};
use futures_util::future::BoxFuture;
use serde_json::{Map, Value, json};
use thiserror::Error;

pub(super) const ATTENTION_POLICY: AttentionPolicy = AttentionPolicy::Direct;

struct OhMyPiAdapter {
    output: ProtocolOutput,
}

struct ChannelEvent<'a> {
    content: &'a str,
    meta: &'a Map<String, Value>,
}

#[derive(Debug, Error)]
#[error("cannot project Oh My Pi event: {kind}")]
struct ProjectionError {
    #[source]
    kind: ProjectionErrorKind,
}

#[derive(Debug, Error)]
enum ProjectionErrorKind {
    #[error("expected a JSON-RPC 2.0 notification without an id")]
    Envelope,
    #[error("permission notifications are unsupported")]
    Permission,
    #[error("expected a channel notification")]
    Method,
    #[error("expected string content and object metadata")]
    Params,
}

impl<'a> ChannelEvent<'a> {
    fn parse(value: &'a Value) -> Result<Self, ProjectionError> {
        if value["jsonrpc"] != "2.0" || value.get("id").is_some() {
            return Err(ProjectionError {
                kind: ProjectionErrorKind::Envelope,
            });
        }
        match value["method"].as_str() {
            Some("notifications/claude/channel") => {}
            Some(
                "notifications/claude/channel/permission"
                | "notifications/claude/channel/permission_request",
            ) => {
                return Err(ProjectionError {
                    kind: ProjectionErrorKind::Permission,
                });
            }
            _ => {
                return Err(ProjectionError {
                    kind: ProjectionErrorKind::Method,
                });
            }
        }
        match (
            value["params"]["content"].as_str(),
            value["params"]["meta"].as_object(),
        ) {
            (Some(content), Some(meta)) => Ok(Self { content, meta }),
            _ => Err(ProjectionError {
                kind: ProjectionErrorKind::Params,
            }),
        }
    }

    fn notification(&self) -> Value {
        json!({
            "jsonrpc": "2.0",
            "method": "notifications/dione/event",
            "params": {"version": 1, "content": self.content, "meta": self.meta},
        })
    }
}

impl HarnessConnection {
    /// Connects Oh My Pi event notifications and responses to one stdout writer.
    pub fn oh_my_pi() -> Self {
        Self::oh_my_pi_with_output(ProtocolOutput::new(tokio::io::stdout()))
    }

    pub(crate) fn oh_my_pi_with_output(output: ProtocolOutput) -> Self {
        Self::from_adapter(
            OhMyPiAdapter {
                output: output.clone(),
            },
            output,
        )
    }
}

impl HarnessDelivery for OhMyPiAdapter {
    fn attention_policy(&self) -> AttentionPolicy {
        ATTENTION_POLICY
    }

    fn deliver<'a>(&'a self, value: &'a Value) -> BoxFuture<'a, Result<(), HarnessError>> {
        Box::pin(async move {
            let event = ChannelEvent::parse(value).map_err(HarnessError::source)?;
            self.output.write(&event.notification()).await;
            Ok(())
        })
    }

    fn invalidate_attention(&self, _source: SourceKey) -> BoxFuture<'_, Result<(), HarnessError>> {
        Box::pin(async { Ok(()) })
    }
}

impl HarnessProtocol for OhMyPiAdapter {
    fn capabilities(&self) -> Value {
        json!({"tools": {}})
    }
    fn tools(&self) -> Vec<Value> {
        Vec::new()
    }
    fn resident_control(&self) -> bool {
        false
    }
    fn permission_relay(&self) -> bool {
        false
    }
    fn call<'a>(
        &'a self,
        name: &'a str,
        _args: &'a Value,
    ) -> BoxFuture<'a, Option<Result<Value, HarnessError>>> {
        Box::pin(async move {
            recognizes(name).then(|| {
                Err(HarnessError::source(ToolArgumentError(format!(
                    "{name} is only available in Codex mode"
                ))))
            })
        })
    }
}

#[cfg(test)]
#[path = "oh_my_pi_tests.rs"]
mod tests;
