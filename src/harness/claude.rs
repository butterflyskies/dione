//! Claude channel delivery over the shared MCP writer.
use super::{
    AttentionPolicy, HarnessConnection, HarnessDelivery, HarnessError, ProtocolOutput,
    codex::{ToolArgumentError, recognizes},
};
use crate::{attention::types::SourceKey, mcp::harness_wire::HarnessProtocol};
use futures_util::future::BoxFuture;
use serde_json::{Value, json};
use std::collections::BTreeMap;
pub(super) const ATTENTION_POLICY: AttentionPolicy = AttentionPolicy::Direct;

struct ClaudeAdapter {
    output: ProtocolOutput,
}
impl HarnessConnection {
    /// Connects Claude channel notifications and responses to one stdout writer.
    pub fn claude() -> Self {
        Self::claude_with_output(ProtocolOutput::new(tokio::io::stdout()))
    }
    pub(crate) fn claude_with_output(output: ProtocolOutput) -> Self {
        Self::from_adapter(
            ClaudeAdapter {
                output: output.clone(),
            },
            output,
        )
    }
}
impl HarnessDelivery for ClaudeAdapter {
    fn attention_policy(&self) -> AttentionPolicy {
        ATTENTION_POLICY
    }
    fn deliver<'a>(&'a self, value: &'a Value) -> BoxFuture<'a, Result<(), HarnessError>> {
        Box::pin(async move {
            if value["method"] == "notifications/claude/channel" {
                let mut notification = value.clone();
                if let Some(meta) = notification["params"].get_mut("meta")
                    && let Some(fields) = meta.as_object()
                {
                    let strings: BTreeMap<&str, String> = fields
                        .iter()
                        .map(|(key, value)| {
                            let text = match value {
                                Value::String(text) => text.clone(),
                                Value::Null
                                | Value::Bool(_)
                                | Value::Number(_)
                                | Value::Array(_)
                                | Value::Object(_) => value.to_string(),
                            };
                            (key.as_str(), text)
                        })
                        .collect();
                    *meta = json!(strings);
                }
                self.output.write(&notification).await;
            } else {
                self.output.write(value).await;
            }
            Ok(())
        })
    }
    fn invalidate_attention(&self, _source: SourceKey) -> BoxFuture<'_, Result<(), HarnessError>> {
        Box::pin(async { Ok(()) })
    }
}
impl HarnessProtocol for ClaudeAdapter {
    fn capabilities(&self) -> Value {
        json!({"tools": {}, "experimental": {"claude/channel": {}, "claude/channel/permission": {}}})
    }
    fn tools(&self) -> Vec<Value> {
        Vec::new()
    }
    fn resident_control(&self) -> bool {
        false
    }
    fn permission_relay(&self) -> bool {
        true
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
mod tests {
    use super::*;
    use std::{
        io,
        pin::Pin,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        task::{Context, Poll},
    };
    use tokio::io::{AsyncBufReadExt, AsyncWrite, BufReader};

    #[tokio::test]
    async fn channel_metadata_uses_strings_without_changing_content() {
        let (writer, reader) = tokio::io::duplex(4096);
        let connection = HarnessConnection::claude_with_output(ProtocolOutput::new(writer));
        let notification = json!({
            "jsonrpc": "2.0",
            "method": "notifications/claude/channel",
            "params": {
                "content": "original text\n\"quoted\" <source> 🛰",
                "meta": {
                    "chat_id": "42",
                    "is_voice_message": true,
                    "self_react": false,
                    "count": 2,
                    "evidence": {"verified": true, "source": "https://example.test/a"},
                    "citation_locators": ["alpha", "beta"],
                    "optional": null
                }
            }
        });
        connection.deliver(&notification).await.unwrap();
        let mut lines = BufReader::new(reader).lines();
        let delivered: Value =
            serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
        assert_eq!(
            delivered,
            json!({
                "jsonrpc": "2.0",
                "method": "notifications/claude/channel",
                "params": {
                    "content": "original text\n\"quoted\" <source> 🛰",
                    "meta": {
                        "chat_id": "42",
                        "is_voice_message": "true",
                        "self_react": "false",
                        "count": "2",
                        "evidence": "{\"source\":\"https://example.test/a\",\"verified\":true}",
                        "citation_locators": "[\"alpha\",\"beta\"]",
                        "optional": "null"
                    }
                }
            })
        );
        assert_eq!(notification["params"]["meta"]["is_voice_message"], true);
        assert_eq!(notification["params"]["meta"]["evidence"]["verified"], true);
    }

    #[tokio::test]
    async fn channel_permission_notifications_preserve_their_contract() {
        let (writer, reader) = tokio::io::duplex(4096);
        let connection = HarnessConnection::claude_with_output(ProtocolOutput::new(writer));
        let mut lines = BufReader::new(reader).lines();
        for behavior in ["allow", "deny"] {
            let notification = json!({
                "jsonrpc": "2.0",
                "method": "notifications/claude/channel/permission",
                "params": {"request_id": "request-7", "behavior": behavior}
            });
            connection.deliver(&notification).await.unwrap();
            let delivered: Value =
                serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
            assert_eq!(delivered, notification);
        }
    }

    #[tokio::test]
    async fn channel_metadata_remains_optional() {
        let (writer, reader) = tokio::io::duplex(4096);
        let connection = HarnessConnection::claude_with_output(ProtocolOutput::new(writer));
        let mut lines = BufReader::new(reader).lines();
        for params in [
            json!({"content": "without metadata"}),
            json!({"content": "empty metadata", "meta": {}}),
            json!({"content": "text metadata", "meta": {"user": "a \"quoted\" name"}}),
        ] {
            let notification = json!({
                "jsonrpc": "2.0",
                "method": "notifications/claude/channel",
                "params": params
            });
            connection.deliver(&notification).await.unwrap();
            let delivered: Value =
                serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
            assert_eq!(delivered, notification);
        }
    }

    #[tokio::test]
    async fn channel_projection_does_not_change_other_notification_methods() {
        let (writer, reader) = tokio::io::duplex(4096);
        let connection = HarnessConnection::claude_with_output(ProtocolOutput::new(writer));
        let notification = json!({
            "jsonrpc": "2.0",
            "method": "notifications/claude/channel/extension",
            "params": {"content": "extension", "meta": {"enabled": true}}
        });
        connection.deliver(&notification).await.unwrap();
        let mut lines = BufReader::new(reader).lines();
        let delivered: Value =
            serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
        assert_eq!(delivered, notification);
    }

    struct FailedWriter {
        flushes: Arc<AtomicUsize>,
    }
    impl AsyncWrite for FailedWriter {
        fn poll_write(
            self: Pin<&mut Self>,
            _ctx: &mut Context<'_>,
            _buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            Poll::Ready(Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "closed consumer",
            )))
        }
        fn poll_flush(self: Pin<&mut Self>, _ctx: &mut Context<'_>) -> Poll<io::Result<()>> {
            self.flushes.fetch_add(1, Ordering::SeqCst);
            Poll::Ready(Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "closed consumer",
            )))
        }
        fn poll_shutdown(self: Pin<&mut Self>, _ctx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn stdout_failure_retains_logged_success_contract() {
        let flushes = Arc::new(AtomicUsize::new(0));
        let connection = HarnessConnection::claude_with_output(ProtocolOutput::new(FailedWriter {
            flushes: flushes.clone(),
        }));
        assert!(
            connection
                .deliver(&json!({"notification": "hello"}))
                .await
                .is_ok()
        );
        connection
            .output()
            .write(&json!({"response": "hello"}))
            .await;
        assert_eq!(flushes.load(Ordering::SeqCst), 2);
        let (writer, reader) = tokio::io::duplex(1024);
        let connection = HarnessConnection::claude_with_output(ProtocolOutput::new(writer));
        connection
            .deliver(&json!({"notification": "hello"}))
            .await
            .unwrap();
        let mut lines = BufReader::new(reader).lines();
        assert_eq!(
            lines.next_line().await.unwrap().unwrap(),
            "{\"notification\":\"hello\"}"
        );
    }

    #[tokio::test]
    async fn stdout_response_and_notification_share_complete_lines() {
        let (writer, reader) = tokio::io::duplex(32);
        let connection = HarnessConnection::claude_with_output(ProtocolOutput::new(writer));
        let response = json!({"jsonrpc": "2.0", "id": 7, "result": {"message": "response"}});
        let notification = json!({"jsonrpc": "2.0", "method": "notifications/channel", "params": {"message": "notification"}});
        let read = async {
            let mut lines = BufReader::new(reader).lines();
            let mut values = Vec::new();
            for _ in 0..2 {
                values.push(
                    serde_json::from_str::<Value>(&lines.next_line().await.unwrap().unwrap())
                        .unwrap(),
                );
            }
            values
        };
        let (_, delivery, values) = tokio::join!(
            connection.output().write(&response),
            connection.deliver(&notification),
            read
        );
        delivery.unwrap();
        assert_eq!(values.len(), 2);
        assert!(
            values.contains(&json!({"jsonrpc": "2.0", "id": 7, "result": {"message": "response"}}))
        );
        assert!(values.contains(&json!({"jsonrpc": "2.0", "method": "notifications/channel", "params": {"message": "notification"}})));
    }
}
