//! Shared serialization for MCP responses and notifications.
use serde_json::Value;
use std::sync::Arc;
use tokio::{
    io::{AsyncWrite, AsyncWriteExt},
    sync::Mutex,
};

#[derive(Clone)]
pub(crate) struct ProtocolOutput(Arc<Mutex<Box<dyn AsyncWrite + Send + Unpin>>>);
impl ProtocolOutput {
    pub(crate) fn new(writer: impl AsyncWrite + Send + Unpin + 'static) -> Self {
        Self(Arc::new(Mutex::new(Box::new(writer))))
    }
    pub(crate) async fn write(&self, value: &Value) {
        let mut line = serde_json::to_string(value).unwrap_or_else(|_| "{}".to_string());
        line.push('\n');
        let mut out = self.0.lock().await;
        if let Err(error) = out.write_all(line.as_bytes()).await {
            tracing::warn!(%error, "failed to write MCP response to stdout");
        }
        if let Err(error) = out.flush().await {
            tracing::warn!(%error, "failed to flush stdout");
        }
    }
}
