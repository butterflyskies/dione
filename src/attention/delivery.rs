//! Final attention delivery fencing and receipts.
use futures_util::future::BoxFuture;
use serde_json::Value;
use std::{fmt::Debug, sync::Arc};

/// Result known at the app-server request/response boundary. Accepted means
/// Codex acknowledged the turn/start request, not that the recipient saw it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttentionDeliveryReceipt {
    Accepted,
    Uncertain,
}

/// Final dispatch denial: temporary evidence loss defers work; invalid evidence rejects it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum AttentionGuardFailure {
    #[error("attention evidence is temporarily unavailable")]
    Unavailable,
    #[error("attention evidence was invalidated")]
    Invalidated,
}

/// Final lifecycle fence and durable outcome observer for managed work.
pub trait AttentionDeliveryGuard: Send + Sync + Debug {
    /// Checks current authority immediately before dispatch; must not wait for blocking I/O.
    fn check(&self, notification: &Value) -> Result<(), AttentionGuardFailure>;
    /// Durably records a transport-boundary outcome before queue acknowledgement continues.
    ///
    /// The owned guard lets implementations move blocking persistence into an
    /// awaited worker without borrowing the delivery task.
    fn receipt<'a>(
        self: Arc<Self>,
        notification: &'a Value,
        outcome: AttentionDeliveryReceipt,
    ) -> BoxFuture<'a, Result<(), String>>;
}
