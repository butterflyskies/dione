//! A complete harness connection: one adapter and its shared MCP output.
use super::{LiveDelivery, ProtocolOutput, output::ProtocolOutputError};
use crate::{
    core::{MessageRef, delivery::Delivery},
    mcp::harness_wire::HarnessProtocol,
};
use std::sync::Arc;
use thiserror::Error;

/// Determines whether managed delivery requires a safe harness turn.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AttentionPolicy {
    /// Notifications can be delivered directly.
    Direct,
    /// The harness must fence delivery at a safe turn.
    SafeTurn,
}

/// One harness adapter and its shared MCP output.
#[derive(Clone)]
pub struct HarnessConnection {
    protocol: Arc<dyn HarnessProtocol>,
    output: ProtocolOutput,
    /// Absent when this harness has no delivery worker.
    live_delivery: Option<LiveDelivery>,
}
impl HarnessConnection {
    pub(crate) fn from_adapter(
        adapter: impl HarnessProtocol + 'static,
        output: ProtocolOutput,
    ) -> Self {
        Self {
            protocol: Arc::new(adapter),
            output,
            live_delivery: None,
        }
    }
    /// Reports the state of the worker behind this connection.
    pub(crate) fn with_live_delivery(mut self, live: LiveDelivery) -> Self {
        self.live_delivery = Some(live);
        self
    }
    pub(crate) fn live_delivery(&self) -> Option<&LiveDelivery> {
        self.live_delivery.as_ref()
    }
    /// Returns the attention policy required by this connection.
    pub fn attention_policy(&self) -> AttentionPolicy {
        self.protocol.attention_policy()
    }
    pub(crate) fn protocol(&self) -> &dyn HarnessProtocol {
        self.protocol.as_ref()
    }
    pub(crate) fn output(&self) -> &ProtocolOutput {
        &self.output
    }
    pub(crate) async fn deliver(&self, value: &Delivery) -> Result<(), HarnessError> {
        self.protocol.deliver(value).await
    }
    pub(crate) async fn invalidate_attention(
        &self,
        source: MessageRef,
    ) -> Result<(), HarnessError> {
        self.protocol.invalidate_attention(source).await
    }
}
#[derive(Debug, Error)]
#[error("{source}")]
pub(crate) struct HarnessError {
    kind: HarnessErrorKind,
    #[source]
    source: Box<dyn std::error::Error + Send + Sync>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HarnessErrorKind {
    Failed,
    CompletionUnknown,
}

impl HarnessError {
    pub(crate) fn source(error: impl std::error::Error + Send + Sync + 'static) -> Self {
        Self {
            kind: HarnessErrorKind::Failed,
            source: Box::new(error),
        }
    }

    pub(crate) fn completion_unknown(
        error: impl std::error::Error + Send + Sync + 'static,
    ) -> Self {
        Self {
            kind: HarnessErrorKind::CompletionUnknown,
            source: Box::new(error),
        }
    }

    pub(crate) fn completion_is_unknown(&self) -> bool {
        self.kind == HarnessErrorKind::CompletionUnknown
    }
}

impl From<ProtocolOutputError> for HarnessError {
    /// A frame whose write started may have reached the harness; one that
    /// never started did not.
    fn from(error: ProtocolOutputError) -> Self {
        if error.completion_is_unknown() {
            Self::completion_unknown(error)
        } else {
            Self::source(error)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{error::Error, io};
    #[test]
    fn delivery_error_preserves_upstream_source() {
        let error = HarnessError::source(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "queue denied",
        ));
        assert_eq!(error.to_string(), "queue denied");
        let source = error.source().unwrap().downcast_ref::<io::Error>().unwrap();
        assert_eq!(source.kind(), io::ErrorKind::PermissionDenied);
    }
}
