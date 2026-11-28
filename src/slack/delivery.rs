//! Slack events and admission receipts at the resident delivery boundary.

use super::{SlackReplyHandle, event::SlackMessage};
use crate::timestamp::Timestamp;
use futures_util::future::BoxFuture;
use std::sync::Arc;
use thiserror::Error;

/// One admitted Slack message with the handle the host replies through.
pub(crate) struct SlackResidentEvent {
    pub(crate) message: SlackMessage,
    pub(crate) reply_handle: SlackReplyHandle,
    pub(crate) timestamp: Timestamp,
}

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// What the resident queue reported for one admission.
pub(crate) enum SlackAdmission {
    Committed,
    Duplicate,
    /// The event is visible but its persistence was not confirmed.
    CommittedDurabilityUncertain(BoxError),
    /// The queue accepted the request but its answer was lost.
    CompletionUnknown(BoxError),
}

/// The resident queue refused a Slack event before committing it.
#[derive(Debug, Error)]
#[error("resident Slack admission failed")]
pub struct SlackDeliveryError {
    /// The queue or route failure.
    #[source]
    pub source: BoxError,
}

pub(crate) trait SlackEventSink: Send + Sync {
    fn deliver(
        &self,
        event: SlackResidentEvent,
    ) -> BoxFuture<'_, Result<SlackAdmission, SlackDeliveryError>>;
}

/// Cloneable resident delivery capability for the Slack bridge.
#[derive(Clone)]
pub struct SlackDelivery(Arc<dyn SlackEventSink>);

impl SlackDelivery {
    pub(crate) fn new(sink: impl SlackEventSink + 'static) -> Self {
        Self(Arc::new(sink))
    }

    pub(crate) async fn deliver(
        &self,
        event: SlackResidentEvent,
    ) -> Result<SlackAdmission, SlackDeliveryError> {
        self.0.deliver(event).await
    }
}
