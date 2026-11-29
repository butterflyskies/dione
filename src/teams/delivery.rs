//! Teams events and acceptance receipts at the resident delivery boundary.

use super::{ActivityId, ActorId, BotId, ConversationId, ReplyHandle, TenantId};
use crate::{
    delivery::{InboxEvent, InboxEventError, InboxMeta, MetaValue, ProviderEventKey},
    timestamp::Timestamp,
};
use std::{future::Future, pin::Pin, sync::Arc};
use thiserror::Error;

pub(crate) struct TeamsResidentEvent {
    pub(crate) provider_key: ProviderEventKey,
    pub(crate) content: String,
    pub(crate) message_id: ActivityId,
    pub(crate) conversation_id: ConversationId,
    pub(crate) channel_id: String,
    pub(crate) user_id: ActorId,
    pub(crate) bot_id: BotId,
    pub(crate) tenant_id: TenantId,
    pub(crate) reply_handle: ReplyHandle,
    pub(crate) timestamp: Timestamp,
}

impl TeamsResidentEvent {
    /// Builds the host-neutral event. Every host shows the receive time as `timestamp`.
    pub(crate) fn inbox_event(&self) -> Result<InboxEvent, InboxEventError> {
        let meta = InboxMeta::new([
            ("provider", MetaValue::from("teams")),
            ("message_id", self.message_id.as_str().into()),
            ("conversation_id", self.conversation_id.as_str().into()),
            ("channel_id", self.channel_id.as_str().into()),
            ("user_id", self.user_id.as_str().into()),
            ("bot_id", self.bot_id.as_str().into()),
            ("tenant_id", self.tenant_id.as_str().into()),
            ("reply_handle", self.reply_handle.as_str().into()),
            ("timestamp", self.timestamp.to_string().into()),
        ])?;
        InboxEvent::new(self.provider_key.clone(), self.content.clone(), meta)
    }
}

/// A classified resident failure retaining the adapter's original cause.
#[derive(Debug, Error)]
#[error("{kind}")]
pub struct TeamsDeliveryError {
    /// The resident failure category and source.
    #[source]
    pub kind: TeamsDeliveryErrorKind,
}

/// Failures at the dynamic resident-sink boundary.
#[derive(Debug, Error)]
pub enum TeamsDeliveryErrorKind {
    /// The owner accepted the operation, but its completion response was lost.
    #[error("resident admission completion is unknown")]
    CompletionUnknown(#[source] Box<dyn std::error::Error + Send + Sync>),
    /// The command owner accepted admission, but its response channel closed.
    #[error("resident admission completion response was lost")]
    ResponseLost(#[source] tokio::sync::oneshot::error::RecvError),
    /// No current resident route accepts this event.
    #[error("resident route unavailable")]
    RouteUnavailable(#[source] Box<dyn std::error::Error + Send + Sync>),
    /// Replay retention has reached its bounded capacity.
    #[error("resident replay capacity exhausted")]
    ReplayCapacity(#[source] Box<dyn std::error::Error + Send + Sync>),
    /// Resident persistence failed; the receipt determines whether this event committed.
    #[error("resident storage failed")]
    Storage(#[source] Box<dyn std::error::Error + Send + Sync>),
}

pub(crate) enum TeamsAdmissionOutcome {
    Committed,
    Duplicate,
    CommittedDurabilityUncertain(TeamsDeliveryError),
    /// Retain authority without claiming either insertion or rejection.
    CompletionUnknown(TeamsDeliveryError),
}

pub(crate) trait TeamsEventSink: Send + Sync {
    fn deliver<'a>(
        &'a self,
        event: TeamsResidentEvent,
    ) -> Pin<Box<dyn Future<Output = Result<TeamsAdmissionOutcome, TeamsDeliveryError>> + Send + 'a>>;
}

#[derive(Clone)]
/// Cloneable resident delivery capability supplied when constructing a Teams bridge.
pub struct TeamsDelivery(Arc<dyn TeamsEventSink>);

impl TeamsDelivery {
    pub(crate) fn new(sink: impl TeamsEventSink + 'static) -> Self {
        Self(Arc::new(sink))
    }

    pub(crate) async fn deliver(
        &self,
        event: TeamsResidentEvent,
    ) -> Result<TeamsAdmissionOutcome, TeamsDeliveryError> {
        self.0.deliver(event).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    #[test]
    fn inbox_event_matches_the_pinned_teams_fixture() {
        let message_id: ActivityId = "activity/with-native-spelling".parse().unwrap();
        let conversation_id: ConversationId = "19:conversation@thread.v2".parse().unwrap();
        let event = TeamsResidentEvent {
            provider_key: ProviderEventKey::teams(
                "tenant".parse().unwrap(),
                "bot".parse().unwrap(),
                conversation_id.clone(),
                message_id.clone(),
            ),
            content: "external conversation".into(),
            message_id,
            conversation_id,
            channel_id: "msteams".into(),
            user_id: "29:participant".parse().unwrap(),
            bot_id: "bot".parse().unwrap(),
            tenant_id: "tenant".parse().unwrap(),
            reply_handle: ReplyHandle::parse("teams-00000000-0000-4000-8000-000000000001").unwrap(),
            timestamp: Timestamp::parse("2026-01-01T00:00:00Z").unwrap(),
        };
        let fixture: Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/resident-inbox/teams-event.json"
        ))
        .unwrap();
        assert_eq!(
            serde_json::to_value(event.inbox_event().unwrap()).unwrap(),
            fixture
        );
    }
}
