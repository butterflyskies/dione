//! Teams events and acceptance receipts at the resident delivery boundary.

use super::{ActivityId, ActorId, BotId, ConversationId, ReplyHandle, TenantId};
use crate::{delivery::ProviderEventKey, timestamp::Timestamp};
use std::{future::Future, pin::Pin, sync::Arc};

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

pub(crate) enum TeamsDeliveryReceipt {
    Committed,
    Duplicate,
    CommittedDurabilityUncertain(String),
}

pub(crate) trait TeamsEventSink: Send + Sync {
    fn deliver<'a>(
        &'a self,
        event: TeamsResidentEvent,
    ) -> Pin<Box<dyn Future<Output = Result<TeamsDeliveryReceipt, String>> + Send + 'a>>;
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
    ) -> Result<TeamsDeliveryReceipt, String> {
        self.0.deliver(event).await
    }
}
