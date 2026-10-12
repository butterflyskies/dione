//! Teams event conversion for the Codex resident queue.

use super::{CodexEventQueue, LiveEnqueueReceipt};
use crate::teams::delivery::{
    TeamsDelivery, TeamsDeliveryReceipt, TeamsEventSink, TeamsResidentEvent,
};
use serde_json::json;
use std::{future::Future, pin::Pin};

impl TeamsEventSink for CodexEventQueue {
    fn deliver<'a>(
        &'a self,
        event: TeamsResidentEvent,
    ) -> Pin<Box<dyn Future<Output = Result<TeamsDeliveryReceipt, String>> + Send + 'a>> {
        Box::pin(async move {
            let notification = json!({
                "jsonrpc": "2.0",
                "method": "notifications/claude/channel",
                "params": {
                    "content": event.content,
                    "meta": {
                        "provider": "teams",
                        "message_id": event.message_id,
                        "conversation_id": event.conversation_id,
                        "channel_id": event.channel_id,
                        "user_id": event.user_id,
                        "bot_id": event.bot_id,
                        "tenant_id": event.tenant_id,
                        "reply_handle": event.reply_handle,
                        "ts": event.timestamp,
                    }
                }
            });
            match self.enqueue_live(notification, event.provider_key).await {
                Ok(LiveEnqueueReceipt::Committed) => Ok(TeamsDeliveryReceipt::Committed),
                Ok(LiveEnqueueReceipt::Duplicate) => Ok(TeamsDeliveryReceipt::Duplicate),
                Ok(LiveEnqueueReceipt::CommittedDurabilityUncertain(error)) => Ok(
                    TeamsDeliveryReceipt::CommittedDurabilityUncertain(error.to_string()),
                ),
                Err(error) => Err(error.to_string()),
            }
        })
    }
}

impl From<CodexEventQueue> for TeamsDelivery {
    fn from(queue: CodexEventQueue) -> Self {
        Self::new(queue)
    }
}
