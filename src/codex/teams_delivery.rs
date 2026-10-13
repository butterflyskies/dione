//! Teams event conversion for the Codex resident queue.

use super::{CodexEventQueue, LiveEnqueueReceipt, LiveQueueError};
use crate::teams::delivery::{
    TeamsDelivery, TeamsDeliveryError, TeamsDeliveryErrorKind, TeamsDeliveryReceipt,
    TeamsEventSink, TeamsResidentEvent,
};
use serde_json::json;
use std::{future::Future, pin::Pin};

impl TeamsEventSink for CodexEventQueue {
    fn deliver<'a>(
        &'a self,
        event: TeamsResidentEvent,
    ) -> Pin<Box<dyn Future<Output = Result<TeamsDeliveryReceipt, TeamsDeliveryError>> + Send + 'a>>
    {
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
                    TeamsDeliveryReceipt::CommittedDurabilityUncertain(TeamsDeliveryError {
                        kind: TeamsDeliveryErrorKind::Storage(Box::new(error)),
                    }),
                ),
                Err(error) => {
                    let kind = match error {
                        LiveQueueError::ResidentUnavailable => {
                            TeamsDeliveryErrorKind::RouteUnavailable(Box::new(error))
                        }
                        LiveQueueError::ReplayCapacity => {
                            TeamsDeliveryErrorKind::ReplayCapacity(Box::new(error))
                        }
                        LiveQueueError::Queue(_) => {
                            TeamsDeliveryErrorKind::Storage(Box::new(error))
                        }
                    };
                    Err(TeamsDeliveryError { kind })
                }
            }
        })
    }
}

impl From<CodexEventQueue> for TeamsDelivery {
    fn from(queue: CodexEventQueue) -> Self {
        Self::new(queue)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        codex::{
            CodexQueueError, CodexThreadId, MAX_RETAINED_TEAMS_EVENT_KEYS, PersistFailure,
            ProcessedProviderEvent,
        },
        delivery::ProviderEventKey,
        teams::ReplyHandle,
        timestamp::Timestamp,
    };
    use camino::Utf8PathBuf;
    use chrono::Utc;
    use std::{error::Error, io};
    use tempfile::TempDir;

    fn event(activity: &str) -> TeamsResidentEvent {
        TeamsResidentEvent {
            provider_key: ProviderEventKey::teams(
                "tenant".parse().unwrap(),
                "bot".parse().unwrap(),
                "conversation".parse().unwrap(),
                activity.parse().unwrap(),
            ),
            content: "private-message-sentinel".into(),
            message_id: activity.parse().unwrap(),
            conversation_id: "conversation".parse().unwrap(),
            channel_id: "msteams".into(),
            user_id: "actor".parse().unwrap(),
            bot_id: "bot".parse().unwrap(),
            tenant_id: "tenant".parse().unwrap(),
            reply_handle: ReplyHandle::parse("teams-00000000-0000-4000-8000-000000000001").unwrap(),
            timestamp: Timestamp::now(),
        }
    }

    fn original_io(error: &TeamsDeliveryError) -> &io::Error {
        let mut source: &(dyn Error + 'static) = error;
        loop {
            if let Some(io) = source.downcast_ref::<io::Error>() {
                return io;
            }
            source = source
                .source()
                .expect("original IO cause must remain reachable");
        }
    }

    #[tokio::test]
    async fn adapter_preserves_causes_and_current_event_commit_classification() {
        let temp = TempDir::new().unwrap();
        let path = Utf8PathBuf::from_path_buf(temp.path().to_owned()).unwrap();
        let queue = CodexEventQueue::load(
            &path,
            crate::codex::LegacyDiscordScope::new(crate::core::ModuleInstanceId::new(
                crate::core::ProviderId::new("discord").unwrap(),
                crate::core::ModuleSlotId::new("primary").unwrap(),
            )),
        )
        .unwrap();
        let unavailable = queue.deliver(event("first")).await.err().unwrap();
        assert!(
            matches!(&unavailable.kind, TeamsDeliveryErrorKind::RouteUnavailable(source) if matches!(source.downcast_ref::<LiveQueueError>(), Some(LiveQueueError::ResidentUnavailable)))
        );
        assert_eq!(unavailable.to_string(), "resident route unavailable");
        queue.register_live_consumer().await.unwrap();
        queue
            .bind_live_thread(Some(CodexThreadId::parse("resident").unwrap()))
            .await
            .unwrap();
        for stage in [PersistFailure::BeforeWrite, PersistFailure::BeforeRename] {
            queue.inbox.lock().await.persist_failure = Some(stage);
            let rejected = queue.deliver(event("first")).await.err().unwrap();
            assert!(
                matches!(&rejected.kind, TeamsDeliveryErrorKind::Storage(source) if matches!(source.downcast_ref::<LiveQueueError>(), Some(LiveQueueError::Queue(CodexQueueError::InboxIo { .. }))))
            );
            assert_eq!(original_io(&rejected).kind(), io::ErrorKind::Other);
            assert_eq!(rejected.to_string(), "resident storage failed");
            assert_eq!(queue.status().await.queued, 0);
        }
        queue.inbox.lock().await.persist_failure = Some(PersistFailure::AfterRename);
        let receipt = queue.deliver(event("first")).await.unwrap();
        let TeamsDeliveryReceipt::CommittedDurabilityUncertain(committed) = receipt else {
            panic!("visible commit must remain a receipt")
        };
        assert!(
            matches!(&committed.kind, TeamsDeliveryErrorKind::Storage(source) if matches!(source.downcast_ref::<CodexQueueError>(), Some(CodexQueueError::InboxDurabilityUncertain { .. })))
        );
        assert_eq!(original_io(&committed).kind(), io::ErrorKind::Other);
        assert_eq!(queue.status().await.queued, 1);
        let rejected = queue.deliver(event("second")).await.err().unwrap();
        assert!(
            matches!(&rejected.kind, TeamsDeliveryErrorKind::Storage(source) if matches!(source.downcast_ref::<LiveQueueError>(), Some(LiveQueueError::Queue(CodexQueueError::InboxDurabilityUncertain { .. }))))
        );
        assert_eq!(queue.status().await.queued, 1);
        queue.inbox.lock().await.persist_failure = None;
        assert!(matches!(
            queue.deliver(event("first")).await.unwrap(),
            TeamsDeliveryReceipt::Duplicate
        ));
        assert!(matches!(
            queue.deliver(event("second")).await.unwrap(),
            TeamsDeliveryReceipt::Committed
        ));
        assert_eq!(queue.status().await.queued, 2);
    }

    #[tokio::test]
    async fn adapter_capacity_classification_preserves_original_rejection_and_duplicates() {
        let temp = TempDir::new().unwrap();
        let path = Utf8PathBuf::from_path_buf(temp.path().to_owned()).unwrap();
        let queue = CodexEventQueue::load(
            &path,
            crate::codex::LegacyDiscordScope::new(crate::core::ModuleInstanceId::new(
                crate::core::ProviderId::new("discord").unwrap(),
                crate::core::ModuleSlotId::new("primary").unwrap(),
            )),
        )
        .unwrap();
        queue.register_live_consumer().await.unwrap();
        queue
            .bind_live_thread(Some(CodexThreadId::parse("resident").unwrap()))
            .await
            .unwrap();
        {
            let mut inbox = queue.inbox.lock().await;
            let now = Utc::now();
            for index in 0..MAX_RETAINED_TEAMS_EVENT_KEYS {
                let key = event(&format!("activity-{index}")).provider_key;
                inbox.processed_provider_event_keys.insert(key.clone(), now);
                inbox
                    .state
                    .processed_provider_event_keys
                    .push_back(ProcessedProviderEvent {
                        key,
                        acknowledged_at: now,
                    });
            }
            inbox.persist().unwrap();
        }
        let rejected = queue.deliver(event("new")).await.err().unwrap();
        assert!(
            matches!(&rejected.kind, TeamsDeliveryErrorKind::ReplayCapacity(source) if matches!(source.downcast_ref::<LiveQueueError>(), Some(LiveQueueError::ReplayCapacity)))
        );
        assert!(matches!(
            queue.deliver(event("activity-0")).await.unwrap(),
            TeamsDeliveryReceipt::Duplicate
        ));
        assert_eq!(queue.status().await.queued, 0);
    }
}
