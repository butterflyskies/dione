//! Slack admission composition over the Codex and OMP resident inboxes.

use crate::{
    codex::{CodexEventQueue, LiveAdmissionOutcome},
    delivery::ResidentEvent,
    durable::AdmissionOutcome,
    harness::omp_session::{OmpAdmission, OmpSessionError, OmpSessionErrorKind},
    slack::{
        delivery::{
            SlackAdmission, SlackDelivery, SlackDeliveryError, SlackEventSink, SlackResidentEvent,
        },
        notification_meta,
    },
};
use futures_util::future::BoxFuture;
use serde_json::json;

/// Assembles Slack delivery over a prepared Codex admission queue.
pub fn from_codex(queue: CodexEventQueue) -> SlackDelivery {
    SlackDelivery::new(CodexSlackAdmission { queue })
}

pub(crate) fn from_omp(admission: OmpAdmission) -> SlackDelivery {
    SlackDelivery::new(OmpSlackAdmission { admission })
}

struct CodexSlackAdmission {
    queue: CodexEventQueue,
}

impl SlackEventSink for CodexSlackAdmission {
    fn deliver(
        &self,
        event: SlackResidentEvent,
    ) -> BoxFuture<'_, Result<SlackAdmission, SlackDeliveryError>> {
        Box::pin(async move {
            let key = event.message.key();
            let notification = json!({
                "jsonrpc": "2.0",
                "method": "notifications/claude/channel",
                "params": {
                    "content": event.message.text,
                    "meta": notification_meta(&event.message, &event.reply_handle, &event.timestamp),
                }
            });
            match self.queue.enqueue_live(notification, key).await {
                Ok(LiveAdmissionOutcome::Committed) => Ok(SlackAdmission::Committed),
                Ok(LiveAdmissionOutcome::Duplicate) => Ok(SlackAdmission::Duplicate),
                Ok(LiveAdmissionOutcome::CommittedDurabilityUncertain(error)) => Ok(
                    SlackAdmission::CommittedDurabilityUncertain(Box::new(error)),
                ),
                Ok(LiveAdmissionOutcome::CompletionUnknown(error)) => {
                    Ok(SlackAdmission::CompletionUnknown(Box::new(error)))
                }
                Err(error) => Err(SlackDeliveryError {
                    source: Box::new(error),
                }),
            }
        })
    }
}

struct OmpSlackAdmission {
    admission: OmpAdmission,
}

impl SlackEventSink for OmpSlackAdmission {
    fn deliver(
        &self,
        event: SlackResidentEvent,
    ) -> BoxFuture<'_, Result<SlackAdmission, SlackDeliveryError>> {
        Box::pin(async move {
            match self.admission.enqueue(ResidentEvent::Slack(event)).await {
                Ok(AdmissionOutcome::Committed) => Ok(SlackAdmission::Committed),
                Ok(AdmissionOutcome::Duplicate) => Ok(SlackAdmission::Duplicate),
                Ok(AdmissionOutcome::CommittedDurabilityUncertain(error)) => Ok(
                    SlackAdmission::CommittedDurabilityUncertain(Box::new(error)),
                ),
                Ok(AdmissionOutcome::CompletionUnknown(error)) => {
                    Ok(SlackAdmission::CompletionUnknown(Box::new(error)))
                }
                Err(error) => match error.kind {
                    OmpSessionErrorKind::CompletionUnknown(source) => {
                        Ok(SlackAdmission::CompletionUnknown(Box::new(source)))
                    }
                    kind @ (OmpSessionErrorKind::Unavailable
                    | OmpSessionErrorKind::StaleBinding
                    | OmpSessionErrorKind::InvalidSession
                    | OmpSessionErrorKind::InvalidBinding
                    | OmpSessionErrorKind::EventIdentity
                    | OmpSessionErrorKind::EventShape
                    | OmpSessionErrorKind::Output(_)
                    | OmpSessionErrorKind::OutputUnavailable
                    | OmpSessionErrorKind::Worker(_)
                    | OmpSessionErrorKind::Queue(_)) => Err(SlackDeliveryError {
                        source: Box::new(OmpSessionError { kind }),
                    }),
                },
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        codex::CodexThreadId,
        slack::{SlackMessage, SlackReplyHandle, SlackRevision, SlackSurface},
        timestamp::Timestamp,
    };
    use camino::Utf8PathBuf;
    use tempfile::TempDir;

    fn event(revision: SlackRevision) -> SlackResidentEvent {
        SlackResidentEvent {
            message: SlackMessage {
                team_id: "T1".parse().unwrap(),
                channel_id: "C1".parse().unwrap(),
                user_id: "U1".parse().unwrap(),
                surface: SlackSurface::Mention,
                message_ts: "1700000000.000100".parse().unwrap(),
                thread_ts: "1700000000.000100".parse().unwrap(),
                revision,
                text: "<@UBOT> status?".into(),
                is_admin: false,
            },
            reply_handle: SlackReplyHandle::parse("slack-e30.AA").unwrap(),
            timestamp: Timestamp::now(),
        }
    }

    #[tokio::test]
    async fn codex_inbox_commits_slack_events_once_per_revision() {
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
        let delivery = from_codex(queue.clone());
        assert!(
            delivery
                .deliver(event(SlackRevision::Posted))
                .await
                .is_err()
        );
        let resident = queue.register_live_consumer().await.unwrap();
        resident
            .bind_live_thread(Some(CodexThreadId::parse("resident").unwrap()))
            .await
            .unwrap();
        assert!(matches!(
            delivery
                .deliver(event(SlackRevision::Posted))
                .await
                .unwrap(),
            SlackAdmission::Committed
        ));
        assert!(matches!(
            delivery
                .deliver(event(SlackRevision::Posted))
                .await
                .unwrap(),
            SlackAdmission::Duplicate
        ));
        let edited = SlackRevision::Edited {
            edited_ts: "1700000005.000000".parse().unwrap(),
        };
        assert!(matches!(
            delivery.deliver(event(edited)).await.unwrap(),
            SlackAdmission::Committed
        ));
        assert_eq!(queue.status().await.queued, 2);
    }
}
