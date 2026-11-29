//! Slack admission composition over the Codex and OMP resident inboxes.

use crate::{
    codex::CodexEventQueue,
    delivery::{Admission, Inbox, ResidentEvent},
    durable::AdmissionOutcome,
    harness::omp_session::{OmpAdmission, OmpSessionError, OmpSessionErrorKind},
    slack::delivery::{
        SlackAdmission, SlackDelivery, SlackDeliveryError, SlackEventSink, SlackResidentEvent,
    },
};
use futures_util::future::BoxFuture;

/// Assembles Slack delivery over a prepared Codex admission queue.
pub fn from_codex(queue: CodexEventQueue) -> SlackDelivery {
    SlackDelivery::new(InboxSlackAdmission {
        inbox: Inbox::new(queue),
    })
}

pub(crate) fn from_omp(admission: OmpAdmission) -> SlackDelivery {
    SlackDelivery::new(OmpSlackAdmission { admission })
}

struct InboxSlackAdmission {
    inbox: Inbox,
}

impl SlackEventSink for InboxSlackAdmission {
    fn deliver(
        &self,
        event: SlackResidentEvent,
    ) -> BoxFuture<'_, Result<SlackAdmission, SlackDeliveryError>> {
        Box::pin(async move {
            let event = event
                .message
                .inbox_event(&event.reply_handle, &event.timestamp)
                .map_err(|error| SlackDeliveryError {
                    source: Box::new(error),
                })?;
            match self.inbox.admit(event).await {
                Ok(Admission::Committed) => Ok(SlackAdmission::Committed),
                Ok(Admission::Duplicate) => Ok(SlackAdmission::Duplicate),
                Ok(Admission::CommittedDurabilityUncertain(error)) => {
                    Ok(SlackAdmission::CommittedDurabilityUncertain(error))
                }
                Ok(Admission::CompletionUnknown(error)) => {
                    Ok(SlackAdmission::CompletionUnknown(error))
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
