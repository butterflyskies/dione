//! The Codex resident inbox renders each shared event as one pinned channel
//! frame and classifies every refusal without losing its original cause.
use super::{
    CodexEventQueue, CodexQueueError, CodexQueueErrorKind, CodexThreadId, LegacyDiscordScope,
    LegacyReplayIdentity, LiveQueueError, LiveQueueErrorKind, QueueError, QueueErrorKind,
};
use crate::{
    core::{ModuleInstanceId, ModuleSlotId, ProviderId},
    delivery::{Admission, Inbox, InboxErrorKind, InboxEvent, ProviderEventKey},
    durable::{PersistFailure, state::ReplayReceipt},
};
use camino::Utf8PathBuf;
use chrono::Utc;
use serde_json::{Value, json};
use std::{error::Error, io, time::Duration};
use tempfile::TempDir;

fn fixture(name: &str) -> Value {
    let path = format!(
        "{}/tests/fixtures/resident-inbox/{name}.json",
        env!("CARGO_MANIFEST_DIR")
    );
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

/// The pinned Teams event under another activity, so its key differs.
fn teams_event(activity: &str) -> InboxEvent {
    let mut event = fixture("teams-event");
    event["key"]["id"]["activity_id"] = json!(activity);
    event["meta"]["message_id"] = json!(activity);
    serde_json::from_value(event).unwrap()
}

fn queue(directory: &TempDir) -> CodexEventQueue {
    let path = Utf8PathBuf::from_path_buf(directory.path().to_owned()).unwrap();
    CodexEventQueue::load(
        &path,
        LegacyDiscordScope::new(ModuleInstanceId::new(
            ProviderId::new("discord").unwrap(),
            ModuleSlotId::new("primary").unwrap(),
        )),
    )
    .unwrap()
}

async fn bound(queue: &CodexEventQueue) {
    let resident = queue.register_live_consumer().await.unwrap();
    resident
        .bind_live_thread(Some(CodexThreadId::parse("resident").unwrap()))
        .await
        .unwrap();
}

fn original_io<'a>(error: &'a (dyn Error + 'static)) -> &'a io::Error {
    let mut source = error;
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
async fn codex_renders_each_platform_event_as_its_pinned_channel_frame() {
    for platform in ["slack", "teams"] {
        let directory = TempDir::new().unwrap();
        let queue = queue(&directory);
        let inbox = Inbox::new(queue.clone());
        let event: InboxEvent =
            serde_json::from_value(fixture(&format!("{platform}-event"))).unwrap();
        let refused = inbox.admit(event.clone()).await.unwrap_err();
        assert_eq!(refused.kind, InboxErrorKind::Unavailable, "{platform}");
        let resident = queue.register_live_consumer().await.unwrap();
        let thread = CodexThreadId::parse("resident").unwrap();
        resident
            .bind_live_thread(Some(thread.clone()))
            .await
            .unwrap();
        assert!(matches!(
            inbox.admit(event.clone()).await.unwrap(),
            Admission::Committed
        ));
        assert!(matches!(
            inbox.admit(event).await.unwrap(),
            Admission::Duplicate
        ));
        let leased = resident
            .next_event(&thread, Duration::ZERO, Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            leased.event,
            fixture(&format!("{platform}-codex-frame")),
            "{platform}"
        );
    }
}

#[tokio::test]
async fn each_slack_revision_is_admitted_once() {
    let directory = TempDir::new().unwrap();
    let queue = queue(&directory);
    let inbox = Inbox::new(queue.clone());
    bound(&queue).await;
    let edited: InboxEvent = serde_json::from_value(fixture("slack-event")).unwrap();
    let mut posted = fixture("slack-event");
    posted["key"]["id"]["revision"] = json!({ "kind": "posted" });
    let posted: InboxEvent = serde_json::from_value(posted).unwrap();
    for (event, expected) in [(&posted, true), (&posted, false), (&edited, true)] {
        let admission = inbox.admit(event.clone()).await.unwrap();
        assert_eq!(matches!(admission, Admission::Committed), expected);
    }
    assert_eq!(queue.status().await.queued, 2);
}

#[tokio::test]
async fn codex_inbox_keeps_causes_and_commit_classification() {
    let directory = TempDir::new().unwrap();
    let queue = queue(&directory);
    let inbox = Inbox::new(queue.clone());
    let unavailable = inbox.admit(teams_event("first")).await.unwrap_err();
    assert_eq!(unavailable.kind, InboxErrorKind::Unavailable);
    assert!(matches!(
        unavailable.source.downcast_ref::<LiveQueueError>(),
        Some(LiveQueueError {
            kind: LiveQueueErrorKind::ResidentUnavailable(_)
        })
    ));
    assert_eq!(
        unavailable.to_string(),
        "resident inbox refused the event: no resident route is ready"
    );
    bound(&queue).await;
    for stage in [PersistFailure::BeforeWrite, PersistFailure::BeforeRename] {
        queue.test_set_persist_failure(Some(stage)).await;
        let rejected = inbox.admit(teams_event("first")).await.unwrap_err();
        assert_eq!(rejected.kind, InboxErrorKind::Storage);
        assert!(matches!(
            rejected.source.downcast_ref::<LiveQueueError>(),
            Some(LiveQueueError {
                kind: LiveQueueErrorKind::Queue(CodexQueueError {
                    kind: CodexQueueErrorKind::Durable(QueueError {
                        kind: QueueErrorKind::Io(_),
                        ..
                    })
                })
            })
        ));
        assert_eq!(original_io(&rejected).kind(), io::ErrorKind::Other);
        assert_eq!(
            rejected.to_string(),
            "resident inbox refused the event: resident storage failed"
        );
        assert_eq!(queue.status().await.queued, 0);
    }
    queue
        .test_set_persist_failure(Some(PersistFailure::AfterRename))
        .await;
    let Admission::CommittedDurabilityUncertain(committed) =
        inbox.admit(teams_event("first")).await.unwrap()
    else {
        panic!("a visible commit must stay a receipt")
    };
    assert!(matches!(
        committed.downcast_ref::<CodexQueueError>(),
        Some(CodexQueueError {
            kind: CodexQueueErrorKind::Durable(QueueError {
                kind: QueueErrorKind::DurabilityUncertain(_),
                ..
            })
        })
    ));
    assert_eq!(original_io(committed.as_ref()).kind(), io::ErrorKind::Other);
    assert_eq!(queue.status().await.queued, 1);
    let rejected = inbox.admit(teams_event("second")).await.unwrap_err();
    assert_eq!(rejected.kind, InboxErrorKind::Storage);
    assert!(matches!(
        rejected.source.downcast_ref::<LiveQueueError>(),
        Some(LiveQueueError {
            kind: LiveQueueErrorKind::Queue(CodexQueueError {
                kind: CodexQueueErrorKind::Durable(QueueError {
                    kind: QueueErrorKind::PriorSync(_),
                    ..
                })
            })
        })
    ));
    assert_eq!(queue.status().await.queued, 1);
    queue.test_set_persist_failure(None).await;
    assert!(matches!(
        inbox.admit(teams_event("first")).await.unwrap(),
        Admission::Duplicate
    ));
    assert!(matches!(
        inbox.admit(teams_event("second")).await.unwrap(),
        Admission::Committed
    ));
    assert_eq!(queue.status().await.queued, 2);
}

#[tokio::test]
async fn full_replay_retention_refuses_new_keys_and_keeps_duplicates() {
    let directory = TempDir::new().unwrap();
    let queue = queue(&directory);
    let inbox = Inbox::new(queue.clone());
    bound(&queue).await;
    queue
        .test_mutate_snapshot(|snapshot| {
            let now = Utc::now();
            for index in 0..10_000 {
                snapshot.acknowledged.push_back(ReplayReceipt {
                    key: LegacyReplayIdentity::Provider(ProviderEventKey::teams(
                        "tenant".parse().unwrap(),
                        "bot".parse().unwrap(),
                        "19:conversation@thread.v2".parse().unwrap(),
                        format!("activity-{index}").parse().unwrap(),
                    )),
                    acknowledged_at: now,
                });
            }
        })
        .await;
    let rejected = inbox.admit(teams_event("new")).await.unwrap_err();
    assert_eq!(rejected.kind, InboxErrorKind::ReplayCapacity);
    assert!(matches!(
        rejected.source.downcast_ref::<LiveQueueError>(),
        Some(LiveQueueError {
            kind: LiveQueueErrorKind::ReplayCapacity(_)
        })
    ));
    assert!(matches!(
        inbox.admit(teams_event("activity-0")).await.unwrap(),
        Admission::Duplicate
    ));
    assert_eq!(queue.status().await.queued, 0);
}

#[tokio::test]
async fn a_lost_codex_completion_stays_unknown_with_its_cause() {
    let task = tokio::spawn(std::future::pending::<()>());
    task.abort();
    let joined = task.await.unwrap_err();
    let Ok(Admission::CompletionUnknown(cause)) =
        super::queue::admission(Ok(super::LiveAdmissionOutcome::CompletionUnknown(joined)))
    else {
        panic!("a lost owned completion is neither a commit nor a refusal")
    };
    assert!(cause.downcast_ref::<tokio::task::JoinError>().is_some());
}

#[tokio::test]
async fn raw_ambiguous_queue_errors_never_flatten_into_precommit_refusals() {
    let task = tokio::spawn(std::future::pending::<()>());
    task.abort();
    let lost = task.await.unwrap_err();
    for kind in [
        crate::durable::QueueErrorKind::DurabilityUncertain(std::io::Error::other(
            "synthetic sync fault",
        )),
        crate::durable::QueueErrorKind::CompletionUnknown(lost),
    ] {
        let visible = matches!(
            &kind,
            crate::durable::QueueErrorKind::DurabilityUncertain(_)
        );
        let error = crate::durable::QueueError::new("synthetic admission boundary", kind);
        let result =
            super::queue::admission(Err(LiveQueueError::from(CodexQueueError::from(error))));
        let cause = match result {
            Ok(Admission::CommittedDurabilityUncertain(cause)) if visible => cause,
            Ok(Admission::CompletionUnknown(cause)) if !visible => cause,
            other => panic!("ambiguous admission flattened: {other:?}"),
        };
        assert!(cause.downcast_ref::<LiveQueueError>().is_some());
    }
}
