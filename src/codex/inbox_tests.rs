//! The Codex resident inbox renders each shared event as one pinned channel
//! frame and classifies every refusal without losing its original cause.
use super::{
    CodexEventQueue, CodexQueueError, CodexQueueErrorKind, CodexThreadId, LegacyDiscordScope,
    LegacyReplayIdentity, QueueError, QueueErrorKind,
};
use crate::{
    attention::types::content_hash,
    core::{ModuleInstanceId, ModuleSlotId, ProviderId},
    delivery::{Admission, Inbox, InboxErrorKind, InboxEvent, ProviderEventKey},
    durable::{PersistFailure, state::ReplayReceipt},
    ingress_ledger::QueuedMessage,
};
use camino::Utf8PathBuf;
use chrono::Utc;
use serde_json::{Value, json};
use serenity::model::id::{ChannelId, MessageId};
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
        unavailable.source.downcast_ref::<CodexQueueError>(),
        Some(CodexQueueError {
            kind: CodexQueueErrorKind::Durable(QueueError {
                kind: QueueErrorKind::ResidentUnavailable,
                ..
            })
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
            rejected.source.downcast_ref::<CodexQueueError>(),
            Some(CodexQueueError {
                kind: CodexQueueErrorKind::Durable(QueueError {
                    kind: QueueErrorKind::Io(_),
                    ..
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
        committed.downcast_ref::<QueueError>(),
        Some(QueueError {
            kind: QueueErrorKind::DurabilityUncertain(_),
            ..
        })
    ));
    assert_eq!(original_io(committed.as_ref()).kind(), io::ErrorKind::Other);
    assert_eq!(queue.status().await.queued, 1);
    let rejected = inbox.admit(teams_event("second")).await.unwrap_err();
    assert_eq!(rejected.kind, InboxErrorKind::Storage);
    assert!(matches!(
        rejected.source.downcast_ref::<CodexQueueError>(),
        Some(CodexQueueError {
            kind: CodexQueueErrorKind::Durable(QueueError {
                kind: QueueErrorKind::PriorSync(_),
                ..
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
async fn full_replay_retention_admits_new_keys_and_keeps_duplicates() {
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
    assert!(matches!(
        inbox.admit(teams_event("new")).await.unwrap(),
        Admission::Committed
    ));
    for known in ["activity-1", "activity-9999", "new"] {
        assert!(
            matches!(
                inbox.admit(teams_event(known)).await.unwrap(),
                Admission::Duplicate
            ),
            "{known}"
        );
    }
    assert_eq!(queue.status().await.queued, 1);
}

#[tokio::test]
async fn a_lost_codex_completion_stays_unknown_with_its_cause() {
    let directory = TempDir::new().unwrap();
    let queue = queue(&directory);
    bound(&queue).await;
    let inbox = Inbox::new(queue.clone());
    let (entered, release) = queue.pause_owned_completion_for_test(true);
    let admitting = tokio::spawn(async move { inbox.admit(teams_event("lost")).await });
    tokio::time::timeout(Duration::from_secs(10), entered)
        .await
        .unwrap()
        .unwrap();
    release.send(()).unwrap();
    let Ok(Admission::CompletionUnknown(cause)) = admitting.await.unwrap() else {
        panic!("a lost owned completion is neither a commit nor a refusal")
    };
    assert!(cause.downcast_ref::<tokio::task::JoinError>().is_some());
}

/// After a restart, the inbox lists the Discord messages it holds, each with
/// its newest text. A batch, a reaction or another platform's event isn't one
/// (#355).
#[tokio::test]
async fn a_reopened_inbox_lists_its_discord_messages() {
    let directory = TempDir::new().unwrap();
    let event = |text: &str, meta: Value| json!({"params": {"content": text, "meta": meta}});
    {
        let queue = queue(&directory);
        bound(&queue).await;
        for value in [
            event("first", json!({"chat_id": "42", "message_id": "1"})),
            event("second", json!({"chat_id": "42", "message_id": "2"})),
            event(
                "first, edited",
                json!({"chat_id": "42", "message_id": "1", "type": "message_edit"}),
            ),
            event(
                "reacted with 👍",
                json!({"chat_id": "42", "message_id": "3", "type": "reaction"}),
            ),
            event(
                "[batch ch=42 n=2]",
                json!({"chat_id": "42", "type": "batch"}),
            ),
        ] {
            assert!(queue.enqueue(value).await.unwrap());
        }
        // Numeric IDs, so only the provider key tells it apart.
        let mut teams = fixture("teams-event");
        teams["meta"]["chat_id"] = json!("42");
        teams["meta"]["message_id"] = json!("4");
        let teams: InboxEvent = serde_json::from_value(teams).unwrap();
        assert!(matches!(
            Inbox::new(queue.clone()).admit(teams).await.unwrap(),
            Admission::Committed
        ));
        queue.drain_owned().await;
    }

    let listed = queue(&directory).queued_messages().await;

    let message = |id, text| QueuedMessage {
        channel_id: ChannelId::new(42),
        message_id: MessageId::new(id),
        content_hash: content_hash(text),
    };
    assert_eq!(
        listed,
        [
            message(1, "first"),
            message(2, "second"),
            message(1, "first, edited")
        ]
    );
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
        let result = super::queue::admission(Err(CodexQueueError::from(error)));
        let cause = match result {
            Ok(Admission::CommittedDurabilityUncertain(cause)) if visible => cause,
            Ok(Admission::CompletionUnknown(cause)) if !visible => cause,
            other => panic!("ambiguous admission flattened: {other:?}"),
        };
        assert!(cause.downcast_ref::<CodexQueueError>().is_some());
    }
}
