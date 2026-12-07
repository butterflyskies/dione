//! A Slack mention reaches a bound Codex resident through the shared inbox,
//! and the reply handle in its frame posts back to the fake Slack peer.
use crate::{
    codex::{CodexEventQueue, CodexThreadId, LegacyDiscordScope},
    core::{ModuleInstanceId, ModuleSlotId, ProviderId},
    delivery::Inbox,
    slack::{
        SlackBridge, SlackReplyHandle,
        runtime::run_socket_mode,
        test_support::{
            FakeSlack, accept, direct, envelope, fixed_policy, hello, mention, next_ack,
        },
    },
};
use camino::Utf8PathBuf;
use futures_util::SinkExt;
use serde_json::json;
use std::{sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;

#[tokio::test]
async fn slack_mention_reaches_bound_codex_resident_and_replies_in_thread() {
    let slack = FakeSlack::start().await;
    let ws = slack.socket_listener().await;
    let directory = tempfile::TempDir::new().unwrap();
    let path = Utf8PathBuf::from_path_buf(directory.path().to_owned()).unwrap();
    let queue = CodexEventQueue::open(
        &path,
        LegacyDiscordScope::new(ModuleInstanceId::new(
            ProviderId::new("discord").unwrap(),
            ModuleSlotId::new("primary").unwrap(),
        )),
    )
    .await
    .unwrap();
    let resident = queue.register_live_consumer().await.unwrap();
    let thread = CodexThreadId::parse("resident").unwrap();
    resident
        .bind_live_thread(Some(thread.clone()))
        .await
        .unwrap();
    let bridge = Arc::new(
        SlackBridge::connect(
            slack.api(),
            fixed_policy(),
            &path,
            Inbox::new(queue.clone()),
            crate::slack::test_support::access_queue(&path),
        )
        .await
        .unwrap(),
    );
    let cancel = CancellationToken::new();
    let socket_mode = tokio::spawn(run_socket_mode(bridge.clone(), cancel.clone()));
    let mut socket = accept(&ws).await;
    socket.send(hello()).await.unwrap();
    socket
        .send(envelope("stranger", direct("USTRANGER")))
        .await
        .unwrap();
    assert_eq!(next_ack(&mut socket).await, "stranger");
    socket
        .send(envelope("mention", mention("UALLOWED")))
        .await
        .unwrap();
    assert_eq!(next_ack(&mut socket).await, "mention");
    socket
        .send(envelope("redelivered", mention("UALLOWED")))
        .await
        .unwrap();
    assert_eq!(next_ack(&mut socket).await, "redelivered");
    assert_eq!(queue.status().await.queued, 1, "one mention, stored once");

    let leased = resident
        .next_event(&thread, Duration::ZERO, Duration::from_secs(30))
        .await
        .unwrap()
        .unwrap();
    let frame = leased.event;
    assert_eq!(frame["method"], "notifications/claude/channel");
    assert_eq!(frame["params"]["content"], "<@UBOT> hello");
    let meta = &frame["params"]["meta"];
    assert_eq!(meta["provider"], "slack");
    assert_eq!(meta["user_id"], "UALLOWED");
    assert_eq!(meta["surface"], "mention");
    assert_eq!(meta["is_admin"], false);
    let handle = SlackReplyHandle::parse(meta["reply_handle"].as_str().unwrap()).unwrap();
    let receipt = bridge.reply(&handle, "on it").await.unwrap();
    assert_eq!(receipt.message_ts().as_str(), "1700000099.000900");
    assert_eq!(
        slack.posts(),
        [(
            "Bearer xoxb-test".to_owned(),
            json!({"channel": "C1", "thread_ts": "1700000000.000100", "text": "on it"})
        )]
    );
    cancel.cancel();
    socket_mode.await.unwrap().unwrap();
    bridge.drain_replies().await;
}
