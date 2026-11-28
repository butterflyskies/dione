//! Socket Mode and Web API behavior against local fake Slack peers.

use super::*;
use crate::slack::{
    SlackEndpoints, SlackReplyHandleErrorKind,
    delivery::{SlackDeliveryError, SlackEventSink},
    test_support::{FakeSlack, accept, envelope, hello, mention, next_ack, policy},
};
use futures_util::future::BoxFuture;
use tokio::sync::mpsc;

struct RecordingSink {
    events: mpsc::UnboundedSender<SlackResidentEvent>,
    outcome: fn() -> Result<SlackAdmission, SlackDeliveryError>,
}

impl SlackEventSink for RecordingSink {
    fn deliver(
        &self,
        event: SlackResidentEvent,
    ) -> BoxFuture<'_, Result<SlackAdmission, SlackDeliveryError>> {
        let _ = self.events.send(event);
        let outcome = (self.outcome)();
        Box::pin(async move { outcome })
    }
}

fn committed() -> Result<SlackAdmission, SlackDeliveryError> {
    Ok(SlackAdmission::Committed)
}

async fn bridge(
    slack: &FakeSlack,
    state_dir: &Utf8Path,
    policy: SlackPolicy,
    outcome: fn() -> Result<SlackAdmission, SlackDeliveryError>,
) -> (
    Arc<SlackBridge>,
    mpsc::UnboundedReceiver<SlackResidentEvent>,
) {
    let (events, received) = mpsc::unbounded_channel();
    let delivery = SlackDelivery::new(RecordingSink { events, outcome });
    let bridge = SlackBridge::connect(slack.api(), policy, state_dir, delivery)
        .await
        .unwrap();
    (Arc::new(bridge), received)
}

fn state(temp: &tempfile::TempDir) -> &Utf8Path {
    Utf8Path::from_path(temp.path()).unwrap()
}

#[tokio::test]
async fn socket_mode_admits_allowed_mentions_acks_denials_and_reconnects_on_refresh() {
    let slack = FakeSlack::start().await;
    let ws = slack.socket_listener().await;
    let temp = tempfile::TempDir::new().unwrap();
    let (bridge, mut events) = bridge(&slack, state(&temp), policy(), committed).await;
    let cancel = CancellationToken::new();
    let runner = tokio::spawn(run_socket_mode(bridge.clone(), cancel.clone()));

    let mut socket = accept(&ws).await;
    socket.send(hello()).await.unwrap();
    socket
        .send(envelope("denied", mention("USTRANGER")))
        .await
        .unwrap();
    assert_eq!(next_ack(&mut socket).await, "denied");
    socket
        .send(envelope("allowed", mention("UALLOWED")))
        .await
        .unwrap();
    assert_eq!(next_ack(&mut socket).await, "allowed");
    let event = events.recv().await.unwrap();
    assert!(
        events.try_recv().is_err(),
        "the denied sender must not reach the host"
    );
    assert_eq!(event.message.user_id.as_str(), "UALLOWED");
    assert_eq!(event.message.channel_id.as_str(), "C1");
    socket
        .send(Message::Text(
            json!({"type":"slash_commands","envelope_id":"cmd"}).to_string(),
        ))
        .await
        .unwrap();
    assert_eq!(next_ack(&mut socket).await, "cmd");

    socket
        .send(Message::Text(
            json!({"type":"disconnect","reason":"refresh_requested"}).to_string(),
        ))
        .await
        .unwrap();
    let mut second = accept(&ws).await;
    second
        .send(envelope("again", mention("UALLOWED")))
        .await
        .unwrap();
    assert_eq!(next_ack(&mut second).await, "again");
    assert_eq!(
        events.recv().await.unwrap().message.key(),
        event.message.key()
    );

    cancel.cancel();
    runner.await.unwrap().unwrap();
    assert_eq!(
        slack.calls(),
        [
            "auth.test Bearer xoxb-test",
            "apps.connections.open Bearer xapp-test",
            "apps.connections.open Bearer xapp-test",
        ]
    );
}

#[tokio::test]
async fn unconfirmed_admission_is_left_for_slack_to_redeliver() {
    let slack = FakeSlack::start().await;
    let ws = slack.socket_listener().await;
    let temp = tempfile::TempDir::new().unwrap();
    let (bridge, mut events) = bridge(&slack, state(&temp), policy(), || {
        Err(SlackDeliveryError {
            source: Box::new(io::Error::other("no resident bound")),
        })
    })
    .await;
    let cancel = CancellationToken::new();
    let runner = tokio::spawn(run_socket_mode(bridge, cancel.clone()));
    let mut socket = accept(&ws).await;
    socket
        .send(envelope("refused", mention("UALLOWED")))
        .await
        .unwrap();
    socket
        .send(envelope("denied", mention("USTRANGER")))
        .await
        .unwrap();
    assert_eq!(next_ack(&mut socket).await, "denied");
    assert_eq!(
        events.recv().await.unwrap().message.user_id.as_str(),
        "UALLOWED"
    );
    cancel.cancel();
    runner.await.unwrap().unwrap();
}

#[tokio::test]
async fn replies_post_to_the_sealed_thread_and_recheck_policy() {
    let slack = FakeSlack::start().await;
    let temp = tempfile::TempDir::new().unwrap();
    let (bridge_a, mut events) = bridge(&slack, state(&temp), policy(), committed).await;
    let mut threaded = mention("UALLOWED");
    threaded["thread_ts"] = json!("1600000000.000001");
    assert!(
        bridge_a
            .admit(json!({"type":"event_callback","team_id":"T1","event":threaded}))
            .await
    );
    let event = events.recv().await.unwrap();

    let receipt = bridge_a.reply(&event.reply_handle, "on it").await.unwrap();
    assert_eq!(receipt.message_ts.as_str(), "1700000099.000900");
    assert_eq!(receipt.thread_ts.as_str(), "1600000000.000001");
    assert_eq!(
        slack.posts(),
        [(
            "Bearer xoxb-test".to_owned(),
            json!({"channel": "C1", "thread_ts": "1600000000.000001", "text": "on it"})
        )]
    );
    let thread = bridge_a
        .read_thread(&event.reply_handle, 500)
        .await
        .unwrap();
    assert_eq!(thread.len(), 2);
    assert_eq!(thread[0].user.as_ref().unwrap().as_str(), "UALLOWED");
    assert!(
        slack.calls().contains(
            &"conversations.replies channel=C1&ts=1600000000.000001&limit=100 Bearer xoxb-test"
                .to_owned()
        )
    );
    assert!(matches!(
        bridge_a
            .reply(&event.reply_handle, "  ")
            .await
            .unwrap_err()
            .kind,
        SlackRuntimeErrorKind::EmptyReply
    ));

    let mut revoked = policy();
    revoked.allowed_channels.clear();
    let (bridge_b, _) = bridge(&slack, state(&temp), revoked, committed).await;
    assert!(matches!(
        bridge_b
            .reply(&event.reply_handle, "late")
            .await
            .unwrap_err()
            .kind,
        SlackRuntimeErrorKind::Revoked
    ));
    let other = tempfile::TempDir::new().unwrap();
    let (bridge_c, _) = bridge(&slack, state(&other), policy(), committed).await;
    assert!(matches!(
        bridge_c
            .reply(&event.reply_handle, "forged")
            .await
            .unwrap_err()
            .kind,
        SlackRuntimeErrorKind::Handle(SlackReplyHandleError {
            kind: SlackReplyHandleErrorKind::Forged
        })
    ));
    assert_eq!(slack.posts().len(), 1);
    bridge_a.drain_replies().await;
}

#[tokio::test]
async fn plaintext_socket_urls_are_refused_in_production_mode() {
    let slack = FakeSlack::start().await;
    let ws = slack.socket_listener().await;
    let url = Url::parse(&format!("ws://{}/link", ws.local_addr().unwrap())).unwrap();
    let temp = tempfile::TempDir::new().unwrap();
    let api = SlackApi::new(
        SlackEndpoints {
            api_base: slack.api_base.clone(),
            allow_plaintext: false,
        },
        secrecy::SecretString::from("xapp".to_owned()),
        secrecy::SecretString::from("xoxb".to_owned()),
    )
    .unwrap();
    let (events, _received) = mpsc::unbounded_channel();
    let bridge = SlackBridge {
        api: Arc::new(api),
        installation: SlackInstallation {
            team_id: "T1".parse().unwrap(),
            bot_user_id: "UBOT".parse().unwrap(),
        },
        policy: policy(),
        key: SlackReplyKey::load_or_create(state(&temp)).unwrap(),
        delivery: SlackDelivery::new(RecordingSink {
            events,
            outcome: committed,
        }),
        sends: TaskTracker::new(),
    };
    let error = connect_and_serve(&url, &bridge, &CancellationToken::new())
        .await
        .unwrap_err();
    assert!(matches!(
        error.kind,
        SlackRuntimeErrorKind::InvalidSocketUrl
    ));
}
