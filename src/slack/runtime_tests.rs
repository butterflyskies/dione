//! Socket Mode and Web API behavior against local fake Slack peers.

use super::*;
use crate::{
    codex::{CodexEventQueue, CodexThreadId, LegacyDiscordScope, PersistFailure},
    core::{ModuleInstanceId, ModuleSlotId, ProviderId},
    delivery::{InboxError, InboxErrorKind, InboxEvent, ResidentInbox},
    slack::{
        SlackApiErrorKind, SlackEndpoints, SlackPolicy, SlackReplyHandleErrorKind,
        test_support::{
            FakeSlack, PostReply, accept, direct, envelope, hello, mention, next_ack, policy,
        },
    },
};
use futures_util::future::BoxFuture;
use tokio::sync::mpsc;

struct RecordingSink {
    events: mpsc::UnboundedSender<InboxEvent>,
    outcome: fn() -> Result<Admission, InboxError>,
    holds: Arc<std::sync::Mutex<Vec<Option<chrono::DateTime<chrono::Utc>>>>>,
}

impl ResidentInbox for RecordingSink {
    fn admit(
        &self,
        event: InboxEvent,
        deliver_after: Option<chrono::DateTime<chrono::Utc>>,
    ) -> BoxFuture<'_, Result<Admission, InboxError>> {
        self.holds.lock().unwrap().push(deliver_after);
        let _ = self.events.send(event);
        let outcome = (self.outcome)();
        Box::pin(async move { outcome })
    }
}

fn committed() -> Result<Admission, InboxError> {
    Ok(Admission::Committed)
}

/// One text value from the event's platform metadata.
fn meta(event: &InboxEvent, key: &str) -> String {
    serde_json::to_value(event.meta()).unwrap()[key]
        .as_str()
        .unwrap()
        .to_owned()
}

fn reply_handle(event: &InboxEvent) -> SlackReplyHandle {
    SlackReplyHandle::parse(meta(event, "reply_handle")).unwrap()
}

async fn bridge(
    slack: &FakeSlack,
    state_dir: &Utf8Path,
    policy: SlackPolicy,
    outcome: fn() -> Result<Admission, InboxError>,
) -> (Arc<SlackBridge>, mpsc::UnboundedReceiver<InboxEvent>) {
    let (events, received) = mpsc::unbounded_channel();
    let inbox = Inbox::new(RecordingSink {
        events,
        outcome,
        holds: Default::default(),
    });
    let bridge = SlackBridge::connect(
        slack.api(),
        SlackPolicySource::fixed(policy),
        state_dir,
        inbox,
        crate::slack::test_support::access_queue(state_dir),
    )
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
        .send(envelope("denied", direct("USTRANGER")))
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
    assert_eq!(meta(&event, "user_id"), "UALLOWED");
    assert_eq!(meta(&event, "channel_id"), "C1");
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
    assert_eq!(events.recv().await.unwrap().key(), event.key());

    cancel.cancel();
    runner.await.unwrap().unwrap();
    assert_eq!(
        slack.calls(),
        [
            "auth.test Bearer xoxb-test",
            "apps.connections.open Bearer xapp-test",
            "users.info user=USTRANGER",
            "users.info user=UALLOWED",
            "apps.connections.open Bearer xapp-test",
        ]
    );
}

#[tokio::test]
async fn a_second_users_dms_never_reach_the_host_context() {
    let slack = FakeSlack::start().await;
    let ws = slack.socket_listener().await;
    let temp = tempfile::TempDir::new().unwrap();
    let mut policy = policy();
    policy.allowed_users.insert("UOTHER".parse().unwrap());
    let (bridge, mut events) = bridge(&slack, state(&temp), policy, committed).await;
    let cancel = CancellationToken::new();
    let runner = tokio::spawn(run_socket_mode(bridge, cancel.clone()));
    let mut socket = accept(&ws).await;
    for (id, event) in [
        ("other-dm", direct("UOTHER")),
        ("own-dm", direct("UALLOWED")),
        ("other-mention", mention("UOTHER")),
    ] {
        socket.send(envelope(id, event)).await.unwrap();
        assert_eq!(next_ack(&mut socket).await, id);
    }
    let own = events.recv().await.unwrap();
    assert_eq!(
        (meta(&own, "user_id"), meta(&own, "surface")),
        ("UALLOWED".to_owned(), "direct_message".to_owned())
    );
    let shared = events.recv().await.unwrap();
    assert_eq!(
        (meta(&shared, "user_id"), meta(&shared, "surface")),
        ("UOTHER".to_owned(), "mention".to_owned())
    );
    assert!(events.try_recv().is_err());
    cancel.cancel();
    runner.await.unwrap().unwrap();
}

#[tokio::test]
async fn unconfirmed_admission_is_left_for_slack_to_redeliver() {
    let slack = FakeSlack::start().await;
    let ws = slack.socket_listener().await;
    let temp = tempfile::TempDir::new().unwrap();
    let (bridge, mut events) = bridge(&slack, state(&temp), policy(), || {
        Err(InboxError::new(
            InboxErrorKind::Unavailable,
            io::Error::other("no resident bound"),
        ))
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
        .send(envelope("denied", direct("USTRANGER")))
        .await
        .unwrap();
    assert_eq!(next_ack(&mut socket).await, "denied");
    assert_eq!(meta(&events.recv().await.unwrap(), "user_id"), "UALLOWED");
    cancel.cancel();
    runner.await.unwrap().unwrap();
}

#[tokio::test]
async fn uncertain_durability_is_not_acked_and_the_redelivery_is_admitted_once() {
    let slack = FakeSlack::start().await;
    let ws = slack.socket_listener().await;
    let temp = tempfile::TempDir::new().unwrap();
    let queue = CodexEventQueue::load(
        state(&temp),
        LegacyDiscordScope::new(ModuleInstanceId::new(
            ProviderId::new("discord").unwrap(),
            ModuleSlotId::new("primary").unwrap(),
        )),
    )
    .unwrap();
    queue
        .register_live_consumer()
        .await
        .unwrap()
        .bind_live_thread(Some(CodexThreadId::parse("resident").unwrap()))
        .await
        .unwrap();
    queue
        .test_set_persist_failure(Some(PersistFailure::AfterRename))
        .await;
    let bridge = SlackBridge::connect(
        slack.api(),
        SlackPolicySource::fixed(policy()),
        state(&temp),
        Inbox::new(queue.clone()),
        crate::slack::test_support::access_queue(state(&temp)),
    )
    .await
    .unwrap();
    let cancel = CancellationToken::new();
    let runner = tokio::spawn(run_socket_mode(Arc::new(bridge), cancel.clone()));
    let mut socket = accept(&ws).await;

    socket
        .send(envelope("uncertain", mention("UALLOWED")))
        .await
        .unwrap();
    socket
        .send(envelope("denied", direct("USTRANGER")))
        .await
        .unwrap();
    assert_eq!(
        next_ack(&mut socket).await,
        "denied",
        "an event not confirmed durable must not be acked"
    );
    assert_eq!(queue.status().await.queued, 1);

    queue.test_set_persist_failure(None).await;
    socket
        .send(envelope("redelivered", mention("UALLOWED")))
        .await
        .unwrap();
    assert_eq!(next_ack(&mut socket).await, "redelivered");
    assert_eq!(
        queue.status().await.queued,
        1,
        "the redelivery must not admit a second copy"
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
            .admit(
                json!({"type":"event_callback","team_id":"T1","event":threaded}),
                false
            )
            .await
    );
    let event = events.recv().await.unwrap();

    let handle = reply_handle(&event);
    let receipt = bridge_a.reply(&handle, "on it").await.unwrap();
    assert_eq!(receipt.message_ts().as_str(), "1700000099.000900");
    assert_eq!(receipt.thread_ts.as_str(), "1600000000.000001");
    assert_eq!(
        slack.posts(),
        [(
            "Bearer xoxb-test".to_owned(),
            json!({"channel": "C1", "thread_ts": "1600000000.000001", "text": "on it"})
        )]
    );
    let thread = bridge_a.read_thread(&handle, 500).await.unwrap();
    assert_eq!(thread.len(), 2);
    assert_eq!(thread[0].user.as_ref().unwrap().as_str(), "UALLOWED");
    assert!(
        slack.calls().contains(
            &"conversations.replies channel=C1&ts=1600000000.000001&limit=100 Bearer xoxb-test"
                .to_owned()
        )
    );
    assert!(matches!(
        bridge_a.reply(&handle, "  ").await.unwrap_err().kind,
        SlackRuntimeErrorKind::EmptyReply
    ));

    let mut revoked = policy();
    revoked.allowed_channels.clear();
    let (bridge_b, _) = bridge(&slack, state(&temp), revoked, committed).await;
    assert!(matches!(
        bridge_b.reply(&handle, "late").await.unwrap_err().kind,
        SlackRuntimeErrorKind::Revoked
    ));
    let other = tempfile::TempDir::new().unwrap();
    let (bridge_c, _) = bridge(&slack, state(&other), policy(), committed).await;
    assert!(matches!(
        bridge_c.reply(&handle, "forged").await.unwrap_err().kind,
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
        names: name_cache(),
        windows: std::sync::Mutex::default(),
        access: crate::slack::test_support::access_queue(state(&temp)),
        threads: Arc::new(
            crate::slack::threads::SlackThreads::load(state(&temp))
                .await
                .unwrap(),
        ),
        rate_limiter: std::sync::Mutex::new(RateLimiter::new(
            crate::config::LoadedConfig::from_raw(Default::default())
                .rate_limit_runtime()
                .clone(),
        )),
        policy: SlackPolicySource::fixed(policy()),
        key: SlackReplyKey::load_or_create(state(&temp)).await.unwrap(),
        inbox: Inbox::new(RecordingSink {
            events,
            outcome: committed,
            holds: Default::default(),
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

#[tokio::test]
async fn a_config_reload_changes_admission_and_reply_authority_without_a_restart() {
    use crate::config::{Config, LoadedConfig};
    let loaded = |toml: &str| {
        Arc::new(LoadedConfig::from_raw(
            toml::from_str::<Config>(toml).unwrap(),
        ))
    };
    let slack = FakeSlack::start().await;
    let temp = tempfile::TempDir::new().unwrap();
    let initial = loaded("[slack]\nallowed_users = ['UALLOWED']");
    let published = Arc::new(arc_swap::ArcSwap::new(initial.clone()));
    let reader = published.clone();
    let source = SlackPolicySource::live(&initial, initial.slack_policy().unwrap(), move || {
        reader.load_full()
    });
    let (events, mut received) = mpsc::unbounded_channel();
    let inbox = Inbox::new(RecordingSink {
        events,
        outcome: committed,
        holds: Default::default(),
    });
    let bridge = SlackBridge::connect(
        slack.api(),
        source,
        state(&temp),
        inbox,
        crate::slack::test_support::access_queue(state(&temp)),
    )
    .await
    .unwrap();
    let callback =
        |user: &str| json!({"type":"event_callback","team_id":"T1","event":mention(user)});

    assert!(bridge.admit(callback("UOTHER"), false).await);
    assert!(received.try_recv().is_err());

    published.store(loaded(
        "[slack]\nallowed_channels = ['C1']\nallowed_users = ['UALLOWED', 'UOTHER']\ndirect_message_users = ['UALLOWED']",
    ));
    assert!(bridge.admit(callback("UOTHER"), false).await);
    let event = received.try_recv().unwrap();
    assert_eq!(meta(&event, "user_id"), "UOTHER");
    let handle = reply_handle(&event);
    bridge.reply(&handle, "on it").await.unwrap();

    published.store(loaded(
        "[slack]\nallowed_channels = ['C1']\nallowed_users = ['UALLOWED', 'UOTHER']\nignore_from = ['UOTHER']\ndirect_message_users = ['UALLOWED']",
    ));
    assert!(matches!(
        bridge.reply(&handle, "late").await.unwrap_err().kind,
        SlackRuntimeErrorKind::Revoked
    ));
    assert_eq!(slack.posts().len(), 1);
}

#[tokio::test]
async fn rate_limit_drops_a_senders_extra_posts_but_not_their_edits() {
    let slack = FakeSlack::start().await;
    let temp = tempfile::TempDir::new().unwrap();
    let config: crate::config::Config = toml::from_str(
        "timezone = 'America/Chicago'\n[rate_limit]\nenabled = true\nmax_tokens = 1\nwindow_secs = 60\ncooldown_secs = 60",
    )
    .unwrap();
    let (events, mut received) = mpsc::unbounded_channel();
    let inbox = Inbox::new(RecordingSink {
        events,
        outcome: committed,
        holds: Default::default(),
    });
    let bridge = SlackBridge::connect(
        slack.api(),
        SlackPolicySource::fixed_with(policy(), config),
        state(&temp),
        inbox,
        crate::slack::test_support::access_queue(state(&temp)),
    )
    .await
    .unwrap();
    let callback = |event: Value| json!({"type":"event_callback","team_id":"T1","event":event});
    let mut second = mention("UALLOWED");
    second["ts"] = json!("1700000005.000100");
    let edit = json!({
        "type":"message","subtype":"message_changed","channel":"D1","channel_type":"im",
        "event_ts":"1700000009.000000",
        "message":{"user":"UALLOWED","text":"hi","ts":"1700000001.000200","edited":{"ts":"1700000009.000000"}}
    });

    assert!(bridge.admit(callback(mention("UALLOWED")), false).await);
    let first = received.try_recv().unwrap();
    assert_eq!(meta(&first, "message_ts"), "1700000000.000100");
    assert_eq!(
        meta(&first, "timestamp"),
        "2023-11-14T16:13:20.000100-06:00"
    );
    assert!(bridge.admit(callback(second), false).await);
    assert!(received.try_recv().is_err());
    assert!(bridge.admit(callback(edit), false).await);
    assert_eq!(meta(&received.try_recv().unwrap(), "revision"), "edited");
}

#[tokio::test]
async fn revoked_credentials_end_socket_mode_and_other_refusals_retry() {
    for code in ["invalid_auth", "token_revoked"] {
        let slack = FakeSlack::start().await;
        let temp = tempfile::TempDir::new().unwrap();
        let (bridge, _events) = bridge(&slack, state(&temp), policy(), committed).await;
        slack.refuse_connections(code);
        let error = tokio::time::timeout(
            Duration::from_secs(5),
            run_socket_mode(bridge, CancellationToken::new()),
        )
        .await
        .expect("a credential failure ends Socket Mode at once")
        .unwrap_err();
        assert!(
            matches!(
                &error.kind,
                SlackRuntimeErrorKind::Api(SlackApiError {
                    kind: SlackApiErrorKind::Rejected(rejected),
                    ..
                }) if rejected == code
            ),
            "{code}: {error:?}"
        );
    }

    let slack = FakeSlack::start().await;
    let temp = tempfile::TempDir::new().unwrap();
    let (bridge, _events) = bridge(&slack, state(&temp), policy(), committed).await;
    slack.refuse_connections("internal_error");
    let cancel = CancellationToken::new();
    let runner = tokio::spawn(run_socket_mode(bridge, cancel.clone()));
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert!(!runner.is_finished(), "a transient refusal is retried");
    cancel.cancel();
    runner.await.unwrap().unwrap();
}

#[tokio::test]
async fn a_redelivered_event_is_not_charged_to_the_rate_limit_again() {
    static ADMISSIONS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    fn first_unavailable() -> Result<Admission, InboxError> {
        if ADMISSIONS.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
            return Err(InboxError::new(
                InboxErrorKind::Unavailable,
                io::Error::other("no resident bound"),
            ));
        }
        Ok(Admission::Committed)
    }
    let slack = FakeSlack::start().await;
    let temp = tempfile::TempDir::new().unwrap();
    let config: crate::config::Config = toml::from_str(
        "[rate_limit]
enabled = true
max_tokens = 1
window_secs = 60
cooldown_secs = 60",
    )
    .unwrap();
    let (events, mut received) = mpsc::unbounded_channel();
    let bridge = SlackBridge::connect(
        slack.api(),
        SlackPolicySource::fixed_with(policy(), config),
        state(&temp),
        Inbox::new(RecordingSink {
            events,
            outcome: first_unavailable,
            holds: Default::default(),
        }),
        crate::slack::test_support::access_queue(state(&temp)),
    )
    .await
    .unwrap();
    let callback = |event: Value| json!({"type":"event_callback","team_id":"T1","event":event});

    assert!(!bridge.admit(callback(mention("UALLOWED")), false).await);
    received.try_recv().unwrap();
    assert!(bridge.admit(callback(mention("UALLOWED")), true).await);
    assert_eq!(
        meta(&received.try_recv().unwrap(), "message_ts"),
        "1700000000.000100"
    );
    let mut later = mention("UALLOWED");
    later["ts"] = json!("1700000005.000100");
    assert!(bridge.admit(callback(later), false).await);
    assert!(received.try_recv().is_err(), "a new post is still limited");
}

/// A bridge under `config` with one admitted mention's reply handle.
async fn replying_bridge(
    slack: &FakeSlack,
    state_dir: &Utf8Path,
    config: &str,
) -> (SlackBridge, SlackReplyHandle) {
    let (events, mut received) = mpsc::unbounded_channel();
    let inbox = Inbox::new(RecordingSink {
        events,
        outcome: committed,
        holds: Default::default(),
    });
    let bridge = SlackBridge::connect(
        slack.api(),
        SlackPolicySource::fixed_with(policy(), toml::from_str(config).unwrap()),
        state_dir,
        inbox,
        crate::slack::test_support::access_queue(state_dir),
    )
    .await
    .unwrap();
    assert!(
        bridge
            .admit(
                json!({"type":"event_callback","team_id":"T1","event":mention("UALLOWED")}),
                false
            )
            .await
    );
    let handle = reply_handle(&received.try_recv().unwrap());
    (bridge, handle)
}

#[tokio::test]
async fn a_long_reply_posts_in_chunks_and_reports_what_did_not_post() {
    let slack = FakeSlack::start().await;
    let temp = tempfile::TempDir::new().unwrap();
    let (bridge, handle) =
        replying_bridge(&slack, state(&temp), "[slack]\ntext_chunk_limit = 12").await;

    let receipt = bridge
        .reply(&handle, "first part\n\nsecond part")
        .await
        .unwrap();
    let texts: Vec<_> = slack
        .posts()
        .into_iter()
        .map(|(_, body)| body["text"].clone())
        .collect();
    assert_eq!(texts, [json!("first part\n\n"), json!("second part")]);
    assert_eq!(
        receipt.to_json(),
        json!({"channel_id":"C1","thread_ts":"1700000000.000100","message_ts":"1700000099.000900",
               "chunk_ts":["1700000099.000900","1700000099.000901"]})
    );

    slack.script_posts([PostReply::Posts, PostReply::Rejected("msg_too_long")]);
    let partial = bridge
        .reply(&handle, "third\n\nfourth\n\nfifth")
        .await
        .unwrap();
    let value = partial.to_json();
    assert_eq!(value["chunk_ts"], json!(["1700000099.000902"]));
    assert_eq!(value["partially_delivered"], true);
    assert_eq!(value["unsent_chunks"], 2);
    assert!(
        value["error"].as_str().unwrap().contains("msg_too_long"),
        "{value}"
    );
    let failure = &partial.unsent.as_ref().unwrap().failure;
    assert!(matches!(
        &failure.error().kind,
        SlackApiErrorKind::Rejected(code) if code == "msg_too_long"
    ));
    assert!(
        !failure.first_unsent_may_have_posted(),
        "Slack refused the chunk, so it did not post"
    );
    assert_eq!(slack.posts().len(), 3);

    slack.script_posts([PostReply::Rejected("channel_not_found")]);
    assert!(matches!(
        bridge.reply(&handle, "lost").await.unwrap_err().kind,
        SlackRuntimeErrorKind::Api(_)
    ));

    let (unlimited, handle) = replying_bridge(&slack, state(&temp), "").await;
    let long = "x".repeat(50_000);
    let receipt = unlimited.reply(&handle, &long).await.unwrap();
    assert_eq!(receipt.chunk_ts.len(), 2);
    let posts = slack.posts();
    assert_eq!(
        posts[posts.len() - 2].1["text"].as_str().unwrap().len(),
        40_000
    );
}

#[tokio::test]
async fn a_resume_of_only_blank_chunks_is_refused_and_posts_nothing() {
    let slack = FakeSlack::start().await;
    let temp = tempfile::TempDir::new().unwrap();
    let (bridge, handle) = replying_bridge(&slack, state(&temp), "").await;
    for chunks in [vec![" ".to_owned(), "\n\t".to_owned()], Vec::new()] {
        let posted = PostedMessages::new("1700000099.000900".parse().unwrap(), Vec::new());
        assert!(matches!(
            bridge
                .resume_reply(&handle, posted, chunks)
                .await
                .unwrap_err()
                .kind,
            SlackRuntimeErrorKind::EmptyReply
        ));
    }
    assert!(slack.posts().is_empty());
}

#[tokio::test]
async fn a_rate_limited_reply_waits_for_retry_after_and_posts_once() {
    let slack = FakeSlack::start().await;
    let temp = tempfile::TempDir::new().unwrap();
    let (bridge, handle) = replying_bridge(&slack, state(&temp), "").await;
    let posts_called = || {
        slack
            .calls()
            .iter()
            .filter(|call| *call == "chat.postMessage")
            .count()
    };

    slack.script_posts([PostReply::RateLimited(1)]);
    let started = Instant::now();
    bridge.reply(&handle, "on it").await.unwrap();
    assert!(
        started.elapsed() >= Duration::from_secs(1),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(slack.posts().len(), 1);
    assert_eq!(posts_called(), 2);

    slack.script_posts([PostReply::RateLimited(120)]);
    let started = Instant::now();
    let error = bridge.reply(&handle, "later").await.unwrap_err();
    assert!(matches!(
        error.kind,
        SlackRuntimeErrorKind::Api(SlackApiError {
            kind: SlackApiErrorKind::RateLimited { .. },
            ..
        })
    ));
    // The next call waits out the same Retry-After without calling Slack.
    assert!(bridge.reply(&handle, "again").await.is_err());
    assert!(started.elapsed() < Duration::from_secs(10));
    assert_eq!(posts_called(), 3);
    assert_eq!(slack.posts().len(), 1);
}

#[tokio::test]
async fn a_retry_after_past_the_clock_fails_the_reply_without_panicking() {
    let slack = FakeSlack::start().await;
    let temp = tempfile::TempDir::new().unwrap();
    let (bridge, handle) = replying_bridge(&slack, state(&temp), "").await;
    slack.script_posts([PostReply::RateLimited(u64::MAX)]);
    let error = bridge.reply(&handle, "later").await.unwrap_err();
    assert!(matches!(
        error.kind,
        SlackRuntimeErrorKind::Api(SlackApiError {
            kind: SlackApiErrorKind::RateLimited { .. },
            ..
        })
    ));
    assert!(bridge.reply(&handle, "again").await.is_err());
    assert!(slack.posts().is_empty());
}

#[test]
fn a_full_name_cache_drops_the_oldest_name() {
    let cache = name_cache();
    let mut names = cache.lock().unwrap();
    let now = Instant::now();
    let user = |number: usize| -> SlackUserId { format!("U{number}").parse().unwrap() };
    for number in 0..=NAME_CAP {
        names.insert(user(number), None, now);
    }
    assert_eq!(names.len(), NAME_CAP);
    assert!(names.get(&user(0), now).is_none());
    assert!(names.get(&user(NAME_CAP), now).is_some());
}

#[tokio::test]
async fn the_sender_is_named_from_the_event_profile_or_one_cached_lookup() {
    let slack = FakeSlack::start().await;
    let temp = tempfile::TempDir::new().unwrap();
    let mut policy = policy();
    policy.allowed_users.insert("UOTHER".parse().unwrap());
    let (bridge, mut events) = bridge(&slack, state(&temp), policy, committed).await;
    let lookups = || {
        slack
            .calls()
            .iter()
            .filter(|call| call.starts_with("users.info"))
            .count()
    };
    let admit = |event: Value| {
        let bridge = bridge.clone();
        async move {
            assert!(
                bridge
                    .admit(
                        json!({"type":"event_callback","team_id":"T1","event":event}),
                        false
                    )
                    .await
            );
        }
    };

    let mut profiled = mention("UOTHER");
    profiled["user_profile"] =
        json!({"display_name": "", "real_name": "Grace Hopper", "name": "grace"});
    admit(profiled).await;
    assert_eq!(
        meta(&events.recv().await.unwrap(), "user"),
        "UOTHER=Grace Hopper"
    );
    assert_eq!(lookups(), 0);

    admit(mention("UALLOWED")).await;
    assert_eq!(meta(&events.recv().await.unwrap(), "user"), "UALLOWED=Ada");
    let mut again = mention("UALLOWED");
    again["ts"] = json!("1700000003.000100");
    admit(again).await;
    assert_eq!(meta(&events.recv().await.unwrap(), "user"), "UALLOWED=Ada");
    assert_eq!(lookups(), 1);

    let mut unknown = mention("UOTHER");
    unknown["ts"] = json!("1700000004.000100");
    admit(unknown).await;
    let unnamed = serde_json::to_value(events.recv().await.unwrap().meta()).unwrap();
    assert_eq!(unnamed.get("user"), None, "{unnamed}");
    assert_eq!(unnamed["user_id"], "UOTHER");
    assert_eq!(lookups(), 2);
}

#[tokio::test]
async fn a_message_in_a_thread_dione_replied_in_is_admitted_after_a_restart() {
    let slack = FakeSlack::start().await;
    let temp = tempfile::TempDir::new().unwrap();
    let callback = |event: Value| json!({"type":"event_callback","team_id":"T1","event":event});
    let in_thread = |thread: &str| {
        json!({"type":"message","channel_type":"channel","user":"UALLOWED","text":"and then?",
            "ts":"1700000005.000100","thread_ts":thread,"channel":"C1"})
    };
    let (first, mut events) = bridge(&slack, state(&temp), policy(), committed).await;
    assert!(
        first
            .admit(callback(in_thread("1600000000.000001")), false)
            .await
    );
    assert!(
        events.try_recv().is_err(),
        "an unmentioned message is not directed"
    );

    let mut threaded = mention("UALLOWED");
    threaded["thread_ts"] = json!("1600000000.000001");
    assert!(first.admit(callback(threaded), false).await);
    let handle = reply_handle(&events.recv().await.unwrap());
    first.reply(&handle, "on it").await.unwrap();
    assert!(
        first
            .admit(callback(in_thread("1600000000.000001")), false)
            .await
    );
    let follow_up = events.try_recv().unwrap();
    assert_eq!(follow_up.content(), "and then?");
    assert_eq!(meta(&follow_up, "thread_ts"), "1600000000.000001");
    assert!(
        first
            .admit(callback(in_thread("1600000000.000002")), false)
            .await
    );
    assert!(events.try_recv().is_err(), "another thread is not directed");

    let (restarted, mut events) = bridge(&slack, state(&temp), policy(), committed).await;
    let mut later = in_thread("1600000000.000001");
    later["ts"] = json!("1700000006.000100");
    assert!(restarted.admit(callback(later), false).await);
    assert_eq!(
        meta(&events.try_recv().unwrap(), "message_ts"),
        "1700000006.000100"
    );
}

#[tokio::test]
async fn delivery_delay_holds_a_conversations_events_until_one_window_closes() {
    let slack = FakeSlack::start().await;
    let temp = tempfile::TempDir::new().unwrap();
    let config: crate::config::Config = toml::from_str(
        "[delivery]
delivery_delay_ms = 60000
[slack]
allowed_channels = ['C1', 'C2']
[[slack.channels]]
id = 'C2'
delivery_delay_ms = 0",
    )
    .unwrap();
    let policy = config.slack.policy().unwrap();
    let (events, mut received) = mpsc::unbounded_channel();
    let holds = Arc::new(std::sync::Mutex::new(Vec::new()));
    let inbox = Inbox::new(RecordingSink {
        events,
        outcome: committed,
        holds: holds.clone(),
    });
    let bridge = SlackBridge::connect(
        slack.api(),
        SlackPolicySource::fixed_with(policy, config),
        state(&temp),
        inbox,
        crate::slack::test_support::access_queue(state(&temp)),
    )
    .await
    .unwrap();
    let post = |ts: &str, thread: &str, channel: &str| {
        json!({"type":"event_callback","team_id":"T1","event":{
            "type":"app_mention","user":"UALLOWED","text":"<@UBOT> hello",
            "ts":ts,"thread_ts":thread,"channel":channel}})
    };
    let before = chrono::Utc::now();
    for event in [
        post("1700000001.000100", "1600000000.000001", "C1"),
        post("1700000002.000100", "1600000000.000001", "C1"),
        post("1700000003.000100", "1600000000.000002", "C1"),
        post("1700000004.000100", "1600000000.000001", "C2"),
    ] {
        assert!(bridge.admit(event, false).await);
        received.try_recv().unwrap();
    }
    let holds = holds.lock().unwrap().clone();
    let window = holds[0].expect("a delayed channel holds its events");
    assert!(window >= before + chrono::TimeDelta::seconds(60));
    assert!(window <= chrono::Utc::now() + chrono::TimeDelta::seconds(60));
    assert_eq!(holds[1], Some(window), "the same thread shares one window");
    assert!(
        holds[2].is_some_and(|other| other >= window),
        "another thread opens its own window"
    );
    assert_eq!(holds[3], None, "the channel override of 0 delivers at once");
}

/// A posted message in `channel`, `ts` its own timestamp and `thread` its root.
fn posted(
    surface: crate::slack::SlackSurface,
    channel: &str,
    ts: &str,
    thread: &str,
) -> SlackMessage {
    SlackMessage {
        team_id: "T1".parse().unwrap(),
        channel_id: channel.parse().unwrap(),
        user_id: "UALLOWED".parse().unwrap(),
        bot_id: None,
        external: false,
        surface,
        message_ts: ts.parse().unwrap(),
        thread_ts: thread.parse().unwrap(),
        revision: SlackRevision::Posted,
        event_ts: Some(ts.parse().unwrap()),
        text: "hello".into(),
        is_admin: false,
        sender_name: None,
    }
}

#[test]
fn a_dm_channel_is_one_delivery_window_and_a_channel_thread_is_another() {
    use crate::slack::SlackSurface::{DirectMessage, Mention};
    let dm = |ts: &str, thread: &str| window_key(&posted(DirectMessage, "D1", ts, thread));
    let first = dm("1700000001.000100", "1700000001.000100");
    assert_eq!(
        dm("1700000002.000100", "1700000002.000100"),
        first,
        "top-level DMs share one window"
    );
    assert_eq!(
        dm("1700000003.000100", "1700000001.000100"),
        first,
        "a threaded DM reply shares the DM's window"
    );
    let channel = |ts: &str, thread: &str| window_key(&posted(Mention, "C1", ts, thread));
    assert_ne!(
        channel("1700000001.000100", "1700000001.000100"),
        channel("1700000002.000100", "1700000002.000100"),
        "each top-level channel message starts its own thread"
    );
    assert_eq!(
        channel("1700000003.000100", "1600000000.000001"),
        channel("1700000004.000100", "1600000000.000001"),
        "replies in one channel thread share its window"
    );
}

#[tokio::test]
async fn delivery_delay_holds_a_dms_top_level_messages_in_one_window() {
    let slack = FakeSlack::start().await;
    let temp = tempfile::TempDir::new().unwrap();
    let config: crate::config::Config = toml::from_str(
        "[delivery]
delivery_delay_ms = 60000
[slack]
allowed_users = ['UALLOWED']
direct_message_users = ['UALLOWED']",
    )
    .unwrap();
    let policy = config.slack.policy().unwrap();
    let (events, mut received) = mpsc::unbounded_channel();
    let holds = Arc::new(std::sync::Mutex::new(Vec::new()));
    let inbox = Inbox::new(RecordingSink {
        events,
        outcome: committed,
        holds: holds.clone(),
    });
    let bridge = SlackBridge::connect(
        slack.api(),
        SlackPolicySource::fixed_with(policy, config),
        state(&temp),
        inbox,
        crate::slack::test_support::access_queue(state(&temp)),
    )
    .await
    .unwrap();
    for ts in ["1700000001.000100", "1700000002.000100"] {
        let mut dm = direct("UALLOWED");
        dm["ts"] = json!(ts);
        let event = json!({"type":"event_callback","team_id":"T1","event":dm});
        assert!(bridge.admit(event, false).await);
        received.try_recv().unwrap();
    }
    let holds = holds.lock().unwrap().clone();
    assert!(holds[0].is_some(), "a delayed DM holds its events");
    assert_eq!(
        holds[1], holds[0],
        "a DM's top-level messages share one window"
    );
}

#[tokio::test]
async fn an_unknown_dm_sender_is_queued_and_the_slack_admins_are_told_once() {
    let slack = FakeSlack::start().await;
    let temp = tempfile::TempDir::new().unwrap();
    let mut queueing = policy();
    queueing.admins = ["UADMIN".parse().unwrap()].into();
    let (bridge_a, mut events) = bridge(&slack, state(&temp), queueing.clone(), committed).await;
    let dm = |user: &str| json!({"type":"event_callback","team_id":"T1","event":direct(user)});
    for user in ["USTRANGER", "USTRANGER", "UOTHER"] {
        assert!(
            bridge_a.admit(dm(user), false).await,
            "{user} is acknowledged"
        );
    }
    assert!(
        events.try_recv().is_err(),
        "a queued DM never reaches the host"
    );
    bridge_a.drain_replies().await;
    let mut queued: Vec<_> = crate::queue::AccessQueue::load(state(&temp))
        .list()
        .iter()
        .map(|request| (request.user_id.to_string(), request.message_preview.clone()))
        .collect();
    queued.sort();
    assert_eq!(
        queued,
        [
            ("UOTHER".to_owned(), "hi there".to_owned()),
            ("USTRANGER".to_owned(), "hi there".to_owned())
        ]
    );
    assert_eq!(
        slack.posts(),
        [(
            "Bearer xoxb-test".to_owned(),
            json!({"channel": "UADMIN", "text": "*Access request* from `USTRANGER` (<@USTRANGER>)\nPreview: hi there\nUse the `list_access_requests` MCP tool to review and approve/deny."})
        )],
        "one notice per cooldown"
    );

    let other = tempfile::TempDir::new().unwrap();
    let mut dropping = queueing;
    dropping.dm_policy = crate::config::DmPolicy::Drop;
    let (bridge_b, _) = bridge(&slack, state(&other), dropping, committed).await;
    assert!(bridge_b.admit(dm("USTRANGER"), false).await);
    bridge_b.drain_replies().await;
    assert!(
        crate::queue::AccessQueue::load(state(&other))
            .list()
            .is_empty()
    );
    assert_eq!(slack.posts().len(), 1);
}

#[tokio::test]
async fn a_non_ascii_slack_dm_is_stored_and_announced_at_100_characters() {
    let slack = FakeSlack::start().await;
    let temp = tempfile::TempDir::new().unwrap();
    let mut queueing = policy();
    queueing.admins = ["UADMIN".parse().unwrap()].into();
    let (bridge, _events) = bridge(&slack, state(&temp), queueing, committed).await;
    let text = "ж".repeat(150);
    let dm = json!({"type":"event_callback","team_id":"T1","event":{
        "type":"message","channel_type":"im","user":"USTRANGER","text":text,
        "ts":"1700000001.000200","channel":"D1"}});
    assert!(bridge.admit(dm, false).await);
    bridge.drain_replies().await;

    let cut = "ж".repeat(100);
    let stored: Vec<_> = crate::queue::AccessQueue::load(state(&temp))
        .list()
        .iter()
        .map(|request| request.message_preview.clone())
        .collect();
    assert_eq!(stored, std::slice::from_ref(&cut));
    assert_eq!(
        slack.posts(),
        [(
            "Bearer xoxb-test".to_owned(),
            json!({"channel": "UADMIN", "text": format!("*Access request* from `USTRANGER` (<@USTRANGER>)\nPreview: {cut}\nUse the `list_access_requests` MCP tool to review and approve/deny.")})
        )]
    );
}
