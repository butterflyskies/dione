//! What a crashing or looping plugin can and cannot reach.

use super::{
    test_support::{looping, no_environment, plugin, serving, tool},
    *,
};
use crate::{
    delivery::{InboxMeta, PeriapsisEventKind, ProviderEventKey},
    mcp::RegisteredTool,
    owned_lane::OwnedLane,
    periapsis::TurnNumber,
    slack::{
        SlackBridge,
        test_support::{FakeSlack, access_queue, fixed_policy, mention},
    },
};
use camino::Utf8PathBuf;
use serde_json::json;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::mpsc;

/// An inbox behind the lock the durable queue uses, so a test can hold it.
struct Laned {
    lane: OwnedLane<Vec<InboxEvent>>,
    asked: mpsc::UnboundedSender<()>,
}

impl ResidentInbox for Laned {
    fn admit(
        &self,
        event: InboxEvent,
        _deliver_after: Option<DateTime<Utc>>,
    ) -> BoxFuture<'_, Result<Admission, InboxError>> {
        Box::pin(async move {
            let _ = self.asked.send(());
            self.lane
                .run(move |stored| stored.push(event))
                .await
                .unwrap();
            Ok(Admission::Committed)
        })
    }
}

fn voice_event() -> InboxEvent {
    InboxEvent::new(
        ProviderEventKey::Periapsis {
            body: "test-body".parse().unwrap(),
            conversation: "00000000-0000-4000-8000-000000000001".parse().unwrap(),
            turn: TurnNumber::new(1).unwrap(),
            kind: PeriapsisEventKind::Heard,
        },
        "heard".to_owned(),
        InboxMeta::default(),
    )
    .unwrap()
}

#[tokio::test]
async fn a_plugin_looping_while_its_write_waits_for_the_lock_lets_slack_in() {
    let slack = FakeSlack::start().await;
    let directory = tempfile::TempDir::new().unwrap();
    let state = Utf8PathBuf::from_path_buf(directory.path().to_owned()).unwrap();
    let lane = OwnedLane::new(Vec::new());
    let (asked, mut writes) = mpsc::unbounded_channel();
    let inbox = |lane: &OwnedLane<Vec<InboxEvent>>| {
        Inbox::new(Laned {
            lane: lane.clone(),
            asked: asked.clone(),
        })
    };
    let bridge = SlackBridge::connect(
        slack.api(),
        fixed_policy(),
        &state,
        inbox(&lane),
        access_queue(&state),
    )
    .await
    .unwrap();

    let held = lane.lock().await;
    let (_release, spin) = looping();
    let (spinning, mut spun) = mpsc::unbounded_channel();
    let stuck = plugin("stuck", move |inbox: Inbox| {
        Ok(Loaded {
            tools: Vec::new(),
            run: Box::new(move |_| -> BoxFuture<'static, io::Result<()>> {
                Box::pin(async move {
                    let write = inbox.admit(voice_event());
                    // Yields once, so the write is waiting before the loop.
                    let stall = async {
                        tokio::task::yield_now().await;
                        let _ = spinning.send(());
                        spin();
                    };
                    let _ = tokio::join!(write, stall);
                    Ok(())
                })
            }),
        })
    });
    let loaded = load(stuck, inbox(&lane), no_environment, Limits::DEFAULT)
        .await
        .unwrap()
        .unwrap();
    let _task = tokio::spawn((loaded.run)(CancellationToken::new()));
    let bound = Duration::from_secs(5);
    timeout(bound, writes.recv()).await.unwrap();
    timeout(bound, spun.recv()).await.unwrap();
    drop(held);

    let callback = json!({"type":"event_callback","team_id":"T1","event":mention("UALLOWED")});
    let acknowledged = timeout(bound, bridge.admit(callback, false))
        .await
        .expect("the Slack event gets the lock");
    assert!(acknowledged);
    assert_eq!(lane.lock().await.len(), 2, "the plugin's write and Slack's");
}

async fn crashing_task() -> io::Result<()> {
    panic!("plugin task panic sentinel")
}

#[tokio::test]
async fn a_panic_in_a_plugins_task_reaches_whoever_waits_on_it() {
    let crashing = plugin("crashing", |_| {
        Ok(Loaded {
            tools: Vec::new(),
            run: Box::new(|_| -> BoxFuture<'static, io::Result<()>> { Box::pin(crashing_task()) }),
        })
    });
    let loaded = load(
        crashing,
        test_support::no_inbox(),
        no_environment,
        Limits::DEFAULT,
    )
    .await
    .unwrap()
    .unwrap();
    let lost = timeout(
        Duration::from_secs(5),
        tokio::spawn((loaded.run)(CancellationToken::new())),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert!(lost.is_panic());
}

/// Loads a plugin whose one tool is `handler`, with calls bounded by `limit`.
async fn guarded(handler: impl McpTool + 'static, limit: Duration) -> RegisteredTool {
    let loaded = load(
        serving("voice", vec![tool("voice_say", handler)]),
        test_support::no_inbox(),
        no_environment,
        Limits {
            call: limit,
            ..Limits::DEFAULT
        },
    )
    .await
    .unwrap()
    .unwrap();
    loaded.tools.into_iter().next().unwrap()
}

/// Counts the calls that reach the plugin.
struct Counting(Arc<AtomicUsize>);

impl McpTool for Counting {
    fn call<'a>(&'a self, _: &'a Value) -> BoxFuture<'a, Result<Value, ToolCallError>> {
        Box::pin(async move {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(json!({}))
        })
    }
}

#[tokio::test]
async fn only_the_plugins_own_reply_handle_reaches_its_tool() {
    let reached = Arc::new(AtomicUsize::new(0));
    let say = guarded(Counting(reached.clone()), Duration::from_secs(5)).await;
    for handle in [
        json!("periapsis-0123"),
        json!("voiceover-0123"),
        json!("voice"),
        json!(""),
        json!(7),
    ] {
        let error = say
            .call(&json!({"reply_handle": handle}))
            .await
            .unwrap_err();
        assert!(
            matches!(error.kind, ToolCallErrorKind::Arguments(_)),
            "{handle}: {error}"
        );
    }
    assert_eq!(reached.load(Ordering::SeqCst), 0);
    for arguments in [json!({"reply_handle": "voice-0123"}), json!({})] {
        say.call(&arguments).await.unwrap();
    }
    assert_eq!(reached.load(Ordering::SeqCst), 2);
}

/// Never answers, and cancels its token when the call is dropped.
struct Silent(CancellationToken);

impl McpTool for Silent {
    fn call<'a>(&'a self, _: &'a Value) -> BoxFuture<'a, Result<Value, ToolCallError>> {
        Box::pin(async move {
            let _dropped = self.0.clone().drop_guard();
            std::future::pending().await
        })
    }
}

#[tokio::test]
async fn a_call_past_its_limit_reports_an_unknown_outcome_and_is_dropped() {
    let dropped = CancellationToken::new();
    let say = guarded(Silent(dropped.clone()), Duration::from_millis(200)).await;
    let error = timeout(Duration::from_secs(5), say.call(&json!({})))
        .await
        .expect("the guard answers for the tool")
        .unwrap_err();
    assert!(
        matches!(error.kind, ToolCallErrorKind::Execution(_)),
        "{error}"
    );
    assert!(error.to_string().contains("outcome unknown"), "{error}");
    timeout(Duration::from_secs(5), dropped.cancelled())
        .await
        .expect("the call is aborted");
}
