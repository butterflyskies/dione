//! A fake Claude Code client reads the stdout side of the inbox's writer.
use super::*;
use crate::{
    delivery::{InboxMeta, MetaValue},
    durable::{PersistFailure, QueueErrorKind},
    harness::{CodexSessionOptions, HarnessSelection, HarnessSessionErrorKind},
};
use camino::Utf8PathBuf;
use tempfile::TempDir;
use tokio::{
    io::{AsyncBufReadExt, BufReader, DuplexStream, Lines},
    time::timeout,
};

fn path(directory: &TempDir) -> Utf8PathBuf {
    Utf8PathBuf::from_path_buf(directory.path().to_owned()).unwrap()
}

fn event(activity: &str, is_admin: bool) -> InboxEvent {
    let key = ProviderEventKey::teams(
        "tenant".parse().unwrap(),
        "bot".parse().unwrap(),
        "conversation".parse().unwrap(),
        activity.parse().unwrap(),
    );
    let meta = InboxMeta::new([
        ("provider", MetaValue::from("teams")),
        ("message_id", activity.into()),
        ("is_admin", is_admin.into()),
    ])
    .unwrap();
    InboxEvent::new(key, format!("body {activity}"), meta).unwrap()
}

fn stored_event(name: &str) -> InboxEvent {
    let path = format!(
        "{}/tests/fixtures/resident-inbox/{name}",
        env!("CARGO_MANIFEST_DIR")
    );
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

/// The Claude Code end of one Dione process.
struct Client {
    lines: Lines<BufReader<DuplexStream>>,
    admission: ClaudeAdmission,
    link: ClaudeLink,
    queue: Queue,
    running: RunningClaudeInbox,
    process_shutdown: CancellationToken,
    live: LiveDelivery,
}
impl Client {
    async fn start(directory: &Utf8Path) -> Self {
        Self::start_with_buffer(directory, 64 * 1024).await
    }
    async fn start_with_buffer(directory: &Utf8Path, buffer: usize) -> Self {
        let inbox = ClaudeInbox::open(directory).await.unwrap();
        let (writer, reader) = tokio::io::duplex(buffer);
        let process_shutdown = CancellationToken::new();
        let admission = inbox.admission();
        let link = inbox.link();
        let queue = inbox.queue.clone();
        let live = inbox.live_delivery();
        let running = inbox.start(ProtocolOutput::new(writer), process_shutdown.clone());
        Self {
            lines: BufReader::new(reader).lines(),
            admission,
            link,
            queue,
            running,
            process_shutdown,
            live,
        }
    }
    async fn admit(&self, activity: &str) -> Result<Admission, InboxError> {
        self.admission.admit(event(activity, false), None).await
    }
    async fn frame(&mut self) -> Value {
        let line = timeout(Duration::from_secs(5), self.lines.next_line())
            .await
            .expect("no frame arrived")
            .unwrap()
            .unwrap();
        serde_json::from_str(&line).unwrap()
    }
    async fn message_id(&mut self) -> String {
        let frame = self.frame().await;
        assert_eq!(frame["method"], "notifications/claude/channel");
        frame["params"]["meta"]["message_id"]
            .as_str()
            .unwrap()
            .to_owned()
    }
    async fn assert_quiet(&mut self) {
        // A stopped pump drops its writer, so end of stream is quiet too.
        let next = timeout(Duration::from_millis(300), self.lines.next_line()).await;
        assert!(
            matches!(next, Err(_) | Ok(Ok(None))),
            "unexpected frame: {next:?}"
        );
    }
    /// Waits until every delivered event has been settled on disk.
    async fn drained(&self) {
        timeout(Duration::from_secs(5), async {
            while !self.queue.test_snapshot().await.entries.is_empty() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }
    async fn stop(self) {
        self.running.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn a_held_event_reaches_claude_after_its_time_even_across_a_restart() {
    let directory = TempDir::new().unwrap();
    let first = Client::start(&path(&directory)).await;
    let until = chrono::Utc::now() + chrono::TimeDelta::milliseconds(1500);
    assert!(matches!(
        first
            .admission
            .admit(event("held", false), Some(until))
            .await
            .unwrap(),
        Admission::Committed
    ));
    first.stop().await;

    let mut client = Client::start(&path(&directory)).await;
    assert!(matches!(
        client.admit("plain").await.unwrap(),
        Admission::Committed
    ));
    client.link.initialized();
    assert_eq!(client.message_id().await, "plain");
    assert_eq!(client.message_id().await, "held");
    assert!(
        chrono::Utc::now() >= until,
        "the held event arrived before its time"
    );
    client.drained().await;
    client.stop().await;
}

#[tokio::test]
async fn events_admitted_before_initialized_arrive_after_it_in_order() {
    let directory = TempDir::new().unwrap();
    let mut client = Client::start(&path(&directory)).await;
    for activity in ["first", "second", "third"] {
        assert!(matches!(
            client.admit(activity).await.unwrap(),
            Admission::Committed
        ));
    }
    client.assert_quiet().await;
    client.link.initialized();
    client.link.initialized();
    for expected in ["first", "second", "third"] {
        assert_eq!(client.message_id().await, expected);
    }
    client.drained().await;
    client.assert_quiet().await;
    client.stop().await;
}

#[tokio::test]
async fn restart_replays_a_written_but_unacknowledged_event_first() {
    let directory = TempDir::new().unwrap();
    let crashed = ClaudeInbox::open(&path(&directory)).await.unwrap();
    for activity in ["written", "queued"] {
        assert!(matches!(
            crashed
                .admission()
                .admit(event(activity, false), None)
                .await
                .unwrap(),
            Admission::Committed
        ));
    }
    // The dead process leased and wrote `written`, then died before settling it.
    let leased = crashed
        .resident
        .next_event(&crashed.endpoint, Duration::ZERO, RESIDENT_LEASE)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(leased.payload, event("written", false));
    drop(crashed);

    let mut client = Client::start(&path(&directory)).await;
    client.link.initialized();
    assert_eq!(client.message_id().await, "written");
    assert_eq!(client.message_id().await, "queued");
    client.drained().await;
    client.assert_quiet().await;
    client.stop().await;
}

#[tokio::test]
async fn restart_delivers_a_never_written_event_once() {
    let directory = TempDir::new().unwrap();
    let mut first = Client::start(&path(&directory)).await;
    assert!(matches!(
        first.admit("pending").await.unwrap(),
        Admission::Committed
    ));
    first.assert_quiet().await;
    first.stop().await;

    let mut second = Client::start(&path(&directory)).await;
    second.link.initialized();
    assert_eq!(second.message_id().await, "pending");
    second.drained().await;
    second.assert_quiet().await;
    second.stop().await;

    let mut third = Client::start(&path(&directory)).await;
    third.link.initialized();
    third.assert_quiet().await;
    assert!(matches!(
        third.admit("pending").await.unwrap(),
        Admission::Duplicate
    ));
    third.stop().await;
}

async fn assert_shutdown_drains_pump_operation(abort_pump: bool) {
    let directory = TempDir::new().unwrap();
    let inbox = ClaudeInbox::open(&path(&directory)).await.unwrap();
    let queue = inbox.queue.clone();
    let admission = inbox.admission();
    let link = inbox.link();
    let (entered, release) = queue.test_pause_owned_completion(false);
    let running = inbox.start(
        ProtocolOutput::new(tokio::io::sink()),
        CancellationToken::new(),
    );
    link.initialized();
    timeout(Duration::from_secs(5), entered)
        .await
        .unwrap()
        .unwrap();
    if abort_pump {
        running.pump.abort();
    }
    let mut shutdown = tokio::spawn(running.shutdown());
    timeout(Duration::from_secs(5), link.stopped.cancelled())
        .await
        .unwrap();
    let pending = timeout(Duration::from_millis(100), &mut shutdown)
        .await
        .is_err();
    let refused = admission
        .admit(event("late", false), None)
        .await
        .unwrap_err();
    assert_eq!(refused.kind, InboxErrorKind::Unavailable);
    release.send(()).unwrap();
    let result = if pending {
        timeout(Duration::from_secs(5), shutdown)
            .await
            .unwrap()
            .unwrap()
    } else {
        // The completed join result was consumed by the discriminator above.
        Ok(())
    };
    queue.drain_owned().await;
    drop(admission);
    drop(queue);
    let reopened = ClaudeInbox::open(&path(&directory)).await.unwrap();
    assert!(reopened.queue.test_snapshot().await.entries.is_empty());
    assert!(
        pending,
        "shutdown returned while accepted pump work still held its completion gate"
    );
    if abort_pump {
        assert!(matches!(result, Err(ClaudeInboxError::Worker(error)) if error.is_cancelled()));
    } else {
        result.unwrap();
    }
}

#[tokio::test]
async fn shutdown_drains_accepted_pump_work_before_returning() {
    assert_shutdown_drains_pump_operation(false).await;
}

#[tokio::test]
async fn shutdown_drains_accepted_pump_work_before_returning_worker_error() {
    assert_shutdown_drains_pump_operation(true).await;
}

#[tokio::test]
async fn canceling_shutdown_does_not_cancel_accepted_admission() {
    let directory = TempDir::new().unwrap();
    let inbox = ClaudeInbox::open(&path(&directory)).await.unwrap();
    let queue = inbox.queue.clone();
    let admission = inbox.admission();
    let (entered, release) = queue.test_pause_owned_completion(false);
    let running = inbox.start(
        ProtocolOutput::new(tokio::io::sink()),
        CancellationToken::new(),
    );
    let request = tokio::spawn(async move { admission.admit(event("kept", false), None).await });
    timeout(Duration::from_secs(5), entered)
        .await
        .unwrap()
        .unwrap();
    let mut shutdown = tokio::spawn(running.shutdown());
    let pending = timeout(Duration::from_millis(100), &mut shutdown)
        .await
        .is_err();
    if pending {
        shutdown.abort();
        assert!(shutdown.await.unwrap_err().is_cancelled());
    }
    release.send(()).unwrap();
    assert!(matches!(
        timeout(Duration::from_secs(5), request)
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        Admission::Committed
    ));
    queue.drain_owned().await;
    drop(queue);
    let reopened = ClaudeInbox::open(&path(&directory)).await.unwrap();
    assert_eq!(reopened.queue.test_snapshot().await.entries.len(), 1);
    assert!(
        pending,
        "shutdown returned before the accepted admission completed"
    );
}

#[tokio::test]
async fn a_retried_event_is_a_duplicate_and_writes_nothing() {
    let directory = TempDir::new().unwrap();
    let mut client = Client::start(&path(&directory)).await;
    assert!(matches!(
        client.admit("retried").await.unwrap(),
        Admission::Committed
    ));
    assert!(matches!(
        client.admit("retried").await.unwrap(),
        Admission::Duplicate
    ));
    client.link.initialized();
    assert_eq!(client.message_id().await, "retried");
    client.drained().await;
    assert!(matches!(
        client.admit("retried").await.unwrap(),
        Admission::Duplicate
    ));
    client.assert_quiet().await;
    assert!(matches!(
        client.admit("fresh").await.unwrap(),
        Admission::Committed
    ));
    assert_eq!(client.message_id().await, "fresh");
    client.stop().await;
}

#[tokio::test]
async fn flags_arrive_as_true_or_false_strings() {
    let directory = TempDir::new().unwrap();
    let mut client = Client::start(&path(&directory)).await;
    client.link.initialized();
    for (activity, is_admin, rendered) in [("admin", true, "true"), ("member", false, "false")] {
        client
            .admission
            .admit(event(activity, is_admin), None)
            .await
            .unwrap();
        assert_eq!(
            client.frame().await,
            json!({
                "jsonrpc": "2.0",
                "method": "notifications/claude/channel",
                "params": {
                    "content": format!("body {activity}"),
                    "meta": {"is_admin": rendered, "message_id": activity, "provider": "teams"},
                },
            })
        );
    }
    client.stop().await;
}

#[tokio::test]
async fn a_second_process_on_the_state_directory_fails_at_startup() {
    let directory = TempDir::new().unwrap();
    let state = path(&directory);
    let prepare = |resident| {
        HarnessSelection::ClaudeCode.prepare(
            &state,
            CodexSessionOptions::new(
                None,
                None,
                crate::codex::LegacyDiscordScope::new(crate::core::ModuleInstanceId::new(
                    crate::core::ProviderId::new("discord").unwrap(),
                    crate::core::ModuleSlotId::new("primary").unwrap(),
                )),
            ),
            resident,
        )
    };
    let discord_only = prepare(false).await.unwrap();
    assert!(discord_only.resident_inbox().is_err());
    assert_eq!(std::fs::read_dir(&state).unwrap().count(), 0);

    let holder = prepare(true).await.unwrap();
    assert!(holder.resident_inbox().is_ok());
    let error = match prepare(true).await {
        Ok(_) => panic!("a second process opened a locked Claude inbox"),
        Err(error) => error,
    };
    let HarnessSessionErrorKind::Claude(source) = error.kind else {
        panic!("unexpected error: {error}");
    };
    let Some(ClaudeInboxError::Queue(queue)) = source.downcast_ref::<ClaudeInboxError>() else {
        panic!("unexpected source: {source}");
    };
    assert!(matches!(queue.kind, QueueErrorKind::Locked(_)), "{queue}");

    drop(holder);
    assert!(prepare(true).await.unwrap().resident_inbox().is_ok());
}

#[tokio::test]
async fn disconnect_stops_delivery_and_refuses_admission() {
    let directory = TempDir::new().unwrap();
    let mut client = Client::start(&path(&directory)).await;
    client.link.initialized();
    assert!(matches!(
        client.admit("before").await.unwrap(),
        Admission::Committed
    ));
    assert_eq!(client.message_id().await, "before");
    client.link.disconnected();
    let refused = client.admit("after").await.unwrap_err();
    assert_eq!(refused.kind, InboxErrorKind::Unavailable);
    client.assert_quiet().await;
    assert!(!client.process_shutdown.is_cancelled());
    client.stop().await;
}

#[tokio::test]
async fn a_storage_failure_is_reported_and_delivery_resumes_without_a_restart() {
    let directory = TempDir::new().unwrap();
    let mut client = Client::start(&path(&directory)).await;
    for activity in ["first", "second"] {
        assert!(matches!(
            client.admit(activity).await.unwrap(),
            Admission::Committed
        ));
    }
    client
        .queue
        .test_set_persist_failure(Some(PersistFailure::BeforeWrite))
        .await;
    client.link.initialized();
    let down = client.frame().await;
    assert_eq!(down["params"]["meta"]["type"], "live_delivery");
    let text = down["params"]["content"].as_str().unwrap();
    assert!(text.contains("live delivery is down"), "{text}");
    assert_eq!(client.live.status()["state"], "retrying");
    client.assert_quiet().await;
    assert!(!client.process_shutdown.is_cancelled());

    client.queue.test_set_persist_failure(None).await;
    assert_eq!(client.message_id().await, "first");
    let up = client.frame().await;
    assert_eq!(
        up["params"]["content"],
        "Dione's live delivery works again."
    );
    assert_eq!(client.message_id().await, "second");
    client.drained().await;
    assert_eq!(client.live.status()["state"], "running");
    assert!(!client.process_shutdown.is_cancelled());
    client.stop().await;
}

#[tokio::test]
async fn an_event_whose_acknowledgement_failed_is_not_shown_twice() {
    let directory = TempDir::new().unwrap();
    // The buffer is smaller than a frame, so the pump waits in the write until
    // the test reads, and the save that fails is the acknowledgement.
    let mut client = Client::start_with_buffer(&path(&directory), 16).await;
    for activity in ["first", "second"] {
        client.admit(activity).await.unwrap();
    }
    client.link.initialized();
    timeout(Duration::from_secs(5), async {
        while client.queue.test_snapshot().await.entries[0]
            .lease
            .is_none()
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    client
        .queue
        .test_set_persist_failure(Some(PersistFailure::BeforeWrite))
        .await;
    assert_eq!(client.message_id().await, "first");
    let down = client.frame().await;
    assert_eq!(down["params"]["meta"]["type"], "live_delivery");

    client.queue.test_set_persist_failure(None).await;
    let up = client.frame().await;
    assert_eq!(
        up["params"]["content"],
        "Dione's live delivery works again."
    );
    assert_eq!(client.message_id().await, "second");
    client.drained().await;
    client.stop().await;
}

/// A plugin's event, one from a plugin this build doesn't have included,
/// reloads from disk beside Slack's, arrives in turn, and leaves the inbox.
#[tokio::test]
async fn plugin_events_reload_beside_platform_events_and_leave_the_inbox() {
    let directory = TempDir::new().unwrap();
    let stored = [
        stored_event("periapsis-event.json"),
        serde_json::from_value(json!({
            "key": { "provider": "not_installed", "id": { "number": 1 } },
            "content": "words from a plugin",
            "meta": { "provider": "not_installed" }
        }))
        .unwrap(),
        stored_event("slack-event.json"),
    ];
    let first = Client::start(&path(&directory)).await;
    for event in &stored {
        assert!(matches!(
            first.admission.admit(event.clone(), None).await.unwrap(),
            Admission::Committed
        ));
    }
    first.stop().await;

    let mut client = Client::start(&path(&directory)).await;
    client.link.initialized();
    for event in &stored {
        assert_eq!(client.frame().await["params"]["content"], event.content());
    }
    client.drained().await;
    client.stop().await;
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
        let result = admission(Err(error));
        let cause = match result {
            Ok(Admission::CommittedDurabilityUncertain(cause)) if visible => cause,
            Ok(Admission::CompletionUnknown(cause)) if !visible => cause,
            other => panic!("ambiguous admission flattened: {other:?}"),
        };
        assert!(cause.downcast_ref::<QueueError>().is_some());
    }
}
