//! Lifecycle regressions exercise the retained command owner and persisted inbox.
use super::*;
use crate::{
    delivery::{InboxMeta, MetaValue},
    durable::{PersistFailure, QueueCodec},
};
use camino::Utf8PathBuf;
use chrono::Utc;
use tempfile::TempDir;
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    time::timeout,
};

fn event(activity: &str) -> InboxEvent {
    let conversation = "19:conversation@thread.v2";
    let key = ProviderEventKey::teams(
        "tenant".parse().unwrap(),
        "bot".parse().unwrap(),
        conversation.parse().unwrap(),
        activity.parse().unwrap(),
    );
    let meta = InboxMeta::new([
        ("provider", MetaValue::from("teams")),
        ("message_id", activity.into()),
        ("conversation_id", conversation.into()),
    ])
    .unwrap();
    InboxEvent::new(key, "external conversation".into(), meta).unwrap()
}
fn fixture(name: &str) -> Value {
    let path = format!(
        "{}/tests/fixtures/resident-inbox/{name}",
        env!("CARGO_MANIFEST_DIR")
    );
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}
fn path(directory: &TempDir) -> Utf8PathBuf {
    Utf8PathBuf::from_path_buf(directory.path().to_owned()).unwrap()
}
async fn ready(control: &OmpControl, session: &str) -> OmpBinding {
    control.initialized().await.unwrap();
    control
        .bind(SavedSessionId::parse(session).unwrap())
        .await
        .unwrap()
}
async fn lease(queue: &Inbox) -> DeliveryToken {
    timeout(Duration::from_secs(5), async {
        loop {
            if let Some(token) = queue
                .test_snapshot()
                .await
                .entries
                .iter()
                .find_map(|entry| entry.lease.as_ref().map(|lease| lease.token.clone()))
            {
                return token;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}
async fn paused_admission(
    admission: OmpAdmission,
) -> (
    JoinHandle<Result<Admission, OmpSessionError>>,
    oneshot::Sender<()>,
) {
    let (controls, received) = oneshot::channel();
    let task = tokio::spawn(async move {
        request(&admission.sender, |reply| {
            Command::PausedAdmit(
                Box::new(event("one")),
                reply,
                Pause {
                    lose_response: false,
                    controls,
                },
            )
        })
        .await
    });
    let (reached, release) = received.await.unwrap();
    reached.await.unwrap();
    (task, release)
}
async fn paused_bind(
    control: OmpControl,
    lose_response: bool,
) -> (
    JoinHandle<Result<OmpBinding, OmpSessionError>>,
    oneshot::Sender<()>,
) {
    let (controls, received) = oneshot::channel();
    let task = tokio::spawn(async move {
        request(&control.sender, |reply| {
            Command::PausedBind(
                SavedSessionId::parse("saved-one").unwrap(),
                reply,
                Pause {
                    lose_response,
                    controls,
                },
            )
        })
        .await
    });
    let (reached, release) = received.await.unwrap();
    reached.await.unwrap();
    (task, release)
}

async fn wait_for_live(live: &LiveDelivery, state: &str) {
    timeout(Duration::from_secs(5), async {
        while live.status()["state"] != state {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("live delivery never became {state}: {}", live.status()));
}

/// #657: neither an earlier success nor an earlier failure is reported once the
/// session is unbound, because nothing is tried any more.
#[tokio::test]
async fn live_delivery_is_unbound_once_the_binding_is_gone() {
    let directory = TempDir::new().unwrap();
    let session = OmpSession::open(&path(&directory)).await.unwrap();
    let queue = session.queue.clone();
    let live = session.live_delivery();
    let control = session.control();
    let running = session.start(
        ProtocolOutput::new(tokio::io::sink()),
        CancellationToken::new(),
    );
    // The last failure revokes the binding but keeps it recoverable, until the
    // session names it to disconnect.
    for failure in [
        None,
        Some(PersistFailure::BeforeWrite),
        Some(PersistFailure::AfterRename),
    ] {
        let binding = ready(&control, "saved-one").await;
        wait_for_live(&live, "running").await;
        if failure.is_some() {
            queue.test_set_persist_failure(failure).await;
            wait_for_live(&live, "retrying").await;
            queue.test_set_persist_failure(None).await;
        }
        control.disconnect(Some(binding.binding_id)).await.unwrap();
        assert_eq!(live.status(), json!({ "state": "unbound" }));
        assert_eq!(live.notice(), None);
    }
    running.shutdown().await.unwrap();
}

#[tokio::test]
async fn duplicate_survives_disconnect_and_restart_without_admitting_fresh_events() {
    let directory = TempDir::new().unwrap();
    let session = OmpSession::open(&path(&directory)).await.unwrap();
    let admission = session.admission();
    let control = session.control();
    let running = session.start(
        ProtocolOutput::new(tokio::io::sink()),
        CancellationToken::new(),
    );
    assert!(matches!(
        admission.enqueue(event("one")).await.unwrap_err().kind,
        OmpSessionErrorKind::Unavailable
    ));
    ready(&control, "saved-one").await;
    assert!(matches!(
        admission.enqueue(event("one")).await.unwrap(),
        Admission::Committed
    ));
    control.disconnect(None).await.unwrap();
    assert!(matches!(
        admission.enqueue(event("one")).await.unwrap(),
        Admission::Duplicate
    ));
    assert!(matches!(
        admission.enqueue(event("two")).await.unwrap_err().kind,
        OmpSessionErrorKind::Unavailable
    ));
    running.shutdown().await.unwrap();
    let session = OmpSession::open(&path(&directory)).await.unwrap();
    let admission = session.admission();
    let running = session.start(
        ProtocolOutput::new(tokio::io::sink()),
        CancellationToken::new(),
    );
    assert!(matches!(
        admission.enqueue(event("one")).await.unwrap(),
        Admission::Duplicate
    ));
    assert!(matches!(
        admission.enqueue(event("two")).await.unwrap_err().kind,
        OmpSessionErrorKind::Unavailable
    ));
    running.shutdown().await.unwrap();
}

#[tokio::test]
async fn continuously_ready_commands_do_not_starve_delivery_or_shutdown() {
    let directory = TempDir::new().unwrap();
    let session = OmpSession::open(&path(&directory)).await.unwrap();
    let admission = session.admission();
    let control = session.control();
    let commands = session.sender.clone();
    let (writer, reader) = tokio::io::duplex(8192);
    let running = session.start(ProtocolOutput::new(writer), CancellationToken::new());
    ready(&control, "saved-one").await;
    let (admitting, release) = paused_admission(admission).await;
    let handled = Arc::new(AtomicUsize::new(0));
    assert!(
        commands
            .send(Command::KeepBusy(commands.clone(), handled.clone()))
            .await
            .is_ok()
    );
    release.send(()).unwrap();
    assert!(matches!(
        admitting.await.unwrap().unwrap(),
        Admission::Committed
    ));
    timeout(Duration::from_secs(5), async {
        while handled.load(Ordering::Relaxed) <= COMMAND_CAPACITY {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let mut lines = BufReader::new(reader).lines();
    let received = timeout(Duration::from_secs(5), lines.next_line()).await;
    let stopped = timeout(Duration::from_secs(5), running.shutdown()).await;
    stopped
        .expect("shutdown must close and drain a continuously ready mailbox")
        .unwrap();
    let line = received
        .expect("a due delivery must run ahead of queued commands")
        .unwrap()
        .unwrap();
    let value: Value = serde_json::from_str(&line).unwrap();
    assert_eq!(value["params"]["meta"]["message_id"], "one");
    assert_eq!(value["params"]["meta"]["mcp_session_id"], "saved-one");
    assert!(handled.load(Ordering::Relaxed) > COMMAND_CAPACITY);
}

#[tokio::test]
async fn cancelled_admission_finishes_before_rebind_and_keeps_original_endpoint() {
    let directory = TempDir::new().unwrap();
    let session = OmpSession::open(&path(&directory)).await.unwrap();
    let admission = session.admission();
    let control = session.control();
    let queue = session.queue.clone();
    let running = session.start(
        ProtocolOutput::new(tokio::io::sink()),
        CancellationToken::new(),
    );
    ready(&control, "saved-one").await;
    let (request, release) = paused_admission(admission).await;
    let committed = OmpCodec::new()
        .decode(
            &tokio::fs::read(path(&directory).join("omp-inbox.json"))
                .await
                .unwrap(),
        )
        .unwrap();
    assert_eq!(committed.entries.len(), 1);
    assert_eq!(
        committed.entries[0].endpoint.as_ref().unwrap().as_str(),
        "saved-one"
    );
    request.abort();
    let changing = tokio::spawn(async move {
        control
            .bind(SavedSessionId::parse("saved-two").unwrap())
            .await
    });
    tokio::task::yield_now().await;
    assert!(!changing.is_finished());
    release.send(()).unwrap();
    changing.await.unwrap().unwrap();
    let snapshot = queue.test_snapshot().await;
    assert_eq!(snapshot.entries.len(), 1);
    assert_eq!(
        snapshot.entries[0].endpoint.as_ref().unwrap().as_str(),
        "saved-one"
    );
    running.shutdown().await.unwrap();
}

#[tokio::test]
async fn cancelled_bind_publishes_authoritative_state_before_following_admission() {
    let directory = TempDir::new().unwrap();
    let session = OmpSession::open(&path(&directory)).await.unwrap();
    let admission = session.admission();
    let control = session.control();
    let queue = session.queue.clone();
    let running = session.start(
        ProtocolOutput::new(tokio::io::sink()),
        CancellationToken::new(),
    );
    control.initialized().await.unwrap();
    let (binding, release) = paused_bind(control, false).await;
    binding.abort();
    release.send(()).unwrap();
    assert!(matches!(
        admission.enqueue(event("one")).await.unwrap(),
        Admission::Committed
    ));
    assert_eq!(
        queue.test_snapshot().await.entries[0]
            .endpoint
            .as_ref()
            .unwrap()
            .as_str(),
        "saved-one"
    );
    running.shutdown().await.unwrap();
}

#[tokio::test]
async fn rebind_rejects_old_generation_and_old_token_even_with_new_generation() {
    let directory = TempDir::new().unwrap();
    let session = OmpSession::open(&path(&directory)).await.unwrap();
    let admission = session.admission();
    let control = session.control();
    let queue = session.queue.clone();
    let running = session.start(
        ProtocolOutput::new(tokio::io::sink()),
        CancellationToken::new(),
    );
    let first = ready(&control, "saved-one").await;
    admission.enqueue(event("one")).await.unwrap();
    let old_token = lease(&queue).await;
    let second = control.bind(first.session_id.clone()).await.unwrap();
    assert_ne!(first.binding_id, second.binding_id);
    assert!(matches!(
        control
            .ack(first.binding_id.clone(), old_token.clone())
            .await
            .unwrap_err()
            .kind,
        OmpSessionErrorKind::StaleBinding
    ));
    assert!(
        matches!(control.ack(second.binding_id.clone(), old_token).await.unwrap_err().kind, OmpSessionErrorKind::Queue(error) if matches!(error.kind, QueueErrorKind::UnknownDeliveryToken))
    );
    assert!(matches!(
        control
            .disconnect(Some(first.binding_id))
            .await
            .unwrap_err()
            .kind,
        OmpSessionErrorKind::StaleBinding
    ));
    let current = lease(&queue).await;
    assert!(control.ack(second.binding_id, current).await.unwrap());
    assert!(queue.test_snapshot().await.entries.is_empty());
    running.shutdown().await.unwrap();
}

#[tokio::test]
async fn another_session_cannot_receive_old_backlog_but_global_duplicate_is_retained() {
    let directory = TempDir::new().unwrap();
    let session = OmpSession::open(&path(&directory)).await.unwrap();
    let admission = session.admission();
    let control = session.control();
    let queue = session.queue.clone();
    let running = session.start(
        ProtocolOutput::new(tokio::io::sink()),
        CancellationToken::new(),
    );
    let first = ready(&control, "saved-one").await;
    admission.enqueue(event("one")).await.unwrap();
    control
        .bind(SavedSessionId::parse("saved-two").unwrap())
        .await
        .unwrap();
    assert!(matches!(
        admission.enqueue(event("one")).await.unwrap(),
        Admission::Duplicate
    ));
    let before = queue.test_snapshot().await;
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let after = queue.test_snapshot().await;
    assert_eq!(
        after.entries[0].endpoint.as_ref().unwrap(),
        first.session_id.endpoint()
    );
    assert_eq!(
        after.entries[0].lease.as_ref().map(|lease| &lease.token),
        before.entries[0].lease.as_ref().map(|lease| &lease.token)
    );
    running.shutdown().await.unwrap();
}

#[tokio::test]
async fn uncertain_rebind_revokes_admission_until_explicit_rebind() {
    let directory = TempDir::new().unwrap();
    let session = OmpSession::open(&path(&directory)).await.unwrap();
    let admission = session.admission();
    let control = session.control();
    let running = session.start(
        ProtocolOutput::new(tokio::io::sink()),
        CancellationToken::new(),
    );
    ready(&control, "saved-one").await;
    let error = request(&control.sender, |reply| {
        Command::FaultedBind(
            SavedSessionId::parse("saved-two").unwrap(),
            PersistFailure::AfterRename,
            reply,
        )
    })
    .await
    .unwrap_err();
    assert!(
        matches!(&error.kind, OmpSessionErrorKind::Queue(error) if matches!(error.kind, QueueErrorKind::DurabilityUncertain(_))),
        "rebind must fail after its own rename: {error:?}"
    );
    let persisted = OmpCodec::new()
        .decode(
            &tokio::fs::read(path(&directory).join("omp-inbox.json"))
                .await
                .unwrap(),
        )
        .unwrap();
    assert_eq!(persisted.endpoint.unwrap().as_str(), "saved-two");
    assert!(matches!(
        admission.enqueue(event("one")).await.unwrap_err().kind,
        OmpSessionErrorKind::Unavailable
    ));
    control
        .bind(SavedSessionId::parse("saved-two").unwrap())
        .await
        .unwrap();
    assert!(matches!(
        admission.enqueue(event("one")).await.unwrap(),
        Admission::Committed
    ));
    running.shutdown().await.unwrap();
}

#[tokio::test]
async fn pump_uncertainty_makes_later_rebind_report_prior_sync() {
    let directory = TempDir::new().unwrap();
    let session = OmpSession::open(&path(&directory)).await.unwrap();
    let admission = session.admission();
    let control = session.control();
    let queue = session.queue.clone();
    let running = session.start(
        ProtocolOutput::new(tokio::io::sink()),
        CancellationToken::new(),
    );
    ready(&control, "saved-one").await;
    let baseline = queue.test_directory_sync_attempts().await;
    queue
        .test_set_persist_failure(Some(PersistFailure::AfterRename))
        .await;
    let pump = timeout(Duration::from_secs(5), async {
        loop {
            let (_, pending, attempts) = queue.test_state().await;
            if pending && attempts > baseline {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    if let Err(error) = pump {
        queue.test_set_persist_failure(None).await;
        running.shutdown().await.unwrap();
        panic!("pump did not leave a pending directory sync: {error}");
    }
    let binding = control
        .bind(SavedSessionId::parse("saved-two").unwrap())
        .await;
    queue.test_set_persist_failure(None).await;
    let persisted = tokio::fs::read(path(&directory).join("omp-inbox.json")).await;
    let unavailable = admission.enqueue(event("one")).await;
    let recovery = control
        .bind(SavedSessionId::parse("saved-two").unwrap())
        .await;
    let accepted = admission.enqueue(event("one")).await;
    running.shutdown().await.unwrap();

    let error = binding.unwrap_err();
    assert!(
        matches!(&error.kind, OmpSessionErrorKind::Queue(error) if matches!(error.kind, QueueErrorKind::PriorSync(_))),
        "earlier pump uncertainty must stop rebind at prior sync: {error:?}"
    );
    let persisted = OmpCodec::new().decode(&persisted.unwrap()).unwrap();
    assert_eq!(persisted.endpoint.unwrap().as_str(), "saved-one");
    let error = unavailable.unwrap_err();
    assert!(
        matches!(error.kind, OmpSessionErrorKind::Unavailable),
        "pump uncertainty must revoke fresh admission: {error:?}"
    );
    recovery.unwrap();
    assert!(matches!(accepted.unwrap(), Admission::Committed));
}

#[tokio::test]
async fn shutdown_drains_accepted_admission_before_releasing_lock() {
    let directory = TempDir::new().unwrap();
    let session = OmpSession::open(&path(&directory)).await.unwrap();
    let admission = session.admission();
    let control = session.control();
    let queue = session.queue.clone();
    let running = session.start(
        ProtocolOutput::new(tokio::io::sink()),
        CancellationToken::new(),
    );
    ready(&control, "saved-one").await;
    let (request, release) = paused_admission(admission).await;
    let shutdown = tokio::spawn(running.shutdown());
    tokio::task::yield_now().await;
    assert!(!shutdown.is_finished());
    release.send(()).unwrap();
    assert!(matches!(
        request.await.unwrap().unwrap(),
        Admission::Committed
    ));
    shutdown.await.unwrap().unwrap();
    assert_eq!(queue.test_snapshot().await.entries.len(), 1);
    drop(queue);
    let reopened = OmpSession::open(&path(&directory)).await.unwrap();
    assert_eq!(reopened.queue.test_snapshot().await.entries.len(), 1);
}

#[tokio::test]
async fn lost_durable_bind_response_revokes_binding_and_explicit_bind_recovers() {
    let directory = TempDir::new().unwrap();
    let session = OmpSession::open(&path(&directory)).await.unwrap();
    let admission = session.admission();
    let control = session.control();
    let running = session.start(
        ProtocolOutput::new(tokio::io::sink()),
        CancellationToken::new(),
    );
    control.initialized().await.unwrap();
    let (binding, release) = paused_bind(control.clone(), true).await;
    release.send(()).unwrap();
    assert!(
        matches!(binding.await.unwrap().unwrap_err().kind, OmpSessionErrorKind::Queue(error) if matches!(error.kind, QueueErrorKind::CompletionUnknown(_)))
    );
    assert!(matches!(
        admission.enqueue(event("one")).await.unwrap_err().kind,
        OmpSessionErrorKind::Unavailable
    ));
    control
        .bind(SavedSessionId::parse("saved-one").unwrap())
        .await
        .unwrap();
    assert!(matches!(
        admission.enqueue(event("one")).await.unwrap(),
        Admission::Committed
    ));
    running.shutdown().await.unwrap();
}

#[tokio::test]
async fn failed_precommit_rebind_keeps_previous_session_binding() {
    let directory = TempDir::new().unwrap();
    let session = OmpSession::open(&path(&directory)).await.unwrap();
    let admission = session.admission();
    let control = session.control();
    let queue = session.queue.clone();
    let running = session.start(
        ProtocolOutput::new(tokio::io::sink()),
        CancellationToken::new(),
    );
    ready(&control, "saved-one").await;
    queue
        .test_set_persist_failure(Some(PersistFailure::BeforeRename))
        .await;
    assert!(
        matches!(control.bind(SavedSessionId::parse("saved-two").unwrap()).await.unwrap_err().kind, OmpSessionErrorKind::Queue(error) if matches!(error.kind, QueueErrorKind::Io(_)))
    );
    queue.test_set_persist_failure(None).await;
    assert!(matches!(
        admission.enqueue(event("one")).await.unwrap(),
        Admission::Committed
    ));
    assert_eq!(
        queue.test_snapshot().await.entries[0]
            .endpoint
            .as_ref()
            .unwrap()
            .as_str(),
        "saved-one"
    );
    running.shutdown().await.unwrap();
}

#[tokio::test]
async fn expired_lease_is_rejected_and_resident_renews_after_long_idle() {
    let directory = TempDir::new().unwrap();
    let session = OmpSession::open(&path(&directory)).await.unwrap();
    let admission = session.admission();
    let control = session.control();
    let queue = session.queue.clone();
    let now = Utc::now();
    queue.test_set_now(now);
    let running = session.start(
        ProtocolOutput::new(tokio::io::sink()),
        CancellationToken::new(),
    );
    let binding = ready(&control, "saved-one").await;
    admission.enqueue(event("one")).await.unwrap();
    let token = lease(&queue).await;
    queue.test_set_now(now + chrono::Duration::days(2));
    assert!(
        matches!(control.ack(binding.binding_id, token).await.unwrap_err().kind, OmpSessionErrorKind::Queue(error) if matches!(error.kind, QueueErrorKind::UnknownDeliveryToken))
    );
    assert_eq!(queue.test_snapshot().await.entries.len(), 1);
    assert!(matches!(
        admission.enqueue(event("two")).await.unwrap(),
        Admission::Committed
    ));
    running.shutdown().await.unwrap();
}

#[test]
fn notification_keeps_native_ids_and_large_event_id_as_decimal_string() {
    let payload = event("activity/with-native-spelling");
    let frame = Frame {
        binding: OmpBinding {
            session_id: SavedSessionId::parse("saved-one").unwrap(),
            binding_id: BindingId::generate(),
        },
        event: LeasedEvent {
            event_id: crate::durable::EventId::new(u64::MAX),
            delivery_token: DeliveryToken::parse("lease").unwrap(),
            lease_expires_at: Utc::now(),
            consumer_id: crate::durable::ConsumerId::parse("omp-1").unwrap(),
            payload,
        },
    };
    let wire = notification(frame);
    assert_eq!(wire["params"]["meta"]["event_id"], "18446744073709551615");
    assert_eq!(
        wire["params"]["meta"]["message_id"],
        "activity/with-native-spelling"
    );
    assert_eq!(
        wire["params"]["meta"]["conversation_id"],
        "19:conversation@thread.v2"
    );
}

#[test]
fn codec_rejects_public_records_and_mismatched_native_replay_identity() {
    let mut snapshot = crate::durable::QueueSnapshot::default();
    let payload = event("one");
    snapshot.entries.push_back(crate::durable::state::Entry {
        id: crate::durable::EventId::new(0),
        replay_keys: vec![payload.key().clone()],
        payload,
        consumer_id: Some(crate::durable::ConsumerId::parse("omp-1").unwrap()),
        endpoint: Some(crate::durable::EndpointId::new("saved-one").unwrap()),
        visibility: crate::durable::EntryVisibility::Public,
        deferrable: false,
        deferred_until: None,
        lease: None,
    });
    assert!(OmpCodec::new().encode(&snapshot).is_err());
    snapshot.entries[0].visibility = crate::durable::EntryVisibility::ResidentOnly;
    let valid = OmpCodec::new().encode(&snapshot).unwrap();
    assert_eq!(OmpCodec::new().decode(&valid).unwrap().entries.len(), 1);
    snapshot.entries[0].replay_keys = vec![event("different").key().clone()];
    assert!(OmpCodec::new().encode(&snapshot).is_err());
}

#[tokio::test]
async fn fenced_recovery_survives_actual_renewal_uncertainty_and_retries_its_receipt() {
    let directory = TempDir::new().unwrap();
    let session = OmpSession::open(&path(&directory)).await.unwrap();
    let queue = session.queue.clone();
    let admission = session.admission();
    let control = session.control();
    let running = session.start(
        ProtocolOutput::new(tokio::io::sink()),
        CancellationToken::new(),
    );
    let first = ready(&control, "saved-one").await;
    let error = request(&control.sender, |reply| {
        Command::FaultedRenew(PersistFailure::AfterRename, reply)
    })
    .await
    .unwrap_err();
    assert!(
        matches!(&error.kind, OmpSessionErrorKind::Queue(error) if matches!(error.kind, QueueErrorKind::DurabilityUncertain(_)))
    );
    assert_eq!(
        control
            .check(first.session_id.clone(), first.binding_id.clone())
            .await
            .unwrap(),
        BindingStatus::Inactive
    );
    queue
        .test_set_persist_failure(Some(PersistFailure::AfterRename))
        .await;
    assert!(
        control
            .recover(first.session_id.clone(), first.binding_id.clone())
            .await
            .is_err()
    );
    assert!(admission.enqueue(event("blocked")).await.is_err());
    queue.test_set_persist_failure(None).await;
    let BindingRecovery::Active(second) = control
        .recover(first.session_id.clone(), first.binding_id.clone())
        .await
        .unwrap()
    else {
        panic!("recovery must confirm a new generation");
    };
    assert_ne!(first.binding_id, second.binding_id);
    assert_eq!(
        control
            .recover(first.session_id.clone(), first.binding_id.clone())
            .await
            .unwrap(),
        BindingRecovery::Active(second.clone())
    );
    assert!(matches!(
        admission.enqueue(event("recovered")).await.unwrap(),
        Admission::Committed
    ));
    let token = lease(&queue).await;
    assert!(matches!(
        control
            .ack(first.binding_id.clone(), token.clone())
            .await
            .unwrap_err()
            .kind,
        OmpSessionErrorKind::StaleBinding
    ));
    assert!(control.ack(second.binding_id.clone(), token).await.unwrap());
    request(&control.sender, |reply| {
        Command::FaultedRenew(PersistFailure::AfterRename, reply)
    })
    .await
    .unwrap_err();
    assert_eq!(
        control
            .recover(first.session_id.clone(), first.binding_id)
            .await
            .unwrap(),
        BindingRecovery::Inactive(second.clone())
    );
    let BindingRecovery::Active(third) = control
        .recover(second.session_id, second.binding_id.clone())
        .await
        .unwrap()
    else {
        panic!("owned inactive fence must recover");
    };
    assert_ne!(third.binding_id, second.binding_id);
    running.shutdown().await.unwrap();
}

#[tokio::test]
async fn fenced_recovery_refuses_newer_authority_and_explicit_disconnect() {
    for next in [Some("saved-two"), Some("saved-one"), None] {
        let directory = TempDir::new().unwrap();
        let session = OmpSession::open(&path(&directory)).await.unwrap();
        let control = session.control();
        let running = session.start(
            ProtocolOutput::new(tokio::io::sink()),
            CancellationToken::new(),
        );
        let first = ready(&control, "saved-one").await;
        request(&control.sender, |reply| {
            Command::FaultedRenew(PersistFailure::AfterRename, reply)
        })
        .await
        .unwrap_err();
        assert_eq!(
            control
                .check(first.session_id.clone(), first.binding_id.clone())
                .await
                .unwrap(),
            BindingStatus::Inactive
        );
        // This lifecycle action occurs between CheckInactive(A) and Recover(A).
        let newer = if let Some(next) = next {
            Some(
                control
                    .bind(SavedSessionId::parse(next).unwrap())
                    .await
                    .unwrap(),
            )
        } else {
            control
                .disconnect(Some(first.binding_id.clone()))
                .await
                .unwrap();
            None
        };
        assert_eq!(
            control
                .recover(first.session_id, first.binding_id)
                .await
                .unwrap(),
            BindingRecovery::Stale
        );
        if let Some(newer) = newer {
            assert_eq!(
                control
                    .check(newer.session_id, newer.binding_id)
                    .await
                    .unwrap(),
                BindingStatus::Active
            );
        }
        running.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn fenced_recovery_caches_success_before_a_lost_response() {
    let directory = TempDir::new().unwrap();
    let session = OmpSession::open(&path(&directory)).await.unwrap();
    let control = session.control();
    let running = session.start(
        ProtocolOutput::new(tokio::io::sink()),
        CancellationToken::new(),
    );
    let first = ready(&control, "saved-one").await;
    request(&control.sender, |reply| {
        Command::FaultedRenew(PersistFailure::AfterRename, reply)
    })
    .await
    .unwrap_err();
    let (reply, received) = oneshot::channel();
    drop(received);
    control
        .sender
        .send(Command::Recover(
            first.session_id.clone(),
            first.binding_id.clone(),
            reply,
        ))
        .await
        .unwrap();
    let result = control
        .recover(first.session_id.clone(), first.binding_id.clone())
        .await
        .unwrap();
    let BindingRecovery::Active(binding) = result.clone() else {
        panic!("lost-response retry must confirm its own generation");
    };
    assert_ne!(binding.binding_id, first.binding_id);
    assert_eq!(
        control
            .recover(first.session_id, first.binding_id)
            .await
            .unwrap(),
        result
    );
    control
        .disconnect(Some(binding.binding_id.clone()))
        .await
        .unwrap();
    assert_eq!(
        control
            .recover(binding.session_id, binding.binding_id)
            .await
            .unwrap(),
        BindingRecovery::Stale
    );
    running.shutdown().await.unwrap();
}

#[tokio::test]
async fn fenced_recovery_never_revives_an_uncertain_explicit_lifecycle_bind() {
    let directory = TempDir::new().unwrap();
    let session = OmpSession::open(&path(&directory)).await.unwrap();
    let control = session.control();
    let running = session.start(
        ProtocolOutput::new(tokio::io::sink()),
        CancellationToken::new(),
    );
    let first = ready(&control, "saved-one").await;
    request(&control.sender, |reply| {
        Command::FaultedBind(
            SavedSessionId::parse("saved-two").unwrap(),
            PersistFailure::AfterRename,
            reply,
        )
    })
    .await
    .unwrap_err();
    assert_eq!(
        control
            .check(first.session_id.clone(), first.binding_id.clone())
            .await
            .unwrap(),
        BindingStatus::Stale
    );
    assert_eq!(
        control
            .recover(first.session_id, first.binding_id)
            .await
            .unwrap(),
        BindingRecovery::Stale
    );
    running.shutdown().await.unwrap();
}

#[test]
fn fenced_recovery_wire_has_exact_private_discriminants_and_no_bound_field() {
    let binding = OmpBinding {
        session_id: SavedSessionId::parse("saved-one").unwrap(),
        binding_id: BindingId::generate(),
    };
    for (value, state) in [
        (BindingRecovery::Active(binding.clone()), "active"),
        (BindingRecovery::Inactive(binding.clone()), "inactive"),
    ] {
        assert_eq!(
            serde_json::to_value(value).unwrap(),
            json!({
                "state": state, "session_id": binding.session_id, "binding_id": binding.binding_id,
            })
        );
    }
    for (status, state) in [
        (BindingStatus::Active, "active"),
        (BindingStatus::Inactive, "inactive"),
        (BindingStatus::Stale, "stale"),
        (BindingStatus::Unavailable, "unavailable"),
    ] {
        assert_eq!(
            serde_json::to_value(status).unwrap(),
            json!({"state": state})
        );
    }
    assert_eq!(
        serde_json::to_value(BindingRecovery::Stale).unwrap(),
        json!({"state":"stale"})
    );
    assert_eq!(
        serde_json::to_value(BindingRecovery::Unavailable).unwrap(),
        json!({"state":"unavailable"})
    );
}

fn entry(event: InboxEvent) -> crate::durable::state::Entry<InboxEvent, ProviderEventKey> {
    crate::durable::state::Entry {
        id: crate::durable::EventId::new(7),
        replay_keys: vec![event.key().clone()],
        payload: event,
        consumer_id: Some(crate::durable::ConsumerId::parse("omp-1").unwrap()),
        endpoint: Some(crate::durable::EndpointId::new("saved-one").unwrap()),
        visibility: crate::durable::EntryVisibility::ResidentOnly,
        deferrable: false,
        deferred_until: None,
        lease: None,
    }
}

#[test]
fn every_platform_event_persists_and_renders_its_pinned_omp_frame() {
    for (source, platform) in [
        ("slack", "slack"),
        ("slack-dm", "slack-dm"),
        ("teams", "teams"),
        ("periapsis", "periapsis-heard"),
        ("periapsis-played", "periapsis-played"),
        ("periapsis-interrupted", "periapsis-interrupted"),
        ("periapsis-played-timed-out", "periapsis-played-timed-out"),
        (
            "periapsis-played-timed-out-empty-notice",
            "periapsis-played-timed-out-empty-notice",
        ),
        (
            "periapsis-interrupted-timed-out",
            "periapsis-interrupted-timed-out",
        ),
    ] {
        let event: InboxEvent =
            serde_json::from_value(fixture(&format!("{source}-event.json"))).unwrap();
        let mut snapshot = crate::durable::QueueSnapshot::default();
        snapshot.entries.push_back(entry(event.clone()));
        let bytes = OmpCodec::new().encode(&snapshot).unwrap();
        let stored: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(stored["version"], 2);
        assert_eq!(
            stored["entries"][0]["event"],
            fixture(&format!("{source}-event.json"))
        );
        let restored = OmpCodec::new().decode(&bytes).unwrap();
        assert_eq!(restored.entries[0].payload, event);
        assert_eq!(restored.entries[0].replay_keys, [event.key().clone()]);
        let frame = Frame {
            binding: OmpBinding {
                session_id: SavedSessionId::parse("saved-one").unwrap(),
                binding_id: BindingId::parse("00000000-0000-4000-8000-0000000000b1").unwrap(),
            },
            event: LeasedEvent {
                event_id: crate::durable::EventId::new(7),
                delivery_token: DeliveryToken::parse("lease").unwrap(),
                lease_expires_at: Utc::now(),
                consumer_id: crate::durable::ConsumerId::parse("omp-1").unwrap(),
                payload: restored.entries[0].payload.clone(),
            },
        };
        assert_eq!(
            notification(frame),
            fixture(&format!("{platform}-omp-frame.json")),
            "{platform}"
        );
    }
}

#[test]
fn version_one_inbox_loads_as_the_events_platforms_build_today() {
    let bytes = std::fs::read(format!(
        "{}/tests/fixtures/resident-inbox/omp-inbox-v1.json",
        env!("CARGO_MANIFEST_DIR")
    ))
    .unwrap();
    let restored = OmpCodec::new().decode(&bytes).unwrap();
    let events: Vec<_> = restored
        .entries
        .iter()
        .map(|entry| &entry.payload)
        .collect();
    for (event, platform) in events.iter().zip(["slack", "teams"]) {
        let expected: InboxEvent =
            serde_json::from_value(fixture(&format!("{platform}-event.json"))).unwrap();
        assert_eq!(**event, expected, "{platform}");
    }
    assert_eq!(events.len(), 2);
    assert!(restored.entries[1].lease.is_some());
    assert_eq!(restored.acknowledged.len(), 1);
    let rewritten: Value =
        serde_json::from_slice(&OmpCodec::new().encode(&restored).unwrap()).unwrap();
    assert_eq!(rewritten["version"], 2);
    assert_eq!(
        rewritten["entries"][1]["event"],
        fixture("teams-event.json")
    );

    let mut mismatched: Value = serde_json::from_slice(&bytes).unwrap();
    mismatched["entries"][0]["replay_key"] = mismatched["entries"][1]["replay_key"].clone();
    let mismatched = serde_json::to_vec(&mismatched).unwrap();
    assert!(OmpCodec::new().decode(&mismatched).is_err());
    let mut wrong_endpoint: Value = serde_json::from_slice(&bytes).unwrap();
    wrong_endpoint["entries"][0]["endpoint"] = json!("not a saved session");
    let wrong_endpoint = serde_json::to_vec(&wrong_endpoint).unwrap();
    assert!(OmpCodec::new().decode(&wrong_endpoint).is_err());
    let mut future: Value = serde_json::from_slice(&bytes).unwrap();
    future["version"] = json!(3);
    assert!(
        OmpCodec::new()
            .decode(&serde_json::to_vec(&future).unwrap())
            .is_err()
    );
}

#[tokio::test]
async fn version_one_inbox_on_disk_delivers_both_entries_after_upgrade() {
    let directory = TempDir::new().unwrap();
    let version_one = std::fs::read(format!(
        "{}/tests/fixtures/resident-inbox/omp-inbox-v1.json",
        env!("CARGO_MANIFEST_DIR")
    ))
    .unwrap();
    let stored = path(&directory).join("omp-inbox.json");
    std::fs::write(&stored, version_one).unwrap();
    std::fs::set_permissions(&stored, std::os::unix::fs::PermissionsExt::from_mode(0o600)).unwrap();
    let session = OmpSession::open(&path(&directory)).await.unwrap();
    let control = session.control();
    let (writer, reader) = tokio::io::duplex(64 * 1024);
    let running = session.start(ProtocolOutput::new(writer), CancellationToken::new());
    let binding = ready(&control, "saved-one").await;
    let mut lines = BufReader::new(reader).lines();
    for platform in ["slack", "teams"] {
        let line = timeout(Duration::from_secs(5), lines.next_line())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let mut frame: Value = serde_json::from_str(&line).unwrap();
        let token = frame["params"]["meta"]["delivery_token"]
            .as_str()
            .unwrap()
            .to_owned();
        assert_eq!(
            frame["params"]["meta"]["binding_id"],
            json!(binding.binding_id)
        );
        let mut expected = fixture(&format!("{platform}-omp-frame.json"));
        for key in ["binding_id", "delivery_token", "event_id"] {
            frame["params"]["meta"][key] = Value::Null;
            expected["params"]["meta"][key] = Value::Null;
        }
        assert_eq!(frame, expected, "{platform}");
        assert!(
            control
                .ack(
                    binding.binding_id.clone(),
                    DeliveryToken::parse(&token).unwrap()
                )
                .await
                .unwrap()
        );
    }
    running.shutdown().await.unwrap();
    let stored: Value =
        serde_json::from_slice(&std::fs::read(path(&directory).join("omp-inbox.json")).unwrap())
            .unwrap();
    assert_eq!(stored["version"], 2);
    assert_eq!(stored["entries"], json!([]));
}

#[tokio::test]
async fn every_omp_admission_result_keeps_its_kind_and_cause() {
    use crate::{delivery::InboxErrorKind, durable::QueueError};
    let lost = {
        let (sender, receiver) = oneshot::channel::<()>();
        drop(sender);
        receiver.await.unwrap_err()
    };
    let joined = || async {
        let task = tokio::spawn(std::future::pending::<()>());
        task.abort();
        task.await.unwrap_err()
    };
    let io = || std::io::Error::other("cause");
    let queue = |kind| -> OmpSessionError { QueueError::new("admit", kind).into() };

    let Ok(Admission::CompletionUnknown(cause)) =
        admission(Err(OmpSessionErrorKind::CompletionUnknown(lost).into()))
    else {
        panic!("a lost actor reply is not a refusal")
    };
    assert!(cause.downcast_ref::<OmpSessionError>().is_some());

    let refusals: Vec<(OmpSessionError, InboxErrorKind)> = vec![
        (
            OmpSessionErrorKind::Unavailable.into(),
            InboxErrorKind::Unavailable,
        ),
        (
            OmpSessionErrorKind::StaleBinding.into(),
            InboxErrorKind::Unavailable,
        ),
        (
            OmpSessionErrorKind::InvalidSession.into(),
            InboxErrorKind::Unavailable,
        ),
        (
            OmpSessionErrorKind::InvalidBinding.into(),
            InboxErrorKind::Unavailable,
        ),
        (
            OmpSessionErrorKind::OutputUnavailable.into(),
            InboxErrorKind::Unavailable,
        ),
        (
            OmpSessionErrorKind::Worker(joined().await).into(),
            InboxErrorKind::Unavailable,
        ),
        (
            queue(QueueErrorKind::ResidentUnavailable),
            InboxErrorKind::Unavailable,
        ),
        (
            queue(QueueErrorKind::UnknownConsumer),
            InboxErrorKind::Unavailable,
        ),
        (
            queue(QueueErrorKind::NotPrimaryConsumer),
            InboxErrorKind::Unavailable,
        ),
        (
            queue(QueueErrorKind::PrimaryConsumerExists),
            InboxErrorKind::Unavailable,
        ),
        (
            queue(QueueErrorKind::ReplayCapacity),
            InboxErrorKind::ReplayCapacity,
        ),
        (queue(QueueErrorKind::Io(io())), InboxErrorKind::Storage),
        (queue(QueueErrorKind::Locked(io())), InboxErrorKind::Storage),
        (
            queue(QueueErrorKind::PriorSync(io())),
            InboxErrorKind::Storage,
        ),
        (
            queue(QueueErrorKind::InvalidStorageLayout),
            InboxErrorKind::Storage,
        ),
        (
            queue(QueueErrorKind::UnknownDeliveryToken),
            InboxErrorKind::Storage,
        ),
        (
            queue(QueueErrorKind::NotDeferrable),
            InboxErrorKind::Storage,
        ),
    ];
    for (error, expected) in refusals {
        let label = error.to_string();
        let refused = admission(Err(error)).unwrap_err();
        assert_eq!(refused.kind, expected, "{label}");
        assert!(
            refused.source.downcast_ref::<OmpSessionError>().is_some(),
            "{label}"
        );
    }
}

#[tokio::test]
async fn omp_inbox_refuses_unbound_and_closed_sessions_as_unavailable() {
    let directory = TempDir::new().unwrap();
    let session = OmpSession::open(&path(&directory)).await.unwrap();
    let inbox = crate::delivery::Inbox::new(session.admission());
    let control = session.control();
    let running = session.start(
        ProtocolOutput::new(tokio::io::sink()),
        CancellationToken::new(),
    );
    let refused = inbox.admit(event("one")).await.unwrap_err();
    assert_eq!(refused.kind, crate::delivery::InboxErrorKind::Unavailable);
    ready(&control, "saved-one").await;
    assert!(matches!(
        inbox.admit(event("one")).await.unwrap(),
        Admission::Committed
    ));
    assert!(matches!(
        inbox.admit(event("one")).await.unwrap(),
        Admission::Duplicate
    ));
    running.shutdown().await.unwrap();
    let closed = inbox.admit(event("two")).await.unwrap_err();
    assert_eq!(closed.kind, crate::delivery::InboxErrorKind::Unavailable);
    assert!(matches!(
        closed.source.downcast_ref::<OmpSessionError>(),
        Some(OmpSessionError {
            kind: OmpSessionErrorKind::Unavailable
        })
    ));
}

/// The extension acknowledges a Teams event once its receipt is saved, and
/// never a plugin's or a CI notice, so those must leave the inbox once written.
#[tokio::test]
async fn a_plugins_event_and_a_ci_notice_leave_the_inbox_once_written_and_a_teams_event_waits() {
    let directory = TempDir::new().unwrap();
    let session = OmpSession::open(&path(&directory)).await.unwrap();
    let admission = session.admission();
    let control = session.control();
    let queue = session.queue.clone();
    let live = session.live_delivery();
    let (writer, reader) = tokio::io::duplex(64 * 1024);
    let running = session.start(ProtocolOutput::new(writer), CancellationToken::new());
    let mut lines = BufReader::new(reader).lines();
    ready(&control, "saved-one").await;
    let plugin: InboxEvent = serde_json::from_value(json!({
        "key": { "provider": "not_installed", "id": { "number": 1 } },
        "content": "words from a plugin",
        "meta": { "provider": "not_installed" }
    }))
    .unwrap();
    let ci: InboxEvent = serde_json::from_value(json!({
        "key": { "provider": "forgejo_ci", "id": {
            "scope": "a".repeat(64),
            "request": "a68e0022-3afe-414b-9e02-e5c7e9fad701"
        } },
        "content": "a selected job finished",
        "meta": { "provider": "forgejo_ci" }
    }))
    .unwrap();
    admission.enqueue(plugin).await.unwrap();
    admission.enqueue(ci).await.unwrap();
    admission.enqueue(event("teams")).await.unwrap();
    for content in [
        "words from a plugin",
        "a selected job finished",
        "external conversation",
    ] {
        // Every line takes several saves, and a busy disk can hold each up for a
        // second or more. Nothing recovers a lost binding here, so that still fails.
        let line = timeout(Duration::from_secs(30), lines.next_line())
            .await
            .unwrap_or_else(|_| panic!("no line for {content:?}: {}", live.status()))
            .unwrap()
            .unwrap();
        let frame: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(frame["params"]["content"], content);
    }
    let pending = queue.test_snapshot().await.entries;
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].payload, event("teams"));
    running.shutdown().await.unwrap();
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
        let result = admission(Err(OmpSessionError::from(error)));
        let cause = match result {
            Ok(Admission::CommittedDurabilityUncertain(cause)) if visible => cause,
            Ok(Admission::CompletionUnknown(cause)) if !visible => cause,
            other => panic!("ambiguous admission flattened: {other:?}"),
        };
        assert!(cause.downcast_ref::<OmpSessionError>().is_some());
    }
}

#[tokio::test]
async fn admission_distinguishes_real_renewal_faults_from_enqueue_ambiguity() {
    for mode in 0..4 {
        let directory = TempDir::new().unwrap();
        let session = OmpSession::open(&path(&directory)).await.unwrap();
        let queue = session.queue.clone();
        let control = session.control();
        let running = session.start(
            ProtocolOutput::new(tokio::io::sink()),
            CancellationToken::new(),
        );
        ready(&control, "saved-fault-boundary").await;
        let attempts = Arc::new(AtomicUsize::new(0));
        let (controls, received) = oneshot::channel();
        let pause = Pause {
            lose_response: true,
            controls,
        };
        let fault = match mode {
            0 => AdmissionFault::RenewPersist,
            1 => AdmissionFault::RenewLost(pause),
            2 => AdmissionFault::EnqueuePersist,
            3 => AdmissionFault::EnqueueLost(pause),
            _ => unreachable!(),
        };
        let sender = control.sender.clone();
        let counted = attempts.clone();
        let operation = tokio::spawn(async move {
            request(&sender, |reply| {
                Command::FaultedAdmit(Box::new(event("fault-boundary")), fault, counted, reply)
            })
            .await
        });
        if mode == 1 || mode == 3 {
            let (entered, proceed) = timeout(Duration::from_secs(5), received)
                .await
                .unwrap()
                .unwrap();
            timeout(Duration::from_secs(5), entered)
                .await
                .unwrap()
                .unwrap();
            proceed.send(()).unwrap();
        }
        let result = admission(
            timeout(Duration::from_secs(5), operation)
                .await
                .unwrap()
                .unwrap(),
        );
        if mode < 2 {
            let refused = result.unwrap_err();
            assert_eq!(refused.kind, crate::delivery::InboxErrorKind::Storage);
            let cause = refused.source.downcast_ref::<OmpSessionError>().unwrap();
            let OmpSessionErrorKind::BeforeEnqueue(inner) = &cause.kind else {
                panic!("lost pre-enqueue provenance: {cause:?}")
            };
            assert!(matches!(&inner.kind, OmpSessionErrorKind::Queue(error)
                if matches!(&error.kind, QueueErrorKind::DurabilityUncertain(_)) == (mode == 0)
                && matches!(&error.kind, QueueErrorKind::CompletionUnknown(_)) == (mode == 1)));
            assert_eq!(attempts.load(Ordering::SeqCst), 0);
            assert!(queue.test_snapshot().await.entries.is_empty());
        } else {
            match result.unwrap() {
                Admission::CommittedDurabilityUncertain(cause) if mode == 2 => {
                    assert!(cause.downcast_ref::<crate::durable::QueueError>().is_some())
                }
                Admission::CompletionUnknown(cause) if mode == 3 => {
                    assert!(cause.downcast_ref::<tokio::task::JoinError>().is_some())
                }
                other => panic!("enqueue ambiguity lost: {other:?}"),
            }
            assert_eq!(attempts.load(Ordering::SeqCst), 1);
            assert_eq!(queue.test_snapshot().await.entries.len(), 1);
        }
        running.shutdown().await.unwrap();
    }
}
