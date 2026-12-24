//! What the current build does with Codex inboxes the shipped v0.46.5 wrote.
//!
//! `tests/fixtures/upgrade/README.md` records where the files came from. In
//! v0.46.5 a consumer had no `kind`, so its live worker and a pull consumer
//! that chose the reserved label look the same on disk. No build may treat
//! such a record as live because of its label.

use camino::{Utf8Path, Utf8PathBuf};
use dione::{
    codex::{
        CodexDeliveryConfig, CodexDeliveryErrorKind, CodexEventQueue, CodexQueueErrorKind,
        EndpointId, LegacyDiscordScope, QueueErrorKind, run_delivery_worker,
    },
    config::load_config,
    core::{ModuleInstanceId, ModuleSlotId, ProviderId},
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{fs, io::Write as _, os::unix::fs::OpenOptionsExt as _, time::Duration};
use tempfile::TempDir;
use tokio::{sync::watch, time::timeout};
use tokio_util::sync::CancellationToken;

const INBOX: &str = "codex-inbox.json";
/// Its consumer registration runs until 2100.
const LIVE_RESIDENT: &str = "live-resident.codex-inbox.json";
const SAME_LABEL_PULL: &str = "same-label-pull.codex-inbox.json";
/// Its consumer registration ran out on 2026-10-06.
const EXPIRED_PROBE: &str = "ari-probe-original.codex-inbox.json";
const LIMIT: Duration = Duration::from_secs(10);

fn fixture(name: &str) -> Vec<u8> {
    let path = Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/upgrade/0.46.5")
        .join(name);
    fs::read(path).unwrap()
}

/// A private state directory holding exactly the fixture's bytes.
fn installed(name: &str) -> (TempDir, Utf8PathBuf) {
    let dir = TempDir::new().unwrap();
    let state = Utf8PathBuf::from_path_buf(dir.path().to_owned()).unwrap();
    fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(state.join(INBOX))
        .unwrap()
        .write_all(&fixture(name))
        .unwrap();
    (dir, state)
}

fn scope() -> LegacyDiscordScope {
    LegacyDiscordScope::new(ModuleInstanceId::new(
        ProviderId::new("discord").unwrap(),
        ModuleSlotId::new("primary").unwrap(),
    ))
}

fn delivery_config(socket: &Utf8Path) -> CodexDeliveryConfig {
    let settings = watch::channel(load_config(socket)).1;
    CodexDeliveryConfig::resolve(Some(socket.to_owned()), scope(), settings).unwrap()
}

/// The saved thread, which the upgraded seat resumes.
fn saved_thread(inbox: &Value) -> EndpointId {
    EndpointId::new(inbox["live_thread_id"].as_str().unwrap()).unwrap()
}

fn persisted(state: &Utf8Path) -> Value {
    serde_json::from_slice(&fs::read(state.join(INBOX)).unwrap()).unwrap()
}

#[test]
fn fixtures_are_the_bytes_the_old_release_wrote() {
    // Both v0.46.5 writer paths give one hash: the file alone cannot tell a
    // live worker from a pull consumer with the same label.
    for (name, sha256) in [
        (
            LIVE_RESIDENT,
            "8f1fb58cafe96ef7f68bd1a53157ccf448620627feb3098250655680065b2498",
        ),
        (
            SAME_LABEL_PULL,
            "8f1fb58cafe96ef7f68bd1a53157ccf448620627feb3098250655680065b2498",
        ),
        (
            EXPIRED_PROBE,
            "2ff1df1f972358f44a50629aecd0427975926997ac33422be75b6f51c5fed134",
        ),
    ] {
        assert_eq!(
            format!("{:x}", Sha256::digest(fixture(name))),
            sha256,
            "{name} changed"
        );
    }
}

/// v0.46.5 remembered delivered messages only in `processed_message_ids`. If
/// that got lost, Discord repeating one would deliver it a second time.
#[tokio::test]
async fn a_message_delivered_before_the_upgrade_is_not_accepted_again() {
    let (_dir, state) = installed(LIVE_RESIDENT);
    let message = |id: &str| {
        json!({
            "jsonrpc": "2.0",
            "method": "notifications/claude/channel",
            "params": { "content": "text", "meta": { "chat_id": "123", "message_id": id } }
        })
    };
    let delivered = "1424000000000000001";

    let queue = CodexEventQueue::load(&state, scope()).unwrap();
    assert!(!queue.enqueue(message(delivered)).await.unwrap());
    // Accepting a new message saves the inbox, and that must keep it too.
    assert!(queue.enqueue(message("1424000000000000004")).await.unwrap());
    drop(queue);
    let queue = CodexEventQueue::load(&state, scope()).unwrap();
    assert!(!queue.enqueue(message(delivered)).await.unwrap());
}

#[tokio::test]
async fn unexpired_0465_primary_is_not_promoted_and_keeps_its_messages() {
    let (_dir, state) = installed(SAME_LABEL_PULL);
    let queue = CodexEventQueue::load(&state, scope()).unwrap();
    let (_binding, bound) = watch::channel(Some(saved_thread(&persisted(&state))));

    let error = timeout(
        LIMIT,
        run_delivery_worker(
            queue,
            delivery_config(&state.join("no-app-server.sock")),
            bound,
            CancellationToken::new(),
        ),
    )
    .await
    .expect("the worker must refuse at once, not start as the old consumer")
    .expect_err("an unexpired old primary must keep its claim");

    let CodexDeliveryErrorKind::Queue(source) = error.kind else {
        panic!("unexpected refusal: {error}");
    };
    let CodexQueueErrorKind::Durable(source) = source.kind else {
        panic!("unexpected refusal: {source}");
    };
    assert!(
        matches!(source.kind, QueueErrorKind::PrimaryConsumerExists),
        "unexpected refusal: {source}"
    );
    assert_eq!(
        fs::read(state.join(INBOX)).unwrap(),
        fixture(SAME_LABEL_PULL),
        "a refused start must leave the old inbox as it was"
    );
}

/// Once the old registration has run out, live delivery starts by itself.
///
/// The old messages stay in the inbox under the old consumer and are not
/// delivered. lacuna/dione#659 decides whether they should be; a change there
/// has to change this test on purpose.
#[tokio::test]
async fn expired_0465_primary_lets_live_delivery_start_and_keeps_its_messages() {
    let (_dir, state) = installed(EXPIRED_PROBE);
    let old = persisted(&state);
    let socket = state.join("app-server.sock");
    let mut turns = app_server::record_turns(&socket);
    let queue = CodexEventQueue::load(&state, scope()).unwrap();
    let (_binding, bound) = watch::channel(Some(saved_thread(&old)));
    let cancel = CancellationToken::new();
    let worker = tokio::spawn(run_delivery_worker(
        queue.clone(),
        delivery_config(&socket),
        bound,
        cancel.clone(),
    ));

    timeout(LIMIT, async {
        while queue.status().await.primary_consumer.is_none() {
            assert!(!worker.is_finished(), "the live worker exited");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("an expired old primary must not block live delivery");
    let consumer = &persisted(&state)["consumers"][0];
    assert_eq!(consumer["id"], "codex-consumer-1");
    assert_eq!(consumer["kind"], "live");

    let new = json!({
        "jsonrpc": "2.0",
        "method": "notifications/claude/channel",
        "params": { "content": "after the upgrade", "meta": { "message_id": "900000003" } }
    });
    assert!(queue.enqueue(new).await.unwrap());
    let turn = timeout(LIMIT, turns.recv())
        .await
        .expect("a new message must reach the thread")
        .unwrap();
    assert!(
        turn.contains("after the upgrade"),
        "unexpected turn: {turn}"
    );

    timeout(LIMIT, async {
        while persisted(&state)["entries"].as_array().unwrap().len() != 2 {
            assert!(!worker.is_finished(), "the live worker exited");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the delivered message must leave the inbox");
    cancel.cancel();
    timeout(LIMIT, worker).await.unwrap().unwrap().unwrap();

    // Only the dead process's expired lease is cleared.
    let mut expected = old["entries"].clone();
    expected[0]["lease"] = Value::Null;
    assert_eq!(persisted(&state)["entries"], expected);
    assert!(turns.try_recv().is_err(), "an old message was delivered");
}

mod app_server {
    use camino::Utf8Path;
    use futures_util::{SinkExt as _, StreamExt as _};
    use serde_json::{Value, json};
    use tokio::{net::UnixListener, sync::mpsc};
    use tokio_tungstenite::{accept_async, tungstenite::Message};

    /// Answers as an idle Codex thread and reports each `turn/start` input.
    pub fn record_turns(socket: &Utf8Path) -> mpsc::UnboundedReceiver<String> {
        let listener = UnixListener::bind(socket).unwrap();
        let (sender, receiver) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let mut websocket = accept_async(stream).await.unwrap();
                while let Some(Ok(message)) = websocket.next().await {
                    let Message::Text(text) = message else {
                        continue;
                    };
                    let request: Value = serde_json::from_str(&text).unwrap();
                    let Some(id) = request["id"].as_u64() else {
                        continue;
                    };
                    let result = if request["method"] == "thread/read" {
                        json!({ "thread": { "status": { "type": "idle" } } })
                    } else {
                        json!({})
                    };
                    if request["method"] == "turn/start" {
                        let _ = sender.send(request["params"]["input"].to_string());
                    }
                    let answer = json!({ "id": id, "result": result }).to_string();
                    if websocket.send(Message::Text(answer)).await.is_err() {
                        break;
                    }
                }
            }
        });
        receiver
    }
}
