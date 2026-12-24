//! Replays the voice endpoint scripts shared with the bridge against this
//! endpoint, over loopback WebSockets. `tests/fixtures/periapsis-voice/README.md`
//! says where they come from and what each step means.
//!
//! The bridge's steps are done here and the endpoint's are checked. `person`
//! and `body` steps are the bridge's own. A script's `clock` is not waited
//! out: its turn timeout is shortened to [`SCRIPT_TIMEOUT_SECS`], and the
//! frames that follow are read when the endpoint's own deadline sends them.

use super::{
    tests::{Endpoint, TOKEN, assert_closed, next_frame, send_frame, settings},
    *,
};
use crate::delivery::{InboxError, InboxErrorKind, InboxEvent, ResidentInbox};
use chrono::{DateTime, Utc};
use futures_util::future::BoxFuture;
use serde_json::{Value, json};
use std::collections::HashMap;

const SCRIPTS: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/periapsis-voice"
);
const SCRIPT_TIMEOUT_SECS: u64 = 3;

#[derive(Debug, Clone, Copy)]
enum InboxMode {
    Works,
    Fails,
    HoldsNextTurn,
}

struct ScriptedInbox {
    events: mpsc::UnboundedSender<InboxEvent>,
    mode: Arc<Mutex<InboxMode>>,
}

impl ResidentInbox for ScriptedInbox {
    fn admit(
        &self,
        event: InboxEvent,
        _deliver_after: Option<DateTime<Utc>>,
    ) -> BoxFuture<'_, Result<Admission, InboxError>> {
        let _ = self.events.send(event);
        let mut mode = self.mode.lock().unwrap();
        let outcome = match *mode {
            InboxMode::Works => Ok(Admission::Committed),
            InboxMode::Fails => Err(InboxError::new(InboxErrorKind::Unavailable, "no seat")),
            InboxMode::HoldsNextTurn => {
                *mode = InboxMode::Works;
                Ok(Admission::Duplicate)
            }
        };
        Box::pin(async move { outcome })
    }
}

fn conversation_id(name: &str) -> String {
    let number: u32 = name.strip_prefix('c').unwrap().parse().unwrap();
    format!("00000000-0000-4000-8000-{number:012}")
}

/// A script's frame with its conversation name replaced by an id.
fn with_ids(frame: &Value) -> Value {
    let mut frame = frame.clone();
    if let Some(name) = frame["conversation"].as_str() {
        frame["conversation"] = json!(conversation_id(name));
    }
    frame
}

/// The next frame that is not a `ping`, without an `error`'s message.
async fn next_contract_frame(socket: &mut WebSocketStream<TcpStream>) -> Value {
    loop {
        let mut frame = next_frame(socket).await;
        if frame["type"] == "ping" {
            continue;
        }
        frame.as_object_mut().unwrap().remove("message");
        return frame;
    }
}

/// The reply handle the seat was given for one turn.
async fn handle_for(
    events: &mut mpsc::UnboundedReceiver<InboxEvent>,
    handles: &mut HashMap<(String, String), ReplyHandle>,
    turn: &(String, String),
) -> ReplyHandle {
    loop {
        if let Some(handle) = handles.get(turn) {
            return handle.clone();
        }
        let event = timeout(Duration::from_secs(15), events.recv())
            .await
            .expect("the turn reaches the inbox")
            .unwrap();
        let meta = serde_json::to_value(event.meta()).unwrap();
        if let Some(handle) = meta["reply_handle"].as_str() {
            handles.insert(
                (
                    meta["conversation_id"].as_str().unwrap().to_owned(),
                    meta["turn"].as_str().unwrap().to_owned(),
                ),
                ReplyHandle::parse(handle).unwrap(),
            );
        }
    }
}

async fn replay(name: &str, script: &Value) {
    let (turn_timeout, notice) = match script.get("endpoint") {
        Some(endpoint) => (
            SCRIPT_TIMEOUT_SECS,
            endpoint["timeout_notice"]
                .as_str()
                .filter(|notice| !notice.is_empty()),
        ),
        None => (60, None),
    };
    let (events, received) = mpsc::unbounded_channel();
    let mode = Arc::new(Mutex::new(InboxMode::Works));
    let inbox = Inbox::new(ScriptedInbox {
        events,
        mode: Arc::clone(&mode),
    });
    let mut endpoint = Endpoint::serving(
        settings(turn_timeout, notice),
        inbox,
        received,
        WRITE_TIMEOUT,
    )
    .await;

    // A script with a `token` starts before `hello`; the others open with a
    // `link` step.
    let mut socket = match script["token"].as_str() {
        Some(token) => {
            let token = if token == "right" { TOKEN } else { "wrong" };
            Some(endpoint.connect(Some(&format!("Bearer {token}"))).await)
        }
        None => None,
    };
    let mut handles = HashMap::new();
    let mut spoken = Vec::new();
    // Set by a `clock` step: the endpoint's next frame must not beat its
    // deadline. The second of slack covers the time since `heard`.
    let mut not_before = None;
    let steps = script["steps"].as_array().unwrap();
    for (index, step) in steps.iter().enumerate() {
        let at = format!("{name}, step {index}: {step}");
        match (step["by"].as_str(), step["does"].as_str()) {
            (Some("link"), Some("opens")) => socket = Some(endpoint.ready().await),
            (Some("link"), Some("drops")) => socket = None,
            (Some("inbox"), Some(does)) => {
                *mode.lock().unwrap() = match does {
                    "fails" => InboxMode::Fails,
                    "works" => InboxMode::Works,
                    "holds the next turn" => InboxMode::HoldsNextTurn,
                    other => panic!("{at}: unknown inbox step {other}"),
                };
            }
            (Some("endpoint"), Some("closes")) => {
                assert_closed(socket.as_mut().expect(&at)).await;
                socket = None;
            }
            (Some("bridge"), None) => {
                let mut frame = with_ids(&step["sends"]);
                if frame["type"] != "hello" {
                    frame["at"] = json!("2026-01-01T00:00:00Z");
                }
                let socket = socket.as_mut().expect(&at);
                // A frame sent just before the endpoint closes may be lost.
                if steps
                    .get(index + 1)
                    .is_some_and(|next| next["does"] == "closes")
                {
                    let _ = socket.send(Message::Text(frame.to_string())).await;
                } else {
                    send_frame(socket, frame).await;
                }
            }
            (Some("endpoint"), None) => {
                let frame = next_contract_frame(socket.as_mut().expect(&at)).await;
                assert_eq!(frame, with_ids(&step["sends"]), "{at}");
                if let Some(earliest) = not_before.take() {
                    assert!(Instant::now() >= earliest, "{at}: sent too early");
                }
                if frame["type"] == "say" {
                    spoken.push(frame["text"].clone());
                }
            }
            (Some(seat @ ("seat" | "other_seat")), None) => {
                let handle = if seat == "seat" {
                    let turn = &step["answers"];
                    let key = (
                        conversation_id(turn["conversation"].as_str().unwrap()),
                        turn["turn"].as_u64().unwrap().to_string(),
                    );
                    handle_for(&mut endpoint.events, &mut handles, &key).await
                } else {
                    ReplyHandle::generate().unwrap()
                };
                let said = endpoint
                    .voice
                    .say(&handle, step["text"].as_str().unwrap())
                    .await;
                assert_eq!(said.is_ok(), step["result"] == "accepted", "{at}: {said:?}");
            }
            (Some("clock"), None) => {
                assert_eq!(
                    step["seconds"], script["endpoint"]["turn_timeout_secs"],
                    "{at}: only a wait for the turn timeout is replayed"
                );
                not_before = Some(Instant::now() + Duration::from_secs(SCRIPT_TIMEOUT_SECS - 1));
            }
            (Some("person"), _) | (Some("body"), _) => {}
            _ => panic!("{at}: unknown step"),
        }
    }
    assert_eq!(Value::Array(spoken), script["spoken"], "{name}: spoken");
    // The endpoint answers in order, so a frame no step expects would come
    // before its answer to one more, unknown, frame.
    if let Some(socket) = &mut socket {
        send_frame(socket, json!({"type": "no_such_frame"})).await;
        assert_eq!(
            next_contract_frame(socket).await,
            json!({"type": "error", "code": "bad_frame"}),
            "{name}: an extra frame"
        );
    }
    endpoint.stop().await;
}

#[tokio::test]
async fn the_endpoint_passes_the_scripts_shared_with_the_bridge() {
    let mut paths: Vec<_> = std::fs::read_dir(SCRIPTS)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            path.extension()
                .is_some_and(|extension| extension == "json")
        })
        .collect();
    paths.sort();
    assert_eq!(paths.len(), 12, "a script is missing or new");
    for path in paths {
        let name = path.file_name().unwrap().to_string_lossy().into_owned();
        // Named in the output, so that a failed read says which script.
        println!("replaying {name}");
        let script = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        replay(&name, &script).await;
    }
}
