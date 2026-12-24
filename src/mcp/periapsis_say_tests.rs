//! `periapsis_say` through the MCP request route, against a live voice
//! endpoint on loopback: what is listed, who may call it, and what reaches
//! the wire.
use super::*;
use crate::{
    delivery::{Admission, Inbox, InboxError, InboxEvent, ResidentInbox},
    harness::claude_inbox::ClaudeInbox,
    periapsis::{ConstructName, PeriapsisSettings, PeriapsisVoice, TurnTimeout, runtime::serve},
    plugins::{
        Loaded,
        contain::{
            self, Limits,
            test_support::{no_environment, no_inbox, plugin, serving, tool},
        },
    },
};
use chrono::{DateTime, Utc};
use futures_util::{SinkExt, StreamExt};
use secrecy::SecretString;
use std::{io, net::SocketAddr, time::Duration};
use tokio::{
    net::{TcpListener, TcpStream},
    task::JoinHandle,
};
use tokio_tungstenite::{
    WebSocketStream, client_async,
    tungstenite::{
        Message,
        client::IntoClientRequest,
        http::{HeaderValue, header::AUTHORIZATION},
    },
};
use tokio_util::sync::CancellationToken;

const TOKEN: &str = "test-body-token";
const CONVERSATION: &str = "00000000-0000-4000-8000-000000000001";
const SECOND: &str = "00000000-0000-4000-8000-000000000002";
const THIRD: &str = "00000000-0000-4000-8000-000000000003";

struct Sink(mpsc::UnboundedSender<InboxEvent>);

impl ResidentInbox for Sink {
    fn admit(
        &self,
        event: InboxEvent,
        _deliver_after: Option<DateTime<Utc>>,
    ) -> BoxFuture<'_, Result<Admission, InboxError>> {
        let _ = self.0.send(event);
        Box::pin(async { Ok(Admission::Committed) })
    }
}

async fn send_frame(socket: &mut WebSocketStream<TcpStream>, frame: Value) {
    socket.send(Message::Text(frame.to_string())).await.unwrap();
}

async fn next_frame(socket: &mut WebSocketStream<TcpStream>) -> Value {
    loop {
        match tokio::time::timeout(Duration::from_secs(15), socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
        {
            Message::Text(text) => return serde_json::from_str(&text).unwrap(),
            Message::Ping(_) | Message::Pong(_) => {}
            other => panic!("unexpected message {other:?}"),
        }
    }
}

fn settings() -> PeriapsisSettings {
    PeriapsisSettings {
        body: "test-body".parse().unwrap(),
        construct: ConstructName::new("TestConstruct").unwrap(),
        turn_timeout: TurnTimeout::DEFAULT,
        timeout_notice: None,
    }
}

/// A voice body connected to `address` and past `hello`.
async fn connect(address: SocketAddr) -> WebSocketStream<TcpStream> {
    let mut upgrade = format!("ws://{address}/").into_client_request().unwrap();
    upgrade.headers_mut().insert(
        AUTHORIZATION,
        HeaderValue::from_str(&format!("Bearer {TOKEN}")).unwrap(),
    );
    let stream = TcpStream::connect(address).await.unwrap();
    let (mut socket, _) = client_async(upgrade, stream).await.unwrap();
    send_frame(
        &mut socket,
        json!({"type": "hello", "protocol": 1, "body": "test-body"}),
    )
    .await;
    assert_eq!(next_frame(&mut socket).await["type"], "ready");
    socket
}

fn heard(conversation: &str, turn: u32) -> Value {
    json!({"type": "heard", "conversation": conversation, "turn": turn,
           "at": "2026-01-01T00:00:00Z", "text": "what are you working on today"})
}

fn turn_frame(kind: &str, conversation: &str, turn: u32) -> Value {
    json!({"type": kind, "conversation": conversation, "turn": turn})
}

fn state(state: &str, conversation: &str, turn: u32) -> Value {
    json!({"type": "state", "state": state, "conversation": conversation, "turn": turn})
}

async fn next_event(events: &mut mpsc::UnboundedReceiver<InboxEvent>) -> InboxEvent {
    tokio::time::timeout(Duration::from_secs(15), events.recv())
        .await
        .unwrap()
        .unwrap()
}

fn meta(event: &InboxEvent, key: &str) -> String {
    serde_json::to_value(event.meta()).unwrap()[key]
        .as_str()
        .unwrap()
        .to_owned()
}

fn tools_listed(response: &Value) -> bool {
    response["result"]["tools"]
        .as_array()
        .expect("tools")
        .iter()
        .any(|tool| tool["name"] == "periapsis_say")
}

#[tokio::test]
async fn periapsis_say_is_resident_refuses_bad_arguments_and_speaks_once() {
    let (_dir, server) = server(HarnessConnection::claude()).await;
    let list_request = json!({"id":1,"method":"tools/list"});
    let before = handle_request(&server, list_request.clone())
        .await
        .expect("response");
    assert!(!tools_listed(&before));

    let (events, mut received) = mpsc::unbounded_channel();
    let voice = Arc::new(PeriapsisVoice::new(
        settings(),
        &SecretString::from(TOKEN.to_owned()),
        Inbox::new(Sink(events)),
    ));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let cancel = CancellationToken::new();
    let serving = tokio::spawn(serve(voice.clone(), listener, cancel.clone()));
    let server = server
        .with_module_tools(crate::periapsis::mcp_tools(Some(voice)).expect("definition"))
        .expect("registration");
    let after = handle_request(&server, list_request)
        .await
        .expect("response");
    assert!(tools_listed(&after));

    let mut socket = connect(address).await;
    send_frame(&mut socket, heard(CONVERSATION, 1)).await;
    let handle = meta(&next_event(&mut received).await, "reply_handle");
    assert_eq!(
        next_frame(&mut socket).await,
        state("thinking", CONVERSATION, 1)
    );

    let valid = request(
        "periapsis_say",
        json!({"reply_handle": handle, "content": "Today I am on the forge."}),
    );
    assert!(resident_request_allowed(&server.module_tools, &valid));

    for arguments in [
        json!("not an object"),
        json!({"reply_handle": "periapsis-invalid", "content": "hello"}),
        json!({"reply_handle": "", "content": "hello"}),
        json!({"reply_handle": handle}),
        json!({"content": "hello"}),
        json!({"reply_handle": 1, "content": "hello"}),
        json!({"reply_handle": handle, "content": false}),
        json!({"reply_handle": handle, "content": "hello", "extra": true}),
    ] {
        let response = handle_request(&server, request("periapsis_say", arguments.clone()))
            .await
            .expect("response");
        assert!(
            response["error"]["message"]
                .as_str()
                .expect("error")
                .contains("invalid arguments"),
            "{arguments}: {response}"
        );
    }

    let response = handle_request(&server, valid.clone())
        .await
        .expect("response");
    assert_eq!(
        result_value(&response),
        json!({"conversation_id": CONVERSATION, "turn": "1"})
    );
    // The first frame after the refused calls is the valid call's say, so
    // none of them put anything on the wire.
    assert_eq!(
        next_frame(&mut socket).await,
        json!({"type": "say", "conversation": CONVERSATION, "turn": 1,
               "text": "Today I am on the forge."})
    );
    assert_eq!(
        next_frame(&mut socket).await,
        json!({"type": "done", "conversation": CONVERSATION, "turn": 1})
    );
    assert_eq!(
        next_frame(&mut socket).await,
        json!({"type": "state", "state": "idle", "conversation": CONVERSATION, "turn": 1})
    );

    let again = handle_request(
        &server,
        request(
            "periapsis_say",
            json!({"reply_handle": handle, "content": "a second answer"}),
        ),
    )
    .await
    .expect("response");
    assert!(again.get("error").is_some(), "{again}");
    assert!(again.get("result").is_none(), "{again}");

    cancel.cancel();
    tokio::time::timeout(Duration::from_secs(15), serving)
        .await
        .unwrap()
        .unwrap();
}

/// The seat's durable queue, reporting each event it newly stores.
struct Recorded {
    queue: Inbox,
    stored: mpsc::UnboundedSender<InboxEvent>,
}

impl ResidentInbox for Recorded {
    fn admit(
        &self,
        event: InboxEvent,
        deliver_after: Option<DateTime<Utc>>,
    ) -> BoxFuture<'_, Result<Admission, InboxError>> {
        Box::pin(async move {
            let admitted = self.queue.admit_held(event.clone(), deliver_after).await?;
            if matches!(admitted, Admission::Committed) {
                let _ = self.stored.send(event);
            }
            Ok::<_, InboxError>(admitted)
        })
    }
}

/// Periapsis's voice and tool behind a plugin's thread, beside a second plugin
/// whose tool must never see a voice turn's handle.
struct Hosted {
    server: DioneServer,
    address: SocketAddr,
    cancel: CancellationToken,
    task: JoinHandle<io::Result<()>>,
    _state: tempfile::TempDir,
}

impl Hosted {
    async fn start(inbox: Inbox) -> Self {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap();
        let periapsis = plugin("periapsis", move |inbox| {
            let token = SecretString::from(TOKEN.to_owned());
            let voice = Arc::new(PeriapsisVoice::new(settings(), &token, inbox));
            Ok(Loaded {
                tools: crate::periapsis::mcp_tools(Some(voice.clone()))?,
                run: Box::new(
                    move |cancel: CancellationToken| -> BoxFuture<'static, io::Result<()>> {
                        Box::pin(async move {
                            serve(voice, TcpListener::from_std(listener)?, cancel).await;
                            Ok::<_, io::Error>(())
                        })
                    },
                ),
            })
        });
        let voice = contain::load(periapsis, inbox, no_environment, Limits::DEFAULT)
            .await
            .unwrap()
            .unwrap();
        let other = serving("other", vec![tool("other_say", FakeTool)]);
        let other = contain::load(other, no_inbox(), no_environment, Limits::DEFAULT)
            .await
            .unwrap()
            .unwrap();
        let cancel = CancellationToken::new();
        let task = tokio::spawn((voice.run)(cancel.clone()));
        let (state, server) = server(HarnessConnection::claude()).await;
        let tools = voice.tools.into_iter().chain(other.tools).collect();
        Self {
            server: server.with_module_tools(tools).expect("registration"),
            address,
            cancel,
            task,
            _state: state,
        }
    }

    async fn call(&self, name: &str, arguments: Value) -> Value {
        let call = handle_request(&self.server, request(name, arguments));
        tokio::time::timeout(Duration::from_secs(15), call)
            .await
            .unwrap()
            .expect("response")
    }

    async fn say(&self, handle: &str, content: &str) -> Value {
        let arguments = json!({"reply_handle": handle, "content": content});
        self.call("periapsis_say", arguments).await
    }

    async fn stop(self) {
        self.cancel.cancel();
        tokio::time::timeout(Duration::from_secs(20), self.task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
}

fn assert_refused(response: &Value, reason: &str) {
    let message = response["error"]["message"].as_str().unwrap_or_default();
    assert!(message.contains(reason), "{response}");
}

/// Answers the open turn and reads what the body is sent for it: one `say`, then
/// the turn's end. A second call is refused.
async fn speaks_once(
    hosted: &Hosted,
    body: &mut WebSocketStream<TcpStream>,
    conversation: &str,
    handle: &str,
) {
    let said = hosted.say(handle, "the new answer").await;
    assert_eq!(
        result_value(&said),
        json!({"conversation_id": conversation, "turn": "1"})
    );
    assert_eq!(
        next_frame(body).await,
        json!({"type": "say", "conversation": conversation, "turn": 1, "text": "the new answer"})
    );
    assert_eq!(next_frame(body).await, turn_frame("done", conversation, 1));
    assert_eq!(next_frame(body).await, state("idle", conversation, 1));
    assert_refused(&hosted.say(handle, "again").await, "already answered");
}

#[tokio::test]
async fn a_replaced_connections_answer_is_refused_and_the_new_one_is_spoken_once() {
    let directory = tempfile::TempDir::new().unwrap();
    let path = Utf8PathBuf::from_path_buf(directory.path().to_owned()).unwrap();
    let queue = ClaudeInbox::open(&path).await.unwrap();
    let (stored, mut events) = mpsc::unbounded_channel();
    let seat = || {
        Inbox::new(Recorded {
            queue: Inbox::new(queue.admission()),
            stored: stored.clone(),
        })
    };

    let first = Hosted::start(seat()).await;
    let mut old = connect(first.address).await;
    send_frame(&mut old, heard(CONVERSATION, 1)).await;
    let old_heard = next_event(&mut events).await;
    let old_handle = meta(&old_heard, "reply_handle");
    assert_eq!(
        next_frame(&mut old).await,
        state("thinking", CONVERSATION, 1)
    );
    // A newer connection for the same body, with its own conversation and turn 1.
    let mut new = connect(first.address).await;
    send_frame(&mut new, heard(SECOND, 1)).await;
    let new_handle = meta(&next_event(&mut events).await, "reply_handle");
    assert_eq!(next_frame(&mut new).await, state("thinking", SECOND, 1));

    assert_refused(
        &first.say(&old_handle, "the old answer").await,
        "names no turn",
    );
    let elsewhere = json!({"reply_handle": new_handle});
    assert_refused(
        &first.call("other_say", elsewhere).await,
        "invalid arguments",
    );
    // The new body's next frame is its own answer: neither call sent it anything.
    speaks_once(&first, &mut new, SECOND, &new_handle).await;
    send_frame(
        &mut new,
        json!({"type": "played", "conversation": SECOND, "turn": 1,
               "at": "2026-01-01T00:00:08Z", "spoken": "the new answer"}),
    )
    .await;
    assert_eq!(meta(&next_event(&mut events).await, "kind"), "played");

    // Chosen silence ends the turn with no `say`.
    send_frame(&mut new, heard(SECOND, 2)).await;
    let quiet = meta(&next_event(&mut events).await, "reply_handle");
    assert_eq!(next_frame(&mut new).await, state("thinking", SECOND, 2));
    assert!(first.say(&quiet, "").await.get("error").is_none());
    assert_eq!(next_frame(&mut new).await, turn_frame("done", SECOND, 2));
    assert_eq!(next_frame(&mut new).await, state("idle", SECOND, 2));
    first.stop().await;

    // A restarted endpoint, while the queue still holds the old turn's event.
    let again = Inbox::new(queue.admission())
        .admit(old_heard)
        .await
        .unwrap();
    assert!(matches!(again, Admission::Duplicate));
    let second = Hosted::start(seat()).await;
    let mut body = connect(second.address).await;
    send_frame(&mut body, heard(THIRD, 1)).await;
    let handle = meta(&next_event(&mut events).await, "reply_handle");
    assert_eq!(next_frame(&mut body).await, state("thinking", THIRD, 1));
    assert_refused(
        &second.say(&old_handle, "the old answer").await,
        "names no turn",
    );
    speaks_once(&second, &mut body, THIRD, &handle).await;
    second.stop().await;
}

#[tokio::test]
async fn a_turn_sent_again_on_a_newer_connection_is_never_answered() {
    let directory = tempfile::TempDir::new().unwrap();
    let path = Utf8PathBuf::from_path_buf(directory.path().to_owned()).unwrap();
    let queue = ClaudeInbox::open(&path).await.unwrap();
    let (stored, mut events) = mpsc::unbounded_channel();
    let hosted = Hosted::start(Inbox::new(Recorded {
        queue: Inbox::new(queue.admission()),
        stored,
    }))
    .await;
    let mut old = connect(hosted.address).await;
    send_frame(&mut old, heard(CONVERSATION, 1)).await;
    let handle = meta(&next_event(&mut events).await, "reply_handle");
    assert_eq!(
        next_frame(&mut old).await,
        state("thinking", CONVERSATION, 1)
    );

    // The queue already holds this turn, so it is not stored or offered again.
    let mut new = connect(hosted.address).await;
    send_frame(&mut new, heard(CONVERSATION, 1)).await;
    assert_eq!(
        next_frame(&mut new).await,
        json!({"type": "error", "code": "busy", "message": "this turn was already heard"})
    );
    assert_eq!(
        next_frame(&mut new).await,
        turn_frame("done", CONVERSATION, 1)
    );
    assert_eq!(next_frame(&mut new).await, state("idle", CONVERSATION, 1));
    assert!(events.try_recv().is_err());
    assert_refused(&hosted.say(&handle, "an answer").await, "names no turn");

    // Shutting down closes the body: nothing was said before the close.
    hosted.stop().await;
    let last = tokio::time::timeout(Duration::from_secs(15), new.next())
        .await
        .unwrap();
    assert!(
        matches!(last, None | Some(Err(_) | Ok(Message::Close(_)))),
        "{last:?}"
    );
}
