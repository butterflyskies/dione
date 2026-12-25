//! Bridge connections over loopback WebSockets against a recording inbox.

use super::*;
use crate::{
    delivery::{InboxError, InboxErrorKind, InboxEvent, ResidentInbox},
    periapsis::{ConstructName, TimeoutNotice, TurnTimeout},
};
use chrono::{DateTime, Utc};
use futures_util::future::BoxFuture;
use serde_json::{Value, json};
use std::{
    pin::Pin,
    sync::atomic::AtomicBool,
    task::{Context, Poll, ready},
};
use tokio::{
    io::{DuplexStream, ReadBuf},
    task::JoinHandle,
};
use tokio_tungstenite::{
    accept_async, client_async,
    tungstenite::{client::IntoClientRequest, http::HeaderValue},
};

pub(super) const TOKEN: &str = "test-body-token";
const CONVERSATION: &str = "00000000-0000-4000-8000-000000000001";

struct RecordingSink {
    events: mpsc::UnboundedSender<InboxEvent>,
    outcome: fn() -> Result<Admission, InboxError>,
}

impl ResidentInbox for RecordingSink {
    fn admit(
        &self,
        event: InboxEvent,
        _deliver_after: Option<DateTime<Utc>>,
    ) -> BoxFuture<'_, Result<Admission, InboxError>> {
        let _ = self.events.send(event);
        let outcome = (self.outcome)();
        Box::pin(async move { outcome })
    }
}

fn committed() -> Result<Admission, InboxError> {
    Ok(Admission::Committed)
}

fn no_seat() -> Result<Admission, InboxError> {
    Err(InboxError::new(InboxErrorKind::Unavailable, "no seat"))
}

/// Commits the first admission and reports every later one as a duplicate,
/// as the inbox does for a resent `heard` with the same key. Only
/// `a_resent_heard_the_inbox_already_holds_is_answered_busy` uses it.
fn committed_then_duplicate() -> Result<Admission, InboxError> {
    static ADMITTED: AtomicBool = AtomicBool::new(false);
    if ADMITTED.swap(true, Ordering::SeqCst) {
        Ok(Admission::Duplicate)
    } else {
        Ok(Admission::Committed)
    }
}

pub(super) fn settings(turn_timeout: u64, timeout_notice: Option<&str>) -> PeriapsisSettings {
    PeriapsisSettings {
        body: "test-body".parse().unwrap(),
        construct: ConstructName::new("TestConstruct").unwrap(),
        turn_timeout: TurnTimeout::from_secs(turn_timeout).unwrap(),
        timeout_notice: timeout_notice.map(|notice| TimeoutNotice::new(notice).unwrap()),
    }
}

pub(super) struct Endpoint {
    pub(super) voice: Arc<PeriapsisVoice>,
    address: SocketAddr,
    pub(super) events: mpsc::UnboundedReceiver<InboxEvent>,
    cancel: CancellationToken,
    server: JoinHandle<()>,
}

impl Endpoint {
    async fn start(
        settings: PeriapsisSettings,
        outcome: fn() -> Result<Admission, InboxError>,
    ) -> Self {
        Self::start_bounded(settings, outcome, WRITE_TIMEOUT).await
    }

    /// An endpoint whose writes to the bridge are bounded by `write_timeout`.
    async fn start_bounded(
        settings: PeriapsisSettings,
        outcome: fn() -> Result<Admission, InboxError>,
        write_timeout: Duration,
    ) -> Self {
        let (events, received) = mpsc::unbounded_channel();
        let inbox = Inbox::new(RecordingSink { events, outcome });
        Self::serving(settings, inbox, received, write_timeout).await
    }

    /// An endpoint over `inbox`, whose admitted events arrive on `received`.
    pub(super) async fn serving(
        settings: PeriapsisSettings,
        inbox: Inbox,
        received: mpsc::UnboundedReceiver<InboxEvent>,
        write_timeout: Duration,
    ) -> Self {
        let mut voice = PeriapsisVoice::new(settings, &SecretString::from(TOKEN.to_owned()), inbox);
        voice.write_timeout = write_timeout;
        let voice = Arc::new(voice);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let cancel = CancellationToken::new();
        let server = tokio::spawn(serve(voice.clone(), listener, cancel.clone()));
        Self {
            voice,
            address,
            events: received,
            cancel,
            server,
        }
    }

    pub(super) async fn connect(&self, authorization: Option<&str>) -> WebSocketStream<TcpStream> {
        let stream = TcpStream::connect(self.address).await.unwrap();
        self.handshake(stream, authorization).await
    }

    async fn handshake(
        &self,
        stream: TcpStream,
        authorization: Option<&str>,
    ) -> WebSocketStream<TcpStream> {
        let mut request = format!("ws://{}/", self.address)
            .into_client_request()
            .unwrap();
        if let Some(authorization) = authorization {
            request
                .headers_mut()
                .insert(AUTHORIZATION, HeaderValue::from_str(authorization).unwrap());
        }
        let (socket, _) = timeout(Duration::from_secs(15), client_async(request, stream))
            .await
            .unwrap()
            .unwrap();
        socket
    }

    /// A connection past `hello`.
    pub(super) async fn ready(&self) -> WebSocketStream<TcpStream> {
        let socket = self.connect(Some(&format!("Bearer {TOKEN}"))).await;
        Self::hello(socket).await
    }

    /// Sends `hello` on an authorized socket and expects `ready`.
    async fn hello(mut socket: WebSocketStream<TcpStream>) -> WebSocketStream<TcpStream> {
        send_frame(
            &mut socket,
            json!({"type": "hello", "protocol": 1, "body": "test-body"}),
        )
        .await;
        assert_eq!(
            next_frame(&mut socket).await,
            json!({"type": "ready", "protocol": 1, "construct": "TestConstruct"})
        );
        socket
    }

    async fn next_event(&mut self) -> InboxEvent {
        timeout(Duration::from_secs(15), self.events.recv())
            .await
            .unwrap()
            .unwrap()
    }

    pub(super) async fn stop(self) {
        self.cancel.cancel();
        timeout(Duration::from_secs(15), self.server)
            .await
            .unwrap()
            .unwrap();
    }
}

pub(super) async fn send_frame<S: AsyncRead + AsyncWrite + Unpin>(
    socket: &mut WebSocketStream<S>,
    frame: Value,
) {
    socket.send(Message::Text(frame.to_string())).await.unwrap();
}

pub(super) async fn next_frame<S: AsyncRead + AsyncWrite + Unpin>(
    socket: &mut WebSocketStream<S>,
) -> Value {
    loop {
        match timeout(Duration::from_secs(15), socket.next())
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

/// Waits until the endpoint closes the connection.
pub(super) async fn assert_closed<S: AsyncRead + AsyncWrite + Unpin>(
    socket: &mut WebSocketStream<S>,
) {
    loop {
        match timeout(Duration::from_secs(15), socket.next())
            .await
            .unwrap()
        {
            None | Some(Err(_)) | Some(Ok(Message::Close(_))) => return,
            Some(Ok(Message::Ping(_) | Message::Pong(_))) => {}
            Some(Ok(other)) => panic!("expected a close, got {other:?}"),
        }
    }
}

fn heard(turn: u32) -> Value {
    json!({
        "type": "heard", "conversation": CONVERSATION, "turn": turn,
        "at": "2026-01-01T00:00:00Z", "text": "what are you working on today",
        "confidence": 0.93, "audience": [{"name": "unknown"}]
    })
}

fn meta(event: &InboxEvent, key: &str) -> Value {
    serde_json::to_value(event.meta()).unwrap()[key].clone()
}

fn handle_of(event: &InboxEvent) -> ReplyHandle {
    ReplyHandle::parse(meta(event, "reply_handle").as_str().unwrap()).unwrap()
}

fn state(state: &str, turn: u32) -> Value {
    json!({"type": "state", "state": state, "conversation": CONVERSATION, "turn": turn})
}

fn done(turn: u32) -> Value {
    json!({"type": "done", "conversation": CONVERSATION, "turn": turn})
}

#[tokio::test]
async fn hello_with_the_body_token_is_answered_with_ready() {
    let endpoint = Endpoint::start(settings(60, None), committed).await;
    let mut socket = endpoint.connect(Some(&format!("bearer {TOKEN}"))).await;
    send_frame(
        &mut socket,
        json!({"type": "hello", "protocol": 1, "body": "test-body"}),
    )
    .await;
    assert_eq!(
        next_frame(&mut socket).await,
        json!({"type": "ready", "protocol": 1, "construct": "TestConstruct"})
    );
    send_frame(&mut socket, json!({"type": "ping"})).await;
    send_frame(&mut socket, json!({"type": "heard"})).await;
    let error = next_frame(&mut socket).await;
    assert_eq!(error["type"], "error");
    assert_eq!(error["code"], "bad_frame");
    let uppercase_conversation = "0000000A-0000-4000-8000-00000000000B";
    assert_ne!(
        uppercase_conversation,
        uppercase_conversation.to_lowercase(),
        "the refused spelling must hold uppercase hex"
    );
    let mut uppercase = heard(1);
    uppercase["conversation"] = json!(uppercase_conversation);
    send_frame(&mut socket, uppercase).await;
    let error = next_frame(&mut socket).await;
    assert_eq!(error["type"], "error");
    assert_eq!(error["code"], "bad_frame");
    send_frame(&mut socket, heard(1)).await;
    assert_eq!(next_frame(&mut socket).await, state("thinking", 1));
    endpoint.stop().await;
}

#[tokio::test]
async fn a_missing_or_wrong_token_is_told_unauthorized_and_closed() {
    let endpoint = Endpoint::start(settings(60, None), committed).await;
    for authorization in [
        None,
        Some("Bearer wrong-token".to_owned()),
        Some(format!("Basic {TOKEN}")),
        Some(format!("Bearer {TOKEN}x")),
    ] {
        let mut socket = endpoint.connect(authorization.as_deref()).await;
        let error = next_frame(&mut socket).await;
        assert_eq!(error["type"], "error", "{authorization:?}");
        assert_eq!(error["code"], "unauthorized", "{authorization:?}");
        assert_closed(&mut socket).await;
    }
    let mut socket = endpoint.ready().await;
    send_frame(&mut socket, json!({"type": "ping"})).await;
    endpoint.stop().await;
}

#[tokio::test]
async fn hello_for_another_body_or_protocol_is_refused_and_closed() {
    let endpoint = Endpoint::start(settings(60, None), committed).await;
    for (hello, code) in [
        (
            json!({"type": "hello", "protocol": 1, "body": "other-body"}),
            "wrong_body",
        ),
        (
            json!({"type": "hello", "protocol": 2, "body": "test-body"}),
            "unsupported_protocol",
        ),
    ] {
        let mut socket = endpoint.connect(Some(&format!("Bearer {TOKEN}"))).await;
        send_frame(&mut socket, hello).await;
        let error = next_frame(&mut socket).await;
        assert_eq!(error["type"], "error");
        assert_eq!(error["code"], code);
        assert_closed(&mut socket).await;
    }
    endpoint.stop().await;
}

#[tokio::test]
async fn a_turn_round_trips_from_heard_to_idle_and_records_its_closing() {
    let mut endpoint = Endpoint::start(settings(60, None), committed).await;
    let handle = ReplyHandle::generate().unwrap();
    assert_eq!(
        endpoint.voice.say(&handle, "nobody is here").await,
        Err(SayRefusal::NoConnection)
    );
    let mut socket = endpoint.ready().await;
    send_frame(&mut socket, heard(1)).await;
    let event = endpoint.next_event().await;
    assert_eq!(event.content(), "what are you working on today");
    assert_eq!(meta(&event, "kind"), "heard");
    assert_eq!(meta(&event, "body"), "test-body");
    assert_eq!(meta(&event, "turn"), "1");
    assert_eq!(meta(&event, "source"), "voice");
    assert_eq!(meta(&event, "private"), true);
    assert_eq!(next_frame(&mut socket).await, state("thinking", 1));

    let handle = handle_of(&event);
    let voice = endpoint.voice.clone();
    let stranger = ReplyHandle::generate().unwrap();
    assert_eq!(
        voice.say(&stranger, "not mine").await,
        Err(SayRefusal::UnknownHandle)
    );
    let said = {
        let voice = voice.clone();
        let handle = handle.clone();
        tokio::spawn(async move { voice.say(&handle, "Today I am on the forge.").await })
    };
    assert_eq!(
        next_frame(&mut socket).await,
        json!({"type": "say", "conversation": CONVERSATION, "turn": 1, "text": "Today I am on the forge."})
    );
    assert_eq!(next_frame(&mut socket).await, done(1));
    assert_eq!(next_frame(&mut socket).await, state("idle", 1));
    assert_eq!(
        said.await.unwrap(),
        Ok(SaidTurn {
            conversation: CONVERSATION.parse().unwrap(),
            turn: TurnNumber::new(1).unwrap(),
        })
    );
    assert_eq!(
        voice.say(&handle, "again").await,
        Err(SayRefusal::AlreadyAnswered)
    );

    send_frame(
        &mut socket,
        json!({"type": "played", "conversation": CONVERSATION, "turn": 1,
               "at": "2026-01-01T00:00:08Z", "spoken": "Today I am on the forge."}),
    )
    .await;
    let closing = endpoint.next_event().await;
    assert_eq!(closing.content(), "Today I am on the forge.");
    assert_eq!(meta(&closing, "kind"), "played");
    assert_eq!(meta(&closing, "reply_handle"), Value::Null);

    socket.close(None).await.unwrap();
    drop(socket);
    timeout(Duration::from_secs(15), async {
        while voice.say(&handle, "after drop").await != Err(SayRefusal::NoConnection) {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    endpoint.stop().await;
}

#[tokio::test]
async fn speech_beyond_the_inbox_content_limit_is_refused_whole() {
    use crate::delivery::MAX_CONTENT_BYTES;
    let mut endpoint = Endpoint::start(settings(60, None), committed).await;
    let mut socket = endpoint.ready().await;
    let mut oversized = heard(1);
    oversized["text"] = json!("x".repeat(MAX_CONTENT_BYTES + 1));
    send_frame(&mut socket, oversized).await;
    let error = next_frame(&mut socket).await;
    assert_eq!(error["code"], "bad_frame");
    assert_eq!(error["message"], "heard.text exceeds 262144 bytes");
    let mut largest = heard(1);
    largest["text"] = json!("x".repeat(MAX_CONTENT_BYTES));
    send_frame(&mut socket, largest).await;
    let event = endpoint.next_event().await;
    assert_eq!(event.content().len(), MAX_CONTENT_BYTES);
    assert_eq!(next_frame(&mut socket).await, state("thinking", 1));
    let closing = |spoken: String| {
        json!({"type": "played", "conversation": CONVERSATION, "turn": 1,
               "at": "2026-01-01T00:00:08Z", "spoken": spoken})
    };
    send_frame(&mut socket, closing("x".repeat(MAX_CONTENT_BYTES + 1))).await;
    let error = next_frame(&mut socket).await;
    assert_eq!(error["code"], "bad_frame");
    assert_eq!(error["message"], "played.spoken exceeds 262144 bytes");
    let voice = endpoint.voice.clone();
    let handle = handle_of(&event);
    let said = tokio::spawn(async move { voice.say(&handle, "still open").await });
    assert_eq!(next_frame(&mut socket).await["type"], "say");
    assert_eq!(next_frame(&mut socket).await, done(1));
    assert_eq!(next_frame(&mut socket).await, state("idle", 1));
    assert!(said.await.unwrap().is_ok());
    send_frame(&mut socket, closing("x".repeat(MAX_CONTENT_BYTES))).await;
    assert_eq!(
        endpoint.next_event().await.content().len(),
        MAX_CONTENT_BYTES
    );
    endpoint.stop().await;
}

#[tokio::test]
async fn the_deadline_speaks_the_notice_and_a_late_say_is_expired() {
    let mut endpoint =
        Endpoint::start(settings(1, Some("Sorry, I lost my thread.")), committed).await;
    let mut socket = endpoint.ready().await;
    send_frame(&mut socket, heard(1)).await;
    let handle = handle_of(&endpoint.next_event().await);
    assert_eq!(next_frame(&mut socket).await, state("thinking", 1));
    assert_eq!(
        next_frame(&mut socket).await,
        json!({"type": "say", "conversation": CONVERSATION, "turn": 1, "text": "Sorry, I lost my thread."})
    );
    assert_eq!(next_frame(&mut socket).await, done(1));
    assert_eq!(next_frame(&mut socket).await, state("idle", 1));
    assert_eq!(
        endpoint.voice.say(&handle, "too late").await,
        Err(SayRefusal::Expired)
    );
    send_frame(
        &mut socket,
        json!({"type": "played", "conversation": CONVERSATION, "turn": 1,
               "at": "2026-01-01T00:00:08Z", "spoken": "Sorry, I lost my thread."}),
    )
    .await;
    let closing = endpoint.next_event().await;
    assert_eq!(closing.content(), "");
    assert_eq!(meta(&closing, "timed_out"), true);
    assert_eq!(meta(&closing, "notice_spoken"), "Sorry, I lost my thread.");
    endpoint.stop().await;
}

#[tokio::test]
async fn an_empty_notice_times_out_with_done_alone() {
    let mut endpoint = Endpoint::start(settings(1, None), committed).await;
    let mut socket = endpoint.ready().await;
    send_frame(&mut socket, heard(1)).await;
    let handle = handle_of(&endpoint.next_event().await);
    assert_eq!(next_frame(&mut socket).await, state("thinking", 1));
    assert_eq!(next_frame(&mut socket).await, done(1));
    assert_eq!(next_frame(&mut socket).await, state("idle", 1));
    assert_eq!(
        endpoint.voice.say(&handle, "too late").await,
        Err(SayRefusal::Expired)
    );
    endpoint.stop().await;
}

#[tokio::test]
async fn a_heard_no_seat_takes_is_answered_away_and_done_then_closed() {
    let mut endpoint = Endpoint::start(settings(60, None), no_seat).await;
    let mut socket = endpoint.ready().await;
    send_frame(&mut socket, heard(1)).await;
    let handle = handle_of(&endpoint.next_event().await);
    assert_eq!(next_frame(&mut socket).await, state("away", 1));
    assert_eq!(next_frame(&mut socket).await, done(1));
    assert_closed(&mut socket).await;
    assert_eq!(
        endpoint.voice.say(&handle, "late").await,
        Err(SayRefusal::NoConnection)
    );
    endpoint.stop().await;
}

#[tokio::test]
async fn a_resent_heard_the_inbox_already_holds_is_answered_busy() {
    let mut endpoint = Endpoint::start(settings(60, None), committed_then_duplicate).await;
    let mut older = endpoint.ready().await;
    send_frame(&mut older, heard(1)).await;
    endpoint.next_event().await;
    assert_eq!(next_frame(&mut older).await, state("thinking", 1));
    let mut newer = endpoint.ready().await;
    assert_closed(&mut older).await;
    send_frame(&mut newer, heard(1)).await;
    let handle = handle_of(&endpoint.next_event().await);
    assert_eq!(next_frame(&mut newer).await["code"], "busy");
    assert_eq!(next_frame(&mut newer).await, done(1));
    assert_eq!(next_frame(&mut newer).await, state("idle", 1));
    assert_eq!(
        endpoint.voice.say(&handle, "late").await,
        Err(SayRefusal::TurnClosed)
    );
    endpoint.stop().await;
}

#[tokio::test]
async fn a_newer_connection_replaces_the_older_one() {
    let mut endpoint = Endpoint::start(settings(60, None), committed).await;
    let mut older = endpoint.ready().await;
    send_frame(&mut older, heard(1)).await;
    let old_handle = handle_of(&endpoint.next_event().await);
    assert_eq!(next_frame(&mut older).await, state("thinking", 1));
    let mut newer = endpoint.ready().await;
    assert_closed(&mut older).await;
    assert_eq!(
        endpoint.voice.say(&old_handle, "stale").await,
        Err(SayRefusal::UnknownHandle)
    );
    send_frame(&mut newer, heard(1)).await;
    let handle = handle_of(&endpoint.next_event().await);
    assert_eq!(next_frame(&mut newer).await, state("thinking", 1));
    let voice = endpoint.voice.clone();
    let said = tokio::spawn(async move { voice.say(&handle, "").await });
    assert_eq!(next_frame(&mut newer).await, done(1));
    assert_eq!(next_frame(&mut newer).await, state("idle", 1));
    assert!(said.await.unwrap().is_ok());
    endpoint.stop().await;
}

#[tokio::test]
async fn an_empty_interrupt_while_thinking_records_interrupted_and_sends_no_done() {
    let mut endpoint = Endpoint::start(settings(60, None), committed).await;
    let mut socket = endpoint.ready().await;
    send_frame(&mut socket, heard(1)).await;
    let handle = handle_of(&endpoint.next_event().await);
    assert_eq!(next_frame(&mut socket).await, state("thinking", 1));
    send_frame(
        &mut socket,
        json!({"type": "interrupt", "conversation": CONVERSATION, "turn": 1,
               "at": "2026-01-01T00:00:03Z", "spoken": ""}),
    )
    .await;
    let closing = endpoint.next_event().await;
    assert_eq!(meta(&closing, "kind"), "interrupted");
    assert_eq!(closing.content(), "");
    assert_eq!(meta(&closing, "timed_out"), Value::Null);
    // The task records the closing before it takes the next input, so the
    // turn is closed by now.
    assert_eq!(
        endpoint.voice.say(&handle, "too late").await,
        Err(SayRefusal::TurnClosed)
    );
    // The next frame on the wire belongs to turn 2: no done went out for 1.
    send_frame(&mut socket, heard(2)).await;
    endpoint.next_event().await;
    assert_eq!(next_frame(&mut socket).await, state("thinking", 2));
    endpoint.stop().await;
}

#[tokio::test]
async fn end_closes_the_turn_and_a_new_conversation_is_accepted() {
    const NEXT_CONVERSATION: &str = "00000000-0000-4000-8000-000000000002";
    let mut endpoint = Endpoint::start(settings(60, None), committed).await;
    let mut socket = endpoint.ready().await;
    send_frame(&mut socket, heard(1)).await;
    let old_handle = handle_of(&endpoint.next_event().await);
    assert_eq!(next_frame(&mut socket).await, state("thinking", 1));
    send_frame(
        &mut socket,
        json!({"type": "end", "conversation": CONVERSATION, "at": "2026-01-01T00:00:05Z"}),
    )
    .await;
    // A heard in another conversation is a bad frame while turn 1 is open,
    // so its event and `thinking` show that `end` closed the turn.
    let mut next = heard(1);
    next["conversation"] = json!(NEXT_CONVERSATION);
    send_frame(&mut socket, next).await;
    let event = endpoint.next_event().await;
    assert_eq!(meta(&event, "kind"), "heard");
    assert_eq!(meta(&event, "conversation_id"), NEXT_CONVERSATION);
    assert_eq!(
        next_frame(&mut socket).await,
        json!({"type": "state", "state": "thinking", "conversation": NEXT_CONVERSATION, "turn": 1})
    );
    assert_eq!(
        endpoint.voice.say(&old_handle, "too late").await,
        Err(SayRefusal::TurnClosed)
    );
    let voice = endpoint.voice.clone();
    let handle = handle_of(&event);
    let said = tokio::spawn(async move { voice.say(&handle, "a new conversation").await });
    assert_eq!(
        next_frame(&mut socket).await,
        json!({"type": "say", "conversation": NEXT_CONVERSATION, "turn": 1,
               "text": "a new conversation"})
    );
    assert_eq!(
        said.await.unwrap(),
        Ok(SaidTurn {
            conversation: NEXT_CONVERSATION.parse().unwrap(),
            turn: TurnNumber::new(1).unwrap(),
        })
    );
    endpoint.stop().await;
}

#[tokio::test]
async fn a_bridge_that_stops_reading_cannot_park_a_say_or_shutdown() {
    let bound = Duration::from_millis(200);
    let mut endpoint = Endpoint::start_bounded(settings(60, None), committed, bound).await;
    // A tiny receive buffer, and a say far larger than any loopback send
    // buffer, so the endpoint's write cannot complete while nobody reads.
    let client = tokio::net::TcpSocket::new_v4().unwrap();
    client.set_recv_buffer_size(4096).unwrap();
    let stream = client.connect(endpoint.address).await.unwrap();
    let socket = endpoint
        .handshake(stream, Some(&format!("Bearer {TOKEN}")))
        .await;
    let mut socket = Endpoint::hello(socket).await;
    send_frame(&mut socket, heard(1)).await;
    let handle = handle_of(&endpoint.next_event().await);
    assert_eq!(next_frame(&mut socket).await, state("thinking", 1));
    // From here the bridge stays connected and never reads again.
    let large = "x".repeat(16 * 1024 * 1024);
    // Encoding the frame takes most of this on a busy machine (#1053). It stays
    // under WRITE_TIMEOUT, so a write that ignores `bound` still fails here.
    let said = timeout(Duration::from_secs(9), endpoint.voice.say(&handle, &large))
        .await
        .expect("a say to a bridge that stopped reading must not hang");
    assert!(said.is_err(), "{said:?}");
    assert_eq!(
        timeout(Duration::from_secs(5), endpoint.voice.say(&handle, "later"))
            .await
            .unwrap(),
        Err(SayRefusal::NoConnection)
    );
    endpoint.stop().await;
    drop(socket);
}

/// A link to a bridge that fails every write after the one carrying a `say`.
struct FailsAfterSay {
    link: DuplexStream,
    said: bool,
}

impl AsyncRead for FailsAfterSay {
    fn poll_read(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.link).poll_read(context, buffer)
    }
}

impl AsyncWrite for FailsAfterSay {
    fn poll_write(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        if self.said {
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }
        let written = ready!(Pin::new(&mut self.link).poll_write(context, bytes))?;
        self.said = bytes[..written]
            .windows(5)
            .any(|window| window == br#""say""#);
        Poll::Ready(Ok(written))
    }

    fn poll_flush(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.link).poll_flush(context)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.link).poll_shutdown(context)
    }
}

#[tokio::test]
async fn an_answer_whose_say_went_out_before_a_failed_write_is_unknown_and_never_resent() {
    let mut endpoint = Endpoint::start(settings(60, None), committed).await;
    let (bridge_end, endpoint_end) = tokio::io::duplex(64 * 1024);
    let (bridge, socket) = tokio::join!(
        client_async("ws://voice/", bridge_end),
        accept_async(FailsAfterSay {
            link: endpoint_end,
            said: false,
        }),
    );
    let (mut bridge, socket) = (bridge.unwrap().0, socket.unwrap());
    let voice = endpoint.voice.clone();
    let connection = tokio::spawn(async move {
        voice
            .run_connection(u64::MAX, socket, CancellationToken::new())
            .await
    });
    send_frame(
        &mut bridge,
        json!({"type": "hello", "protocol": 1, "body": "test-body"}),
    )
    .await;
    assert_eq!(next_frame(&mut bridge).await["type"], "ready");
    send_frame(&mut bridge, heard(1)).await;
    let handle = handle_of(&endpoint.next_event().await);
    assert_eq!(next_frame(&mut bridge).await, state("thinking", 1));

    let answered = timeout(
        Duration::from_secs(15),
        endpoint.voice.say(&handle, "Once."),
    )
    .await
    .unwrap();
    assert_eq!(answered, Err(SayRefusal::OutcomeUnknown));
    assert_eq!(next_frame(&mut bridge).await["type"], "say");
    assert_closed(&mut bridge).await;
    timeout(Duration::from_secs(15), connection)
        .await
        .unwrap()
        .unwrap();

    let mut next = endpoint.ready().await;
    send_frame(&mut next, heard(2)).await;
    endpoint.next_event().await;
    // Nothing of the first answer comes before the new turn's state.
    assert_eq!(next_frame(&mut next).await, state("thinking", 2));
    assert_eq!(
        endpoint.voice.say(&handle, "Once.").await,
        Err(SayRefusal::UnknownHandle)
    );
    endpoint.stop().await;
}

/// The bridge drops its socket with no close frame while the turn waits.
/// The endpoint has not yet read the bridge's FIN when the call arrives, so
/// its `say` frame is written; the closed peer answers that data with a
/// reset, and the `done` or `state idle` write after it fails.
#[tokio::test]
async fn a_bridge_lost_after_the_say_frame_leaves_the_outcome_unknown() {
    let mut endpoint = Endpoint::start(settings(60, None), committed).await;
    let mut socket = endpoint.ready().await;
    send_frame(&mut socket, heard(1)).await;
    let handle = handle_of(&endpoint.next_event().await);
    assert_eq!(next_frame(&mut socket).await, state("thinking", 1));
    drop(socket);
    assert_eq!(
        timeout(
            Duration::from_secs(5),
            endpoint.voice.say(&handle, "Today I am on the forge.")
        )
        .await
        .unwrap(),
        Err(SayRefusal::OutcomeUnknown)
    );
    assert_eq!(
        timeout(Duration::from_secs(5), endpoint.voice.say(&handle, "again"))
            .await
            .unwrap(),
        Err(SayRefusal::NoConnection)
    );
    endpoint.stop().await;
}
