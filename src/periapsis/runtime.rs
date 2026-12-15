//! The Periapsis listener, one task per bridge connection, and the handle
//! that `periapsis_say` calls through.
//!
//! One Dione serves one body, so one connection is current at a time: a
//! newer connection that passes `hello` replaces the older one, which then
//! closes. The current connection's task owns its turn; a `periapsis_say`
//! call reaches it over a channel and waits for its answer.

use super::{
    ConversationId, PeriapsisSettings, ReplyHandle, TurnNumber,
    session::{Input, Output, SayRefusal, Session},
    wire::{ErrorCode, FromEndpoint, ToEndpoint},
};
use crate::delivery::{Admission, Inbox};
use futures_util::{SinkExt, StreamExt};
use secrecy::{ExposeSecret, SecretString};
use sha2::{Digest, Sha256};
use std::{
    collections::VecDeque,
    io,
    net::SocketAddr,
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use thiserror::Error;
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{mpsc, oneshot},
    task::JoinSet,
    time::{sleep, sleep_until, timeout},
};
use tokio_tungstenite::{
    WebSocketStream, accept_hdr_async_with_config,
    tungstenite::{
        Message,
        handshake::server::{ErrorResponse, Request, Response},
        http::header::AUTHORIZATION,
        protocol::WebSocketConfig,
    },
};
use tokio_util::sync::CancellationToken;

/// The bridge must finish the WebSocket upgrade within this time.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
/// More simultaneous connections than this are dropped unanswered.
const MAX_CONNECTIONS: usize = 8;
/// No contract frame comes near this; the inbox bounds content at 256 KiB.
const MAX_MESSAGE_BYTES: usize = 1024 * 1024;
const ACCEPT_RETRY: Duration = Duration::from_millis(100);
/// Every write and close to the bridge must finish within this time, or the
/// connection ends: a bridge that stays connected but stops reading must not
/// park its task.
const WRITE_TIMEOUT: Duration = Duration::from_secs(10);
/// After shutdown is requested, connection tasks get this long to finish
/// before they are aborted.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(15);

/// The turn a `periapsis_say` call answered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SaidTurn {
    /// The conversation the turn belongs to.
    pub conversation: ConversationId,
    /// The turn answered.
    pub turn: TurnNumber,
}

struct SayRequest {
    handle: ReplyHandle,
    text: String,
    answer: oneshot::Sender<Result<SaidTurn, SayRefusal>>,
}

struct CurrentConnection {
    id: u64,
    requests: mpsc::Sender<SayRequest>,
}

/// The voice endpoint for one body: its listener state and the route from
/// `periapsis_say` to the current connection.
pub struct PeriapsisVoice {
    config: PeriapsisSettings,
    /// SHA-256 of the body token, so the token itself is not kept and
    /// comparison time says nothing about it.
    token_digest: [u8; 32],
    inbox: Inbox,
    current: Mutex<Option<CurrentConnection>>,
    next_id: AtomicU64,
    /// The bound on each write and close; [`WRITE_TIMEOUT`] outside tests.
    write_timeout: Duration,
}

fn digest(token: &str) -> [u8; 32] {
    Sha256::digest(token.as_bytes()).into()
}

impl PeriapsisVoice {
    pub(crate) fn new(settings: PeriapsisSettings, token: &SecretString, inbox: Inbox) -> Self {
        Self {
            config: settings,
            token_digest: digest(token.expose_secret()),
            inbox,
            current: Mutex::new(None),
            next_id: AtomicU64::new(0),
            write_timeout: WRITE_TIMEOUT,
        }
    }

    /// Speaks `text` as the one answer to the turn `handle` names, then
    /// sends `done` and `state idle`. Empty text answers with silence.
    pub async fn say(
        &self,
        handle: &ReplyHandle,
        text: impl Into<String>,
    ) -> Result<SaidTurn, SayRefusal> {
        let requests = self
            .current
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .map(|connection| connection.requests.clone())
            .ok_or(SayRefusal::NoConnection)?;
        let (answer, answered) = oneshot::channel();
        requests
            .send(SayRequest {
                handle: handle.clone(),
                text: text.into(),
                answer,
            })
            .await
            .map_err(|_| SayRefusal::NoConnection)?;
        answered.await.map_err(|_| SayRefusal::NoConnection)?
    }

    fn authorizes(&self, request: &Request) -> bool {
        let Some(token) = request
            .headers()
            .get(AUTHORIZATION)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| {
                let (scheme, token) = value.split_once(' ')?;
                scheme.eq_ignore_ascii_case("bearer").then_some(token)
            })
        else {
            return false;
        };
        digest(token) == self.token_digest
    }

    fn register(&self, id: u64, requests: mpsc::Sender<SayRequest>) {
        let replaced = self
            .current
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .replace(CurrentConnection { id, requests });
        if replaced.is_some() {
            tracing::info!(
                connection = id,
                "Periapsis connection replaced the previous one"
            );
        }
    }

    fn unregister(&self, id: u64) {
        let mut current = self.current.lock().unwrap_or_else(PoisonError::into_inner);
        if current
            .as_ref()
            .is_some_and(|connection| connection.id == id)
        {
            *current = None;
        }
    }

    async fn connection(self: Arc<Self>, stream: TcpStream, cancel: CancellationToken) {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let mut authorized = false;
        #[expect(
            clippy::result_large_err,
            reason = "tungstenite's handshake callback fixes this signature"
        )]
        let callback = |request: &Request, response: Response| -> Result<Response, ErrorResponse> {
            authorized = self.authorizes(request);
            Ok(response)
        };
        let config = WebSocketConfig {
            max_message_size: Some(MAX_MESSAGE_BYTES),
            max_frame_size: Some(MAX_MESSAGE_BYTES),
            ..WebSocketConfig::default()
        };
        let socket = match timeout(
            HANDSHAKE_TIMEOUT,
            accept_hdr_async_with_config(stream, callback, Some(config)),
        )
        .await
        {
            Ok(Ok(socket)) => socket,
            Ok(Err(error)) => {
                tracing::debug!(connection = id, %error, "Periapsis handshake failed");
                return;
            }
            Err(_) => {
                tracing::debug!(connection = id, "Periapsis handshake timed out");
                return;
            }
        };
        if !authorized {
            tracing::warn!(
                connection = id,
                "Periapsis connection refused: missing or wrong body token"
            );
            let mut socket = socket;
            let frame = FromEndpoint::error(
                ErrorCode::Unauthorized,
                "the bearer token is missing or wrong",
            );
            if send(&mut socket, &frame, self.write_timeout).await.is_ok() {
                close(&mut socket, self.write_timeout).await;
            }
            return;
        }
        tracing::info!(connection = id, "Periapsis bridge connected");
        let reason = self.run_connection(id, socket, cancel).await;
        self.unregister(id);
        tracing::info!(connection = id, ?reason, "Periapsis connection ended");
    }

    async fn run_connection(
        &self,
        id: u64,
        mut socket: WebSocketStream<TcpStream>,
        cancel: CancellationToken,
    ) -> Ending {
        let mut session = Session::new(self.config.clone(), Instant::now());
        let (sender, mut requests) = mpsc::channel::<SayRequest>(8);
        let mut unregistered = Some(sender);
        loop {
            let Some(wake) = session.next_wake() else {
                return Ending::Closed;
            };
            let mut answer = None;
            let input = tokio::select! {
                biased;
                () = cancel.cancelled() => {
                    close(&mut socket, self.write_timeout).await;
                    return Ending::Shutdown;
                }
                message = socket.next() => match message {
                    None | Some(Err(_)) => return Ending::Dropped,
                    Some(Ok(Message::Close(_))) => return Ending::Dropped,
                    Some(Ok(message)) => match self.input(message) {
                        Ok(input) => input,
                        Err(frame) => {
                            if let Err(error) = send(&mut socket, &frame, self.write_timeout).await {
                                return error.ending();
                            }
                            Input::Traffic
                        }
                    },
                },
                request = requests.recv(), if unregistered.is_none() => match request {
                    Some(request) => {
                        answer = Some(request.answer);
                        Input::Say { handle: request.handle, text: request.text }
                    }
                    None => {
                        close(&mut socket, self.write_timeout).await;
                        return Ending::Replaced;
                    }
                },
                () = sleep_until(wake.into()) => Input::Tick,
            };
            let mut outputs: VecDeque<Output> = session.step(input, Instant::now()).into();
            // Whether this step answers the waiting call, and whether its
            // `say` is already on the wire: once it is, a later failure
            // leaves the outcome unknown, not unspoken.
            let answering = outputs
                .iter()
                .any(|output| matches!(output, Output::SayAccepted { .. }));
            let mut spoken = false;
            while let Some(output) = outputs.pop_front() {
                match output {
                    Output::Send(frame) => {
                        let says = matches!(frame, FromEndpoint::Say { .. });
                        if let Err(error) = send(&mut socket, &frame, self.write_timeout).await {
                            if spoken && let Some(answer) = answer.take() {
                                let _ = answer.send(Err(SayRefusal::OutcomeUnknown));
                            }
                            return error.ending();
                        }
                        spoken |= answering && says;
                    }
                    Output::AdmitHeard(event) => {
                        let next = match self.inbox.admit(event).await {
                            // A duplicate stored nothing, so the seat never
                            // receives this turn's reply handle. Waiting on it
                            // would only end in the turn timeout. The voice
                            // contract never resends a turn, so this is a
                            // misbehaving bridge.
                            Ok(Admission::Duplicate) => {
                                tracing::warn!(
                                    connection = id,
                                    "Periapsis heard event was already admitted; the body shows away"
                                );
                                Input::AdmitRefused
                            }
                            Ok(
                                admission @ (Admission::Committed
                                | Admission::CommittedDurabilityUncertain(_)
                                | Admission::CompletionUnknown(_)),
                            ) => {
                                log_admission(id, &admission);
                                Input::Admitted
                            }
                            Err(error) => {
                                tracing::warn!(connection = id, %error, "Periapsis heard event refused; the body shows away");
                                Input::AdmitRefused
                            }
                        };
                        outputs.extend(session.step(next, Instant::now()));
                    }
                    Output::Record(event) => match self.inbox.admit(event).await {
                        Ok(admission) => log_admission(id, &admission),
                        Err(error) => {
                            tracing::warn!(connection = id, %error, "Periapsis closing event was not recorded");
                        }
                    },
                    Output::SayAccepted { conversation, turn } => {
                        if let Some(answer) = answer.take() {
                            let _ = answer.send(Ok(SaidTurn { conversation, turn }));
                        }
                    }
                    Output::SayRefused(refusal) => {
                        if let Some(answer) = answer.take() {
                            let _ = answer.send(Err(refusal));
                        }
                    }
                    Output::Close => {
                        close(&mut socket, self.write_timeout).await;
                        return Ending::Closed;
                    }
                }
            }
            if session.is_ready()
                && let Some(sender) = unregistered.take()
            {
                self.register(id, sender);
            }
        }
    }

    /// The session input for one WebSocket message, or a frame to send
    /// straight back when the message cannot become one.
    fn input(&self, message: Message) -> Result<Input, FromEndpoint> {
        let text = match message {
            Message::Text(text) => text,
            Message::Binary(_) => return Ok(Input::BadFrame("frames are JSON text".into())),
            Message::Ping(_) | Message::Pong(_) | Message::Frame(_) | Message::Close(_) => {
                return Ok(Input::Traffic);
            }
        };
        Ok(match ToEndpoint::parse(&text) {
            Err(error) => Input::BadFrame(error.to_string()),
            Ok(ToEndpoint::Hello(hello)) => Input::Hello(hello),
            Ok(ToEndpoint::Heard(heard)) => {
                let handle = ReplyHandle::generate()
                    .map_err(|error| FromEndpoint::error(ErrorCode::Internal, error.to_string()))?;
                Input::Heard {
                    heard,
                    handle,
                    received: chrono::Utc::now(),
                }
            }
            Ok(ToEndpoint::Played(closing)) => Input::Played(closing),
            Ok(ToEndpoint::Interrupt(closing)) => Input::Interrupt(closing),
            Ok(ToEndpoint::End(end)) => Input::End(end),
            Ok(ToEndpoint::Ping) => Input::Ping,
        })
    }
}

#[derive(Debug)]
enum Ending {
    /// The session closed it: a refused `hello`, or 30 seconds of silence.
    Closed,
    /// The bridge closed it, or the socket failed.
    Dropped,
    /// A write to the bridge did not finish within the write bound.
    WriteTimedOut,
    /// A newer connection passed `hello`.
    Replaced,
    /// Dione is shutting down.
    Shutdown,
}

fn log_admission(connection: u64, admission: &Admission) {
    match admission {
        Admission::Committed | Admission::Duplicate => {}
        Admission::CommittedDurabilityUncertain(error) => {
            tracing::warn!(connection, %error, "Periapsis event is visible but its durability is uncertain");
        }
        Admission::CompletionUnknown(error) => {
            tracing::warn!(connection, %error, "Periapsis event admission outcome is unknown");
        }
    }
}

#[derive(Debug, Error)]
enum SendError {
    #[error("failed to encode a Periapsis frame")]
    Encode(#[source] serde_json::Error),
    #[error("failed to send a Periapsis frame")]
    Socket(#[source] Box<tokio_tungstenite::tungstenite::Error>),
    #[error("sending a Periapsis frame did not finish in time")]
    TimedOut,
}

impl SendError {
    fn ending(&self) -> Ending {
        match self {
            Self::TimedOut => Ending::WriteTimedOut,
            Self::Encode(_) | Self::Socket(_) => Ending::Dropped,
        }
    }
}

/// Sends one frame, bounded by `bound`. On any error the connection must
/// end: a write cut off by the bound may leave half a frame on the wire.
async fn send(
    socket: &mut WebSocketStream<TcpStream>,
    frame: &FromEndpoint,
    bound: Duration,
) -> Result<(), SendError> {
    let text = frame.to_text().map_err(SendError::Encode)?;
    timeout(bound, socket.send(Message::Text(text)))
        .await
        .map_err(|_| SendError::TimedOut)?
        .map_err(|error| SendError::Socket(Box::new(error)))
}

/// Starts the closing handshake, bounded by `bound`. The caller drops the
/// socket afterwards whatever the outcome.
async fn close(socket: &mut WebSocketStream<TcpStream>, bound: Duration) {
    let _ = timeout(bound, socket.close(None)).await;
}

/// Serves bridge connections on `listener` until `cancel` fires, then
/// closes every connection and waits for its task.
pub async fn serve(voice: Arc<PeriapsisVoice>, listener: TcpListener, cancel: CancellationToken) {
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            biased;
            () = cancel.cancelled() => break,
            Some(_) = connections.join_next(), if !connections.is_empty() => {}
            accepted = listener.accept() => match accepted {
                Ok((stream, _)) if connections.len() >= MAX_CONNECTIONS => {
                    tracing::warn!("Periapsis connection dropped: too many open connections");
                    drop(stream);
                }
                Ok((stream, _)) => {
                    connections.spawn(voice.clone().connection(stream, cancel.child_token()));
                }
                Err(error) => {
                    tracing::warn!(%error, "Periapsis listener failed to accept a connection");
                    sleep(ACCEPT_RETRY).await;
                }
            },
        }
    }
    let drained = timeout(SHUTDOWN_GRACE, async {
        while connections.join_next().await.is_some() {}
    })
    .await;
    if drained.is_err() {
        tracing::warn!("Periapsis connections did not finish in time; aborting them");
        connections.shutdown().await;
    }
}

/// Binds `listen` and serves bridge connections until `cancel` fires.
pub async fn run_listener(
    voice: Arc<PeriapsisVoice>,
    listen: SocketAddr,
    cancel: CancellationToken,
) -> Result<(), io::Error> {
    let listener = TcpListener::bind(listen).await?;
    let bound = listener.local_addr()?;
    tracing::info!(listen = %bound, "Periapsis listener bound");
    serve(voice, listener, cancel).await;
    tracing::info!(listen = %bound, "Periapsis listener stopped");
    Ok(())
}

#[cfg(test)]
#[path = "runtime_tests.rs"]
mod tests;
