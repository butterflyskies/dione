//! Codex app-server delivery with scoped resident ownership and retained failure causes.

use super::{
    CodexEventQueue, CodexQueueError, CodexQueueErrorKind, CodexResidentHandle, CodexThreadId,
    LeasedEvent,
};
use crate::{
    attention::delivery::{
        AttentionDeliveryGuard, AttentionDeliveryReceipt, AttentionGuardFailure,
    },
    durable::{EndpointId, QueueError, QueueErrorKind},
    harness::LiveDelivery,
};
use camino::Utf8PathBuf;
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::{env, io, sync::Arc, time::Duration};
use thiserror::Error;
use tokio::net::UnixStream;
use tokio_tungstenite::{
    WebSocketStream, client_async_with_config,
    tungstenite::{Error as WebSocketError, Message, protocol::WebSocketConfig},
};
use tokio_util::sync::CancellationToken;

const INITIAL_RETRY_DELAY: Duration = Duration::from_secs(1);
const MAX_RETRY_DELAY: Duration = Duration::from_secs(30);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(15);
const EVENT_WAIT: Duration = Duration::from_secs(45);
/// Looks that may find a running turn without an unanswered message before it
/// is sent again, usually about 15 s with the retry delay. The turn may be
/// waiting for that very message, so the wait has to end.
const MAX_WAITING_LOOKS: u8 = 3;
// Connection setup and the bounded idle or active request sequence can consume
// several request-timeout windows. Keep the lease well beyond that sequence so
// a successfully accepted turn can still be acknowledged.
const EVENT_LEASE: Duration = Duration::from_secs(5 * 60);
const MAX_WEBSOCKET_MESSAGE_SIZE: usize = 64 * 1024 * 1024;

/// Connection, timeout, preamble, and attention settings for one delivery worker.
///
/// It has no `Debug`, because the published configuration holds the bot token.
#[derive(Clone)]
pub struct CodexDeliveryConfig {
    /// Explicit owner of legacy attention payloads.
    legacy_scope: super::LegacyDiscordScope,
    /// Local app-server Unix socket to connect.
    pub socket_path: Utf8PathBuf,
    /// Deadline for each handshake or request exchange.
    pub request_timeout: Duration,
    /// The published configuration. The preamble settings are read from it for
    /// each delivery, so an edit needs no restart (#372). Don't copy a value
    /// that can be reloaded into this struct.
    pub published: tokio::sync::watch::Receiver<Arc<crate::config::LoadedConfig>>,
    /// Optional authority guard for managed attention deliveries.
    pub attention_guard: Option<Arc<dyn AttentionDeliveryGuard>>,
    /// Where the worker records whether delivery works.
    live: LiveDelivery,
}

impl CodexDeliveryConfig {
    /// Records whether delivery works in `live`.
    pub(crate) fn report_to(&mut self, live: LiveDelivery) {
        self.live = live;
    }
    /// Resolves an explicit socket path, environment override, or home-directory default.
    ///
    /// # Errors
    /// Returns a missing-home failure when none of those locations is available.
    pub fn resolve(
        socket_path: Option<Utf8PathBuf>,
        legacy_scope: super::LegacyDiscordScope,
        published: tokio::sync::watch::Receiver<Arc<crate::config::LoadedConfig>>,
    ) -> Result<Self, CodexDeliveryError> {
        let socket_path = socket_path
            .or_else(|| {
                env::var("CODEX_APP_SERVER_SOCKET")
                    .ok()
                    .map(Utf8PathBuf::from)
            })
            .or_else(default_socket_path)
            .ok_or(CodexDeliveryErrorKind::MissingHome)?;
        Ok(Self {
            legacy_scope,
            socket_path,
            request_timeout: REQUEST_TIMEOUT,
            published,
            attention_guard: None,
            live: LiveDelivery::default(),
        })
    }
}

fn default_socket_path() -> Option<Utf8PathBuf> {
    env::var("CODEX_HOME")
        .ok()
        .map(Utf8PathBuf::from)
        .or_else(|| {
            env::var("HOME")
                .ok()
                .map(|home| Utf8PathBuf::from(home).join(".codex"))
        })
        .map(|home| home.join("app-server-control/app-server-control.sock"))
}

/// A delivery failure with its original operation-specific cause.
#[derive(Debug, Error)]
#[error("{kind}")]
pub struct CodexDeliveryError {
    /// Exhaustive failure category and concrete source.
    #[source]
    pub kind: CodexDeliveryErrorKind,
}

impl From<CodexDeliveryErrorKind> for CodexDeliveryError {
    fn from(kind: CodexDeliveryErrorKind) -> Self {
        Self { kind }
    }
}

impl From<CodexQueueError> for CodexDeliveryError {
    fn from(source: CodexQueueError) -> Self {
        CodexDeliveryErrorKind::Queue(source).into()
    }
}

/// Failure categories for Codex app-server delivery.
#[derive(Debug, Error)]
pub enum CodexDeliveryErrorKind {
    /// No explicit or default app-server socket location is available.
    #[error("Codex live delivery requires an app-server socket path or HOME")]
    MissingHome,
    /// Opening the local app-server socket failed.
    #[error("failed to connect to Codex app-server socket `{path}`")]
    Connect {
        /// Exact local socket path.
        path: Utf8PathBuf,
        /// Original I/O or WebSocket failure.
        #[source]
        source: io::Error,
    },
    /// WebSocket negotiation failed.
    #[error("failed to establish Codex app-server WebSocket on `{path}`")]
    Handshake {
        /// Exact local socket path.
        path: Utf8PathBuf,
        /// Original I/O or WebSocket failure.
        #[source]
        source: Box<WebSocketError>,
    },
    /// WebSocket negotiation exceeded its deadline.
    #[error("Codex app-server WebSocket handshake on `{path}` timed out")]
    HandshakeTimeout {
        /// Exact local socket path.
        path: Utf8PathBuf,
    },
    /// The request or write exceeded its deadline.
    #[error("Codex app-server request `{method}` timed out")]
    Timeout {
        /// Protocol method being exchanged.
        method: &'static str,
    },
    /// The peer disconnected before completing the request.
    #[error("Codex app-server closed the connection during `{method}`")]
    Disconnected {
        /// Protocol method being exchanged.
        method: &'static str,
    },
    /// The app server returned a definite protocol rejection.
    #[error("Codex app-server rejected `{method}`: {message}")]
    Rejected {
        /// Protocol method being exchanged.
        method: &'static str,
        /// Original rendered rejection.
        message: String,
        /// JSON-RPC error code, when the server sent one.
        code: Option<i64>,
        /// JSON-RPC error message, when the server sent one.
        rpc_message: Option<String>,
        /// Codex's `data.input_error_code`, sent when the input is at fault.
        input_error_code: Option<String>,
    },
    /// The peer returned malformed JSON, retaining the decoding cause.
    #[error("Codex app-server rejected `{method}`: invalid JSON response: {source}")]
    Decode {
        /// Protocol method awaiting a response.
        method: &'static str,
        /// Original JSON decoding error.
        #[source]
        source: serde_json::Error,
    },
    /// WebSocket communication failed, retaining its concrete cause.
    #[error("failed to exchange `{method}` with Codex app-server")]
    Protocol {
        /// Protocol method being exchanged.
        method: &'static str,
        /// Original I/O or WebSocket failure.
        #[source]
        source: Box<WebSocketError>,
    },
    /// An earlier send got no answer, and the running turn doesn't show the
    /// message. A steered message is recorded late, so this proves nothing.
    #[error(
        "Codex may already have this message; waiting for the thread to be idle before sending it again"
    )]
    ArrivalUnknown,
    /// The active thread did not identify a unique current turn.
    #[error("codex thread is active but its current turn id is unavailable")]
    ActiveTurnUnknown,
    /// The current thread state cannot accept delivery.
    #[error("codex thread status `{status}` does not support live delivery")]
    UnsupportedThreadStatus {
        /// Reported status, or the missing-status marker.
        status: String,
    },
    /// The durable queue operation failed.
    #[error(transparent)]
    Queue(#[from] CodexQueueError),
}

/// A JSON-RPC error response: a definite rejection, never a lost request.
fn rejected(method: &'static str, error: &Value) -> CodexDeliveryError {
    CodexDeliveryErrorKind::Rejected {
        method,
        message: error.to_string(),
        code: error.get("code").and_then(Value::as_i64),
        rpc_message: error
            .get("message")
            .and_then(Value::as_str)
            .map(str::to_owned),
        input_error_code: error
            .pointer("/data/input_error_code")
            .and_then(Value::as_str)
            .map(str::to_owned),
    }
    .into()
}

/// What a failed delivery says about the message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FailureClass {
    /// Codex will refuse this message however often it is sent.
    AlwaysRefused,
    /// Refused, or never sent: sending it again is safe.
    ForNow,
    /// Sent without an answer: Codex may have it.
    Unknown,
}

/// Codex uses -32600 for nearly every refusal, so only a refusal known to be
/// about the input itself counts as permanent.
fn failure_class(error: &CodexDeliveryError) -> FailureClass {
    let sends_input = |method| matches!(method, "turn/start" | "turn/steer");
    match &error.kind {
        CodexDeliveryErrorKind::Rejected {
            method,
            code: Some(-32602),
            input_error_code: Some(input_error),
            ..
        } if sends_input(*method) && input_error == "input_too_large" => {
            FailureClass::AlwaysRefused
        }
        CodexDeliveryErrorKind::Timeout { method }
        | CodexDeliveryErrorKind::Disconnected { method }
        | CodexDeliveryErrorKind::Decode { method, .. }
        | CodexDeliveryErrorKind::Protocol { method, .. }
            if sends_input(*method) =>
        {
            FailureClass::Unknown
        }
        _ => FailureClass::ForNow,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum DeliveryOutcome {
    Dispatched,
    DeferredAttention,
    RejectedAttention { reason: String },
}

struct PendingAttentionReceipt {
    guard: Arc<dyn AttentionDeliveryGuard>,
    outcome: AttentionDeliveryReceipt,
    record: crate::attention::types::RecordId,
}

struct AppServerClient {
    stream: WebSocketStream<UnixStream>,
    next_request_id: u64,
    config: CodexDeliveryConfig,
    thread_id: CodexThreadId,
    /// The turn the latest `turn/steer` named; `None` after a `turn/start`.
    steered_turn: Option<String>,
}

/// An event whose latest send got no answer.
#[derive(Debug, Clone, Default)]
struct Unanswered {
    /// The turn it was steered into. A start's turn isn't known.
    turn: Option<String>,
    /// Looks that have waited for it to show.
    waits: u8,
    /// The last look broke the connection, so send without looking.
    send_blind: bool,
    /// A look found that it had arrived.
    arrived: Option<Arrived>,
}

/// A message that a look found in the thread.
#[derive(Debug, Clone, Copy)]
struct Arrived {
    /// Whether a preamble led it. The settings may have changed since.
    with_preamble: bool,
}

impl AppServerClient {
    async fn connect(
        config: CodexDeliveryConfig,
        thread_id: CodexThreadId,
    ) -> Result<Self, CodexDeliveryError> {
        let unix_stream = UnixStream::connect(config.socket_path.as_std_path())
            .await
            .map_err(|source| CodexDeliveryErrorKind::Connect {
                path: config.socket_path.clone(),
                source,
            })?;
        let handshake =
            client_async_with_config("ws://localhost/", unix_stream, Some(websocket_config()));
        let (stream, _) = tokio::time::timeout(config.request_timeout, handshake)
            .await
            .map_err(|_| CodexDeliveryErrorKind::HandshakeTimeout {
                path: config.socket_path.clone(),
            })?
            .map_err(|source| CodexDeliveryErrorKind::Handshake {
                path: config.socket_path.clone(),
                source: Box::new(source),
            })?;
        let mut client = Self {
            stream,
            next_request_id: 0,
            config,
            thread_id,
            steered_turn: None,
        };
        client
            .request(
                "initialize",
                json!({
                    "clientInfo": {
                        "name": "dione",
                        "title": "Dione",
                        "version": env!("CARGO_PKG_VERSION")
                    },
                    "capabilities": { "experimentalApi": true }
                }),
            )
            .await?;
        client
            .send(
                "initialized",
                json!({ "method": "initialized", "params": {} }),
            )
            .await?;
        Ok(client)
    }

    /// Resolve the preamble for the current event without mutating state.
    ///
    /// `preamble_sent` indicates whether a preamble has already been
    /// successfully delivered on this binding. The caller is responsible
    /// for tracking and advancing that flag after a confirmed delivery.
    fn resolve_preamble(&self, preamble_sent: bool) -> Option<String> {
        use crate::config::PreambleMode;
        let published = self.config.published.borrow();
        let delivery = &published.raw.delivery;
        match delivery.preamble_mode {
            PreambleMode::Always => Some(delivery.preamble_template.as_str().to_owned()),
            PreambleMode::First if !preamble_sent => {
                Some(delivery.preamble_template.as_str().to_owned())
            }
            PreambleMode::First => None,
            PreambleMode::Never => None,
        }
    }

    #[cfg(test)]
    async fn deliver(
        &mut self,
        event: &LeasedEvent,
        preamble: Option<&str>,
    ) -> Result<DeliveryOutcome, CodexDeliveryError> {
        let mut receipt = None;
        let outcome = self
            .deliver_transport(event, preamble, &mut receipt, None)
            .await;
        persist_attention_receipt(receipt, event).await;
        outcome
    }

    async fn deliver_transport(
        &mut self,
        event: &LeasedEvent,
        preamble: Option<&str>,
        pending_receipt: &mut Option<PendingAttentionReceipt>,
        unanswered: Option<&mut Unanswered>,
    ) -> Result<DeliveryOutcome, CodexDeliveryError> {
        let descriptor =
            match super::legacy_delivery::decode_attention(&event.event, &self.config.legacy_scope)
            {
                Ok(descriptor) => descriptor,
                Err(error) => {
                    return Ok(DeliveryOutcome::RejectedAttention {
                        reason: error.to_string(),
                    });
                }
            };
        let result = self
            .request(
                "thread/read",
                json!({
                    "threadId": self.thread_id,
                    "includeTurns": false
                }),
            )
            .await?;
        let thread = result.get("thread").cloned().unwrap_or(Value::Null);
        let status = thread.pointer("/status/type").and_then(Value::as_str);
        if status == Some("active") && event.attention.is_some() {
            // Attention-managed ambient work never steers an active turn. The
            // worker releases its lease so ordinary/direct work can pass it.
            return Ok(DeliveryOutcome::DeferredAttention);
        }

        let input = event_input(event, preamble);
        let client_message_id = event.attention.as_ref().map_or_else(
            || format!("dione-{}", event.event_id),
            |attention| format!("dione-attention-{}", attention.record_id),
        );
        if let Some(unanswered) = unanswered
            && !std::mem::take(&mut unanswered.send_blind)
        {
            // Codex keeps a repeat of the same id, so look before sending.
            // Without a clear answer, send: a double beats a lost message.
            // The text ends with the event, whether or not a preamble led it.
            match self
                .thread_has_input(&client_message_id, &event.event.to_string())
                .await
            {
                Ok(Some((Some(arrived), _))) => {
                    unanswered.arrived = Some(arrived);
                    if let Some(descriptor) = descriptor.as_ref()
                        && let Some(guard) = self.config.attention_guard.as_ref()
                    {
                        *pending_receipt = Some(PendingAttentionReceipt {
                            guard: Arc::clone(guard),
                            outcome: AttentionDeliveryReceipt::Accepted,
                            record: descriptor.descriptor().record().clone(),
                        });
                    }
                    return Ok(DeliveryOutcome::Dispatched);
                }
                // A steered message is recorded late, but by the time another
                // turn runs, the one it was sent to has recorded it.
                Ok(Some((None, newest)))
                    if status == Some("active")
                        && unanswered.waits < MAX_WAITING_LOOKS
                        && unanswered.turn.as_ref().is_none_or(|turn| *turn == newest) =>
                {
                    unanswered.waits += 1;
                    return Err(CodexDeliveryErrorKind::ArrivalUnknown.into());
                }
                Ok(Some((None, _))) => {}
                Ok(None) => {
                    tracing::warn!(event_id = %event.event_id, "Codex listed no client ids; sending again");
                }
                Err(
                    error @ CodexDeliveryError {
                        kind: CodexDeliveryErrorKind::Rejected { .. },
                    },
                ) => {
                    tracing::warn!(event_id = %event.event_id, error = %error, "can't look for an earlier delivery; sending again");
                }
                // The connection may be gone. Send on the next one, unasked.
                Err(error) => {
                    unanswered.send_blind = true;
                    return Err(error);
                }
            }
        }
        match status {
            Some("idle") => {
                let guard = if let Some(descriptor) = descriptor.as_ref() {
                    let Some(guard) = self.config.attention_guard.as_ref() else {
                        return Ok(DeliveryOutcome::DeferredAttention);
                    };
                    // This is deliberately after thread/read and immediately
                    // before the dispatch request: asynchronous work cannot
                    // turn a stale admission into an effect.
                    match guard.check(&descriptor.descriptor()) {
                        Ok(()) => {}
                        Err(AttentionGuardFailure::Unavailable) => {
                            return Ok(DeliveryOutcome::DeferredAttention);
                        }
                        Err(error @ AttentionGuardFailure::Invalidated) => {
                            return Ok(DeliveryOutcome::RejectedAttention {
                                reason: error.to_string(),
                            });
                        }
                    }
                    Some((Arc::clone(guard), descriptor.descriptor().record().clone()))
                } else {
                    None
                };
                self.steered_turn = None;
                let dispatch = self
                    .request(
                        "turn/start",
                        json!({
                            "threadId": self.thread_id,
                            "clientUserMessageId": client_message_id,
                            "input": input
                        }),
                    )
                    .await;
                if let Some((guard, record)) = guard {
                    let outcome = match &dispatch {
                        Ok(_) => Some(AttentionDeliveryReceipt::Accepted),
                        // A JSON-RPC error response is a definitive negative
                        // acknowledgement, not an ambiguous transport loss.
                        Err(CodexDeliveryError {
                            kind: CodexDeliveryErrorKind::Rejected { .. },
                        }) => None,
                        Err(_) => Some(AttentionDeliveryReceipt::Uncertain),
                    };
                    if let Some(outcome) = outcome {
                        *pending_receipt = Some(PendingAttentionReceipt {
                            guard,
                            outcome,
                            record,
                        });
                    }
                }
                dispatch?;
            }
            Some("active") => {
                let turns = self
                    .request(
                        "thread/turns/list",
                        json!({
                            "threadId": self.thread_id,
                            "limit": 1,
                            "sortDirection": "desc",
                            "itemsView": "notLoaded"
                        }),
                    )
                    .await?;
                let turn_id = active_turn_id(&turns)?;
                let mut params = json!({
                    "threadId": self.thread_id,
                    "expectedTurnId": turn_id,
                    "clientUserMessageId": client_message_id,
                    "input": input
                });
                self.steered_turn = Some(turn_id.clone());
                if let Err(error) = self.request("turn/steer", params.clone()).await {
                    let Some(current_turn_id) = stale_turn_mismatch(&error, &turn_id) else {
                        return Err(error);
                    };
                    self.steered_turn = Some(current_turn_id.clone());
                    params["expectedTurnId"] = Value::String(current_turn_id);
                    self.request("turn/steer", params).await?;
                }
            }
            status => {
                return Err(CodexDeliveryErrorKind::UnsupportedThreadStatus {
                    status: status.unwrap_or("missing").to_owned(),
                }
                .into());
            }
        }
        Ok(DeliveryOutcome::Dispatched)
    }

    /// Whether one of the thread's newest turns holds this user message.
    /// `None` when they show no client id at all, so the answer says nothing.
    /// Otherwise also the newest turn's id.
    async fn thread_has_input(
        &mut self,
        client_message_id: &str,
        body: &str,
    ) -> Result<Option<(Option<Arrived>, String)>, CodexDeliveryError> {
        let turns = self
            .request(
                "thread/turns/list",
                json!({
                    "threadId": self.thread_id,
                    "limit": 3,
                    "sortDirection": "desc",
                    "itemsView": "full"
                }),
            )
            .await?;
        // The text must match too: event ids start again if the inbox is lost,
        // and an old message must not stand in for a new one.
        let items: Vec<&Value> = turns["data"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|turn| turn["items"].as_array())
            .flatten()
            .collect();
        if items.iter().all(|item| item["clientId"].as_str().is_none()) {
            return Ok(None);
        }
        let found = items
            .iter()
            .filter(|item| item["type"] == "userMessage" && item["clientId"] == client_message_id)
            .filter_map(|item| item["content"][0]["text"].as_str()?.strip_suffix(body))
            .map(|before| Arrived {
                with_preamble: !before.is_empty(),
            })
            .reduce(|one, other| Arrived {
                with_preamble: one.with_preamble || other.with_preamble,
            });
        let newest = turns["data"][0]["id"].as_str().unwrap_or_default();
        Ok(Some((found, newest.to_owned())))
    }

    async fn request(
        &mut self,
        method: &'static str,
        params: Value,
    ) -> Result<Value, CodexDeliveryError> {
        let request_id = self.next_request_id;
        self.next_request_id = self.next_request_id.saturating_add(1);
        self.send(
            method,
            json!({ "method": method, "id": request_id, "params": params }),
        )
        .await?;

        tokio::time::timeout(self.config.request_timeout, async {
            loop {
                let Some(message) = self.stream.next().await else {
                    return Err(CodexDeliveryError::from(CodexDeliveryErrorKind::Disconnected { method }));
                };
                match message.map_err(|source| CodexDeliveryErrorKind::Protocol {
                    method,
                    source: Box::new(source),
                })? {
                    Message::Text(text) => {
                        let message: Value = serde_json::from_str(&text)
                            .map_err(|source| CodexDeliveryErrorKind::Decode { method, source })?;
                        if message.get("id").and_then(Value::as_u64) != Some(request_id) {
                            continue;
                        }
                        if let Some(error) = message.get("error") {
                            let rejection = rejected(method, error);
                            if let CodexDeliveryErrorKind::Rejected {
                                method: "turn/steer",
                                code: Some(-32600),
                                ..
                            } = &rejection.kind
                                && !no_active_turn(&rejection)
                                && params
                                    .get("expectedTurnId")
                                    .and_then(Value::as_str)
                                    .and_then(|expected| stale_turn_mismatch(&rejection, expected))
                                    .is_none()
                            {
                                tracing::warn!(
                                    method,
                                    code = -32600,
                                    "unrecognized Codex steer rejection; check delivery error for changed server wording"
                                );
                            }
                            return Err(rejection);
                        }
                        return Ok(message.get("result").cloned().unwrap_or(Value::Null));
                    }
                    Message::Ping(payload) => self
                        .stream
                        .send(Message::Pong(payload))
                        .await
                        .map_err(|source| CodexDeliveryErrorKind::Protocol {
                            method,
                            source: Box::new(source),
                        })?,
                    Message::Close(_) => {
                        return Err(CodexDeliveryError::from(CodexDeliveryErrorKind::Disconnected { method }));
                    }
                    Message::Binary(_) | Message::Pong(_) | Message::Frame(_) => {}
                }
            }
        })
        .await
        .map_err(|_| CodexDeliveryErrorKind::Timeout { method })?
    }

    async fn send(
        &mut self,
        method: &'static str,
        message: Value,
    ) -> Result<(), CodexDeliveryError> {
        tokio::time::timeout(
            self.config.request_timeout,
            self.stream.send(Message::Text(message.to_string())),
        )
        .await
        .map_err(|_| CodexDeliveryErrorKind::Timeout { method })?
        .map_err(|source| {
            CodexDeliveryErrorKind::Protocol {
                method,
                source: Box::new(source),
            }
            .into()
        })
    }
}

async fn persist_attention_receipt(receipt: Option<PendingAttentionReceipt>, event: &LeasedEvent) {
    let Some(PendingAttentionReceipt {
        guard,
        outcome,
        record,
    }) = receipt
    else {
        return;
    };
    if let Err(error) = guard.receipt(&record, outcome).await {
        // The receipt sink is metadata, not the transport. In particular, a
        // confirmed accepted turn must not be retried solely because this
        // durable update failed.
        tracing::error!(
            event_id = %event.event_id,
            ?outcome,
            %error,
            "failed to persist attention delivery receipt"
        );
    }
}

fn websocket_config() -> WebSocketConfig {
    WebSocketConfig {
        // Leave room for large bounded protocol responses above Tungstenite's
        // 16 MiB frame default without accepting unbounded messages.
        max_message_size: Some(MAX_WEBSOCKET_MESSAGE_SIZE),
        max_frame_size: Some(MAX_WEBSOCKET_MESSAGE_SIZE),
        max_write_buffer_size: MAX_WEBSOCKET_MESSAGE_SIZE + 128 * 1024,
        ..WebSocketConfig::default()
    }
}

fn active_turn_id(turns: &Value) -> Result<String, CodexDeliveryError> {
    turns
        .get("data")
        .and_then(Value::as_array)
        .and_then(|turns| (turns.len() == 1).then(|| &turns[0]))
        .filter(|turn| turn.get("status").and_then(Value::as_str) == Some("inProgress"))
        .and_then(|turn| turn.get("id"))
        .and_then(Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| CodexDeliveryErrorKind::ActiveTurnUnknown.into())
}

/// Codex refused a steer because no turn is active. It took no input, so the
/// same message can be sent again. Any other failure may have delivered it.
fn no_active_turn(error: &CodexDeliveryError) -> bool {
    matches!(
        &error.kind,
        CodexDeliveryErrorKind::Rejected {
            method: "turn/steer",
            code: Some(-32600),
            rpc_message: Some(message),
            ..
        } if message == "no active turn to steer"
    )
}

fn stale_turn_mismatch(error: &CodexDeliveryError, expected_turn_id: &str) -> Option<String> {
    let CodexDeliveryErrorKind::Rejected {
        method: "turn/steer",
        code,
        rpc_message,
        ..
    } = &error.kind
    else {
        return None;
    };
    if *code != Some(-32600) {
        return None;
    }
    let message = rpc_message.as_deref()?;
    let prefix = format!("expected active turn id `{expected_turn_id}` but found `");
    let current_turn_id = message.strip_prefix(&prefix)?.strip_suffix('`')?;
    (!current_turn_id.is_empty()
        && !current_turn_id.contains('`')
        && current_turn_id != expected_turn_id)
        .then(|| current_turn_id.to_owned())
}

fn event_input(event: &LeasedEvent, preamble: Option<&str>) -> Value {
    let prompt = match preamble {
        Some(pre) => format!("{pre}\n{}", event.event),
        None => event.event.to_string(),
    };
    json!([{ "type": "text", "text": prompt, "text_elements": [] }])
}

/// Creates or resumes resident ownership and delivers events for the watched endpoint.
///
/// # Errors
/// Returns registration, queue, or host failures that cannot be retried by the worker.
pub async fn run_delivery_worker(
    queue: CodexEventQueue,
    config: CodexDeliveryConfig,
    thread_binding: tokio::sync::watch::Receiver<Option<EndpointId>>,
    cancel: CancellationToken,
) -> Result<(), CodexDeliveryError> {
    run_delivery_worker_with_lease(queue, config, thread_binding, cancel, EVENT_LEASE).await
}

async fn run_delivery_worker_with_lease(
    queue: CodexEventQueue,
    config: CodexDeliveryConfig,
    mut thread_binding: tokio::sync::watch::Receiver<Option<EndpointId>>,
    cancel: CancellationToken,
    event_lease: Duration,
) -> Result<(), CodexDeliveryError> {
    let mut registration = Backoff::default();
    let consumer_id = loop {
        match queue.register_live_consumer().await {
            Ok(consumer_id) => {
                config.live.running();
                break consumer_id;
            }
            Err(error) if storage_uncertain(&error) => {
                config.live.failed(&error);
                tracing::warn!(%error, "Codex live consumer registration awaits inbox directory sync");
                match wait_to_retry_or_rebind(&cancel, &mut thread_binding, registration.current())
                    .await
                {
                    RetryWait::Stopped => return Ok(()),
                    RetryWait::BindingChanged => registration.reset(),
                    RetryWait::Elapsed => registration.next(),
                }
            }
            Err(error) => return Err(error.into()),
        }
    };
    run_resident_delivery_worker_with_lease(
        queue,
        consumer_id,
        config,
        thread_binding,
        cancel,
        event_lease,
    )
    .await
}

/// A retry delay that doubles after each failure, from 1 s up to 30 s.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Backoff(Duration);

impl Default for Backoff {
    fn default() -> Self {
        Self(INITIAL_RETRY_DELAY)
    }
}

impl Backoff {
    fn current(self) -> Duration {
        self.0
    }
    fn next(&mut self) {
        self.0 = (self.0 * 2).min(MAX_RETRY_DELAY);
    }
    fn reset(&mut self) {
        *self = Self::default();
    }
}

/// What the worker keeps for one thread binding. Every observed rebind
/// replaces it with a fresh one.
#[derive(Default)]
struct BindingSession {
    /// The disposable app-server connection.
    client: Option<AppServerClient>,
    /// Events sent on this binding without an answer. Not saved: after a
    /// restart they are sent again without looking.
    unanswered: std::collections::HashMap<crate::durable::EventId, Unanswered>,
    /// A first-mode preamble was delivered on this binding. It survives
    /// reconnects, so it lives outside the client.
    preamble_sent: bool,
    /// Delay before the next delivery attempt after a failure.
    retry: Backoff,
    /// Delay before a deferred attention-managed event is offered again.
    attention_retry: Backoff,
}

async fn run_resident_delivery_worker_with_lease(
    queue: CodexEventQueue,
    resident: CodexResidentHandle,
    config: CodexDeliveryConfig,
    mut thread_binding: tokio::sync::watch::Receiver<Option<EndpointId>>,
    cancel: CancellationToken,
    event_lease: Duration,
) -> Result<(), CodexDeliveryError> {
    let mut session = BindingSession::default();
    let mut inbox_unconfirmed = false;
    let mut last_binding: Option<EndpointId> = None;
    // Events that have had their one immediate retry. Another event can be
    // selected between two attempts of the same one.
    let mut steer_retried = std::collections::HashSet::new();

    loop {
        let binding = {
            let binding = thread_binding.borrow_and_update();
            if binding.has_changed() {
                session = BindingSession::default();
            }
            binding.clone()
        };
        // An unreachable app server was the former thread's problem.
        if !inbox_unconfirmed {
            if binding.is_none() {
                config.live.unbound();
            } else if binding != last_binding {
                config.live.running();
            }
        }
        last_binding.clone_from(&binding);
        let Some(endpoint) = binding else {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return Ok(()),
                changed = thread_binding.changed() => {
                    if changed.is_err() {
                        return Ok(());
                    }
                    continue;
                }
            }
        };
        let thread_id = CodexThreadId::parse(endpoint.as_str())?;
        let event = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Ok(()),
            changed = thread_binding.changed() => {
                if changed.is_err() {
                    return Ok(());
                }
                session = BindingSession::default();
                continue;
            },
            event = resident.next_event(&thread_id, EVENT_WAIT, event_lease) => event,
        };
        let event = match event {
            Ok(event) => {
                // Only the inbox failure is over. An unreachable app server
                // stays reported until an event gets through.
                if std::mem::take(&mut inbox_unconfirmed) {
                    config.live.running();
                }
                event
            }
            Err(error) if storage_uncertain(&error) => {
                inbox_unconfirmed = true;
                config.live.failed(&error);
                tracing::error!(error = %error, "Codex inbox durability is unconfirmed; retrying before delivery");
                match wait_to_retry_or_rebind(&cancel, &mut thread_binding, session.retry.current())
                    .await
                {
                    RetryWait::Stopped => return Ok(()),
                    RetryWait::BindingChanged => session = BindingSession::default(),
                    RetryWait::Elapsed => session.retry.next(),
                }
                continue;
            }
            Err(error) => return Err(error.into()),
        };
        let Some(mut event) = event else { continue };

        loop {
            if event.lease_expires_at <= chrono::Utc::now() {
                let replacement = match resident
                    .next_event(&thread_id, Duration::ZERO, event_lease)
                    .await
                {
                    Ok(event) => event,
                    Err(error) if storage_uncertain(&error) => break,
                    Err(error) => return Err(error.into()),
                };
                let Some(replacement) = replacement else {
                    // The event may have been acknowledged or rerouted while
                    // its lease expired. Return to the durable queue instead
                    // of retrying a token that can no longer be acknowledged.
                    break;
                };
                tracing::debug!(
                    event_id = %replacement.event_id,
                    "renewed expired Codex live-delivery lease"
                );
                event = replacement;
            }

            if session.client.is_none() {
                let connection = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return Ok(()),
                    changed = thread_binding.changed() => {
                        if changed.is_err() {
                            return Ok(());
                        }
                        session = BindingSession::default();
                        break;
                    },
                    connection = AppServerClient::connect(config.clone(), thread_id.clone()) => connection,
                };
                match connection {
                    Ok(connected) => {
                        session.client = Some(connected);
                        // Recheck the lease after connection setup, which can
                        // consume several request timeouts during an outage.
                        continue;
                    }
                    Err(error) => {
                        config.live.failed(&error);
                        tracing::warn!(event_id = %event.event_id, error = %error, "failed to connect Codex live delivery");
                        match wait_to_retry_or_rebind(
                            &cancel,
                            &mut thread_binding,
                            session.retry.current(),
                        )
                        .await
                        {
                            RetryWait::Elapsed => session.retry.next(),
                            RetryWait::BindingChanged => {
                                session = BindingSession::default();
                                break;
                            }
                            RetryWait::Stopped => return Ok(()),
                        }
                        continue;
                    }
                }
            }

            let Some(active_client) = session.client.as_mut() else {
                continue;
            };
            let preamble = active_client.resolve_preamble(session.preamble_sent);
            let mut unanswered = session.unanswered.get(&event.event_id).cloned();
            let mut receipt = None;
            let delivery = tokio::select! {
                biased;
                _ = cancel.cancelled() => return Ok(()),
                changed = thread_binding.changed() => {
                    if changed.is_err() {
                        return Ok(());
                    }
                    session = BindingSession::default();
                    break;
                },
                delivery = active_client.deliver_transport(
                    &event,
                    preamble.as_deref(),
                    &mut receipt,
                    unanswered.as_mut(),
                ) => delivery,
            };
            let arrived = unanswered.as_mut().and_then(|event| event.arrived.take());
            if let Some(unanswered) = unanswered {
                session.unanswered.insert(event.event_id, unanswered);
            }
            // Once transport has produced a receipt, complete its durable write
            // before observing cancellation, rebinding, retrying, or acknowledging.
            persist_attention_receipt(receipt, &event).await;
            match &delivery {
                Ok(_) => {
                    config.live.running();
                }
                Err(error) => {
                    config.live.failed(error);
                }
            }
            match delivery {
                Ok(DeliveryOutcome::Dispatched) => {
                    // A successful request is only an app-server acceptance,
                    // not proof that the recipient observed the notification.
                    if arrived.map_or(preamble.is_some(), |arrived| arrived.with_preamble) {
                        session.preamble_sent = true;
                    }
                    if acknowledge_with_retry(&resident, &event, &config.live, &cancel).await? {
                        steer_retried.remove(&event.event_id);
                        session.unanswered.remove(&event.event_id);
                    }
                    session.retry.reset();
                    if event.attention.is_some() {
                        session.attention_retry.reset();
                    }
                    break;
                }
                Ok(DeliveryOutcome::DeferredAttention) => {
                    let Some(attention) = event.attention.as_ref() else {
                        return Err(CodexQueueError::from(QueueError::new(
                            "attention delivery",
                            QueueErrorKind::NotDeferrable,
                        ))
                        .into());
                    };
                    let delay = session.attention_retry.current();
                    let (resident, token) = (&resident, &event.delivery_token);
                    let Some((deferral, uncertain)) = settle_with_retry(
                        "attention deferral",
                        &event,
                        &config.live,
                        &cancel,
                        move || resident.defer_attention(token, delay),
                    )
                    .await
                    else {
                        return Ok(());
                    };
                    match deferral {
                        Ok(()) => {}
                        Err(error) if unknown_token(&error) && uncertain => {
                            tracing::debug!(
                                event_id = %event.event_id,
                                "reconciled retained uncertain Codex attention deferral"
                            );
                        }
                        Err(error) if unknown_token(&error) => {
                            tracing::debug!(
                                event_id = %event.event_id,
                                "attention-managed Codex event was already settled while being deferred"
                            );
                            session.retry.reset();
                            session.attention_retry.reset();
                            break;
                        }
                        Err(error) => return Err(error.into()),
                    }
                    tracing::debug!(
                        event_id = %event.event_id,
                        scheduling = ?attention.delivery,
                        retry_after_ms = delay.as_millis(),
                        "deferred attention-managed Codex event while its thread is active"
                    );
                    session.attention_retry.next();
                    session.retry.reset();
                    break;
                }
                Ok(DeliveryOutcome::RejectedAttention { reason }) => {
                    let Some(attention) = event.attention.as_ref() else {
                        return Err(CodexQueueError::from(QueueError::new(
                            "attention delivery",
                            QueueErrorKind::NotDeferrable,
                        ))
                        .into());
                    };
                    let (queue, record) = (&queue, &attention.record_id);
                    let Some((invalidation, uncertain)) = settle_with_retry(
                        "attention invalidation",
                        &event,
                        &config.live,
                        &cancel,
                        move || {
                            queue.invalidate_attention(super::AttentionInvalidation::Record(record))
                        },
                    )
                    .await
                    else {
                        return Ok(());
                    };
                    let invalidated = invalidation?;
                    // The event is gone, so no acknowledgement will clear this.
                    session.unanswered.remove(&event.event_id);
                    if uncertain {
                        tracing::warn!(
                            event_id = %event.event_id,
                            record_id = %attention.record_id,
                            reason,
                            "rejected stale attention-managed Codex event; counts unavailable after uncertain persistence"
                        );
                    } else {
                        tracing::warn!(
                            event_id = %event.event_id,
                            record_id = %attention.record_id,
                            removed = invalidated.removed,
                            invalidated_leases = invalidated.invalidated_leases,
                            still_unanswered = session.unanswered.len(),
                            reason,
                            "rejected stale attention-managed Codex event before dispatch"
                        );
                    }
                    session.retry.reset();
                    session.attention_retry.reset();
                    break;
                }
                Err(error) if no_active_turn(&error) && steer_retried.insert(event.event_id) => {
                    // The turn ended just before the steer, and Codex took no
                    // input. Go round once without backoff: the top of the loop
                    // takes an expired lease back before anything is sent.
                    tracing::debug!(event_id = %event.event_id, "Codex turn ended before the steer; delivering again");
                }
                Err(error) => {
                    let class = failure_class(&error);
                    if class == FailureClass::Unknown {
                        let turn = session
                            .client
                            .as_mut()
                            .and_then(|client| client.steered_turn.take());
                        session.unanswered.insert(
                            event.event_id,
                            Unanswered {
                                turn,
                                ..Unanswered::default()
                            },
                        );
                    }
                    tracing::warn!(event_id = %event.event_id, ?class, error = %error, "failed to deliver live Codex event; retrying before later events");
                    session.client = None;
                    match wait_to_retry_or_rebind(
                        &cancel,
                        &mut thread_binding,
                        session.retry.current(),
                    )
                    .await
                    {
                        RetryWait::Elapsed => session.retry.next(),
                        RetryWait::BindingChanged => {
                            session = BindingSession::default();
                            break;
                        }
                        RetryWait::Stopped => return Ok(()),
                    }
                }
            }
        }
    }
}

/// `true` when the queue confirmed the acknowledgement, so the event is gone.
async fn acknowledge_with_retry(
    resident: &CodexResidentHandle,
    event: &LeasedEvent,
    live: &LiveDelivery,
    cancel: &CancellationToken,
) -> Result<bool, CodexDeliveryError> {
    let token = &event.delivery_token;
    let Some((acknowledgement, _)) =
        settle_with_retry("acknowledgement", event, live, cancel, move || {
            resident.acknowledge(token)
        })
        .await
    else {
        return Ok(false);
    };
    match acknowledgement {
        Ok(()) => Ok(true),
        Err(error) if unknown_token(&error) => {
            // The durable event may already have been acknowledged, or a
            // newer lease may own it. In either case this token can never
            // succeed. Return to the queue; a still-pending event will be
            // redelivered with the same clientUserMessageId.
            tracing::warn!(
                event_id = %event.event_id,
                "Codex live-delivery acknowledgement token is no longer current"
            );
            Ok(false)
        }
        Err(error) => Err(error.into()),
    }
}

/// Runs one settlement of a leased event, retrying with its own backoff while
/// the inbox write failed or its durability is unconfirmed. Returns the last
/// result and whether any attempt was uncertain, or `None` when cancelled.
async fn settle_with_retry<T, F>(
    operation: &'static str,
    event: &LeasedEvent,
    live: &LiveDelivery,
    cancel: &CancellationToken,
    mut settle: impl FnMut() -> F,
) -> Option<(Result<T, CodexQueueError>, bool)>
where
    F: Future<Output = Result<T, CodexQueueError>>,
{
    let mut backoff = Backoff::default();
    let mut uncertain = false;
    loop {
        let result = settle().await;
        match &result {
            Err(error) if storage_io(error) || storage_uncertain(error) => {
                uncertain |= storage_uncertain(error);
                live.failed(error);
                tracing::warn!(event_id = %event.event_id, operation, %error, "retrying Codex inbox settlement after persistence failure");
                wait_to_retry(cancel, backoff.current()).await;
                if cancel.is_cancelled() {
                    return None;
                }
                backoff.next();
            }
            // Even a refused settlement shows that the inbox answers again.
            Ok(_) | Err(_) => {
                live.running();
                return Some((result, uncertain));
            }
        }
    }
}

fn unknown_token(error: &CodexQueueError) -> bool {
    matches!(
        &error.kind,
        CodexQueueErrorKind::Durable(QueueError {
            kind: QueueErrorKind::UnknownDeliveryToken,
            ..
        })
    )
}

fn storage_uncertain(error: &CodexQueueError) -> bool {
    matches!(&error.kind, CodexQueueErrorKind::Durable(error) if error.kind.durability_uncertain())
}

fn storage_io(error: &CodexQueueError) -> bool {
    matches!(
        &error.kind,
        CodexQueueErrorKind::Durable(QueueError {
            kind: QueueErrorKind::Io(_),
            ..
        })
    )
}

async fn wait_to_retry(cancel: &CancellationToken, delay: Duration) {
    tokio::select! {
        biased;
        _ = cancel.cancelled() => {},
        _ = tokio::time::sleep(delay) => {},
    }
}

enum RetryWait {
    Elapsed,
    BindingChanged,
    Stopped,
}

async fn wait_to_retry_or_rebind(
    cancel: &CancellationToken,
    thread_binding: &mut tokio::sync::watch::Receiver<Option<EndpointId>>,
    delay: Duration,
) -> RetryWait {
    tokio::select! {
        biased;
        _ = cancel.cancelled() => RetryWait::Stopped,
        changed = thread_binding.changed() => {
            if changed.is_ok() {
                RetryWait::BindingChanged
            } else {
                RetryWait::Stopped
            }
        },
        _ = tokio::time::sleep(delay) => RetryWait::Elapsed,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        codex::{
            AttentionDelivery, AttentionScheduling, ConsumerId, DeliveryToken, PersistFailure,
        },
        config::PreambleMode,
        delivery::ProviderEventKey,
    };
    use futures_util::future::BoxFuture;
    use std::sync::{
        Arc, Mutex as StdMutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    };
    use tempfile::TempDir;
    use tokio::{net::UnixListener, sync::mpsc};
    use tokio_tungstenite::accept_async;

    fn thread_channel(
        thread: Option<CodexThreadId>,
    ) -> (
        tokio::sync::watch::Sender<Option<EndpointId>>,
        tokio::sync::watch::Receiver<Option<EndpointId>>,
    ) {
        tokio::sync::watch::channel(thread.map(|thread| EndpointId::new(thread.as_str()).unwrap()))
    }

    #[tokio::test]
    async fn historical_inbox_does_not_block_new_live_delivery() {
        use std::{
            io::Write as _,
            os::unix::fs::{
                DirBuilderExt as _, MetadataExt as _, OpenOptionsExt as _, PermissionsExt as _,
            },
        };

        let dir = TempDir::new().unwrap();
        let state_path = Utf8PathBuf::from_path_buf(dir.path().join("state")).unwrap();
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&state_path)
            .unwrap();
        // SAFETY: geteuid has no arguments or memory-safety preconditions.
        let owner = unsafe { libc::geteuid() };
        let state_metadata = std::fs::symlink_metadata(&state_path).unwrap();
        assert!(state_metadata.is_dir());
        assert!(!state_metadata.file_type().is_symlink());
        assert_eq!(state_metadata.uid(), owner);
        assert_eq!(state_metadata.mode() & 0o7777, 0o700);

        let snapshot_path = state_path.join("codex-inbox.json");
        let historical_bytes =
            include_bytes!("../../tests/fixtures/codex-inbox/v0.48.0-two-pending.json");
        let mut snapshot = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .custom_flags(libc::O_NOFOLLOW)
            .mode(0o644)
            .open(&snapshot_path)
            .unwrap();
        // This descriptor owns only the new synthetic file inside our private fixture.
        snapshot
            .set_permissions(std::fs::Permissions::from_mode(0o644))
            .unwrap();
        snapshot.write_all(historical_bytes).unwrap();
        snapshot.flush().unwrap();
        let legacy_metadata = snapshot.metadata().unwrap();
        assert!(legacy_metadata.is_file());
        assert_eq!(legacy_metadata.uid(), owner);
        assert_eq!(legacy_metadata.nlink(), 1);
        assert_eq!(legacy_metadata.mode() & 0o7777, 0o644);
        let legacy_identity = (legacy_metadata.dev(), legacy_metadata.ino());
        drop(snapshot);
        assert_eq!(std::fs::read(&snapshot_path).unwrap(), historical_bytes);
        let socket_path = Utf8PathBuf::from_path_buf(dir.path().join("app-server.sock")).unwrap();
        let listener = UnixListener::bind(socket_path.as_std_path()).unwrap();
        let (started_tx, mut started_rx) = mpsc::unbounded_channel();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut websocket = accept_async(stream).await.unwrap();
            while let Some(message) = websocket.next().await {
                let Ok(Message::Text(text)) = message else {
                    break;
                };
                let request: Value = serde_json::from_str(&text).unwrap();
                let Some(id) = request.get("id").and_then(Value::as_u64) else {
                    continue;
                };
                let result = if request["method"] == "thread/read" {
                    json!({ "thread": { "status": { "type": "idle" } } })
                } else {
                    json!({})
                };
                if request["method"] == "turn/start" {
                    started_tx.send(request.clone()).unwrap();
                }
                websocket
                    .send(Message::Text(
                        json!({ "id": id, "result": result }).to_string(),
                    ))
                    .await
                    .unwrap();
            }
        });

        let queue = CodexEventQueue::load(
            &state_path,
            crate::codex::LegacyDiscordScope::new(crate::core::ModuleInstanceId::new(
                crate::core::ProviderId::new("discord").unwrap(),
                crate::core::ModuleSlotId::new("primary").unwrap(),
            )),
        )
        .unwrap();
        let upgraded_metadata = std::fs::symlink_metadata(&snapshot_path).unwrap();
        assert!(upgraded_metadata.is_file());
        assert!(!upgraded_metadata.file_type().is_symlink());
        assert_eq!(upgraded_metadata.uid(), owner);
        assert_eq!(upgraded_metadata.nlink(), 1);
        assert_eq!(upgraded_metadata.mode() & 0o7777, 0o600);
        assert_eq!(
            (upgraded_metadata.dev(), upgraded_metadata.ino()),
            legacy_identity
        );
        assert_eq!(std::fs::read(&snapshot_path).unwrap(), historical_bytes);
        assert_eq!(queue.status().await.queued, 2);
        let thread = CodexThreadId::parse("thread-after-upgrade").unwrap();
        let queue_resident = queue.binding_controller();
        queue_resident
            .bind_live_thread(Some(thread.clone()))
            .await
            .unwrap();
        let cancel = CancellationToken::new();
        let (_binding_tx, binding_rx) = thread_channel(Some(thread));
        let worker = tokio::spawn(run_delivery_worker(
            queue.clone(),
            test_delivery_config(socket_path, Duration::from_secs(1)),
            binding_rx,
            cancel.clone(),
        ));
        tokio::time::timeout(Duration::from_secs(5), async {
            while queue.status().await.primary_consumer.is_none() {
                assert!(
                    !worker.is_finished(),
                    "live worker exited during registration"
                );
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("live worker must register with an old inbox present");

        let receipt = queue
            .enqueue_live(
                json!({ "params": { "content": "new live event", "meta": { "message_id": "4103" } } }),
                ProviderEventKey::teams("tenant".parse().unwrap(), "bot".parse().unwrap(), "conversation".parse().unwrap(), "activity-4103".parse().unwrap()),
            )
            .await
            .unwrap();
        assert!(matches!(receipt, crate::delivery::Admission::Committed));
        let request = tokio::time::timeout(Duration::from_secs(5), started_rx.recv())
            .await
            .expect("old inbox must not stall new live delivery")
            .expect("mock server must receive new live event");
        assert_eq!(request["params"]["clientUserMessageId"], "dione-2");
        assert!(
            request["params"]["input"]
                .to_string()
                .contains("new live event")
        );
        tokio::time::timeout(Duration::from_secs(5), async {
            while queue.status().await.queued != 2 {
                assert!(
                    !worker.is_finished(),
                    "live worker exited before acknowledgement"
                );
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("new event must be acknowledged while old entries remain");
        cancel.cancel();
        tokio::time::timeout(Duration::from_secs(5), worker)
            .await
            .expect("live worker must stop after cancellation")
            .unwrap()
            .unwrap();
        server.abort();

        drop(queue_resident);
        drop(queue);
        let reopened = CodexEventQueue::load(
            &state_path,
            crate::codex::LegacyDiscordScope::new(crate::core::ModuleInstanceId::new(
                crate::core::ProviderId::new("discord").unwrap(),
                crate::core::ModuleSlotId::new("primary").unwrap(),
            )),
        )
        .unwrap();
        assert_eq!(reopened.status().await.queued, 2);
        let persisted: Value =
            serde_json::from_slice(&std::fs::read(state_path.join("codex-inbox.json")).unwrap())
                .unwrap();
        for (index, message_id, content) in [
            (0, "4101", "prior release first"),
            (1, "4102", "prior release second"),
        ] {
            assert_eq!(
                persisted["entries"][index]["payload"]["params"]["meta"]["message_id"],
                message_id
            );
            assert_eq!(
                persisted["entries"][index]["payload"]["params"]["content"],
                content
            );
        }
    }

    #[tokio::test]
    async fn live_worker_waits_for_pending_sync_at_registration() {
        let dir = TempDir::new().unwrap();
        let state_path = Utf8PathBuf::from_path_buf(dir.path().join("state")).unwrap();
        let socket_path = Utf8PathBuf::from_path_buf(dir.path().join("app-server.sock")).unwrap();
        let queue = CodexEventQueue::load(
            &state_path,
            crate::codex::LegacyDiscordScope::new(crate::core::ModuleInstanceId::new(
                crate::core::ProviderId::new("discord").unwrap(),
                crate::core::ModuleSlotId::new("primary").unwrap(),
            )),
        )
        .unwrap();
        let thread_id = CodexThreadId::parse("thread-startup-recovery").unwrap();
        let queue_resident = queue.binding_controller();
        queue_resident
            .bind_live_thread(Some(thread_id.clone()))
            .await
            .unwrap();
        queue
            .test_set_persist_failure(Some(PersistFailure::AfterRename))
            .await;
        assert!(matches!(
            queue
                .enqueue(managed_notification("201", "pending-sync"))
                .await,
            Err(CodexQueueError {
                kind: CodexQueueErrorKind::Durable(QueueError {
                    kind: QueueErrorKind::DurabilityUncertain(_) | QueueErrorKind::PriorSync(_),
                    ..
                })
            })
        ));

        let cancel = CancellationToken::new();
        let (_binding_tx, binding_rx) = thread_channel(Some(thread_id));
        let mut worker = tokio::spawn(run_delivery_worker_with_lease(
            queue.clone(),
            test_delivery_config(socket_path, Duration::from_secs(1)),
            binding_rx,
            cancel.clone(),
            Duration::from_secs(30),
        ));
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut worker)
                .await
                .is_err(),
            "pending directory sync must keep the live worker retrying"
        );
        queue.test_set_persist_failure(None).await;
        tokio::time::timeout(Duration::from_secs(3), async {
            while queue.status().await.primary_consumer.is_none() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("live worker should register after directory sync recovery");
        cancel.cancel();
        worker.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn live_worker_retries_defer_after_real_pending_sync() {
        let dir = TempDir::new().unwrap();
        let state_path = Utf8PathBuf::from_path_buf(dir.path().join("state")).unwrap();
        let socket_path = Utf8PathBuf::from_path_buf(dir.path().join("app-server.sock")).unwrap();
        let listener = UnixListener::bind(socket_path.as_std_path()).unwrap();
        let queue = CodexEventQueue::load(
            &state_path,
            crate::codex::LegacyDiscordScope::new(crate::core::ModuleInstanceId::new(
                crate::core::ProviderId::new("discord").unwrap(),
                crate::core::ModuleSlotId::new("primary").unwrap(),
            )),
        )
        .unwrap();
        let thread_id = CodexThreadId::parse("thread-defer-recovery").unwrap();
        let queue_resident = queue.binding_controller();
        queue_resident
            .bind_live_thread(Some(thread_id.clone()))
            .await
            .unwrap();
        let server_queue = queue.clone();
        let (injected_tx, mut injected_rx) = mpsc::channel(1);
        let (dispatched_tx, mut dispatched_rx) = mpsc::channel(1);
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut websocket = accept_async(stream).await.unwrap();
            let mut first_read = true;
            while let Some(message) = websocket.next().await {
                let Ok(Message::Text(text)) = message else {
                    continue;
                };
                let request: Value = serde_json::from_str(&text).unwrap();
                let Some(id) = request.get("id").and_then(Value::as_u64) else {
                    continue;
                };
                let result = match request["method"].as_str().unwrap() {
                    "thread/read" if first_read => {
                        first_read = false;
                        server_queue
                            .test_set_persist_failure(Some(PersistFailure::AfterRename))
                            .await;
                        assert!(matches!(
                            server_queue
                                .enqueue(json!({
                                    "method": "notifications/claude/channel",
                                    "params": { "content": "second", "meta": { "message_id": "202" } }
                                }))
                                .await,
                            Err(CodexQueueError { kind: CodexQueueErrorKind::Durable(QueueError { kind: QueueErrorKind::DurabilityUncertain(_) | QueueErrorKind::PriorSync(_), .. }) })
                        ));
                        injected_tx.send(()).await.unwrap();
                        json!({ "thread": { "status": { "type": "active" } } })
                    }
                    "thread/read" => json!({ "thread": { "status": { "type": "idle" } } }),
                    "turn/start" => {
                        let first_deferred = server_queue
                            .test_snapshot()
                            .await
                            .entries
                            .front()
                            .is_some_and(|event| event.deferred_until.is_some());
                        dispatched_tx.send(first_deferred).await.unwrap();
                        json!({})
                    }
                    _ => json!({}),
                };
                if websocket
                    .send(Message::Text(
                        json!({ "id": id, "result": result }).to_string(),
                    ))
                    .await
                    .is_err()
                {
                    break;
                }
            }
        });

        let cancel = CancellationToken::new();
        let (_binding_tx, binding_rx) = thread_channel(Some(thread_id));
        let mut worker = tokio::spawn(run_delivery_worker_with_lease(
            queue.clone(),
            test_delivery_config(socket_path, Duration::from_secs(1)),
            binding_rx,
            cancel.clone(),
            Duration::from_secs(30),
        ));
        tokio::time::timeout(Duration::from_secs(2), async {
            while queue.status().await.primary_consumer.is_none() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        queue
            .enqueue(managed_notification("201", "record-held"))
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(3), injected_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut worker)
                .await
                .is_err(),
            "defer on a pending sync must not terminate live delivery"
        );
        queue.test_set_persist_failure(None).await;
        assert!(
            tokio::time::timeout(Duration::from_secs(5), dispatched_rx.recv())
                .await
                .unwrap()
                .unwrap(),
            "later dispatch must follow durable deferral of the first event"
        );
        cancel.cancel();
        worker.await.unwrap().unwrap();
        server.abort();
    }

    // The worker's settlement backoff doubles on each failed retry while the
    // test is still observing the first deferral. On a real clock a slow
    // observer lets it grow past the bound below. Paused, the clock moves only
    // when every task is idle, so the observer always runs before the retry.
    #[tokio::test(start_paused = true)]
    async fn uncertain_deferral_keeps_attention_backoff_after_token_reconciliation() {
        let dir = TempDir::new().unwrap();
        let state_path = Utf8PathBuf::from_path_buf(dir.path().join("state")).unwrap();
        let socket_path = Utf8PathBuf::from_path_buf(dir.path().join("app-server.sock")).unwrap();
        let listener = UnixListener::bind(socket_path.as_std_path()).unwrap();
        let queue = CodexEventQueue::load(
            &state_path,
            crate::codex::LegacyDiscordScope::new(crate::core::ModuleInstanceId::new(
                crate::core::ProviderId::new("discord").unwrap(),
                crate::core::ModuleSlotId::new("primary").unwrap(),
            )),
        )
        .unwrap();
        let thread_id = CodexThreadId::parse("thread-uncertain-defer-backoff").unwrap();
        let queue_resident = queue.binding_controller();
        queue_resident
            .bind_live_thread(Some(thread_id.clone()))
            .await
            .unwrap();
        let server_queue = queue.clone();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut websocket = accept_async(stream).await.unwrap();
            let mut first_read = true;
            while let Some(message) = websocket.next().await {
                let Ok(Message::Text(text)) = message else {
                    continue;
                };
                let request: Value = serde_json::from_str(&text).unwrap();
                let Some(id) = request.get("id").and_then(Value::as_u64) else {
                    continue;
                };
                if request["method"] == "thread/read" && first_read {
                    first_read = false;
                    server_queue
                        .test_set_persist_failure(Some(PersistFailure::AfterRename))
                        .await;
                }
                let result = if request["method"] == "thread/read" {
                    json!({ "thread": { "status": { "type": "active" } } })
                } else {
                    json!({})
                };
                if websocket
                    .send(Message::Text(
                        json!({ "id": id, "result": result }).to_string(),
                    ))
                    .await
                    .is_err()
                {
                    break;
                }
            }
        });
        let cancel = CancellationToken::new();
        let (_binding_tx, binding_rx) = thread_channel(Some(thread_id));
        let worker = tokio::spawn(run_delivery_worker_with_lease(
            queue.clone(),
            test_delivery_config(socket_path, Duration::from_secs(1)),
            binding_rx,
            cancel.clone(),
            Duration::from_secs(30),
        ));
        tokio::time::timeout(Duration::from_secs(2), async {
            while queue.status().await.primary_consumer.is_none() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        let first_now = chrono::Utc::now();
        queue.test_set_now(first_now);
        queue
            .enqueue(managed_notification("301", "record-backoff"))
            .await
            .unwrap();
        let first_deadline = tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let (inbox, directory_sync_pending, _) = queue.test_state().await;
                let deadline = inbox.entries.front().and_then(|event| event.deferred_until);
                let pending = directory_sync_pending;
                drop(inbox);
                if let (Some(deadline), true) = (deadline, pending) {
                    break deadline;
                }
                assert!(!worker.is_finished(), "live worker stopped during deferral");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("first deferral is visibly committed but not confirmed durable");
        assert_eq!(first_deadline - first_now, chrono::Duration::seconds(1));
        queue.test_set_now(first_deadline);
        queue.test_set_persist_failure(None).await;
        let second_remaining = tokio::time::timeout(Duration::from_secs(6), async {
            loop {
                let (inbox, _, _) = queue.test_state().await;
                let deadline = inbox.entries.front().and_then(|event| event.deferred_until);
                drop(inbox);
                if let Some(deadline) = deadline.filter(|deadline| *deadline > first_deadline) {
                    break deadline - first_deadline;
                }
                assert!(
                    !worker.is_finished(),
                    "live worker stopped before second deferral"
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("same event is deferred again after uncertainty recovery");
        assert_eq!(
            second_remaining,
            chrono::Duration::seconds(2),
            "second committed deferral should retain exponential backoff"
        );
        cancel.cancel();
        worker.await.unwrap().unwrap();
        server.abort();
    }

    #[tokio::test]
    async fn live_worker_retries_invalidation_after_real_pending_sync() {
        let dir = TempDir::new().unwrap();
        let state_path = Utf8PathBuf::from_path_buf(dir.path().join("state")).unwrap();
        let socket_path = Utf8PathBuf::from_path_buf(dir.path().join("app-server.sock")).unwrap();
        let listener = UnixListener::bind(socket_path.as_std_path()).unwrap();
        let queue = CodexEventQueue::load(
            &state_path,
            crate::codex::LegacyDiscordScope::new(crate::core::ModuleInstanceId::new(
                crate::core::ProviderId::new("discord").unwrap(),
                crate::core::ModuleSlotId::new("primary").unwrap(),
            )),
        )
        .unwrap();
        let thread_id = CodexThreadId::parse("thread-invalidate-recovery").unwrap();
        let queue_resident = queue.binding_controller();
        queue_resident
            .bind_live_thread(Some(thread_id.clone()))
            .await
            .unwrap();
        let server_queue = queue.clone();
        let (injected_tx, mut injected_rx) = mpsc::channel(1);
        let (dispatched_tx, mut dispatched_rx) = mpsc::channel(1);
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut websocket = accept_async(stream).await.unwrap();
            let mut first_read = true;
            while let Some(message) = websocket.next().await {
                let Ok(Message::Text(text)) = message else {
                    continue;
                };
                let request: Value = serde_json::from_str(&text).unwrap();
                let Some(id) = request.get("id").and_then(Value::as_u64) else {
                    continue;
                };
                let result = match request["method"].as_str().unwrap() {
                    "thread/read" if first_read => {
                        first_read = false;
                        server_queue
                            .test_set_persist_failure(Some(PersistFailure::AfterRename))
                            .await;
                        assert!(matches!(
                            server_queue
                                .enqueue(json!({
                                    "method": "notifications/claude/channel",
                                    "params": { "content": "second", "meta": { "message_id": "202" } }
                                }))
                                .await,
                            Err(CodexQueueError { kind: CodexQueueErrorKind::Durable(QueueError { kind: QueueErrorKind::DurabilityUncertain(_) | QueueErrorKind::PriorSync(_), .. }) })
                        ));
                        injected_tx.send(()).await.unwrap();
                        json!({ "thread": { "status": { "type": "idle" } } })
                    }
                    "thread/read" => json!({ "thread": { "status": { "type": "idle" } } }),
                    "turn/start" => {
                        let first_invalidated = !server_queue
                            .test_snapshot()
                            .await
                            .entries
                            .iter()
                            .any(|event| {
                                event
                                    .payload
                                    .scheduling()
                                    .as_ref()
                                    .is_some_and(|attention| {
                                        attention.record_id.as_str() == "record-held"
                                    })
                            });
                        dispatched_tx.send(first_invalidated).await.unwrap();
                        json!({})
                    }
                    _ => json!({}),
                };
                if websocket
                    .send(Message::Text(
                        json!({ "id": id, "result": result }).to_string(),
                    ))
                    .await
                    .is_err()
                {
                    break;
                }
            }
        });

        let mut config = test_delivery_config(socket_path, Duration::from_secs(1));
        config.attention_guard = Some(Arc::new(TestGuard {
            calls: Arc::new(AtomicUsize::new(0)),
            rejection: Some(AttentionGuardFailure::Invalidated),
            receipts: Arc::new(StdMutex::new(Vec::new())),
            receipt_rejection: None,
        }));
        let cancel = CancellationToken::new();
        let (_binding_tx, binding_rx) = thread_channel(Some(thread_id));
        let mut worker = tokio::spawn(run_delivery_worker_with_lease(
            queue.clone(),
            config,
            binding_rx,
            cancel.clone(),
            Duration::from_secs(30),
        ));
        tokio::time::timeout(Duration::from_secs(2), async {
            while queue.status().await.primary_consumer.is_none() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        queue
            .enqueue(managed_notification("201", "record-held"))
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(3), injected_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut worker)
                .await
                .is_err(),
            "invalidation on a pending sync must not terminate live delivery"
        );
        queue.test_set_persist_failure(None).await;
        assert!(
            tokio::time::timeout(Duration::from_secs(5), dispatched_rx.recv())
                .await
                .unwrap()
                .unwrap(),
            "later dispatch must follow invalidation of the rejected first event"
        );
        cancel.cancel();
        worker.await.unwrap().unwrap();
        server.abort();
    }

    /// Allows the first send and refuses the retry.
    #[derive(Debug)]
    struct RefusesTheRetry(AtomicUsize);

    impl AttentionDeliveryGuard for RefusesTheRetry {
        fn check(
            &self,
            _descriptor: &crate::attention::delivery::AttentionDescriptor<'_>,
        ) -> Result<(), AttentionGuardFailure> {
            match self.0.fetch_add(1, Ordering::SeqCst) {
                0 => Ok(()),
                _ => Err(AttentionGuardFailure::Invalidated),
            }
        }

        fn receipt<'a>(
            self: Arc<Self>,
            _record: &'a crate::attention::types::RecordId,
            _outcome: AttentionDeliveryReceipt,
        ) -> BoxFuture<'a, Result<(), crate::attention::delivery::AttentionReceiptError>> {
            Box::pin(async { Ok(()) })
        }
    }

    struct LogWriter(Arc<StdMutex<Vec<u8>>>);

    impl std::io::Write for LogWriter {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn an_invalidated_event_is_no_longer_unanswered() {
        let logs = Arc::new(StdMutex::new(Vec::new()));
        let writer_logs = logs.clone();
        crate::harness::test_support::ask_every_subscriber();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::WARN)
            .with_ansi(false)
            .with_writer(move || LogWriter(writer_logs.clone()))
            .finish();
        let _subscriber = tracing::subscriber::set_default(subscriber);

        let dir = TempDir::new().unwrap();
        let state_path = Utf8PathBuf::from_path_buf(dir.path().join("state")).unwrap();
        let socket_path = Utf8PathBuf::from_path_buf(dir.path().join("app-server.sock")).unwrap();
        let listener = UnixListener::bind(socket_path.as_std_path()).unwrap();
        let server = tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                let mut websocket = accept_async(stream).await.unwrap();
                while let Some(Ok(Message::Text(text))) = websocket.next().await {
                    let request: Value = serde_json::from_str(&text).unwrap();
                    let Some(id) = request.get("id").and_then(Value::as_u64) else {
                        continue;
                    };
                    let result = match request["method"].as_str().unwrap() {
                        "thread/read" => json!({ "thread": { "status": { "type": "idle" } } }),
                        "thread/turns/list" => json!({ "data": [] }),
                        // Taken, but the answer never arrives.
                        "turn/start" => break,
                        _ => json!({}),
                    };
                    websocket
                        .send(Message::Text(
                            json!({ "id": id, "result": result }).to_string(),
                        ))
                        .await
                        .unwrap();
                }
            }
        });

        let queue = CodexEventQueue::load(
            &state_path,
            crate::codex::LegacyDiscordScope::new(crate::core::ModuleInstanceId::new(
                crate::core::ProviderId::new("discord").unwrap(),
                crate::core::ModuleSlotId::new("primary").unwrap(),
            )),
        )
        .unwrap();
        let thread = CodexThreadId::parse("thread-lost-then-refused").unwrap();
        queue
            .binding_controller()
            .bind_live_thread(Some(thread.clone()))
            .await
            .unwrap();
        let mut config = test_delivery_config(socket_path, Duration::from_secs(1));
        config.attention_guard = Some(Arc::new(RefusesTheRetry(AtomicUsize::new(0))));
        let cancel = CancellationToken::new();
        let (_binding_tx, binding_rx) = thread_channel(Some(thread));
        let worker = tokio::spawn(run_delivery_worker(
            queue.clone(),
            config,
            binding_rx,
            cancel.clone(),
        ));
        tokio::time::timeout(Duration::from_secs(2), async {
            while queue.status().await.primary_consumer.is_none() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        queue
            .enqueue(managed_notification("201", "record-lost"))
            .await
            .unwrap();

        let line = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let text = String::from_utf8(logs.lock().unwrap().clone()).unwrap();
                if let Some(line) = text.lines().find(|line| line.contains("rejected stale")) {
                    break line.to_owned();
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the retry is refused");
        assert!(line.contains("still_unanswered=0"), "{line}");

        cancel.cancel();
        worker.await.unwrap().unwrap();
        server.abort();
    }

    #[tokio::test]
    async fn uncertain_live_renewal_keeps_first_event_ahead_of_second() {
        exercise_live_renewal_recovery(false).await;
    }

    #[tokio::test]
    async fn pending_sync_live_renewal_keeps_first_event_ahead_of_second() {
        exercise_live_renewal_recovery(true).await;
    }

    async fn exercise_live_renewal_recovery(prior_sync_failure: bool) {
        let dir = TempDir::new().unwrap();
        let state_path = Utf8PathBuf::from_path_buf(dir.path().join("state")).unwrap();
        let socket_path = Utf8PathBuf::from_path_buf(dir.path().join("app-server.sock")).unwrap();
        let listener = UnixListener::bind(socket_path.as_std_path()).unwrap();
        let queue = CodexEventQueue::load(
            &state_path,
            crate::codex::LegacyDiscordScope::new(crate::core::ModuleInstanceId::new(
                crate::core::ProviderId::new("discord").unwrap(),
                crate::core::ModuleSlotId::new("primary").unwrap(),
            )),
        )
        .unwrap();
        let thread_id = CodexThreadId::parse("thread-renewal-recovery").unwrap();
        let queue_resident = queue.binding_controller();
        queue_resident
            .bind_live_thread(Some(thread_id.clone()))
            .await
            .unwrap();
        let release_initialize = Arc::new(tokio::sync::Notify::new());
        let server_release = Arc::clone(&release_initialize);
        let (initialize_tx, mut initialize_rx) = mpsc::channel(1);
        let (dispatch_tx, mut dispatch_rx) = mpsc::channel(2);
        let (release_first_response, first_response_release) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut websocket = accept_async(stream).await.unwrap();
            let mut first_initialize = true;
            let mut first_response_release = Some(first_response_release);
            while let Some(message) = websocket.next().await {
                let Ok(Message::Text(text)) = message else {
                    continue;
                };
                let request: Value = serde_json::from_str(&text).unwrap();
                let Some(id) = request.get("id").and_then(Value::as_u64) else {
                    continue;
                };
                let result = match request["method"].as_str().unwrap() {
                    "initialize" if first_initialize => {
                        first_initialize = false;
                        initialize_tx.send(()).await.unwrap();
                        server_release.notified().await;
                        json!({})
                    }
                    "thread/read" => json!({ "thread": { "status": { "type": "idle" } } }),
                    "turn/start" => {
                        dispatch_tx
                            .send(
                                request["params"]["clientUserMessageId"]
                                    .as_str()
                                    .unwrap()
                                    .to_owned(),
                            )
                            .await
                            .unwrap();
                        if let Some(release) = first_response_release.take()
                            && release.await.is_err()
                        {
                            return;
                        }
                        json!({})
                    }
                    _ => json!({}),
                };
                if websocket
                    .send(Message::Text(
                        json!({ "id": id, "result": result }).to_string(),
                    ))
                    .await
                    .is_err()
                {
                    break;
                }
            }
        });

        let cancel = CancellationToken::new();
        let (_binding_tx, binding_rx) = thread_channel(Some(thread_id.clone()));
        let mut worker = tokio::spawn(run_delivery_worker_with_lease(
            queue.clone(),
            test_delivery_config(socket_path, Duration::from_secs(15)),
            binding_rx,
            cancel.clone(),
            Duration::from_secs(2),
        ));
        tokio::time::timeout(Duration::from_secs(2), async {
            while queue.status().await.primary_consumer.is_none() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        queue
            .enqueue(json!({
                "method": "notifications/claude/channel",
                "params": { "content": "first", "meta": { "message_id": "101" } }
            }))
            .await
            .unwrap();
        queue
            .enqueue(json!({
                "method": "notifications/claude/channel",
                "params": { "content": "second", "meta": { "message_id": "102" } }
            }))
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(3), initialize_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(queue.status().await.leased, 1);
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let expired = queue
                    .test_snapshot()
                    .await
                    .entries
                    .front()
                    .unwrap()
                    .lease
                    .as_ref()
                    .is_some_and(|lease| lease.expires_at <= chrono::Utc::now());
                if expired {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("first lease must expire while initialization is held");
        let original_token = queue
            .test_snapshot()
            .await
            .entries
            .front()
            .unwrap()
            .lease
            .as_ref()
            .unwrap()
            .token
            .clone();
        queue
            .test_set_persist_failure(Some(PersistFailure::AfterRename))
            .await;
        let attempts_before = if prior_sync_failure {
            assert!(matches!(
                queue_resident.bind_live_thread(Some(thread_id)).await,
                Err(CodexQueueError {
                    kind: CodexQueueErrorKind::Durable(QueueError {
                        kind: QueueErrorKind::DurabilityUncertain(_) | QueueErrorKind::PriorSync(_),
                        ..
                    })
                })
            ));
            Some(queue.test_directory_sync_attempts().await)
        } else {
            None
        };
        release_initialize.notify_one();
        if let Some(attempts_before) = attempts_before {
            tokio::time::timeout(Duration::from_secs(3), async {
                while queue.test_directory_sync_attempts().await <= attempts_before {
                    assert!(!worker.is_finished(), "renewal must retry a pending sync");
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("renewal reaches the pending-sync barrier");
            assert!(
                tokio::time::timeout(Duration::from_millis(50), &mut worker)
                    .await
                    .is_err(),
                "pending sync must not stop live delivery"
            );
            queue.test_set_persist_failure(None).await;
        }
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let (inbox, directory_sync_pending, _) = queue.test_state().await;
                let first = inbox.entries.front().unwrap();
                assert_eq!(first.id.get(), 0, "renewal must retain the first event");
                let renewed = (if prior_sync_failure {
                    !directory_sync_pending
                } else {
                    directory_sync_pending
                }) && first
                    .lease
                    .as_ref()
                    .is_some_and(|lease| lease.token != original_token);
                drop(inbox);
                if renewed {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("first lease should renew without letting the second event pass");
        queue.test_set_persist_failure(None).await;
        release_first_response.send(()).unwrap();
        let first_dispatch = tokio::time::timeout(Duration::from_secs(5), dispatch_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            first_dispatch, "dione-0",
            "renewal must not let second pass first"
        );
        let second_dispatch = tokio::time::timeout(Duration::from_secs(5), dispatch_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(second_dispatch, "dione-1");
        cancel.cancel();
        worker.await.unwrap().unwrap();
        server.abort();
    }

    fn publish(
        mode: PreambleMode,
        template: &str,
    ) -> (
        tokio::sync::watch::Sender<Arc<crate::config::LoadedConfig>>,
        tokio::sync::watch::Receiver<Arc<crate::config::LoadedConfig>>,
    ) {
        tokio::sync::watch::channel(crate::config::test_preamble_config(mode, template))
    }

    struct RefusedSteer {
        /// The thread's status on every read after the first.
        reread: &'static str,
        rejection: &'static str,
        later_steer_ok: bool,
        /// Lets the first event's lease expire during the first steer, then
        /// has another consumer poll, which clears it.
        lose_lease: bool,
        earlier_held: bool,
    }

    /// Runs the delivery worker over two queued events against an app-server
    /// that starts active and refuses the first steer. Returns the first
    /// `sends` steers and turn starts, each with its time and the number of the
    /// connection it came on. A delivery that backs off reconnects.
    ///
    /// With `lose_lease` the queue reads a test clock, so that only the test
    /// decides when a lease or a hold has run out.
    async fn refused_steer_sends(
        case: RefusedSteer,
        sends: usize,
    ) -> Vec<(Value, tokio::time::Instant, usize)> {
        let dir = TempDir::new().unwrap();
        let state_path = Utf8PathBuf::from_path_buf(dir.path().join("state")).unwrap();
        let socket_path = Utf8PathBuf::from_path_buf(dir.path().join("app-server.sock")).unwrap();
        let listener = UnixListener::bind(socket_path.as_std_path()).unwrap();
        let queue = CodexEventQueue::load(
            &state_path,
            crate::codex::LegacyDiscordScope::new(crate::core::ModuleInstanceId::new(
                crate::core::ProviderId::new("discord").unwrap(),
                crate::core::ModuleSlotId::new("primary").unwrap(),
            )),
        )
        .unwrap();
        let thread_id = CodexThreadId::parse("thread-ended-turn").unwrap();
        queue
            .binding_controller()
            .bind_live_thread(Some(thread_id.clone()))
            .await
            .unwrap();
        let release = Arc::new(tokio::sync::Notify::new());
        let server_release = Arc::clone(&release);
        if !case.lose_lease {
            release.notify_one();
        }
        let (sent_tx, mut sent) = mpsc::unbounded_channel();
        let RefusedSteer {
            reread,
            rejection,
            later_steer_ok,
            lose_lease,
            earlier_held,
        } = case;
        let server = tokio::spawn(async move {
            let (mut reads, mut steers, mut connection) = (0, 0, 0);
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                let mut websocket = accept_async(stream).await.unwrap();
                connection += 1;
                while let Some(Ok(message)) = websocket.next().await {
                    let Message::Text(text) = message else {
                        continue;
                    };
                    let request: Value = serde_json::from_str(&text).unwrap();
                    let Some(id) = request.get("id").and_then(Value::as_u64) else {
                        continue;
                    };
                    let turn = if reads == 1 {
                        "turn-ended"
                    } else {
                        "turn-next"
                    };
                    let response = match request["method"].as_str().unwrap() {
                        "thread/read" => {
                            reads += 1;
                            let status = if reads == 1 || (earlier_held && [2, 4].contains(&reads))
                            {
                                "active"
                            } else {
                                reread
                            };
                            json!({ "id": id, "result": { "thread": { "status": { "type": status } } } })
                        }
                        "thread/turns/list" => json!({
                            "id": id,
                            "result": { "data": [{ "id": turn, "status": "inProgress" }] }
                        }),
                        "turn/start" => {
                            sent_tx
                                .send((request.clone(), tokio::time::Instant::now(), connection))
                                .unwrap();
                            json!({ "id": id, "result": {} })
                        }
                        "turn/steer" => {
                            steers += 1;
                            sent_tx
                                .send((request.clone(), tokio::time::Instant::now(), connection))
                                .unwrap();
                            if steers == 1 {
                                server_release.notified().await;
                            }
                            if steers > 1 && later_steer_ok {
                                json!({ "id": id, "result": {} })
                            } else {
                                json!({ "id": id, "error": { "code": -32600, "message": rejection } })
                            }
                        }
                        _ => json!({ "id": id, "result": {} }),
                    };
                    if websocket
                        .send(Message::Text(response.to_string()))
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
            }
        });

        let cancel = CancellationToken::new();
        let (_binding_tx, binding_rx) = thread_channel(Some(thread_id));
        let lease = if lose_lease {
            // Long enough that a slow runner sends before it runs out.
            Duration::from_secs(3)
        } else {
            Duration::from_secs(30)
        };
        let worker = tokio::spawn(run_delivery_worker_with_lease(
            queue.clone(),
            test_delivery_config(socket_path, Duration::from_secs(15)),
            binding_rx,
            cancel.clone(),
            lease,
        ));
        tokio::time::timeout(Duration::from_secs(2), async {
            while queue.status().await.primary_consumer.is_none() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        let start = chrono::Utc::now();
        if lose_lease {
            queue.test_set_now(start);
        }
        if earlier_held {
            // Admitted first, but due only after the next one is leased.
            queue
                .enqueue_live_after(
                    json!({
                        "method": "notifications/claude/channel",
                        "params": { "content": "100", "meta": { "message_id": "100" } }
                    }),
                    ProviderEventKey::teams(
                        "tenant".parse().unwrap(),
                        "bot".parse().unwrap(),
                        "conversation".parse().unwrap(),
                        "held".parse().unwrap(),
                    ),
                    Some(start + chrono::Duration::milliseconds(500)),
                )
                .await
                .unwrap();
        }
        let ids: &[&str] = if earlier_held {
            &["102"]
        } else {
            &["101", "102"]
        };
        for message_id in ids {
            queue
                .enqueue(json!({
                    "method": "notifications/claude/channel",
                    "params": { "content": message_id, "meta": { "message_id": message_id } }
                }))
                .await
                .unwrap();
        }
        let mut seen = Vec::new();
        while seen.len() < sends {
            seen.push(
                tokio::time::timeout(Duration::from_secs(10), sent.recv())
                    .await
                    .expect("timed out waiting for a send")
                    .unwrap(),
            );
            if lose_lease && seen.len() == 1 {
                // The worker checks its lease against real time, so wait for
                // that, then let the queue see it gone and the held one due.
                // Later leases are far enough ahead not to run out.
                tokio::time::sleep(lease + Duration::from_millis(100)).await;
                queue.test_set_now(start + chrono::Duration::seconds(60));
                let other = queue
                    .register_consumer("other".to_owned(), Duration::from_secs(60), false, false)
                    .await
                    .unwrap()
                    .consumer_id;
                let polled = queue
                    .next_event(&other, Duration::ZERO, Duration::from_secs(1))
                    .await
                    .unwrap();
                assert!(polled.is_none());
                assert!(
                    queue
                        .test_snapshot()
                        .await
                        .entries
                        .iter()
                        .all(|entry| entry.lease.is_none())
                );
                release.notify_one();
            }
        }
        cancel.cancel();
        worker.await.unwrap().unwrap();
        server.abort();
        seen
    }

    fn sent_ids(seen: &[(Value, tokio::time::Instant, usize)]) -> Vec<(&str, &str)> {
        seen.iter()
            .map(|(request, _, _)| {
                (
                    request["method"].as_str().unwrap(),
                    request["params"]["clientUserMessageId"].as_str().unwrap(),
                )
            })
            .collect()
    }

    const NO_ACTIVE_TURN: &str = "no active turn to steer";

    #[tokio::test]
    async fn steer_retry_takes_a_lost_lease_back_so_the_event_is_sent_once() {
        let case = RefusedSteer {
            reread: "idle",
            rejection: NO_ACTIVE_TURN,
            later_steer_ok: false,
            lose_lease: true,
            earlier_held: false,
        };
        // Without the lease taken back, the third entry repeats dione-0.
        let seen = refused_steer_sends(case, 3).await;
        assert_eq!(
            sent_ids(&seen),
            [
                ("turn/steer", "dione-0"),
                ("turn/start", "dione-0"),
                ("turn/start", "dione-1"),
            ]
        );
    }

    #[tokio::test]
    async fn steer_retry_stays_with_its_event_while_another_is_selected() {
        let case = RefusedSteer {
            reread: "idle",
            rejection: NO_ACTIVE_TURN,
            later_steer_ok: false,
            lose_lease: true,
            earlier_held: true,
        };
        // A's lease expires during its first steer, and B, now due, goes first.
        let seen = refused_steer_sends(case, 5).await;
        assert_eq!(
            sent_ids(&seen),
            [
                ("turn/steer", "dione-1"),
                ("turn/steer", "dione-0"),
                ("turn/start", "dione-0"),
                ("turn/steer", "dione-1"),
                ("turn/start", "dione-1"),
            ]
        );
        // B's first refusal is retried on the same connection; A's second one
        // waits and reconnects.
        assert_eq!(seen[2].2, seen[1].2);
        assert_ne!(seen[4].2, seen[3].2);
    }

    #[tokio::test]
    async fn steer_with_no_active_turn_is_retried_once_without_backoff() {
        let retried = |reread, rejection, later_steer_ok| RefusedSteer {
            reread,
            rejection,
            later_steer_ok,
            lose_lease: false,
            earlier_held: false,
        };
        let backoff = Duration::from_millis(900);

        // A new turn is active: steer it, with the same id and input.
        let seen = refused_steer_sends(retried("active", NO_ACTIVE_TURN, true), 2).await;
        assert_eq!(seen[1].2, seen[0].2, "retried without backing off");
        let (first, second) = (&seen[0].0["params"], &seen[1].0["params"]);
        assert_eq!(second["expectedTurnId"], "turn-next");
        assert_eq!(second["clientUserMessageId"], first["clientUserMessageId"]);
        assert_eq!(second["input"], first["input"]);

        // A second refusal is left to the retry delay.
        let seen = refused_steer_sends(retried("active", NO_ACTIVE_TURN, false), 3).await;
        assert_eq!(seen[1].2, seen[0].2);
        assert!(seen[2].1 - seen[1].1 >= backoff);

        // Only that exact refusal proves that Codex took nothing.
        let seen = refused_steer_sends(retried("active", "unrelated rejection", true), 2).await;
        assert!(seen[1].1 - seen[0].1 >= backoff);
    }

    fn test_delivery_config(socket_path: Utf8PathBuf, timeout: Duration) -> CodexDeliveryConfig {
        CodexDeliveryConfig {
            legacy_scope: crate::codex::LegacyDiscordScope::new(
                crate::core::ModuleInstanceId::new(
                    crate::core::ProviderId::new("discord").unwrap(),
                    crate::core::ModuleSlotId::new("primary").unwrap(),
                ),
            ),
            socket_path,
            request_timeout: timeout,
            published: publish(PreambleMode::Always, "test preamble").1,
            attention_guard: None,
            live: LiveDelivery::default(),
        }
    }

    #[derive(Debug, Default)]
    struct SettlementGate {
        reached: tokio::sync::Notify,
        release: tokio::sync::Notify,
    }

    impl AttentionDeliveryGuard for SettlementGate {
        fn check(
            &self,
            _: &crate::attention::delivery::AttentionDescriptor<'_>,
        ) -> Result<(), AttentionGuardFailure> {
            Ok(())
        }

        fn receipt<'a>(
            self: Arc<Self>,
            _: &'a crate::attention::types::RecordId,
            _: AttentionDeliveryReceipt,
        ) -> BoxFuture<'a, Result<(), crate::attention::delivery::AttentionReceiptError>> {
            Box::pin(async move {
                self.reached.notify_one();
                self.release.notified().await;
                Ok(())
            })
        }
    }

    #[tokio::test]
    async fn binding_changed_during_receipt_settlement_reconnects_before_next_delivery() {
        let directory = TempDir::new().unwrap();
        let root = Utf8PathBuf::from_path_buf(directory.path().to_owned()).unwrap();
        let socket_path = root.join("app.sock");
        let listener = UnixListener::bind(&socket_path).unwrap();
        let (requests, mut received) = mpsc::unbounded_channel();
        let server = tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                let mut socket = accept_async(stream).await.unwrap();
                while let Some(Ok(Message::Text(text))) = socket.next().await {
                    let request: Value = serde_json::from_str(&text).unwrap();
                    let Some(id) = request.get("id") else {
                        continue;
                    };
                    let result = if request["method"] == "thread/read" {
                        json!({"thread":{"status":{"type":"idle"},"turns":[]}})
                    } else {
                        json!({})
                    };
                    if request["method"] == "initialize" || request["method"] == "turn/start" {
                        requests.send(request.clone()).unwrap();
                    }
                    if socket
                        .send(Message::Text(json!({"id":id,"result":result}).to_string()))
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
            }
        });
        let mut config = test_delivery_config(socket_path, Duration::from_secs(5));
        config.published = publish(PreambleMode::First, "binding preamble").1;
        let gate = Arc::new(SettlementGate::default());
        config.attention_guard = Some(gate.clone());
        let queue = CodexEventQueue::open(&root, config.legacy_scope.clone())
            .await
            .unwrap();
        let first = CodexThreadId::parse("first-thread").unwrap();
        let (binding, watched) = thread_channel(None);
        let queue_resident = queue.binding_controller();
        queue_resident
            .bind_live_thread_and_publish(Some(first), &binding)
            .await
            .unwrap();
        let cancel = CancellationToken::new();
        let worker = tokio::spawn(run_delivery_worker(
            queue.clone(),
            config,
            watched,
            cancel.clone(),
        ));
        tokio::time::timeout(Duration::from_secs(5), async {
            while queue.status().await.primary_consumer.is_none() {
                assert!(!worker.is_finished());
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        queue
            .enqueue(managed_notification("201", "settlement-gate"))
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), gate.reached.notified())
            .await
            .unwrap();
        assert_eq!(received.recv().await.unwrap()["method"], "initialize");
        let first_request = received.recv().await.unwrap();
        assert_eq!(first_request["params"]["threadId"], "first-thread");
        assert!(first_request.to_string().contains("binding preamble"));
        queue_resident
            .bind_live_thread_and_publish(
                Some(CodexThreadId::parse("second-thread").unwrap()),
                &binding,
            )
            .await
            .unwrap();
        queue
            .enqueue(json!({"params":{"content":"after settlement rebind"}}))
            .await
            .unwrap();
        gate.release.notify_one();
        let next = tokio::time::timeout(Duration::from_secs(5), received.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            next["method"], "initialize",
            "rebind during settlement must discard the old client"
        );
        let delivered = tokio::time::timeout(Duration::from_secs(5), received.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(delivered["method"], "turn/start");
        assert_eq!(delivered["params"]["threadId"], "second-thread");
        assert!(delivered.to_string().contains("after settlement rebind"));
        assert!(delivered.to_string().contains("binding preamble"));
        tokio::time::timeout(Duration::from_secs(5), async {
            while queue.status().await.queued != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        cancel.cancel();
        worker.await.unwrap().unwrap();
        server.abort();
    }

    #[derive(Debug)]
    struct TestGuard {
        calls: Arc<AtomicUsize>,
        rejection: Option<AttentionGuardFailure>,
        receipts: Arc<StdMutex<Vec<AttentionDeliveryReceipt>>>,
        receipt_rejection: Option<&'static str>,
    }

    impl AttentionDeliveryGuard for TestGuard {
        fn check(
            &self,
            _descriptor: &crate::attention::delivery::AttentionDescriptor<'_>,
        ) -> Result<(), AttentionGuardFailure> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            match self.rejection {
                Some(reason) => Err(reason),
                None => Ok(()),
            }
        }

        fn receipt<'a>(
            self: Arc<Self>,
            record: &'a crate::attention::types::RecordId,
            outcome: AttentionDeliveryReceipt,
        ) -> BoxFuture<'a, Result<(), crate::attention::delivery::AttentionReceiptError>> {
            Box::pin(async move {
                self.receipts.lock().unwrap().push(outcome);
                match self.receipt_rejection {
                    Some(reason) => Err(crate::attention::delivery::AttentionReceiptError::store(record.clone(), crate::attention::store_access::AttentionStoreAccessError {
                        kind: crate::attention::store_access::AttentionStoreAccessErrorKind::Operation(crate::attention::store::StoreError::Invalid(reason)),
                    })),
                    None => Ok(()),
                }
            })
        }
    }

    fn managed_test_event(delivery: AttentionDelivery, record_id: &str) -> LeasedEvent {
        let mut event = test_event();
        let delivery_marker = match delivery {
            AttentionDelivery::Prompt => "prompt",
            AttentionDelivery::NextTurn => "next_turn",
        };
        event.event["params"]["meta"] = json!({
            "chat_id": "123", "message_id": "101", "user_id": "456",
            "attention_delivery": delivery_marker,
            "attention_record": record_id,
        });
        event.attention = Some(AttentionScheduling {
            delivery,
            record_id: crate::attention::types::RecordId::new(record_id).unwrap(),
        });
        event
    }

    fn managed_notification(message_id: &str, record_id: &str) -> Value {
        json!({
            "method": "notifications/claude/channel",
            "params": {
                "content": format!("managed {record_id}"),
                "meta": {
                    "message_id": message_id, "chat_id": "123", "user_id": "456",
                    "attention_delivery": "next_turn",
                    "attention_record": record_id,
                }
            }
        })
    }

    fn rejected_error(
        method: &'static str,
        code: i64,
        message: impl Into<String>,
    ) -> CodexDeliveryError {
        rejected(method, &json!({ "code": code, "message": message.into() }))
    }

    #[test]
    fn only_an_input_refusal_is_permanent_and_only_a_lost_send_is_unknown() {
        let too_large = |method, code| {
            rejected(
                method,
                &json!({
                    "code": code,
                    "message": "Input exceeds the maximum length",
                    "data": { "input_error_code": "input_too_large" }
                }),
            )
        };
        let lost = |method| CodexDeliveryError::from(CodexDeliveryErrorKind::Timeout { method });
        for (error, class) in [
            (too_large("turn/start", -32602), FailureClass::AlwaysRefused),
            (too_large("turn/steer", -32602), FailureClass::AlwaysRefused),
            (too_large("turn/start", -32600), FailureClass::ForNow),
            (
                rejected_error("turn/start", -32602, "bad params"),
                FailureClass::ForNow,
            ),
            (
                rejected_error("turn/start", -32600, "thread not found"),
                FailureClass::ForNow,
            ),
            (lost("turn/start"), FailureClass::Unknown),
            (lost("turn/steer"), FailureClass::Unknown),
            (lost("thread/read"), FailureClass::ForNow),
        ] {
            assert_eq!(failure_class(&error), class, "{error}");
        }
    }

    #[test]
    fn finds_in_progress_turn() {
        let turns = json!({
            "data": [{ "id": "live", "status": "inProgress" }]
        });
        assert_eq!(active_turn_id(&turns).unwrap(), "live");
    }

    #[test]
    fn refuses_active_thread_without_turn_id() {
        let turns = json!({ "data": [{ "id": "done", "status": "completed" }] });
        assert!(matches!(
            active_turn_id(&turns),
            Err(CodexDeliveryError {
                kind: CodexDeliveryErrorKind::ActiveTurnUnknown
            })
        ));
    }

    #[test]
    fn refuses_incoherent_multi_turn_bounded_response() {
        let turns = json!({
            "data": [
                { "id": "newest", "status": "inProgress" },
                { "id": "unexpected", "status": "completed" }
            ]
        });
        assert!(matches!(
            active_turn_id(&turns),
            Err(CodexDeliveryError {
                kind: CodexDeliveryErrorKind::ActiveTurnUnknown
            })
        ));
    }

    #[test]
    fn stale_turn_mismatch_discriminator_fails_closed() {
        let canonical = rejected_error(
            "turn/steer",
            -32600,
            "expected active turn id `turn-stale` but found `turn-current`",
        );
        assert_eq!(
            stale_turn_mismatch(&canonical, "turn-stale").as_deref(),
            Some("turn-current")
        );

        let near_misses = [
            rejected_error(
                "turn/steer",
                -32602,
                "expected active turn id `turn-stale` but found `turn-current`",
            ),
            rejected_error(
                "turn/start",
                -32600,
                "expected active turn id `turn-stale` but found `turn-current`",
            ),
            rejected_error("turn/steer", -32600, "no active turn to steer"),
            rejected_error(
                "turn/steer",
                -32600,
                "expected active turn id `turn-stale` but found `turn-current",
            ),
            rejected_error(
                "turn/steer",
                -32600,
                "expected active turn id `turn-other` but found `turn-current`",
            ),
            rejected_error(
                "turn/steer",
                -32600,
                "expected active turn id `turn-stale` but found ``",
            ),
            rejected_error(
                "turn/steer",
                -32600,
                "expected active turn id `turn-stale` but found `turn-stale`",
            ),
            rejected_error("turn/steer", -32600, "unrelated rejection"),
            CodexDeliveryError::from(CodexDeliveryErrorKind::Rejected {
                method: "turn/steer",
                message: "not JSON".to_owned(),
                code: None,
                rpc_message: None,
                input_error_code: None,
            }),
        ];
        for error in near_misses {
            assert_eq!(stale_turn_mismatch(&error, "turn-stale"), None);
        }
    }

    #[test]
    fn websocket_limits_are_bounded_above_tungstenite_frame_default() {
        let config = websocket_config();
        assert_eq!(config.max_message_size, Some(MAX_WEBSOCKET_MESSAGE_SIZE));
        assert_eq!(config.max_frame_size, Some(MAX_WEBSOCKET_MESSAGE_SIZE));
        assert_eq!(
            config.max_write_buffer_size,
            MAX_WEBSOCKET_MESSAGE_SIZE + 128 * 1024
        );
        const { assert!(MAX_WEBSOCKET_MESSAGE_SIZE > 16 * 1024 * 1024) };
    }

    #[tokio::test]
    async fn times_out_stalled_websocket_handshake() {
        let dir = TempDir::new().unwrap();
        let socket_path = Utf8PathBuf::from_path_buf(dir.path().join("app-server.sock")).unwrap();
        let listener = UnixListener::bind(socket_path.as_std_path()).unwrap();
        let server = tokio::spawn(async move {
            let (_stream, _) = listener.accept().await.unwrap();
            std::future::pending::<()>().await;
        });
        let config = test_delivery_config(socket_path.clone(), Duration::from_millis(100));

        let error = match AppServerClient::connect(
            config,
            CodexThreadId::parse("thread-stalled-handshake").unwrap(),
        )
        .await
        {
            Ok(_) => panic!("stalled handshake unexpectedly succeeded"),
            Err(error) => error,
        };
        assert!(matches!(
            error.kind,
            CodexDeliveryErrorKind::HandshakeTimeout { path } if path == socket_path
        ));
        server.abort();
    }

    #[tokio::test]
    async fn times_out_when_upgraded_peer_stops_reading() {
        const OUTGOING_SIZE: usize = 8 * 1024 * 1024;

        let dir = TempDir::new().unwrap();
        let socket_path = Utf8PathBuf::from_path_buf(dir.path().join("app-server.sock")).unwrap();
        let listener = UnixListener::bind(socket_path.as_std_path()).unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut websocket = accept_async(stream).await.unwrap();
            while let Some(message) = websocket.next().await {
                let Message::Text(text) = message.unwrap() else {
                    continue;
                };
                let request: Value = serde_json::from_str(&text).unwrap();
                if request["method"] == "initialized" {
                    std::future::pending::<()>().await;
                }
                let Some(id) = request.get("id").and_then(Value::as_u64) else {
                    continue;
                };
                websocket
                    .send(Message::Text(json!({ "id": id, "result": {} }).to_string()))
                    .await
                    .unwrap();
            }
        });
        let config = test_delivery_config(socket_path, Duration::from_secs(5));
        let mut client = AppServerClient::connect(
            config,
            CodexThreadId::parse("thread-stalled-write").unwrap(),
        )
        .await
        .unwrap();
        client.config.request_timeout = Duration::from_millis(100);

        let error = client
            .send(
                "stalled/write",
                json!({ "payload": "x".repeat(OUTGOING_SIZE) }),
            )
            .await
            .unwrap_err();
        assert!(matches!(
            error.kind,
            CodexDeliveryErrorKind::Timeout {
                method: "stalled/write"
            }
        ));
        server.abort();
    }

    #[tokio::test]
    async fn accepts_single_frame_larger_than_tungstenite_default() {
        const PAYLOAD_SIZE: usize = 16 * 1024 * 1024 + 1;

        let dir = TempDir::new().unwrap();
        let socket_path = Utf8PathBuf::from_path_buf(dir.path().join("app-server.sock")).unwrap();
        let listener = UnixListener::bind(socket_path.as_std_path()).unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut websocket = accept_async(stream).await.unwrap();
            while let Some(message) = websocket.next().await {
                let Message::Text(text) = message.unwrap() else {
                    continue;
                };
                let request: Value = serde_json::from_str(&text).unwrap();
                if request["method"] == "initialized" {
                    break;
                }
                let Some(id) = request.get("id").and_then(Value::as_u64) else {
                    continue;
                };
                let result = if request["method"] == "initialize" {
                    json!({ "payload": "x".repeat(PAYLOAD_SIZE) })
                } else {
                    json!({})
                };
                websocket
                    .send(Message::Text(
                        json!({ "id": id, "result": result }).to_string(),
                    ))
                    .await
                    .unwrap();
            }
        });
        let config = test_delivery_config(socket_path, Duration::from_secs(5));

        AppServerClient::connect(config, CodexThreadId::parse("thread-large").unwrap())
            .await
            .unwrap();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn delivers_over_unix_websocket_and_starts_idle_turn() {
        let dir = TempDir::new().unwrap();
        let socket_path = Utf8PathBuf::from_path_buf(dir.path().join("app-server.sock")).unwrap();
        let listener = UnixListener::bind(socket_path.as_std_path()).unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut websocket = accept_async(stream).await.unwrap();
            let mut received = Vec::new();
            while let Some(message) = websocket.next().await {
                let Message::Text(text) = message.unwrap() else {
                    continue;
                };
                let request: Value = serde_json::from_str(&text).unwrap();
                received.push(request.clone());
                let Some(id) = request.get("id").and_then(Value::as_u64) else {
                    continue;
                };
                let result = if request["method"] == "thread/read" {
                    json!({ "thread": { "status": { "type": "idle" }, "turns": [] } })
                } else {
                    json!({})
                };
                websocket
                    .send(Message::Text(
                        json!({ "id": id, "result": result }).to_string(),
                    ))
                    .await
                    .unwrap();
                if request["method"] == "turn/start" {
                    return received;
                }
            }
            received
        });
        let config = test_delivery_config(socket_path, Duration::from_secs(1));
        let event = LeasedEvent {
            event_id: crate::codex::EventId::new(7),
            delivery_token: DeliveryToken::parse("token-7").unwrap(),
            lease_expires_at: chrono::Utc::now(),
            consumer_id: ConsumerId::parse("consumer-7").unwrap(),
            event: json!({ "params": { "content": "ping" } }),
            attention: None,
        };

        let mut client =
            AppServerClient::connect(config, CodexThreadId::parse("thread-123").unwrap())
                .await
                .unwrap();
        client.deliver(&event, None).await.unwrap();

        let received = server.await.unwrap();
        let methods: Vec<_> = received
            .iter()
            .filter_map(|request| request.get("method").and_then(Value::as_str))
            .collect();
        assert_eq!(
            methods,
            ["initialize", "initialized", "thread/read", "turn/start"]
        );
        assert_eq!(
            received[0]["params"]["capabilities"]["experimentalApi"],
            true
        );
        assert_eq!(received[2]["params"]["includeTurns"], false);
        assert_eq!(received[3]["params"]["threadId"], "thread-123");
        assert_eq!(received[3]["params"]["clientUserMessageId"], "dione-7");
    }

    #[tokio::test]
    async fn active_delivery_lists_only_newest_turn_without_items_and_steers_it() {
        let dir = TempDir::new().unwrap();
        let socket_path = Utf8PathBuf::from_path_buf(dir.path().join("app-server.sock")).unwrap();
        let listener = UnixListener::bind(socket_path.as_std_path()).unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut websocket = accept_async(stream).await.unwrap();
            let mut received = Vec::new();
            while let Some(message) = websocket.next().await {
                let Message::Text(text) = message.unwrap() else {
                    continue;
                };
                let request: Value = serde_json::from_str(&text).unwrap();
                received.push(request.clone());
                let Some(id) = request.get("id").and_then(Value::as_u64) else {
                    continue;
                };
                let result = match request["method"].as_str().unwrap() {
                    "thread/read" => {
                        json!({ "thread": { "status": { "type": "active" } } })
                    }
                    "thread/turns/list" => json!({
                        "data": [{ "id": "turn-live", "status": "inProgress" }],
                        "nextCursor": "older",
                        "backwardsCursor": null
                    }),
                    _ => json!({}),
                };
                websocket
                    .send(Message::Text(
                        json!({ "id": id, "result": result }).to_string(),
                    ))
                    .await
                    .unwrap();
                if request["method"] == "turn/steer" {
                    return received;
                }
            }
            received
        });
        let config = test_delivery_config(socket_path, Duration::from_secs(1));
        let mut client =
            AppServerClient::connect(config, CodexThreadId::parse("thread-active").unwrap())
                .await
                .unwrap();

        client.deliver(&test_event(), None).await.unwrap();

        let received = server.await.unwrap();
        let methods: Vec<_> = received
            .iter()
            .filter_map(|request| request.get("method").and_then(Value::as_str))
            .collect();
        assert_eq!(
            methods,
            [
                "initialize",
                "initialized",
                "thread/read",
                "thread/turns/list",
                "turn/steer"
            ]
        );
        assert_eq!(
            received[3]["params"],
            json!({
                "threadId": "thread-active",
                "limit": 1,
                "sortDirection": "desc",
                "itemsView": "notLoaded"
            })
        );
        assert_eq!(received[4]["params"]["expectedTurnId"], "turn-live");
    }

    #[tokio::test]
    async fn active_attention_delivery_defers_without_turn_mutation() {
        let dir = TempDir::new().unwrap();
        let socket_path = Utf8PathBuf::from_path_buf(dir.path().join("app-server.sock")).unwrap();
        let listener = UnixListener::bind(socket_path.as_std_path()).unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut websocket = accept_async(stream).await.unwrap();
            let mut methods = Vec::new();
            while let Some(message) = websocket.next().await {
                let text = match message.unwrap() {
                    Message::Text(text) => text,
                    Message::Close(_) => break,
                    _ => continue,
                };
                let request: Value = serde_json::from_str(&text).unwrap();
                methods.push(request["method"].as_str().unwrap().to_owned());
                let Some(id) = request.get("id").and_then(Value::as_u64) else {
                    continue;
                };
                let result = if request["method"] == "thread/read" {
                    json!({ "thread": { "status": { "type": "active" } } })
                } else {
                    json!({})
                };
                websocket
                    .send(Message::Text(
                        json!({ "id": id, "result": result }).to_string(),
                    ))
                    .await
                    .unwrap();
            }
            methods
        });
        let config = test_delivery_config(socket_path, Duration::from_secs(1));
        let mut client = AppServerClient::connect(
            config,
            CodexThreadId::parse("thread-managed-active").unwrap(),
        )
        .await
        .unwrap();

        let outcome = client
            .deliver(
                &managed_test_event(AttentionDelivery::Prompt, "record-active"),
                None,
            )
            .await
            .unwrap();
        assert_eq!(outcome, DeliveryOutcome::DeferredAttention);
        client.stream.close(None).await.unwrap();
        drop(client);
        assert_eq!(
            server.await.unwrap(),
            ["initialize", "initialized", "thread/read"]
        );
    }

    #[tokio::test]
    async fn idle_attention_delivery_checks_guard_then_starts_turn() {
        let dir = TempDir::new().unwrap();
        let socket_path = Utf8PathBuf::from_path_buf(dir.path().join("app-server.sock")).unwrap();
        let listener = UnixListener::bind(socket_path.as_std_path()).unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut websocket = accept_async(stream).await.unwrap();
            let mut received = Vec::new();
            while let Some(message) = websocket.next().await {
                let Message::Text(text) = message.unwrap() else {
                    continue;
                };
                let request: Value = serde_json::from_str(&text).unwrap();
                received.push(request.clone());
                let Some(id) = request.get("id").and_then(Value::as_u64) else {
                    continue;
                };
                let result = if request["method"] == "thread/read" {
                    json!({ "thread": { "status": { "type": "idle" } } })
                } else {
                    json!({})
                };
                websocket
                    .send(Message::Text(
                        json!({ "id": id, "result": result }).to_string(),
                    ))
                    .await
                    .unwrap();
                if request["method"] == "turn/start" {
                    return received;
                }
            }
            received
        });
        let calls = Arc::new(AtomicUsize::new(0));
        let receipts = Arc::new(StdMutex::new(Vec::new()));
        let mut config = test_delivery_config(socket_path, Duration::from_secs(1));
        config.attention_guard = Some(Arc::new(TestGuard {
            calls: calls.clone(),
            rejection: None,
            receipts: receipts.clone(),
            receipt_rejection: Some("metadata store unavailable"),
        }));
        let mut client =
            AppServerClient::connect(config, CodexThreadId::parse("thread-managed-idle").unwrap())
                .await
                .unwrap();

        let outcome = client
            .deliver(
                &managed_test_event(AttentionDelivery::NextTurn, "record-idle"),
                None,
            )
            .await
            .unwrap();
        assert_eq!(outcome, DeliveryOutcome::Dispatched);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            *receipts.lock().unwrap(),
            [AttentionDeliveryReceipt::Accepted]
        );
        let received = server.await.unwrap();
        assert_eq!(received[3]["method"], "turn/start");
    }

    #[tokio::test]
    async fn managed_turn_identity_survives_reconstructed_queue_event_ids() {
        let dir = TempDir::new().unwrap();
        let socket_path = Utf8PathBuf::from_path_buf(dir.path().join("app-server.sock")).unwrap();
        let listener = UnixListener::bind(socket_path.as_std_path()).unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut websocket = accept_async(stream).await.unwrap();
            let mut client_message_ids = Vec::new();
            while let Some(message) = websocket.next().await {
                let Message::Text(text) = message.unwrap() else {
                    continue;
                };
                let request: Value = serde_json::from_str(&text).unwrap();
                let Some(id) = request.get("id").and_then(Value::as_u64) else {
                    continue;
                };
                let method = request["method"].as_str().unwrap();
                let result = if method == "thread/read" {
                    json!({ "thread": { "status": { "type": "idle" } } })
                } else {
                    json!({})
                };
                if method == "turn/start" {
                    client_message_ids.push(
                        request["params"]["clientUserMessageId"]
                            .as_str()
                            .unwrap()
                            .to_owned(),
                    );
                }
                websocket
                    .send(Message::Text(
                        json!({ "id": id, "result": result }).to_string(),
                    ))
                    .await
                    .unwrap();
                if client_message_ids.len() == 3 {
                    return client_message_ids;
                }
            }
            client_message_ids
        });
        let mut config = test_delivery_config(socket_path, Duration::from_secs(1));
        config.attention_guard = Some(Arc::new(TestGuard {
            calls: Arc::new(AtomicUsize::new(0)),
            rejection: None,
            receipts: Arc::new(StdMutex::new(Vec::new())),
            receipt_rejection: None,
        }));
        let mut client = AppServerClient::connect(
            config,
            CodexThreadId::parse("thread-managed-identity").unwrap(),
        )
        .await
        .unwrap();
        let mut first = managed_test_event(AttentionDelivery::NextTurn, "stable-record");
        first.event_id = crate::codex::EventId::new(4);
        let mut reconstructed = managed_test_event(AttentionDelivery::NextTurn, "stable-record");
        reconstructed.event_id = crate::codex::EventId::new(40);
        let mut distinct = managed_test_event(AttentionDelivery::NextTurn, "distinct-record");
        distinct.event_id = crate::codex::EventId::new(41);

        for event in [&first, &reconstructed, &distinct] {
            assert_eq!(
                client.deliver(event, None).await.unwrap(),
                DeliveryOutcome::Dispatched
            );
        }

        let client_message_ids = server.await.unwrap();
        assert_eq!(client_message_ids.len(), 3);
        assert_eq!(client_message_ids[0], client_message_ids[1]);
        assert_ne!(client_message_ids[1], client_message_ids[2]);
    }

    #[tokio::test]
    async fn lost_turn_start_response_reports_uncertain_receipt() {
        let dir = TempDir::new().unwrap();
        let socket_path = Utf8PathBuf::from_path_buf(dir.path().join("app-server.sock")).unwrap();
        let listener = UnixListener::bind(socket_path.as_std_path()).unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut websocket = accept_async(stream).await.unwrap();
            while let Some(message) = websocket.next().await {
                let Message::Text(text) = message.unwrap() else {
                    continue;
                };
                let request: Value = serde_json::from_str(&text).unwrap();
                let Some(id) = request.get("id").and_then(Value::as_u64) else {
                    continue;
                };
                if request["method"] == "turn/start" {
                    // The request reached Codex, but its response is lost.
                    return;
                }
                let result = if request["method"] == "thread/read" {
                    json!({ "thread": { "status": { "type": "idle" } } })
                } else {
                    json!({})
                };
                websocket
                    .send(Message::Text(
                        json!({ "id": id, "result": result }).to_string(),
                    ))
                    .await
                    .unwrap();
            }
        });
        let calls = Arc::new(AtomicUsize::new(0));
        let receipts = Arc::new(StdMutex::new(Vec::new()));
        let mut config = test_delivery_config(socket_path, Duration::from_secs(1));
        config.attention_guard = Some(Arc::new(TestGuard {
            calls: calls.clone(),
            rejection: None,
            receipts: receipts.clone(),
            receipt_rejection: None,
        }));
        let mut client = AppServerClient::connect(
            config,
            CodexThreadId::parse("thread-managed-uncertain").unwrap(),
        )
        .await
        .unwrap();

        assert!(
            client
                .deliver(
                    &managed_test_event(AttentionDelivery::Prompt, "record-uncertain"),
                    None,
                )
                .await
                .is_err()
        );
        server.await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            *receipts.lock().unwrap(),
            [AttentionDeliveryReceipt::Uncertain]
        );
    }

    #[tokio::test]
    async fn explicit_turn_start_rejection_is_not_an_uncertain_receipt() {
        let dir = TempDir::new().unwrap();
        let socket_path = Utf8PathBuf::from_path_buf(dir.path().join("app-server.sock")).unwrap();
        let listener = UnixListener::bind(socket_path.as_std_path()).unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut websocket = accept_async(stream).await.unwrap();
            while let Some(message) = websocket.next().await {
                let Message::Text(text) = message.unwrap() else {
                    continue;
                };
                let request: Value = serde_json::from_str(&text).unwrap();
                let Some(id) = request.get("id").and_then(Value::as_u64) else {
                    continue;
                };
                if request["method"] == "turn/start" {
                    websocket
                        .send(Message::Text(
                            json!({
                                "id": id,
                                "error": { "code": -32000, "message": "turn refused" }
                            })
                            .to_string(),
                        ))
                        .await
                        .unwrap();
                    return;
                }
                let result = if request["method"] == "thread/read" {
                    json!({ "thread": { "status": { "type": "idle" } } })
                } else {
                    json!({})
                };
                websocket
                    .send(Message::Text(
                        json!({ "id": id, "result": result }).to_string(),
                    ))
                    .await
                    .unwrap();
            }
        });
        let calls = Arc::new(AtomicUsize::new(0));
        let receipts = Arc::new(StdMutex::new(Vec::new()));
        let mut config = test_delivery_config(socket_path, Duration::from_secs(1));
        config.attention_guard = Some(Arc::new(TestGuard {
            calls: calls.clone(),
            rejection: None,
            receipts: receipts.clone(),
            receipt_rejection: None,
        }));
        let mut client = AppServerClient::connect(
            config,
            CodexThreadId::parse("thread-managed-rejected").unwrap(),
        )
        .await
        .unwrap();

        let error = client
            .deliver(
                &managed_test_event(AttentionDelivery::Prompt, "record-rejected"),
                None,
            )
            .await
            .unwrap_err();
        assert!(matches!(
            error.kind,
            CodexDeliveryErrorKind::Rejected { .. }
        ));
        server.await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(receipts.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn stale_attention_guard_rejects_before_idle_dispatch() {
        let dir = TempDir::new().unwrap();
        let socket_path = Utf8PathBuf::from_path_buf(dir.path().join("app-server.sock")).unwrap();
        let listener = UnixListener::bind(socket_path.as_std_path()).unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut websocket = accept_async(stream).await.unwrap();
            let mut methods = Vec::new();
            while let Some(message) = websocket.next().await {
                let text = match message.unwrap() {
                    Message::Text(text) => text,
                    Message::Close(_) => break,
                    _ => continue,
                };
                let request: Value = serde_json::from_str(&text).unwrap();
                methods.push(request["method"].as_str().unwrap().to_owned());
                let Some(id) = request.get("id").and_then(Value::as_u64) else {
                    continue;
                };
                let result = if request["method"] == "thread/read" {
                    json!({ "thread": { "status": { "type": "idle" } } })
                } else {
                    json!({})
                };
                websocket
                    .send(Message::Text(
                        json!({ "id": id, "result": result }).to_string(),
                    ))
                    .await
                    .unwrap();
            }
            methods
        });
        let calls = Arc::new(AtomicUsize::new(0));
        let receipts = Arc::new(StdMutex::new(Vec::new()));
        let mut config = test_delivery_config(socket_path, Duration::from_secs(1));
        config.attention_guard = Some(Arc::new(TestGuard {
            calls: calls.clone(),
            rejection: Some(AttentionGuardFailure::Invalidated),
            receipts: receipts.clone(),
            receipt_rejection: None,
        }));
        let mut client = AppServerClient::connect(
            config,
            CodexThreadId::parse("thread-managed-stale").unwrap(),
        )
        .await
        .unwrap();

        let outcome = client
            .deliver(
                &managed_test_event(AttentionDelivery::Prompt, "record-stale"),
                None,
            )
            .await
            .unwrap();
        assert!(matches!(outcome, DeliveryOutcome::RejectedAttention { .. }));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(receipts.lock().unwrap().is_empty());
        client.stream.close(None).await.unwrap();
        drop(client);
        assert_eq!(
            server.await.unwrap(),
            ["initialize", "initialized", "thread/read"]
        );
    }

    #[tokio::test]
    async fn stale_active_turn_retries_once_with_server_reported_turn() {
        let dir = TempDir::new().unwrap();
        let socket_path = Utf8PathBuf::from_path_buf(dir.path().join("app-server.sock")).unwrap();
        let listener = UnixListener::bind(socket_path.as_std_path()).unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut websocket = accept_async(stream).await.unwrap();
            let mut steer_requests = Vec::new();
            while let Some(message) = websocket.next().await {
                let Message::Text(text) = message.unwrap() else {
                    continue;
                };
                let request: Value = serde_json::from_str(&text).unwrap();
                let Some(id) = request.get("id").and_then(Value::as_u64) else {
                    continue;
                };
                let response = match request["method"].as_str().unwrap() {
                    "thread/read" => {
                        json!({ "id": id, "result": { "thread": { "status": { "type": "active" } } } })
                    }
                    "thread/turns/list" => json!({
                        "id": id,
                        "result": {
                            "data": [{ "id": "turn-stale", "status": "inProgress" }]
                        }
                    }),
                    "turn/steer" => {
                        steer_requests.push(request.clone());
                        if steer_requests.len() == 1 {
                            json!({
                                "id": id,
                                "error": {
                                    "code": -32600,
                                    "message": "expected active turn id `turn-stale` but found `turn-current`"
                                }
                            })
                        } else {
                            json!({ "id": id, "result": {} })
                        }
                    }
                    _ => json!({ "id": id, "result": {} }),
                };
                websocket
                    .send(Message::Text(response.to_string()))
                    .await
                    .unwrap();
                if steer_requests.len() == 2 {
                    return steer_requests;
                }
            }
            steer_requests
        });
        let config = test_delivery_config(socket_path, Duration::from_secs(1));
        let mut client =
            AppServerClient::connect(config, CodexThreadId::parse("thread-stale-turn").unwrap())
                .await
                .unwrap();

        client.deliver(&test_event(), None).await.unwrap();

        let steer_requests = tokio::time::timeout(Duration::from_secs(1), server)
            .await
            .expect("timed out waiting for stale-turn retry")
            .unwrap();
        assert_eq!(steer_requests.len(), 2);
        assert_eq!(steer_requests[0]["params"]["expectedTurnId"], "turn-stale");
        assert_eq!(
            steer_requests[1]["params"]["expectedTurnId"],
            "turn-current"
        );
        let expected_input = event_input(&test_event(), None);
        for request in &steer_requests {
            assert_eq!(request["params"]["clientUserMessageId"], "dione-99");
            assert_eq!(request["params"]["input"], expected_input);
        }
    }

    #[tokio::test]
    async fn second_stale_turn_mismatch_fails_closed_after_one_retry() {
        let dir = TempDir::new().unwrap();
        let socket_path = Utf8PathBuf::from_path_buf(dir.path().join("app-server.sock")).unwrap();
        let listener = UnixListener::bind(socket_path.as_std_path()).unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut websocket = accept_async(stream).await.unwrap();
            let mut steer_requests = Vec::new();
            while let Some(message) = websocket.next().await {
                let Message::Text(text) = message.unwrap() else {
                    continue;
                };
                let request: Value = serde_json::from_str(&text).unwrap();
                let Some(id) = request.get("id").and_then(Value::as_u64) else {
                    continue;
                };
                let response = match request["method"].as_str().unwrap() {
                    "thread/read" => {
                        json!({ "id": id, "result": { "thread": { "status": { "type": "active" } } } })
                    }
                    "thread/turns/list" => json!({
                        "id": id,
                        "result": {
                            "data": [{ "id": "turn-stale", "status": "inProgress" }]
                        }
                    }),
                    "turn/steer" => {
                        steer_requests.push(request.clone());
                        let (expected, current) = if steer_requests.len() == 1 {
                            ("turn-stale", "turn-current")
                        } else {
                            ("turn-current", "turn-newer")
                        };
                        json!({
                            "id": id,
                            "error": {
                                "code": -32600,
                                "message": format!(
                                    "expected active turn id `{expected}` but found `{current}`"
                                )
                            }
                        })
                    }
                    _ => json!({ "id": id, "result": {} }),
                };
                websocket
                    .send(Message::Text(response.to_string()))
                    .await
                    .unwrap();
                if steer_requests.len() == 2 {
                    return steer_requests;
                }
            }
            steer_requests
        });
        let config = test_delivery_config(socket_path, Duration::from_secs(1));
        let mut client = AppServerClient::connect(
            config,
            CodexThreadId::parse("thread-second-stale-turn").unwrap(),
        )
        .await
        .unwrap();

        let error = client.deliver(&test_event(), None).await.unwrap_err();

        assert!(matches!(
            error.kind,
            CodexDeliveryErrorKind::Rejected {
                method: "turn/steer",
                ..
            }
        ));
        let steer_requests = tokio::time::timeout(Duration::from_secs(1), server)
            .await
            .expect("timed out waiting for bounded stale-turn retry")
            .unwrap();
        assert_eq!(steer_requests.len(), 2);
        assert_eq!(steer_requests[0]["params"]["expectedTurnId"], "turn-stale");
        assert_eq!(
            steer_requests[1]["params"]["expectedTurnId"],
            "turn-current"
        );
    }

    #[tokio::test]
    async fn incoherent_bounded_state_fails_closed_before_turn_mutation() {
        enum ExpectedError {
            ActiveTurnUnknown,
            UnsupportedThreadStatus(&'static str),
        }

        let cases = [
            (
                "missing status",
                json!({ "thread": {} }),
                None,
                ExpectedError::UnsupportedThreadStatus("missing"),
            ),
            (
                "unsupported status",
                json!({ "thread": { "status": { "type": "notLoaded" } } }),
                None,
                ExpectedError::UnsupportedThreadStatus("notLoaded"),
            ),
            (
                "active empty turn list",
                json!({ "thread": { "status": { "type": "active" } } }),
                Some(json!({ "data": [] })),
                ExpectedError::ActiveTurnUnknown,
            ),
            (
                "active malformed turn list",
                json!({ "thread": { "status": { "type": "active" } } }),
                Some(json!({ "data": [{ "status": "inProgress" }] })),
                ExpectedError::ActiveTurnUnknown,
            ),
        ];

        for (name, thread_result, turns_result, expected_error) in cases {
            let dir = TempDir::new().unwrap();
            let socket_path =
                Utf8PathBuf::from_path_buf(dir.path().join("app-server.sock")).unwrap();
            let listener = UnixListener::bind(socket_path.as_std_path()).unwrap();
            let expects_turn_list = turns_result.is_some();
            let server = tokio::spawn(async move {
                let (stream, _) = listener.accept().await.unwrap();
                let mut websocket = accept_async(stream).await.unwrap();
                let mut received = Vec::new();
                while let Some(message) = websocket.next().await {
                    let Message::Text(text) = message.unwrap() else {
                        continue;
                    };
                    let request: Value = serde_json::from_str(&text).unwrap();
                    let method = request["method"].as_str().unwrap().to_owned();
                    received.push(method.clone());
                    let Some(id) = request.get("id").and_then(Value::as_u64) else {
                        continue;
                    };
                    let result = match method.as_str() {
                        "thread/read" => thread_result.clone(),
                        "thread/turns/list" => turns_result.clone().unwrap(),
                        _ => json!({}),
                    };
                    websocket
                        .send(Message::Text(
                            json!({ "id": id, "result": result }).to_string(),
                        ))
                        .await
                        .unwrap();
                    let terminal_method = if expects_turn_list {
                        "thread/turns/list"
                    } else {
                        "thread/read"
                    };
                    if method == terminal_method {
                        return received;
                    }
                }
                received
            });
            let config = test_delivery_config(socket_path, Duration::from_secs(1));
            let mut client =
                AppServerClient::connect(config, CodexThreadId::parse("thread-invalid").unwrap())
                    .await
                    .unwrap();

            let error = client.deliver(&test_event(), None).await.unwrap_err();

            match expected_error {
                ExpectedError::ActiveTurnUnknown => {
                    assert!(
                        matches!(error.kind, CodexDeliveryErrorKind::ActiveTurnUnknown),
                        "{name}"
                    );
                }
                ExpectedError::UnsupportedThreadStatus(expected) => assert!(
                    matches!(
                        error.kind,
                        CodexDeliveryErrorKind::UnsupportedThreadStatus { status }
                            if status == expected
                    ),
                    "{name}"
                ),
            }
            let received = server.await.unwrap();
            let expected_methods = if expects_turn_list {
                vec![
                    "initialize",
                    "initialized",
                    "thread/read",
                    "thread/turns/list",
                ]
            } else {
                vec!["initialize", "initialized", "thread/read"]
            };
            assert_eq!(received, expected_methods, "{name}");
            assert!(
                !received
                    .iter()
                    .any(|method| method == "turn/start" || method == "turn/steer"),
                "{name}: incoherent state must not mutate a turn"
            );
        }
    }

    /// Falsifies the hypothesis that delivery must load full history before it
    /// can append to an idle thread. The fake server has a response larger than
    /// the client's 64 MiB message bound ready behind either legacy request;
    /// the old resume/includeTurns path reaches it and makes this test fail.
    #[tokio::test]
    async fn delivery_does_not_reach_available_history_larger_than_64_mib() {
        const HISTORY_SIZE: usize = MAX_WEBSOCKET_MESSAGE_SIZE + 1024;

        let dir = TempDir::new().unwrap();
        let socket_path = Utf8PathBuf::from_path_buf(dir.path().join("app-server.sock")).unwrap();
        let listener = UnixListener::bind(socket_path.as_std_path()).unwrap();
        let server = tokio::spawn(async move {
            let historical_payload = "h".repeat(HISTORY_SIZE);
            assert!(historical_payload.len() > MAX_WEBSOCKET_MESSAGE_SIZE);
            let (stream, _) = listener.accept().await.unwrap();
            let mut websocket = accept_async(stream).await.unwrap();
            let mut forbidden_history_requested = false;
            while let Some(message) = websocket.next().await {
                let Message::Text(text) = message.unwrap() else {
                    continue;
                };
                let request: Value = serde_json::from_str(&text).unwrap();
                let method = request["method"].as_str().unwrap();
                let Some(id) = request.get("id").and_then(Value::as_u64) else {
                    continue;
                };
                let include_full_history = method == "thread/resume"
                    || (method == "thread/read"
                        && request["params"]["includeTurns"].as_bool() == Some(true));
                let result = if include_full_history {
                    forbidden_history_requested = true;
                    json!({
                        "thread": {
                            "status": { "type": "idle" },
                            "turns": [{ "items": [{ "text": historical_payload.as_str() }] }]
                        }
                    })
                } else if method == "thread/read" {
                    json!({ "thread": { "status": { "type": "idle" } } })
                } else {
                    json!({})
                };
                websocket
                    .send(Message::Text(
                        json!({ "id": id, "result": result }).to_string(),
                    ))
                    .await
                    .unwrap();
                if method == "turn/start" {
                    return forbidden_history_requested;
                }
            }
            forbidden_history_requested
        });
        let config = test_delivery_config(socket_path, Duration::from_secs(5));
        let mut client =
            AppServerClient::connect(config, CodexThreadId::parse("thread-huge").unwrap())
                .await
                .unwrap();

        client.deliver(&test_event(), None).await.unwrap();

        assert!(!server.await.unwrap());
    }

    #[tokio::test]
    async fn deferred_attention_allows_direct_event_to_bypass_active_turn() {
        let dir = TempDir::new().unwrap();
        let state_path = Utf8PathBuf::from_path_buf(dir.path().join("state")).unwrap();
        let socket_path = Utf8PathBuf::from_path_buf(dir.path().join("app-server.sock")).unwrap();
        let listener = UnixListener::bind(socket_path.as_std_path()).unwrap();
        let (steered_tx, mut steered_rx) = mpsc::unbounded_channel();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut websocket = accept_async(stream).await.unwrap();
            while let Some(message) = websocket.next().await {
                let Ok(Message::Text(text)) = message else {
                    continue;
                };
                let request: Value = serde_json::from_str(&text).unwrap();
                let Some(id) = request.get("id").and_then(Value::as_u64) else {
                    continue;
                };
                let method = request["method"].as_str().unwrap();
                let result = match method {
                    "thread/read" => {
                        json!({ "thread": { "status": { "type": "active" } } })
                    }
                    "thread/turns/list" => json!({
                        "data": [{ "id": "turn-live", "status": "inProgress" }]
                    }),
                    "turn/steer" => {
                        steered_tx
                            .send(
                                request["params"]["clientUserMessageId"]
                                    .as_str()
                                    .unwrap()
                                    .to_owned(),
                            )
                            .unwrap();
                        json!({})
                    }
                    _ => json!({}),
                };
                websocket
                    .send(Message::Text(
                        json!({ "id": id, "result": result }).to_string(),
                    ))
                    .await
                    .unwrap();
            }
        });

        let queue = CodexEventQueue::load(
            &state_path,
            crate::codex::LegacyDiscordScope::new(crate::core::ModuleInstanceId::new(
                crate::core::ProviderId::new("discord").unwrap(),
                crate::core::ModuleSlotId::new("primary").unwrap(),
            )),
        )
        .unwrap();
        let thread_id = CodexThreadId::parse("thread-direct-bypass").unwrap();
        let queue_resident = queue.binding_controller();
        queue_resident
            .bind_live_thread(Some(thread_id.clone()))
            .await
            .unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let receipts = Arc::new(StdMutex::new(Vec::new()));
        let mut config = test_delivery_config(socket_path, Duration::from_secs(1));
        config.attention_guard = Some(Arc::new(TestGuard {
            calls: calls.clone(),
            rejection: None,
            receipts: receipts.clone(),
            receipt_rejection: None,
        }));
        let cancel = CancellationToken::new();
        let (_binding_tx, binding_rx) = thread_channel(Some(thread_id));
        let worker = tokio::spawn(run_delivery_worker_with_lease(
            queue.clone(),
            config,
            binding_rx,
            cancel.clone(),
            Duration::from_secs(30),
        ));
        tokio::time::timeout(Duration::from_secs(1), async {
            while queue.status().await.primary_consumer.is_none() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        queue
            .enqueue(managed_notification("201", "record-held"))
            .await
            .unwrap();
        queue
            .enqueue(json!({
                "method": "notifications/claude/channel",
                "params": {
                    "content": "direct event",
                    "meta": { "message_id": "202" }
                }
            }))
            .await
            .unwrap();

        let steered = tokio::time::timeout(Duration::from_secs(2), steered_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(steered, "dione-1");
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                let status = queue.status().await;
                if status.queued == 1 && status.leased == 0 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert!(receipts.lock().unwrap().is_empty());

        cancel.cancel();
        worker.await.unwrap().unwrap();
        server.abort();
    }

    #[tokio::test]
    async fn reset_peer_reacquires_expired_lease_and_retries_before_later_events() {
        let dir = TempDir::new().unwrap();
        let state_path = Utf8PathBuf::from_path_buf(dir.path().join("state")).unwrap();
        let socket_path = Utf8PathBuf::from_path_buf(dir.path().join("app-server.sock")).unwrap();
        let listener = UnixListener::bind(socket_path.as_std_path()).unwrap();
        let reset_first = Arc::new(AtomicBool::new(false));
        let (started_tx, mut started_rx) = mpsc::unbounded_channel();
        let server = tokio::spawn({
            let reset_first = reset_first.clone();
            async move {
                loop {
                    let (stream, _) = listener.accept().await.unwrap();
                    let mut websocket = accept_async(stream).await.unwrap();
                    while let Some(message) = websocket.next().await {
                        let Ok(Message::Text(text)) = message else {
                            break;
                        };
                        if text.is_empty() {
                            continue;
                        }
                        let request: Value = serde_json::from_str(&text).unwrap();
                        let Some(id) = request.get("id").and_then(Value::as_u64) else {
                            continue;
                        };
                        let method = request["method"].as_str().unwrap();
                        if method == "turn/start" {
                            let message_id = request["params"]["clientUserMessageId"]
                                .as_str()
                                .unwrap()
                                .to_owned();
                            started_tx.send(message_id).unwrap();
                            if !reset_first.swap(true, Ordering::SeqCst) {
                                // Simulate the app-server peer vanishing after
                                // it receives a request but before Dione sees
                                // the response.
                                break;
                            }
                        }
                        let response = if method == "thread/read" {
                            json!({ "id": id, "result": { "thread": { "status": { "type": "idle" }, "turns": [] } } })
                        } else {
                            json!({ "id": id, "result": {} })
                        };
                        websocket
                            .send(Message::Text(response.to_string()))
                            .await
                            .unwrap();
                    }
                }
            }
        });

        let queue = CodexEventQueue::load(
            &state_path,
            crate::codex::LegacyDiscordScope::new(crate::core::ModuleInstanceId::new(
                crate::core::ProviderId::new("discord").unwrap(),
                crate::core::ModuleSlotId::new("primary").unwrap(),
            )),
        )
        .unwrap();
        let queue_resident = queue.binding_controller();
        queue_resident
            .bind_live_thread(Some(CodexThreadId::parse("thread-order").unwrap()))
            .await
            .unwrap();
        let cancel = CancellationToken::new();
        let (_binding_tx, binding_rx) =
            thread_channel(Some(CodexThreadId::parse("thread-order").unwrap()));
        let worker = tokio::spawn(run_delivery_worker_with_lease(
            queue.clone(),
            test_delivery_config(socket_path, Duration::from_secs(1)),
            binding_rx,
            cancel.clone(),
            Duration::from_millis(50),
        ));
        tokio::time::timeout(Duration::from_secs(10), async {
            while queue.status().await.primary_consumer.is_none() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        queue
            .enqueue(json!({ "params": { "meta": { "message_id": "first" } } }))
            .await
            .unwrap();
        queue
            .enqueue(json!({ "params": { "meta": { "message_id": "second" } } }))
            .await
            .unwrap();

        for expected in ["dione-0", "dione-0", "dione-1"] {
            let actual = tokio::time::timeout(Duration::from_secs(30), started_rx.recv())
                .await
                .unwrap_or_else(|_| panic!("timed out waiting for {expected} turn/start"))
                .unwrap_or_else(|| panic!("server closed before {expected} turn/start"));
            assert_eq!(actual, expected);
        }
        tokio::time::timeout(Duration::from_secs(10), async {
            while queue.status().await.queued != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        cancel.cancel();
        worker.await.unwrap().unwrap();
        server.abort();
    }

    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Lookup {
        /// Shows the message the second time it is asked.
        Finds,
        /// Lists other messages only.
        Never,
        Refused,
        /// Lists the message without a client id.
        NoClientIds,
        /// Closes the connection.
        Breaks,
    }

    /// One lost answer: what the app-server says at each delivery attempt. The
    /// last status and turn repeat.
    #[derive(Debug, Clone, Copy)]
    struct LostAnswer {
        lookup: Lookup,
        status: &'static [&'static str],
        turns: &'static [&'static str],
        /// How many of the first sends get no answer.
        lost: usize,
        /// The first steer is refused: turn `b` has replaced turn `a`.
        retarget: bool,
    }

    /// The first event's answer is lost on a `turn/start`, and a turn is
    /// running at the next attempt.
    const LOST_START: LostAnswer = LostAnswer {
        lookup: Lookup::Never,
        status: &["idle", "active", "idle"],
        turns: &["a"],
        lost: 1,
        retarget: false,
    };

    #[tokio::test]
    async fn a_lost_answer_is_looked_up_instead_of_sent_again() {
        let case = LostAnswer {
            lookup: Lookup::Finds,
            ..LOST_START
        };
        assert_eq!(
            sends_after_a_lost_answer(case, 2).await,
            ["start dione-0 - 1", "start dione-1 - 4"]
        );
    }

    #[tokio::test]
    async fn an_unclear_look_up_sends_the_message_again() {
        for lookup in [Lookup::Refused, Lookup::NoClientIds] {
            let case = LostAnswer {
                lookup,
                ..LOST_START
            };
            assert_eq!(
                sends_after_a_lost_answer(case, 3).await,
                [
                    "start dione-0 - 1",
                    "steer dione-0 a 2",
                    "start dione-1 - 3"
                ],
                "{lookup:?}"
            );
        }
    }

    #[tokio::test]
    async fn a_look_up_that_breaks_the_connection_does_not_hold_the_queue() {
        let case = LostAnswer {
            lookup: Lookup::Breaks,
            status: &["idle"],
            ..LOST_START
        };
        assert_eq!(
            sends_after_a_lost_answer(case, 3).await,
            [
                "start dione-0 - 1",
                "start dione-0 - 3",
                "start dione-1 - 4"
            ]
        );
    }

    #[tokio::test]
    async fn a_lost_steer_does_not_wait_on_a_turn_it_was_not_sent_to() {
        let case = LostAnswer {
            lookup: Lookup::Never,
            status: &["active"],
            turns: &["a", "b"],
            lost: 1,
            retarget: false,
        };
        assert_eq!(
            sends_after_a_lost_answer(case, 3).await,
            [
                "steer dione-0 a 1",
                "steer dione-0 b 2",
                "steer dione-1 b 3"
            ]
        );
    }

    #[tokio::test]
    async fn a_second_lost_steer_is_waited_for_on_its_own_turn() {
        let case = LostAnswer {
            lookup: Lookup::Never,
            status: &["active", "active", "active", "active", "idle"],
            turns: &["a", "a", "b"],
            lost: 2,
            retarget: false,
        };
        // Attempt 4 waits for turn b; it does not steer it a second time.
        assert_eq!(
            sends_after_a_lost_answer(case, 3).await,
            [
                "steer dione-0 a 1",
                "steer dione-0 b 3",
                "start dione-0 - 5"
            ]
        );
    }

    #[tokio::test]
    async fn a_lost_retargeted_steer_waits_on_its_new_turn() {
        let case = LostAnswer {
            status: &["active", "active", "idle"],
            turns: &["a", "b"],
            lost: 2,
            retarget: true,
            ..LOST_START
        };
        // Attempt 2 finds turn b running, the one steered, and waits.
        assert_eq!(
            sends_after_a_lost_answer(case, 3).await,
            [
                "steer dione-0 a 1",
                "steer dione-0 b 1",
                "start dione-0 - 3"
            ]
        );
    }

    #[tokio::test]
    async fn the_wait_for_a_running_turn_ends() {
        let case = LostAnswer {
            lookup: Lookup::Never,
            status: &["active"],
            turns: &["a"],
            lost: 1,
            retarget: false,
        };
        assert_eq!(
            sends_after_a_lost_answer(case, 3).await,
            [
                "steer dione-0 a 1",
                "steer dione-0 a 5",
                "steer dione-1 a 6"
            ]
        );
    }

    /// Delivers two events and returns the first `sends` steers and turn
    /// starts, each with its event, the turn it named and the attempt.
    async fn sends_after_a_lost_answer(case: LostAnswer, sends: usize) -> Vec<String> {
        let dir = TempDir::new().unwrap();
        let state_path = Utf8PathBuf::from_path_buf(dir.path().join("state")).unwrap();
        let socket_path = Utf8PathBuf::from_path_buf(dir.path().join("app-server.sock")).unwrap();
        let listener = UnixListener::bind(socket_path.as_std_path()).unwrap();
        let (sent_tx, mut sent) = mpsc::unbounded_channel();
        let server = tokio::spawn(async move {
            let (mut reads, mut lists, mut sends, mut first) = (0, 0, 0, None::<Value>);
            let at = |values: &[&'static str], read: usize| {
                values[read.saturating_sub(1).min(values.len() - 1)]
            };
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                let mut websocket = accept_async(stream).await.unwrap();
                while let Some(Ok(Message::Text(text))) = websocket.next().await {
                    let request: Value = serde_json::from_str(&text).unwrap();
                    let Some(id) = request.get("id").and_then(Value::as_u64) else {
                        continue;
                    };
                    let method = request["method"].as_str().unwrap();
                    let full = request["params"]["itemsView"] == "full";
                    let turn = at(case.turns, reads);
                    let mut error = None;
                    let result = match method {
                        "thread/read" => {
                            reads += 1;
                            json!({ "thread": { "status": { "type": at(case.status, reads) } } })
                        }
                        "thread/turns/list" if !full => {
                            json!({ "data": [{ "id": turn, "status": "inProgress" }] })
                        }
                        "thread/turns/list" => {
                            lists += 1;
                            if case.lookup == Lookup::Breaks {
                                break;
                            }
                            if case.lookup == Lookup::Refused {
                                error = Some(json!({ "code": -32600, "message": "no" }));
                            }
                            let params = first.as_ref().unwrap();
                            let client_id = match case.lookup {
                                Lookup::NoClientIds => Value::Null,
                                Lookup::Finds if lists > 1 => params["clientUserMessageId"].clone(),
                                _ => json!("someone-else"),
                            };
                            let item = json!({
                                "type": "userMessage",
                                "id": "item",
                                "clientId": client_id,
                                "content": params["input"]
                            });
                            json!({ "data": [{ "id": turn, "items": [item] }] })
                        }
                        "turn/start" | "turn/steer" => {
                            let params = request["params"].clone();
                            sent_tx
                                .send(format!(
                                    "{} {} {} {reads}",
                                    method.trim_start_matches("turn/"),
                                    params["clientUserMessageId"].as_str().unwrap(),
                                    params["expectedTurnId"].as_str().unwrap_or("-"),
                                ))
                                .unwrap();
                            first.get_or_insert(params);
                            sends += 1;
                            if case.retarget && sends == 1 {
                                error = Some(json!({
                                    "code": -32600,
                                    "message": "expected active turn id `a` but found `b`"
                                }));
                            } else if sends <= case.lost {
                                // Taken, but the answer never arrives.
                                break;
                            }
                            json!({})
                        }
                        _ => json!({}),
                    };
                    let response = match error {
                        Some(error) => json!({ "id": id, "error": error }),
                        None => json!({ "id": id, "result": result }),
                    };
                    websocket
                        .send(Message::Text(response.to_string()))
                        .await
                        .unwrap();
                }
            }
        });

        let queue = CodexEventQueue::load(
            &state_path,
            crate::codex::LegacyDiscordScope::new(crate::core::ModuleInstanceId::new(
                crate::core::ProviderId::new("discord").unwrap(),
                crate::core::ModuleSlotId::new("primary").unwrap(),
            )),
        )
        .unwrap();
        let thread = CodexThreadId::parse("thread-lost-answer").unwrap();
        queue
            .binding_controller()
            .bind_live_thread(Some(thread.clone()))
            .await
            .unwrap();
        let cancel = CancellationToken::new();
        let (_binding_tx, binding_rx) = thread_channel(Some(thread));
        let worker = tokio::spawn(run_delivery_worker(
            queue.clone(),
            test_delivery_config(socket_path, Duration::from_secs(5)),
            binding_rx,
            cancel.clone(),
        ));
        tokio::time::timeout(Duration::from_secs(2), async {
            while queue.status().await.primary_consumer.is_none() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        for message_id in ["first", "second"] {
            queue
                .enqueue(json!({ "params": { "meta": { "message_id": message_id } } }))
                .await
                .unwrap();
        }

        let mut seen = Vec::new();
        while seen.len() < sends {
            seen.push(
                tokio::time::timeout(Duration::from_secs(30), sent.recv())
                    .await
                    .expect("timed out waiting for a send")
                    .unwrap(),
            );
        }

        cancel.cancel();
        worker.await.unwrap().unwrap();
        server.abort();
        seen
    }

    #[tokio::test]
    async fn transient_rejection_retries_same_event_before_later_events() {
        let dir = TempDir::new().unwrap();
        let state_path = Utf8PathBuf::from_path_buf(dir.path().join("state")).unwrap();
        let socket_path = Utf8PathBuf::from_path_buf(dir.path().join("app-server.sock")).unwrap();
        let listener = UnixListener::bind(socket_path.as_std_path()).unwrap();
        let rejected_first = Arc::new(AtomicBool::new(false));
        let (started_tx, mut started_rx) = mpsc::unbounded_channel();
        let server = tokio::spawn({
            let rejected_first = rejected_first.clone();
            async move {
                loop {
                    let (stream, _) = listener.accept().await.unwrap();
                    let mut websocket = accept_async(stream).await.unwrap();
                    while let Some(message) = websocket.next().await {
                        let Ok(Message::Text(text)) = message else {
                            break;
                        };
                        let request: Value = serde_json::from_str(&text).unwrap();
                        let Some(id) = request.get("id").and_then(Value::as_u64) else {
                            continue;
                        };
                        let method = request["method"].as_str().unwrap();
                        let response = if method == "thread/read" {
                            json!({ "id": id, "result": { "thread": { "status": { "type": "idle" }, "turns": [] } } })
                        } else if method == "turn/start" {
                            started_tx
                                .send(
                                    request["params"]["clientUserMessageId"]
                                        .as_str()
                                        .unwrap()
                                        .to_owned(),
                                )
                                .unwrap();
                            if !rejected_first.swap(true, Ordering::SeqCst) {
                                json!({ "id": id, "error": { "message": "transient" } })
                            } else {
                                json!({ "id": id, "result": {} })
                            }
                        } else {
                            json!({ "id": id, "result": {} })
                        };
                        websocket
                            .send(Message::Text(response.to_string()))
                            .await
                            .unwrap();
                    }
                }
            }
        });

        let queue = CodexEventQueue::load(
            &state_path,
            crate::codex::LegacyDiscordScope::new(crate::core::ModuleInstanceId::new(
                crate::core::ProviderId::new("discord").unwrap(),
                crate::core::ModuleSlotId::new("primary").unwrap(),
            )),
        )
        .unwrap();
        let queue_resident = queue.binding_controller();
        queue_resident
            .bind_live_thread(Some(CodexThreadId::parse("thread-reject").unwrap()))
            .await
            .unwrap();
        let cancel = CancellationToken::new();
        let (_binding_tx, binding_rx) =
            thread_channel(Some(CodexThreadId::parse("thread-reject").unwrap()));
        let worker = tokio::spawn(run_delivery_worker(
            queue.clone(),
            test_delivery_config(socket_path, Duration::from_secs(1)),
            binding_rx,
            cancel.clone(),
        ));
        tokio::time::timeout(Duration::from_secs(1), async {
            while queue.status().await.primary_consumer.is_none() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        queue
            .enqueue(json!({ "params": { "meta": { "message_id": "first" } } }))
            .await
            .unwrap();
        queue
            .enqueue(json!({ "params": { "meta": { "message_id": "second" } } }))
            .await
            .unwrap();

        let mut starts = Vec::new();
        for _ in 0..3 {
            starts.push(
                tokio::time::timeout(Duration::from_secs(5), started_rx.recv())
                    .await
                    .unwrap()
                    .unwrap(),
            );
        }
        assert_eq!(starts, ["dione-0", "dione-0", "dione-1"]);

        cancel.cancel();
        worker.await.unwrap().unwrap();
        server.abort();
    }

    #[tokio::test]
    async fn rebind_during_a_failing_delivery_resets_the_retry_delay() {
        let dir = TempDir::new().unwrap();
        let state_path = Utf8PathBuf::from_path_buf(dir.path().join("state")).unwrap();
        let socket_path = Utf8PathBuf::from_path_buf(dir.path().join("app-server.sock")).unwrap();
        let listener = UnixListener::bind(socket_path.as_std_path()).unwrap();
        let (started_tx, mut started_rx) = mpsc::unbounded_channel();
        let server = tokio::spawn(async move {
            let mut starts = 0;
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                let mut websocket = accept_async(stream).await.unwrap();
                while let Some(Ok(Message::Text(text))) = websocket.next().await {
                    let request: Value = serde_json::from_str(&text).unwrap();
                    let Some(id) = request.get("id").and_then(Value::as_u64) else {
                        continue;
                    };
                    let response = match request["method"].as_str().unwrap() {
                        "thread/read" => {
                            json!({ "id": id, "result": { "thread": { "status": { "type": "idle" } } } })
                        }
                        "turn/start" => {
                            starts += 1;
                            started_tx.send(tokio::time::Instant::now()).unwrap();
                            // The third attempt stays in flight while the test rebinds.
                            if starts == 3 {
                                continue;
                            }
                            json!({ "id": id, "error": { "message": "transient" } })
                        }
                        _ => json!({ "id": id, "result": {} }),
                    };
                    websocket
                        .send(Message::Text(response.to_string()))
                        .await
                        .unwrap();
                }
            }
        });
        let queue = CodexEventQueue::load(
            &state_path,
            crate::codex::LegacyDiscordScope::new(crate::core::ModuleInstanceId::new(
                crate::core::ProviderId::new("discord").unwrap(),
                crate::core::ModuleSlotId::new("primary").unwrap(),
            )),
        )
        .unwrap();
        let thread = CodexThreadId::parse("thread-rebind-retry").unwrap();
        queue
            .binding_controller()
            .bind_live_thread(Some(thread.clone()))
            .await
            .unwrap();
        let cancel = CancellationToken::new();
        let (binding_tx, binding_rx) = thread_channel(Some(thread.clone()));
        let worker = tokio::spawn(run_delivery_worker_with_lease(
            queue.clone(),
            test_delivery_config(socket_path, Duration::from_secs(10)),
            binding_rx,
            cancel.clone(),
            Duration::from_millis(500),
        ));
        tokio::time::timeout(Duration::from_secs(1), async {
            while queue.status().await.primary_consumer.is_none() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        queue
            .enqueue(json!({ "params": { "meta": { "message_id": "first" } } }))
            .await
            .unwrap();
        let mut next_start = async || {
            tokio::time::timeout(Duration::from_secs(10), started_rx.recv())
                .await
                .unwrap()
                .unwrap()
        };

        // Two rejections grow the retry delay to 4 s.
        let first = next_start().await;
        let second = next_start().await;
        let third = next_start().await;
        assert!(second - first >= Duration::from_secs(1));
        assert!(third - second >= Duration::from_secs(2));
        binding_tx
            .send(Some(EndpointId::new(thread.as_str()).unwrap()))
            .unwrap();
        // The queue wakes a waiting lease on new work, not on lease expiry, so
        // new work after the held lease expires hands the first event back.
        tokio::time::sleep(Duration::from_millis(600)).await;
        queue
            .enqueue(json!({ "params": { "meta": { "message_id": "second" } } }))
            .await
            .unwrap();

        // The rebind starts a new session, so the next rejection waits 1 s again.
        let fourth = next_start().await;
        let fifth = next_start().await;
        assert!(fifth - fourth >= Duration::from_secs(1));
        assert!(fifth - fourth < Duration::from_secs(3));

        cancel.cancel();
        worker.await.unwrap().unwrap();
        server.abort();
    }

    #[tokio::test]
    async fn uncertain_enqueue_recovers_without_another_notification() {
        let dir = TempDir::new().unwrap();
        let state_path = Utf8PathBuf::from_path_buf(dir.path().join("state")).unwrap();
        let socket_path = Utf8PathBuf::from_path_buf(dir.path().join("app-server.sock")).unwrap();
        let listener = UnixListener::bind(socket_path.as_std_path()).unwrap();
        let (started_tx, mut started_rx) = mpsc::unbounded_channel();
        let server = tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                let Ok(mut websocket) = accept_async(stream).await else {
                    continue;
                };
                while let Some(message) = websocket.next().await {
                    let Ok(Message::Text(text)) = message else {
                        break;
                    };
                    let request: Value = serde_json::from_str(&text).unwrap();
                    let Some(id) = request.get("id").and_then(Value::as_u64) else {
                        continue;
                    };
                    let result = match request["method"].as_str().unwrap() {
                        "thread/read" => {
                            json!({ "thread": { "status": { "type": "idle" }, "turns": [] } })
                        }
                        "turn/start" => {
                            started_tx
                                .send(
                                    request["params"]["clientUserMessageId"]
                                        .as_str()
                                        .unwrap()
                                        .to_owned(),
                                )
                                .unwrap();
                            json!({})
                        }
                        _ => json!({}),
                    };
                    if websocket
                        .send(Message::Text(
                            json!({ "id": id, "result": result }).to_string(),
                        ))
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
            }
        });
        let queue = CodexEventQueue::load(
            &state_path,
            crate::codex::LegacyDiscordScope::new(crate::core::ModuleInstanceId::new(
                crate::core::ProviderId::new("discord").unwrap(),
                crate::core::ModuleSlotId::new("primary").unwrap(),
            )),
        )
        .unwrap();
        let thread = CodexThreadId::parse("thread-sync-recovery").unwrap();
        let queue_resident = queue.binding_controller();
        queue_resident
            .bind_live_thread(Some(thread.clone()))
            .await
            .unwrap();
        let cancel = CancellationToken::new();
        let (_binding_tx, binding_rx) = thread_channel(Some(thread));
        let worker = tokio::spawn(run_delivery_worker(
            queue.clone(),
            test_delivery_config(socket_path, Duration::from_secs(2)),
            binding_rx,
            cancel.clone(),
        ));
        tokio::time::timeout(Duration::from_secs(5), async {
            while queue.status().await.primary_consumer.is_none() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        tokio::task::yield_now().await;
        queue
            .test_set_persist_failure(Some(PersistFailure::AfterRename))
            .await;
        let attempts_before = queue.test_directory_sync_attempts().await;
        assert!(matches!(
            queue
                .enqueue(json!({ "params": { "meta": { "message_id": "123" } } }))
                .await,
            Err(CodexQueueError {
                kind: CodexQueueErrorKind::Durable(QueueError {
                    kind: QueueErrorKind::DurabilityUncertain(_) | QueueErrorKind::PriorSync(_),
                    ..
                })
            })
        ));
        tokio::time::timeout(Duration::from_secs(5), async {
            while queue.test_directory_sync_attempts().await < attempts_before + 3 {
                assert!(
                    !worker.is_finished(),
                    "worker exited during directory sync recovery"
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert!(!worker.is_finished());
        assert!(started_rx.try_recv().is_err());
        queue.test_set_persist_failure(None).await;
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(10), started_rx.recv())
                .await
                .unwrap()
                .unwrap(),
            "dione-0"
        );
        tokio::time::timeout(Duration::from_secs(5), async {
            while queue.status().await.queued != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        cancel.cancel();
        worker.await.unwrap().unwrap();
        server.abort();
    }

    #[tokio::test(start_paused = true)]
    async fn acknowledgement_retry_waits_for_committed_directory_sync() {
        let dir = TempDir::new().unwrap();
        let path = Utf8PathBuf::from_path_buf(dir.path().to_path_buf()).unwrap();
        let queue = CodexEventQueue::load(
            &path,
            crate::codex::LegacyDiscordScope::new(crate::core::ModuleInstanceId::new(
                crate::core::ProviderId::new("discord").unwrap(),
                crate::core::ModuleSlotId::new("primary").unwrap(),
            )),
        )
        .unwrap();
        let consumer = queue.register_live_consumer().await.unwrap();
        let thread = CodexThreadId::parse("thread-ack-retry").unwrap();
        let queue_resident = queue.binding_controller();
        queue_resident
            .bind_live_thread(Some(thread.clone()))
            .await
            .unwrap();
        let payload = json!({ "params": { "meta": { "message_id": "123" } } });
        queue.enqueue(payload.clone()).await.unwrap();
        let event = consumer
            .next_event(&thread, Duration::ZERO, Duration::from_secs(60))
            .await
            .unwrap()
            .unwrap();
        queue
            .test_set_persist_failure(Some(PersistFailure::AfterRename))
            .await;
        let live = LiveDelivery::default();
        let cancel = CancellationToken::new();
        let retry = acknowledge_with_retry(&consumer, &event, &live, &cancel);
        tokio::pin!(retry);
        tokio::select! {
            result = &mut retry => panic!("acknowledgement finished before directory sync recovered: {result:?}"),
            () = tokio::time::sleep(Duration::from_secs(3)) => {},
        }
        assert_eq!(queue.status().await.queued, 0);
        queue.test_set_persist_failure(None).await;
        tokio::time::timeout(Duration::from_secs(10), &mut retry)
            .await
            .unwrap()
            .unwrap();
        assert!(!queue.enqueue(payload).await.unwrap());
    }

    #[tokio::test]
    async fn stale_acknowledgement_token_does_not_retry_forever() {
        let dir = TempDir::new().unwrap();
        let state_path = Utf8PathBuf::from_path_buf(dir.path().join("state")).unwrap();
        let queue = CodexEventQueue::load(
            &state_path,
            crate::codex::LegacyDiscordScope::new(crate::core::ModuleInstanceId::new(
                crate::core::ProviderId::new("discord").unwrap(),
                crate::core::ModuleSlotId::new("primary").unwrap(),
            )),
        )
        .unwrap();
        let thread_id = CodexThreadId::parse("thread-stale-ack").unwrap();
        let queue_resident = queue.binding_controller();
        queue_resident
            .bind_live_thread(Some(thread_id.clone()))
            .await
            .unwrap();
        let consumer_id = queue.register_live_consumer().await.unwrap();
        queue
            .enqueue(json!({ "params": { "meta": { "message_id": "stale" } } }))
            .await
            .unwrap();
        let stale = consumer_id
            .next_event(&thread_id, Duration::ZERO, Duration::ZERO)
            .await
            .unwrap()
            .unwrap();
        let current = consumer_id
            .next_event(&thread_id, Duration::ZERO, Duration::from_secs(1))
            .await
            .unwrap()
            .unwrap();
        assert_ne!(stale.delivery_token, current.delivery_token);

        let confirmed = tokio::time::timeout(
            Duration::from_millis(100),
            acknowledge_with_retry(
                &consumer_id,
                &stale,
                &LiveDelivery::default(),
                &CancellationToken::new(),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(!confirmed, "a stale token leaves the event pending");
        consumer_id
            .acknowledge(&current.delivery_token)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn thread_rebind_interrupts_retry_backoff() {
        let cancel = CancellationToken::new();
        let (binding_tx, mut binding_rx) =
            thread_channel(Some(CodexThreadId::parse("thread-before-rebind").unwrap()));
        let wait = wait_to_retry_or_rebind(&cancel, &mut binding_rx, Duration::from_secs(30));
        tokio::pin!(wait);

        binding_tx
            .send(Some(EndpointId::new("thread-after-rebind").unwrap()))
            .unwrap();
        let outcome = tokio::time::timeout(Duration::from_millis(100), wait)
            .await
            .unwrap();
        assert!(matches!(outcome, RetryWait::BindingChanged));
    }

    #[tokio::test]
    async fn live_app_server_probe_when_thread_is_configured() {
        let Ok(thread_id) = env::var("DIONE_LIVE_TEST_THREAD_ID") else {
            return;
        };
        let config = CodexDeliveryConfig::resolve(
            None,
            crate::codex::LegacyDiscordScope::new(crate::core::ModuleInstanceId::new(
                crate::core::ProviderId::new("discord").unwrap(),
                crate::core::ModuleSlotId::new("primary").unwrap(),
            )),
            crate::config::subscribe_config(),
        )
        .unwrap();
        let mut client =
            AppServerClient::connect(config, CodexThreadId::parse(&thread_id).unwrap())
                .await
                .unwrap();
        let result = client
            .request(
                "thread/read",
                json!({ "threadId": thread_id, "includeTurns": false }),
            )
            .await
            .unwrap();
        assert_eq!(result["thread"]["id"], thread_id);
    }

    fn test_event() -> LeasedEvent {
        LeasedEvent {
            event_id: crate::codex::EventId::new(99),
            delivery_token: DeliveryToken::parse("token-test").unwrap(),
            lease_expires_at: chrono::Utc::now(),
            consumer_id: ConsumerId::parse("consumer-test").unwrap(),
            event: json!({ "params": { "content": "test event" } }),
            attention: None,
        }
    }

    #[test]
    fn preamble_1025_bytes_clamped_to_exactly_1024() {
        use crate::config::{MAX_PREAMBLE_BYTES, PreambleTemplate};

        let oversized = "a".repeat(1025);
        assert_eq!(oversized.len(), 1025);

        let template = PreambleTemplate::new(oversized);
        assert_eq!(template.as_str().len(), MAX_PREAMBLE_BYTES);
        assert_eq!(template.as_str(), "a".repeat(1024));
    }

    #[test]
    fn preamble_truncation_respects_multibyte_char_boundary() {
        use crate::config::{MAX_PREAMBLE_BYTES, PreambleTemplate};

        // Build a string of 3-byte characters (e.g. U+2603 SNOWMAN = 0xE2 0x98 0x83)
        // that would split a multibyte char at the 1024-byte boundary.
        // 341 snowmen = 1023 bytes, 342 snowmen = 1026 bytes.
        let snowman = "\u{2603}";
        assert_eq!(snowman.len(), 3);
        let oversized = snowman.repeat(342);
        assert_eq!(oversized.len(), 1026);
        assert!(oversized.len() > MAX_PREAMBLE_BYTES);

        let template = PreambleTemplate::new(oversized);
        // Must truncate to 341 snowmen (1023 bytes) — not 1024 which would
        // split the 342nd snowman's 3-byte encoding.
        assert_eq!(template.as_str().len(), 1023);
        assert_eq!(template.as_str(), snowman.repeat(341));
    }

    #[test]
    fn preamble_template_toml_deserialize_clamps() {
        use crate::config::DeliveryConfig;

        let oversized = "b".repeat(2048);
        let toml_str = format!("preamble_template = \"{oversized}\"\npreamble_mode = \"always\"\n");
        let config: DeliveryConfig = toml::from_str(&toml_str).unwrap();
        assert_eq!(config.preamble_template.as_str().len(), 1024);
        assert_eq!(config.preamble_template.as_str(), "b".repeat(1024));
    }

    #[test]
    fn oversized_1mb_preamble_template_is_clamped() {
        use crate::config::{MAX_PREAMBLE_BYTES, PreambleTemplate};

        let phrase = "I will remember to length-bound my strings. ";
        let repeats = (1024 * 1024) / phrase.len() + 1;
        let oversized = phrase.repeat(repeats);
        assert!(oversized.len() >= 1024 * 1024);

        let template = PreambleTemplate::new(oversized);
        assert_eq!(template.as_str().len(), MAX_PREAMBLE_BYTES);
    }

    #[test]
    fn event_input_without_preamble_equals_raw_event() {
        let event = test_event();
        let result = event_input(&event, None);
        let text = result[0]["text"].as_str().unwrap();
        let expected = event.event.to_string();
        assert_eq!(text, expected);
    }

    #[tokio::test]
    async fn resolve_preamble_never_mode_returns_none() {
        let dir = TempDir::new().unwrap();
        let socket_path = Utf8PathBuf::from_path_buf(dir.path().join("app-server.sock")).unwrap();
        let listener = UnixListener::bind(socket_path.as_std_path()).unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut websocket = accept_async(stream).await.unwrap();
            while let Some(message) = websocket.next().await {
                let Message::Text(text) = message.unwrap() else {
                    continue;
                };
                let request: Value = serde_json::from_str(&text).unwrap();
                let Some(id) = request.get("id").and_then(Value::as_u64) else {
                    continue;
                };
                websocket
                    .send(Message::Text(json!({ "id": id, "result": {} }).to_string()))
                    .await
                    .unwrap();
                if request["method"] == "thread/resume" {
                    break;
                }
            }
            std::future::pending::<()>().await;
        });

        let mut config = test_delivery_config(socket_path, Duration::from_secs(1));
        config.published = publish(PreambleMode::Never, "should never appear").1;

        let client =
            AppServerClient::connect(config, CodexThreadId::parse("thread-never").unwrap())
                .await
                .unwrap();

        assert_eq!(client.resolve_preamble(false), None);
        assert_eq!(client.resolve_preamble(true), None);
        server.abort();
    }

    #[tokio::test]
    async fn resolve_preamble_first_mode_emits_once() {
        let dir = TempDir::new().unwrap();
        let socket_path = Utf8PathBuf::from_path_buf(dir.path().join("app-server.sock")).unwrap();
        let listener = UnixListener::bind(socket_path.as_std_path()).unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut websocket = accept_async(stream).await.unwrap();
            while let Some(message) = websocket.next().await {
                let Message::Text(text) = message.unwrap() else {
                    continue;
                };
                let request: Value = serde_json::from_str(&text).unwrap();
                let Some(id) = request.get("id").and_then(Value::as_u64) else {
                    continue;
                };
                websocket
                    .send(Message::Text(json!({ "id": id, "result": {} }).to_string()))
                    .await
                    .unwrap();
                if request["method"] == "thread/resume" {
                    break;
                }
            }
            std::future::pending::<()>().await;
        });

        let mut config = test_delivery_config(socket_path, Duration::from_secs(1));
        config.published = publish(PreambleMode::First, "hello").1;

        let client =
            AppServerClient::connect(config, CodexThreadId::parse("thread-first").unwrap())
                .await
                .unwrap();

        let first = client.resolve_preamble(false);
        let second = client.resolve_preamble(true);
        assert_eq!(first.as_deref(), Some("hello"));
        assert_eq!(second, None);
        server.abort();
    }

    /// Delivers one event, forces a peer reconnect (simulating a WebSocket
    /// drop), then delivers a second event on the same binding and asserts
    /// the second input omits the preamble.
    #[tokio::test]
    async fn first_mode_preamble_survives_reconnect() {
        let dir = TempDir::new().unwrap();
        let state_path = Utf8PathBuf::from_path_buf(dir.path().join("state")).unwrap();
        let socket_path = Utf8PathBuf::from_path_buf(dir.path().join("app-server.sock")).unwrap();
        let listener = UnixListener::bind(socket_path.as_std_path()).unwrap();
        let (input_tx, mut input_rx) = mpsc::unbounded_channel::<String>();
        let server = tokio::spawn({
            let reset_first = Arc::new(AtomicBool::new(false));
            async move {
                loop {
                    let (stream, _) = listener.accept().await.unwrap();
                    let mut websocket = accept_async(stream).await.unwrap();
                    while let Some(message) = websocket.next().await {
                        let Ok(Message::Text(text)) = message else {
                            break;
                        };
                        if text.is_empty() {
                            continue;
                        }
                        let request: Value = serde_json::from_str(&text).unwrap();
                        let Some(id) = request.get("id").and_then(Value::as_u64) else {
                            continue;
                        };
                        let method = request["method"].as_str().unwrap();
                        if method == "turn/start" {
                            // Capture the input text for assertions.
                            let input_text = request["params"]["input"][0]["text"]
                                .as_str()
                                .unwrap()
                                .to_owned();
                            input_tx.send(input_text).unwrap();
                            if !reset_first.swap(true, Ordering::SeqCst) {
                                // First delivery: accept, then drop the
                                // connection to force a reconnect.
                                websocket
                                    .send(Message::Text(
                                        json!({ "id": id, "result": {} }).to_string(),
                                    ))
                                    .await
                                    .unwrap();
                                break;
                            }
                        }
                        let response = if method == "thread/read" {
                            json!({ "id": id, "result": { "thread": { "status": { "type": "idle" }, "turns": [] } } })
                        } else {
                            json!({ "id": id, "result": {} })
                        };
                        websocket
                            .send(Message::Text(response.to_string()))
                            .await
                            .unwrap();
                    }
                }
            }
        });

        let queue = CodexEventQueue::load(
            &state_path,
            crate::codex::LegacyDiscordScope::new(crate::core::ModuleInstanceId::new(
                crate::core::ProviderId::new("discord").unwrap(),
                crate::core::ModuleSlotId::new("primary").unwrap(),
            )),
        )
        .unwrap();
        let thread_id = CodexThreadId::parse("thread-reconnect-preamble").unwrap();
        let queue_resident = queue.binding_controller();
        queue_resident
            .bind_live_thread(Some(thread_id.clone()))
            .await
            .unwrap();
        let cancel = CancellationToken::new();
        let (_binding_tx, binding_rx) = thread_channel(Some(thread_id));

        let mut config = test_delivery_config(socket_path, Duration::from_secs(1));
        config.published = publish(PreambleMode::First, "preamble-text").1;

        let worker = tokio::spawn(run_delivery_worker_with_lease(
            queue.clone(),
            config,
            binding_rx,
            cancel.clone(),
            Duration::from_secs(5),
        ));

        // Wait for the consumer to register.
        tokio::time::timeout(Duration::from_secs(1), async {
            while queue.status().await.primary_consumer.is_none() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        // Enqueue two events — the first will be delivered, then the peer
        // drops, forcing reconnect for the second.
        queue
            .enqueue(json!({ "params": { "meta": { "message_id": "evt-1" } } }))
            .await
            .unwrap();
        queue
            .enqueue(json!({ "params": { "meta": { "message_id": "evt-2" } } }))
            .await
            .unwrap();

        // Collect the two delivered inputs.
        let first_input = tokio::time::timeout(Duration::from_secs(5), input_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let second_input = tokio::time::timeout(Duration::from_secs(5), input_rx.recv())
            .await
            .unwrap()
            .unwrap();

        // First delivery must include the preamble.
        assert!(
            first_input.contains("preamble-text"),
            "first delivery should include preamble, got: {first_input}"
        );
        // Second delivery (after reconnect) must NOT include the preamble.
        assert!(
            !second_input.contains("preamble-text"),
            "second delivery after reconnect should omit preamble, got: {second_input}"
        );

        cancel.cancel();
        worker.await.unwrap().unwrap();
        server.abort();
    }

    /// Edits to the preamble settings reach a running worker (#372).
    #[tokio::test]
    async fn a_running_worker_follows_edits_to_the_preamble_settings() {
        let dir = TempDir::new().unwrap();
        let root = Utf8PathBuf::from_path_buf(dir.path().to_owned()).unwrap();
        let socket_path = root.join("app-server.sock");
        let listener = UnixListener::bind(socket_path.as_std_path()).unwrap();
        let (input_tx, mut inputs) = mpsc::unbounded_channel::<String>();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut websocket = accept_async(stream).await.unwrap();
            while let Some(Ok(Message::Text(text))) = websocket.next().await {
                let request: Value = serde_json::from_str(&text).unwrap();
                let Some(id) = request.get("id") else {
                    continue;
                };
                let result = if request["method"] == "thread/read" {
                    json!({"thread":{"status":{"type":"idle"},"turns":[]}})
                } else {
                    json!({})
                };
                if request["method"] == "turn/start" {
                    let input = request["params"]["input"][0]["text"].as_str().unwrap();
                    input_tx.send(input.to_owned()).unwrap();
                }
                websocket
                    .send(Message::Text(json!({"id":id,"result":result}).to_string()))
                    .await
                    .unwrap();
            }
        });

        let (settings, published) = publish(PreambleMode::Never, "first text");
        let mut config = test_delivery_config(socket_path, Duration::from_secs(5));
        config.published = published;
        let queue = CodexEventQueue::open(&root, config.legacy_scope.clone())
            .await
            .unwrap();
        let thread_id = CodexThreadId::parse("thread-live-preamble").unwrap();
        queue
            .binding_controller()
            .bind_live_thread(Some(thread_id.clone()))
            .await
            .unwrap();
        let (_binding, watched) = thread_channel(Some(thread_id));
        let cancel = CancellationToken::new();
        let worker = tokio::spawn(run_delivery_worker(
            queue.clone(),
            config,
            watched,
            cancel.clone(),
        ));

        tokio::time::timeout(Duration::from_secs(5), async {
            while queue.status().await.primary_consumer.is_none() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        for (index, (edit, expected)) in [
            (None, None),
            (
                Some((PreambleMode::Always, "first text")),
                Some("first text"),
            ),
            (
                Some((PreambleMode::Always, "second text")),
                Some("second text"),
            ),
            (Some((PreambleMode::Never, "second text")), None),
            // This binding has already had a preamble.
            (Some((PreambleMode::First, "third text")), None),
        ]
        .into_iter()
        .enumerate()
        {
            if let Some((mode, template)) = edit {
                settings.send_replace(crate::config::test_preamble_config(mode, template));
            }
            queue
                .enqueue(json!({"params":{"content":format!("event {index}")}}))
                .await
                .unwrap();
            let input = tokio::time::timeout(Duration::from_secs(5), inputs.recv())
                .await
                .unwrap()
                .unwrap();
            assert!(input.contains(&format!("event {index}")), "{input}");
            for text in ["first text", "second text", "third text"] {
                assert_eq!(input.contains(text), expected == Some(text), "{input}");
            }
        }

        cancel.cancel();
        worker.await.unwrap().unwrap();
        server.abort();
    }

    /// A look that finds a message goes by what was sent then, not by the
    /// settings now (#372, #178).
    #[tokio::test]
    async fn a_message_found_after_a_lost_answer_counts_the_preamble_it_had() {
        for (before, next_has_it) in [(PreambleMode::Never, true), (PreambleMode::First, false)] {
            let dir = TempDir::new().unwrap();
            let root = Utf8PathBuf::from_path_buf(dir.path().to_owned()).unwrap();
            let socket_path = root.join("app-server.sock");
            let listener = UnixListener::bind(socket_path.as_std_path()).unwrap();
            let (settings, published) = publish(before, "the preamble");
            let (input_tx, mut inputs) = mpsc::unbounded_channel::<String>();
            let server = tokio::spawn(async move {
                let mut lost = None::<Value>;
                loop {
                    let (stream, _) = listener.accept().await.unwrap();
                    let mut websocket = accept_async(stream).await.unwrap();
                    while let Some(Ok(Message::Text(text))) = websocket.next().await {
                        let request: Value = serde_json::from_str(&text).unwrap();
                        let Some(id) = request.get("id") else {
                            continue;
                        };
                        let params = &request["params"];
                        let result = match request["method"].as_str().unwrap() {
                            "thread/read" => json!({"thread":{"status":{"type":"idle"}}}),
                            "thread/turns/list" => json!({"data":[{"id":"a","items":[lost]}]}),
                            "turn/start" => {
                                let input = params["input"][0]["text"].as_str().unwrap();
                                input_tx.send(input.to_owned()).unwrap();
                                if lost.is_none() {
                                    // Taken, but the answer never arrives.
                                    lost = Some(json!({
                                        "type": "userMessage",
                                        "clientId": params["clientUserMessageId"],
                                        "content": params["input"]
                                    }));
                                    settings.send_replace(crate::config::test_preamble_config(
                                        PreambleMode::First,
                                        "the preamble",
                                    ));
                                    break;
                                }
                                json!({})
                            }
                            _ => json!({}),
                        };
                        websocket
                            .send(Message::Text(json!({"id":id,"result":result}).to_string()))
                            .await
                            .unwrap();
                    }
                }
            });

            let mut config = test_delivery_config(socket_path, Duration::from_secs(5));
            config.published = published;
            let queue = CodexEventQueue::open(&root, config.legacy_scope.clone())
                .await
                .unwrap();
            let thread_id = CodexThreadId::parse("thread-found-preamble").unwrap();
            queue
                .binding_controller()
                .bind_live_thread(Some(thread_id.clone()))
                .await
                .unwrap();
            let (_binding, watched) = thread_channel(Some(thread_id));
            let cancel = CancellationToken::new();
            let worker = tokio::spawn(run_delivery_worker(
                queue.clone(),
                config,
                watched,
                cancel.clone(),
            ));

            // The worker takes only what is queued after it registered.
            tokio::time::timeout(Duration::from_secs(5), async {
                while queue.status().await.primary_consumer.is_none() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            for index in 0..3 {
                queue
                    .enqueue(json!({"params":{"content":format!("event {index}")}}))
                    .await
                    .unwrap();
            }

            for (index, has_it) in [before == PreambleMode::First, next_has_it, false]
                .into_iter()
                .enumerate()
            {
                let input = tokio::time::timeout(Duration::from_secs(30), inputs.recv())
                    .await
                    .unwrap()
                    .unwrap();
                assert!(input.contains(&format!("event {index}")), "{input}");
                assert_eq!(
                    input.contains("the preamble"),
                    has_it,
                    "{before:?}: {input}"
                );
            }

            cancel.cancel();
            worker.await.unwrap().unwrap();
            server.abort();
        }
    }
}
