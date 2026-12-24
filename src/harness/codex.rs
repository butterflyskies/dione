//! Durable Codex delivery and MCP extension.
use super::{AttentionPolicy, HarnessConnection, HarnessError, ProtocolOutput};
use crate::{
    codex::{
        CodexBindingController, CodexEventQueue, CodexThreadId, ConsumerId, DeliveryToken,
        consumer_ttl, lease_duration, timeout_response, wait_duration,
    },
    core::{MessageRef, delivery::Delivery},
    durable::{EndpointId, FirstBinding},
    mcp::{
        harness_wire::HarnessProtocol,
        tool_registry::{ToolDefinition, ToolName, ToolSet, required_str},
    },
};
use futures_util::future::BoxFuture;
use serde_json::{Value, json};
use thiserror::Error;
use tokio::sync::watch;

pub(super) const ATTENTION_POLICY: AttentionPolicy = AttentionPolicy::SafeTurn;

struct CodexAdapter {
    queue: CodexEventQueue,
    controller: CodexBindingController,
    binding: watch::Sender<Option<EndpointId>>,
}
impl HarnessConnection {
    /// Connects the queue and owner-issued binding control without claiming a consumer.
    pub fn codex(queue: CodexEventQueue, binding: watch::Sender<Option<EndpointId>>) -> Self {
        let controller = queue.binding_controller();
        Self::from_adapter(
            CodexAdapter {
                queue,
                controller,
                binding,
            },
            ProtocolOutput::new(tokio::io::stdout()),
        )
    }
}
impl HarnessProtocol for CodexAdapter {
    fn attention_policy(&self) -> AttentionPolicy {
        ATTENTION_POLICY
    }
    fn deliver<'a>(&'a self, value: &'a Delivery) -> BoxFuture<'a, Result<(), HarnessError>> {
        Box::pin(async move {
            self.queue
                .enqueue(
                    crate::codex::legacy_delivery::encode(value, self.queue.legacy_scope())
                        .map_err(HarnessError::source)?,
                )
                .await
                .map(|_| ())
                .map_err(|error| {
                    let completion_unknown = match &error.kind {
                        crate::codex::CodexQueueErrorKind::Durable(error) => match &error.kind {
                            crate::durable::QueueErrorKind::CompletionUnknown(_) => true,
                            crate::durable::QueueErrorKind::Io(_)
                            | crate::durable::QueueErrorKind::Locked(_)
                            | crate::durable::QueueErrorKind::Codec(_)
                            | crate::durable::QueueErrorKind::PriorSync(_)
                            | crate::durable::QueueErrorKind::DurabilityUncertain(_)
                            | crate::durable::QueueErrorKind::Identity(_)
                            | crate::durable::QueueErrorKind::Integrity(_)
                            | crate::durable::QueueErrorKind::AllocationExhausted { .. }
                            | crate::durable::QueueErrorKind::InvalidStorageLayout
                            | crate::durable::QueueErrorKind::UnknownConsumer
                            | crate::durable::QueueErrorKind::NotPrimaryConsumer
                            | crate::durable::QueueErrorKind::PrimaryConsumerExists
                            | crate::durable::QueueErrorKind::UnknownDeliveryToken
                            | crate::durable::QueueErrorKind::NotDeferrable
                            | crate::durable::QueueErrorKind::ResidentUnavailable
                            | crate::durable::QueueErrorKind::ReplayCapacity => false,
                        },
                        crate::codex::CodexQueueErrorKind::LegacyAttention(_)
                        | crate::codex::CodexQueueErrorKind::InvalidThreadId => false,
                    };
                    if completion_unknown {
                        HarnessError::completion_unknown(error)
                    } else {
                        HarnessError::source(error)
                    }
                })
        })
    }
    fn invalidate_attention(&self, source: MessageRef) -> BoxFuture<'_, Result<(), HarnessError>> {
        Box::pin(async move {
            self.queue
                .invalidate_attention(crate::codex::AttentionInvalidation::Source(&source))
                .await
                .map(|_| ())
                .map_err(HarnessError::source)
        })
    }
    fn resident_control(&self) -> bool {
        true
    }
    fn permission_relay(&self) -> bool {
        false
    }
    fn tools(&self) -> Vec<ToolDefinition> {
        CodexTool::ALL
            .iter()
            .map(|tool| tool.definition())
            .collect()
    }
    fn call<'a>(
        &'a self,
        name: &'a str,
        args: &'a Value,
    ) -> BoxFuture<'a, Option<Result<Value, HarnessError>>> {
        Box::pin(async move { Some(self.call_tool(CodexTool::from_name(name)?, args).await) })
    }
}

pub(crate) const SESSION_START_TOOL: &str = "bind_codex_session_start";

/// Adds `text` for the session to a hook output. Codex reads the whole result
/// as one JSON object, so nothing may follow it.
pub(crate) fn add_session_start_context(output: &mut Value, text: &str) {
    let known = output["hookSpecificOutput"]["additionalContext"].as_str();
    let text = known.map_or_else(|| text.to_owned(), |known| format!("{known} {text}"));
    *output = json!({
        "hookSpecificOutput": {
            "hookEventName": "SessionStart",
            "additionalContext": text
        }
    });
}

/// The `SessionStart` hook output for a binding. Codex fails a hook whose JSON
/// has a field it doesn't know, so this can't be the shape `bind_codex_thread`
/// answers with. An empty object means success with nothing to say.
fn session_start_output(found: FirstBinding) -> Result<Value, HarnessError> {
    match found {
        FirstBinding::Taken => Err(HarnessError::source(ToolArgumentError(
            "Dione is bound to another Codex session, so nothing changed. To move new messages to this session, call bind_codex_thread with its CODEX_THREAD_ID.".to_string(),
        ))),
        FirstBinding::Current | FirstBinding::Bound { unbound: 0 } => Ok(json!({})),
        FirstBinding::Bound { unbound } => {
            tracing::warn!(
                unbound,
                "events arrived before a Codex session was bound; they stay in the inbox and are not delivered"
            );
            let mut output = json!({});
            add_session_start_context(
                &mut output,
                &format!(
                    "Dione took in {unbound} event(s) while no session was bound, and won't deliver them here. Read recent Discord messages with fetch_messages."
                ),
            );
            Ok(output)
        }
    }
}
impl CodexAdapter {
    fn require_worker(&self) -> Result<(), HarnessError> {
        if self.binding.receiver_count() == 0 {
            return Err(HarnessError::source(ToolArgumentError(
                "Codex live delivery worker is unavailable".to_string(),
            )));
        }
        Ok(())
    }
    async fn call_tool(&self, tool: CodexTool, args: &Value) -> Result<Value, HarnessError> {
        Ok(match tool {
            CodexTool::BindThread => {
                let binding = &self.binding;
                let thread_id = CodexThreadId::parse(parse_str(args, "thread_id")?.trim())
                    .map_err(HarnessError::source)?;
                self.controller
                    .bind_live_thread_and_publish(Some(thread_id.clone()), binding)
                    .await
                    .map_err(HarnessError::source)?;
                self.require_worker()?;
                json!({ "bound": true, "thread_id": thread_id })
            }
            CodexTool::BindSessionStart => {
                let session = CodexThreadId::parse(parse_str(args, "session_id")?)
                    .map_err(HarnessError::source)?;
                let found = self
                    .controller
                    .bind_first_live_thread_and_publish(session, &self.binding)
                    .await
                    .map_err(HarnessError::source)?;
                self.require_worker()?;
                session_start_output(found)?
            }
            CodexTool::NextEvent => {
                let queue = &self.queue;
                let consumer_id = ConsumerId::parse(parse_str(args, "consumer_id")?.trim())
                    .map_err(HarnessError::source)?;
                let wait = wait_duration(args.get("wait_seconds").and_then(Value::as_u64));
                let lease = lease_duration(args.get("lease_seconds").and_then(Value::as_u64));
                match queue
                    .next_event(&consumer_id, wait, lease)
                    .await
                    .map_err(HarnessError::source)?
                {
                    Some(event) => serde_json::to_value(event).map_err(|source| {
                        HarnessError::source(SerializationError {
                            context: "failed to serialize leased event: ",
                            source,
                        })
                    })?,
                    None => timeout_response(),
                }
            }
            CodexTool::Ack => {
                let queue = &self.queue;
                let consumer_id = ConsumerId::parse(parse_str(args, "consumer_id")?.trim())
                    .map_err(HarnessError::source)?;
                let raw_token = parse_str(args, "delivery_token")?.trim();
                let token = DeliveryToken::parse(raw_token).map_err(HarnessError::source)?;
                queue
                    .acknowledge(&consumer_id, &token)
                    .await
                    .map_err(HarnessError::source)?;
                json!({ "acknowledged": true })
            }
            CodexTool::QueueStatus => {
                let queue = &self.queue;
                serde_json::to_value(queue.status().await).map_err(|source| {
                    HarnessError::source(SerializationError {
                        context: "failed to serialize queue status: ",
                        source,
                    })
                })?
            }
            CodexTool::Register => {
                let queue = &self.queue;
                let label = parse_str(args, "label")?.trim();
                if label.is_empty() || label.len() > 120 {
                    return Err(HarnessError::source(ToolArgumentError(
                        "label must contain 1 to 120 characters".to_string(),
                    )));
                }
                let ttl = consumer_ttl(args.get("ttl_seconds").and_then(Value::as_u64));
                let make_primary = args
                    .get("make_primary")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let claim_unassigned = args
                    .get("claim_unassigned")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let registration = queue
                    .register_consumer(label.to_owned(), ttl, make_primary, claim_unassigned)
                    .await
                    .map_err(HarnessError::source)?;
                serde_json::to_value(registration).map_err(|source| {
                    HarnessError::source(SerializationError {
                        context: "failed to serialize consumer registration: ",
                        source,
                    })
                })?
            }
            CodexTool::Handoff => {
                let queue = &self.queue;
                let from = ConsumerId::parse(parse_str(args, "from_consumer_id")?.trim())
                    .map_err(HarnessError::source)?;
                let to = ConsumerId::parse(parse_str(args, "to_consumer_id")?.trim())
                    .map_err(HarnessError::source)?;
                let move_pending = args
                    .get("move_pending")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let result = queue
                    .handoff(&from, &to, move_pending)
                    .await
                    .map_err(HarnessError::source)?;
                serde_json::to_value(result).map_err(|source| {
                    HarnessError::source(SerializationError {
                        context: "failed to serialize consumer handoff: ",
                        source,
                    })
                })?
            }
            CodexTool::Claim => {
                let queue = &self.queue;
                let consumer_id = ConsumerId::parse(parse_str(args, "consumer_id")?.trim())
                    .map_err(HarnessError::source)?;
                let claim_orphaned = args
                    .get("claim_orphaned")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let claimed_events = queue
                    .claim_primary(&consumer_id, claim_orphaned)
                    .await
                    .map_err(HarnessError::source)?;
                json!({
                    "primary_consumer_id": consumer_id,
                    "claimed_events": claimed_events
                })
            }
        })
    }
}
/// The Codex queue and binding tools.
#[derive(Clone, Copy)]
pub(crate) enum CodexTool {
    BindThread,
    BindSessionStart,
    Register,
    Handoff,
    Claim,
    NextEvent,
    Ack,
    QueueStatus,
}
impl CodexTool {
    pub(crate) fn from_name(name: &str) -> Option<Self> {
        Self::ALL
            .iter()
            .copied()
            .find(|tool| tool.name().as_str() == name)
    }
    /// Whether the resident socket may call this tool.
    pub(crate) fn resident(self) -> bool {
        match self {
            Self::Register | Self::Handoff | Self::NextEvent | Self::Ack | Self::QueueStatus => {
                true
            }
            Self::BindThread | Self::BindSessionStart | Self::Claim => false,
        }
    }
}
impl ToolSet for CodexTool {
    const ALL: &'static [Self] = &[
        Self::BindThread,
        Self::BindSessionStart,
        Self::Register,
        Self::Handoff,
        Self::Claim,
        Self::NextEvent,
        Self::Ack,
        Self::QueueStatus,
    ];
    fn name(self) -> ToolName {
        match self {
            Self::BindThread => const { ToolName::fixed("bind_codex_thread") },
            Self::BindSessionStart => const { ToolName::fixed(SESSION_START_TOOL) },
            Self::Register => const { ToolName::fixed("register_event_consumer") },
            Self::Handoff => const { ToolName::fixed("handoff_event_consumer") },
            Self::Claim => const { ToolName::fixed("claim_event_consumer") },
            Self::NextEvent => const { ToolName::fixed("next_event") },
            Self::Ack => const { ToolName::fixed("ack_event") },
            Self::QueueStatus => const { ToolName::fixed("event_queue_status") },
        }
    }
    fn description(self) -> &'static str {
        match self {
            Self::BindThread => {
                "Bind live inbound Discord delivery to this exact Codex thread. Call once at startup and after resuming, forking, or switching conversations. Future events move to the new binding; old backlog is not replayed."
            }
            Self::BindSessionStart => {
                "For Codex's SessionStart hook, which fills in the session ID. Don't call it yourself; use bind_codex_thread. It binds only when no session is bound, and refuses when another one is."
            }
            Self::Register => {
                "Register this Codex conversation as an event consumer. A consumer may become primary only when no live primary exists; use handoff_event_consumer to switch deliberately."
            }
            Self::Handoff => {
                "Explicitly transfer future inbound delivery from the active primary Codex conversation to another registered consumer."
            }
            Self::Claim => {
                "Make a registered consumer primary after the previous primary has expired or released ownership. Fails while a live primary exists."
            }
            Self::NextEvent => {
                "Wait for and lease the next structured Discord event routed to this registered consumer. Call ack_event after handling it, then call next_event again."
            }
            Self::Ack => {
                "Acknowledge a leased Discord event after it has been handled successfully."
            }
            Self::QueueStatus => "Inspect the durable Codex event queue without leasing an event.",
        }
    }
    fn schema(self) -> Value {
        match self {
            Self::BindThread => json!({
                "type": "object",
                "required": ["thread_id"],
                "properties": {
                    "thread_id": { "type": "string", "minLength": 1, "maxLength": 128, "description": "Exact current CODEX_THREAD_ID; Dione never guesses among loaded threads" }
                }
            }),
            Self::BindSessionStart => json!({
                "type": "object",
                "required": ["session_id"],
                "properties": {
                    "session_id": { "type": "string", "minLength": 1, "maxLength": 128, "description": "The hook's ${session_id}" }
                }
            }),
            Self::Register => json!({
                "type": "object",
                "required": ["label"],
                "properties": {
                    "label": { "type": "string", "minLength": 1, "maxLength": 120, "description": "Human-readable conversation label; this is not an authorization token" },
                    "ttl_seconds": { "type": "integer", "minimum": 60, "maximum": 86400, "default": 900 },
                    "make_primary": { "type": "boolean", "default": false, "description": "Become the primary consumer only if no live primary exists" },
                    "claim_unassigned": { "type": "boolean", "default": false, "description": "When becoming primary, route currently unassigned events here" }
                }
            }),
            Self::Handoff => json!({
                "type": "object",
                "required": ["from_consumer_id", "to_consumer_id"],
                "properties": {
                    "from_consumer_id": { "type": "string", "description": "Current primary consumer id" },
                    "to_consumer_id": { "type": "string", "description": "Registered destination consumer id" },
                    "move_pending": { "type": "boolean", "default": false, "description": "Also move pending events and invalidate their active leases; false routes only future events" }
                }
            }),
            Self::Claim => json!({
                "type": "object",
                "required": ["consumer_id"],
                "properties": {
                    "consumer_id": { "type": "string", "description": "Registered consumer becoming primary" },
                    "claim_orphaned": { "type": "boolean", "default": false, "description": "Route unassigned events and events owned by expired consumers here, invalidating their leases" }
                }
            }),
            Self::NextEvent => json!({
                "type": "object",
                "required": ["consumer_id"],
                "properties": {
                    "consumer_id": { "type": "string", "description": "Opaque id returned by register_event_consumer" },
                    "wait_seconds": { "type": "integer", "minimum": 0, "maximum": 55, "default": 45 },
                    "lease_seconds": { "type": "integer", "minimum": 1, "maximum": 3600, "default": 120 }
                }
            }),
            Self::Ack => json!({
                "type": "object",
                "required": ["consumer_id", "delivery_token"],
                "properties": {
                    "consumer_id": { "type": "string", "description": "Consumer that owns the lease" },
                    "delivery_token": { "type": "string", "description": "Opaque token returned by next_event" }
                }
            }),
            Self::QueueStatus => json!({
                "type": "object",
                "properties": {}
            }),
        }
    }
}
#[derive(Debug, Error)]
#[error("{0}")]
pub(super) struct ToolArgumentError(pub(super) String);
#[derive(Debug, Error)]
#[error("{context}{source}")]
struct SerializationError {
    context: &'static str,
    #[source]
    source: serde_json::Error,
}
fn parse_str<'a>(args: &'a Value, field: &'static str) -> Result<&'a str, HarnessError> {
    required_str(args, field).map_err(HarnessError::source)
}
