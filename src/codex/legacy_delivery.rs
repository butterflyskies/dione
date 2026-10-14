//! Reads the historical Discord notification format without rewriting payloads.

use crate::{
    attention::{
        delivery::{AttentionDirective, OwnedAttentionDescriptor},
        types::{RecordId, RecordIdError},
    },
    core::{
        ActorId, ActorRef, ConversationId, ConversationRef, MessageId, MessageRef, ModuleInstanceId,
    },
};
use serde_json::Value;
use std::num::NonZeroU64;
use thiserror::Error;

/// The explicit configured owner of legacy inbox payloads that predate module identities.
#[derive(Debug, Clone)]
pub struct LegacyDiscordScope(ModuleInstanceId);

impl LegacyDiscordScope {
    /// Assigns historical payloads to the configured Discord module instance.
    pub fn new(module: ModuleInstanceId) -> Self {
        Self(module)
    }
    pub(crate) fn module(&self) -> &ModuleInstanceId {
        &self.0
    }
}

/// A malformed managed payload; its original bytes are not changed.
#[derive(Debug, Error)]
#[error("invalid legacy attention delivery: {kind}")]
pub struct LegacyDeliveryError {
    #[source]
    kind: LegacyDeliveryErrorKind,
}

#[derive(Debug, Error)]
enum LegacyDeliveryErrorKind {
    #[error("missing or malformed {0}")]
    Field(&'static str),
    #[error("attention markers require a message create event")]
    EventKind,
    #[error(transparent)]
    Record(#[from] RecordIdError),
}

fn field(name: &'static str) -> LegacyDeliveryError {
    LegacyDeliveryError {
        kind: LegacyDeliveryErrorKind::Field(name),
    }
}

pub(crate) fn decode_attention(
    payload: &Value,
    scope: &LegacyDiscordScope,
) -> Result<Option<OwnedAttentionDescriptor>, LegacyDeliveryError> {
    let Some(meta) = payload.pointer("/params/meta").and_then(Value::as_object) else {
        return Ok(None);
    };
    let delivery = meta.get("attention_delivery");
    let record = meta.get("attention_record");
    if delivery.is_none() && record.is_none() {
        return Ok(None);
    }
    if let Some(method) = payload.get("method")
        && method.as_str() != Some("notifications/claude/channel")
    {
        return Err(field("channel notification method"));
    }
    let directive = match delivery.and_then(Value::as_str) {
        Some("prompt") => AttentionDirective::Prompt,
        Some("next_turn") => AttentionDirective::NextTurn,
        _ => return Err(field("attention_delivery")),
    };
    let record = RecordId::new(
        record
            .and_then(Value::as_str)
            .ok_or_else(|| field("attention_record"))?,
    )
    .map_err(|error| LegacyDeliveryError {
        kind: LegacyDeliveryErrorKind::Record(error),
    })?;
    if let Some(kind) = meta.get("type")
        && kind.as_str() != Some("message")
    {
        return Err(LegacyDeliveryError {
            kind: LegacyDeliveryErrorKind::EventKind,
        });
    }
    let numeric = |name: &'static str| -> Result<NonZeroU64, LegacyDeliveryError> {
        meta.get(name)
            .and_then(Value::as_str)
            .and_then(|value| value.parse::<u64>().ok())
            .and_then(NonZeroU64::new)
            .ok_or_else(|| field(name))
    };
    let source = MessageRef::new(
        ConversationRef::new(
            scope.0.clone(),
            ConversationId::numeric(numeric("chat_id")?),
        ),
        MessageId::numeric(numeric("message_id")?),
    );
    let author = ActorRef::new(scope.0.clone(), ActorId::numeric(numeric("user_id")?));
    let original_text = payload
        .pointer("/params/content")
        .and_then(Value::as_str)
        .ok_or_else(|| field("content"))?
        .to_owned();
    Ok(Some(OwnedAttentionDescriptor::new(
        record,
        directive,
        source,
        author,
        original_text,
    )))
}
