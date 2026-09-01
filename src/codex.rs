//! Durable delivery for Codex.
//!
//! Codex cannot turn unsolicited MCP notifications into new turns. In Codex
//! mode, Dione therefore persists accepted Discord events. Codex conversations
//! may pull them explicitly, or a live app-server worker may inject them into
//! one exact thread. Consumers lease an event, handle it, then acknowledge the
//! lease. Expired leases become eligible for redelivery.

mod app_server;
pub mod domain;

pub use app_server::{CodexDeliveryConfig, CodexDeliveryError, run_delivery_worker};
use camino::{Utf8Path, Utf8PathBuf};
use chrono::{DateTime, TimeDelta, Utc};
use clap::ValueEnum;
use domain::{
    ContentHash, DiscordPublishedMessageId, DiscordTargetId, EvidenceDigest, Generation,
    GenerationExpiry, GenerationId, LogicalConsumer, LogicalConsumerName, LogicalConsumerState,
    PrivateEvidencePointer, PublicationAttemptExpiry, PublicationNonce, PublicationSaga,
    PublicationStartedAt, PublicationState, Quarantine, QuarantineCreatedAt, QuarantineEvidence,
    QuarantineReason, RenewalSecretHash, RuntimeConsumerId, SessionCoordinate, TurnCoordinate,
};
use fs2::FileExt;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use serenity::model::id::MessageId;
use sha2::{Digest as _, Sha256};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    fs::{File, OpenOptions},
    io::{self, Write},
    sync::Arc,
    time::Duration,
};
use thiserror::Error;
use tokio::sync::{Mutex, Notify};

const INBOX_FILE_NAME: &str = "codex-inbox.json";
const LOCK_FILE_NAME: &str = "codex-inbox.lock";
const MAX_WAIT: Duration = Duration::from_secs(55);
const DEFAULT_WAIT: Duration = Duration::from_secs(45);
const MAX_LEASE: Duration = Duration::from_secs(60 * 60);
const DEFAULT_LEASE: Duration = Duration::from_secs(2 * 60);
const MAX_CONSUMER_TTL: Duration = Duration::from_secs(24 * 60 * 60);
const DEFAULT_CONSUMER_TTL: Duration = Duration::from_secs(15 * 60);
const MAX_PROCESSED_MESSAGE_IDS: usize = 10_000;
const LIVE_CONSUMER_LABEL: &str = "dione-live-app-server";
const PUBLICATION_HORIZON: Duration = Duration::from_secs(2 * 60);
const RUNTIME_SCHEMA_VERSION: u8 = 2;

const fn legacy_runtime_schema_version() -> u8 {
    1
}

/// Determines how inbound Discord events are delivered to an agent harness.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum, Default)]
pub enum TransportMode {
    /// Emit Claude Code channel notifications on MCP stdout.
    #[default]
    ClaudeCode,
    /// Persist events for explicit pull through MCP tools.
    Codex,
    /// Persist events for a DSH-native plugin without starting Codex live delivery.
    Dsh,
}

/// Opaque acknowledgement token for one active event lease.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct DeliveryToken(String);

impl DeliveryToken {
    pub fn parse(value: &str) -> Result<Self, CodexQueueError> {
        let value = value.trim();
        if value.is_empty() || value.len() > 128 {
            return Err(CodexQueueError::InvalidDeliveryToken);
        }
        Ok(Self(value.to_owned()))
    }

    fn new(event_id: EventId, generation: u64) -> Self {
        Self(format!("dione-{event_id}-{generation}"))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Monotonic identifier for one event in the durable Codex inbox.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct EventId(u64);

impl EventId {
    pub fn new(value: u64) -> Self {
        Self(value)
    }
}

impl std::fmt::Display for EventId {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(formatter)
    }
}

/// Validate an ASCII identifier: non-empty, max `max_len` bytes, `[A-Za-z0-9_-]` only.
fn validate_ascii_id(value: &str, max_len: usize) -> bool {
    !value.is_empty()
        && value.len() <= max_len
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
}

/// Exact Codex conversation receiving live inbound delivery.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize)]
#[serde(transparent)]
pub struct CodexThreadId(String);

impl CodexThreadId {
    pub fn parse(value: &str) -> Result<Self, CodexQueueError> {
        let value = value.trim();
        if !validate_ascii_id(value, 128) {
            return Err(CodexQueueError::InvalidThreadId);
        }
        Ok(Self(value.to_owned()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::str::FromStr for CodexThreadId {
    type Err = CodexQueueError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::parse(value)
    }
}

impl std::fmt::Display for CodexThreadId {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(formatter)
    }
}

impl<'de> Deserialize<'de> for CodexThreadId {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        Self::parse(&value).map_err(serde::de::Error::custom)
    }
}

/// Discord snowflake cached for durable event deduplication.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct DiscordMessageId(MessageId);

impl Serialize for DiscordMessageId {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.collect_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for DiscordMessageId {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        let raw = value.parse::<u64>().map_err(serde::de::Error::custom)?;
        let id = crate::mcp::ids::Snowflake::new(raw)
            .map(crate::mcp::ids::Snowflake::message)
            .ok_or_else(|| serde::de::Error::custom("Discord message ID must be non-zero"))?;
        Ok(Self(id))
    }
}

/// Opaque identifier for one Codex conversation consuming inbound events.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ConsumerId(String);

impl ConsumerId {
    pub fn parse(value: &str) -> Result<Self, CodexQueueError> {
        let value = value.trim();
        if !validate_ascii_id(value, 128) {
            return Err(CodexQueueError::InvalidConsumerId);
        }
        Ok(Self(value.to_owned()))
    }

    fn new(generation: u64) -> Self {
        Self(format!("codex-consumer-{generation}"))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ConsumerRegistration {
    id: ConsumerId,
    label: String,
    expires_at: DateTime<Utc>,
    #[serde(default = "default_consumer_ttl_seconds")]
    ttl_seconds: u64,
}

impl ConsumerRegistration {
    fn ttl(&self) -> Duration {
        Duration::from_secs(self.ttl_seconds).min(MAX_CONSUMER_TTL)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Lease {
    token: DeliveryToken,
    #[serde(default)]
    consumer_id: Option<ConsumerId>,
    expires_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct QueuedEvent {
    id: EventId,
    payload: Value,
    #[serde(default)]
    discord_message_id: Option<DiscordMessageId>,
    #[serde(default)]
    consumer_id: Option<ConsumerId>,
    /// Exact live thread binding at ingress. Pull consumers leave this unset.
    #[serde(default)]
    live_thread_id: Option<CodexThreadId>,
    #[serde(default)]
    lease: Option<Lease>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct InboxState {
    #[serde(default = "legacy_runtime_schema_version")]
    schema_version: u8,
    next_id: u64,
    #[serde(default)]
    next_lease_generation: u64,
    #[serde(default)]
    next_consumer_generation: u64,
    #[serde(default)]
    primary_consumer: Option<ConsumerId>,
    #[serde(default)]
    live_thread_id: Option<CodexThreadId>,
    #[serde(default)]
    consumers: Vec<ConsumerRegistration>,
    #[serde(default)]
    processed_message_ids: VecDeque<DiscordMessageId>,
    #[serde(default)]
    logical_consumers: Vec<LogicalConsumer>,
    #[serde(default)]
    generations: Vec<Generation>,
    #[serde(default)]
    publication_sagas: Vec<PublicationSaga>,
    entries: VecDeque<QueuedEvent>,
}

impl Default for InboxState {
    fn default() -> Self {
        Self {
            schema_version: RUNTIME_SCHEMA_VERSION,
            next_id: 0,
            next_lease_generation: 0,
            next_consumer_generation: 0,
            primary_consumer: None,
            live_thread_id: None,
            consumers: Vec::new(),
            processed_message_ids: VecDeque::new(),
            logical_consumers: Vec::new(),
            generations: Vec::new(),
            publication_sagas: Vec::new(),
            entries: VecDeque::new(),
        }
    }
}

struct DurableInbox {
    path: Utf8PathBuf,
    temporary_path: Utf8PathBuf,
    _lock_file: File,
    state: InboxState,
    message_ids: HashSet<DiscordMessageId>,
    processed_message_ids: HashSet<DiscordMessageId>,
}

/// A single-owner, durable queue shared by Discord ingress and MCP pull tools.
#[derive(Clone)]
pub struct CodexEventQueue {
    inbox: Arc<Mutex<DurableInbox>>,
    changed: Arc<Notify>,
}

/// Event returned to a Codex consumer under a time-bounded lease.
#[derive(Debug, Clone, Serialize)]
pub struct LeasedEvent {
    pub event_id: EventId,
    pub delivery_token: DeliveryToken,
    pub lease_expires_at: DateTime<Utc>,
    pub consumer_id: ConsumerId,
    /// Structured MCP notification. User-authored content remains data.
    pub event: Value,
    /// Existing durable publication state, if this event has entered a saga.
    /// A published redelivery must skip the model and ACK the canonical result.
    pub publication: Option<PublicationState>,
}

/// Queue status for diagnostics and operational checks.
#[derive(Debug, Clone, Serialize)]
pub struct QueueStatus {
    pub queued: usize,
    pub leased: usize,
    pub next_event_id: EventId,
    pub primary_consumer: Option<ConsumerId>,
    pub consumers: Vec<ConsumerStatus>,
    pub unassigned: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct ConsumerStatus {
    pub consumer_id: ConsumerId,
    pub label: String,
    pub expires_at: DateTime<Utc>,
    pub primary: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct ConsumerRegistrationResult {
    pub consumer_id: ConsumerId,
    pub primary: bool,
    pub expires_at: DateTime<Utc>,
}

/// Result of idempotently ensuring one stable logical consumer generation.
#[derive(Debug, Clone, Serialize)]
pub struct LogicalConsumerRegistrationResult {
    pub logical_consumer: LogicalConsumerName,
    pub generation_id: GenerationId,
    pub consumer_id: ConsumerId,
    pub primary: bool,
    pub expires_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize)]
pub struct LogicalConsumerStatus {
    pub logical_consumer: LogicalConsumerName,
    pub generation_id: GenerationId,
    pub expires_at: DateTime<Utc>,
    pub queued: usize,
    pub leased: usize,
}

/// Result of beginning or resuming one bounded Discord publication saga.
#[derive(Debug, Clone, Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum PublicationAttemptResult {
    Send {
        nonce: PublicationNonce,
        attempt: u8,
        content_hash: ContentHash,
    },
    Published {
        message_id: DiscordPublishedMessageId,
    },
    Ambiguous,
    InFlight,
}

#[derive(Debug, Clone, Serialize)]
pub struct HandoffResult {
    pub previous_consumer_id: ConsumerId,
    pub primary_consumer_id: ConsumerId,
    pub moved_pending: usize,
    pub invalidated_leases: usize,
}

#[derive(Debug, Error)]
#[non_exhaustive]
pub enum CodexQueueError {
    #[error("failed to access Codex inbox `{path}`")]
    InboxIo {
        path: Utf8PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("failed to decode Codex inbox `{path}`")]
    InboxDecode {
        path: Utf8PathBuf,
        #[source]
        source: serde_json::Error,
    },
    #[error("another Dione process owns Codex inbox `{path}`")]
    InboxLocked { path: Utf8PathBuf },
    #[error("invalid delivery token")]
    InvalidDeliveryToken,
    #[error("invalid consumer id")]
    InvalidConsumerId,
    #[error("invalid Codex thread id")]
    InvalidThreadId,
    #[error("consumer is unknown or expired")]
    UnknownConsumer,
    #[error("consumer is not the active primary")]
    NotPrimaryConsumer,
    #[error("an active primary consumer already exists")]
    PrimaryConsumerExists,
    #[error("delivery token is unknown or its lease expired")]
    UnknownDeliveryToken,
    #[error("invalid renewal secret")]
    InvalidRenewalSecret,
    #[error("renewal secret does not match the logical consumer")]
    RenewalSecretMismatch,
    #[error("logical consumer is quarantined")]
    LogicalConsumerQuarantined,
    #[error("logical consumer is retired")]
    LogicalConsumerRetired,
    #[error("logical consumer generation does not match")]
    LogicalGenerationMismatch,
    #[error("event is not leased by this logical consumer generation")]
    LogicalEventNotOwned,
    #[error("publication request contradicts the durable saga")]
    PublicationContradiction,
    #[error("publication is durably ambiguous")]
    PublicationAmbiguous,
    #[error("publication must settle before acknowledgement")]
    PublicationNotSettled,
    #[error(transparent)]
    NativeDomain(#[from] domain::DomainError),
}

impl DurableInbox {
    fn validate_persisted_state(state: &InboxState) -> Result<(), CodexQueueError> {
        if state.schema_version != RUNTIME_SCHEMA_VERSION {
            return Err(domain::DomainError::UnsupportedSchemaVersion.into());
        }
        let consumer_ids: HashSet<_> = state.consumers.iter().map(|c| c.id.clone()).collect();
        if consumer_ids.len() != state.consumers.len() {
            return Err(domain::DomainError::DuplicateRuntimeConsumer.into());
        }
        if state
            .primary_consumer
            .as_ref()
            .is_some_and(|primary| !consumer_ids.contains(primary))
        {
            return Err(domain::DomainError::InvalidPrimaryGeneration.into());
        }
        let logical_names: HashSet<_> = state
            .logical_consumers
            .iter()
            .map(|consumer| consumer.name.clone())
            .collect();
        if logical_names.len() != state.logical_consumers.len() {
            return Err(domain::DomainError::DuplicateLogicalConsumer.into());
        }
        let generation_ids: HashSet<_> = state
            .generations
            .iter()
            .map(|generation| generation.id.clone())
            .collect();
        if generation_ids.len() != state.generations.len() {
            return Err(domain::DomainError::DuplicateGeneration.into());
        }
        let runtime_ids: HashSet<_> = state
            .generations
            .iter()
            .map(|generation| generation.runtime_consumer_id.as_str())
            .collect();
        if runtime_ids.len() != state.generations.len() {
            return Err(domain::DomainError::DuplicateRuntimeConsumer.into());
        }
        let generation_map: HashMap<_, _> = state
            .generations
            .iter()
            .map(|generation| (generation.id.clone(), generation))
            .collect();
        for generation in &state.generations {
            if !logical_names.contains(&generation.logical_consumer) {
                return Err(domain::DomainError::UnknownGenerationOwner.into());
            }
        }
        for logical in &state.logical_consumers {
            let current = match &logical.lifecycle {
                LogicalConsumerState::Active { current_generation }
                | LogicalConsumerState::Quarantined {
                    current_generation, ..
                } => current_generation,
                LogicalConsumerState::Retired => &None,
            };
            if current.as_ref().is_some_and(|id| {
                generation_map
                    .get(id)
                    .is_none_or(|generation| generation.logical_consumer != logical.name)
            }) {
                return Err(domain::DomainError::InvalidCurrentGeneration.into());
            }
        }
        let event_ids: HashSet<_> = state.entries.iter().map(|event| event.id).collect();
        if event_ids.len() != state.entries.len() {
            return Err(domain::DomainError::DuplicateEvent.into());
        }
        for event in &state.entries {
            if event
                .consumer_id
                .as_ref()
                .is_some_and(|owner| !consumer_ids.contains(owner))
                || event.lease.as_ref().is_some_and(|lease| {
                    lease.consumer_id.as_ref() != event.consumer_id.as_ref()
                        || lease
                            .consumer_id
                            .as_ref()
                            .is_some_and(|owner| !consumer_ids.contains(owner))
                })
            {
                return Err(domain::DomainError::InvalidNativeAssignment.into());
            }
        }
        if state
            .entries
            .iter()
            .map(|event| event.id.0)
            .max()
            .is_some_and(|maximum| state.next_id <= maximum)
        {
            return Err(domain::DomainError::DuplicateEvent.into());
        }
        let maximum_consumer_generation = state
            .consumers
            .iter()
            .filter_map(|consumer| {
                consumer
                    .id
                    .as_str()
                    .strip_prefix("codex-consumer-")?
                    .parse::<u64>()
                    .ok()
            })
            .chain(state.generations.iter().filter_map(|generation| {
                generation
                    .id
                    .as_str()
                    .strip_prefix("generation-")?
                    .parse::<u64>()
                    .ok()
            }))
            .max();
        if maximum_consumer_generation
            .is_some_and(|maximum| state.next_consumer_generation <= maximum)
        {
            return Err(domain::DomainError::DuplicateRuntimeConsumer.into());
        }
        let maximum_lease_generation = state
            .entries
            .iter()
            .filter_map(|event| event.lease.as_ref())
            .filter_map(|lease| lease.token.as_str().rsplit('-').next()?.parse::<u64>().ok())
            .max();
        if maximum_lease_generation.is_some_and(|maximum| state.next_lease_generation <= maximum) {
            return Err(domain::DomainError::InvalidNativeAssignment.into());
        }
        if state.next_id == u64::MAX
            || state.next_consumer_generation == u64::MAX
            || state.next_lease_generation == u64::MAX
        {
            return Err(domain::DomainError::InvalidNativeAssignment.into());
        }
        let primary_generations: Vec<_> = state
            .generations
            .iter()
            .filter(|generation| generation.primary)
            .collect();
        if primary_generations.len() > 1 {
            return Err(domain::DomainError::MultiplePrimaryGenerations.into());
        }
        if let Some(primary_generation) = primary_generations.first() {
            let correlated = state.primary_consumer.as_ref().is_some_and(|primary| {
                primary.as_str() == primary_generation.runtime_consumer_id.as_str()
            }) && state.logical_consumers.iter().any(|logical| {
                logical.name == primary_generation.logical_consumer
                    && matches!(&logical.lifecycle, LogicalConsumerState::Active { current_generation: Some(current) } if current == &primary_generation.id)
            });
            if !correlated {
                return Err(domain::DomainError::InvalidPrimaryGeneration.into());
            }
        }
        if let Some(primary) = &state.primary_consumer
            && let Some(generation) = state.generations.iter().find(|generation| {
                generation.runtime_consumer_id.as_str() == primary.as_str()
            })
            && (!generation.primary
                || !state.logical_consumers.iter().any(|logical| {
                    logical.name == generation.logical_consumer
                        && matches!(&logical.lifecycle, LogicalConsumerState::Active { current_generation: Some(current) } if current == &generation.id)
                }))
        {
            return Err(domain::DomainError::InvalidPrimaryGeneration.into());
        }
        let saga_events: HashSet<_> = state
            .publication_sagas
            .iter()
            .map(|saga| saga.event_id)
            .collect();
        if saga_events.len() != state.publication_sagas.len() {
            return Err(domain::DomainError::DuplicatePublicationSaga.into());
        }
        let nonces: HashSet<_> = state
            .publication_sagas
            .iter()
            .map(|saga| saga.nonce.clone())
            .collect();
        if nonces.len() != state.publication_sagas.len() {
            return Err(domain::DomainError::DuplicatePublicationNonce.into());
        }
        let mut published = HashSet::new();
        for saga in &state.publication_sagas {
            if !event_ids.contains(&saga.event_id)
                || !generation_ids.contains(&saga.generation_id)
                || !(1..=2).contains(&saga.attempts_started)
            {
                return Err(domain::DomainError::InvalidPublicationReference.into());
            }
            let generation = generation_map
                .get(&saga.generation_id)
                .ok_or(domain::DomainError::InvalidPublicationReference)?;
            let event = state
                .entries
                .iter()
                .find(|event| event.id == saga.event_id)
                .ok_or(domain::DomainError::InvalidPublicationReference)?;
            if event
                .consumer_id
                .as_ref()
                .is_none_or(|owner| owner.as_str() != generation.runtime_consumer_id.as_str())
            {
                return Err(domain::DomainError::InvalidPublicationReference.into());
            }
            match saga.publication {
                PublicationState::Intent {
                    active_attempt,
                    attempt_expires_at,
                } => {
                    if active_attempt.is_some() != attempt_expires_at.is_some()
                        || active_attempt
                            .is_some_and(|attempt| attempt == 0 || attempt > saga.attempts_started)
                    {
                        return Err(domain::DomainError::InvalidPublicationAttempts.into());
                    }
                }
                PublicationState::Published { message_id } => {
                    if !published.insert(message_id) {
                        return Err(domain::DomainError::DuplicatePublishedMessage.into());
                    }
                }
                PublicationState::Ambiguous => {}
            }
        }
        for logical in &state.logical_consumers {
            if let LogicalConsumerState::Quarantined { quarantine, .. } = &logical.lifecycle {
                let generation = generation_map
                    .get(&quarantine.observed_generation_id)
                    .ok_or(domain::DomainError::InvalidQuarantineReference)?;
                if generation.logical_consumer != logical.name
                    || !event_ids.contains(&quarantine.event_id)
                {
                    return Err(domain::DomainError::InvalidQuarantineReference.into());
                }
                let event = state
                    .entries
                    .iter()
                    .find(|event| event.id == quarantine.event_id)
                    .ok_or(domain::DomainError::InvalidQuarantineReference)?;
                if event
                    .consumer_id
                    .as_ref()
                    .is_none_or(|owner| owner.as_str() != generation.runtime_consumer_id.as_str())
                {
                    return Err(domain::DomainError::InvalidQuarantineAssignment.into());
                }
                if matches!(quarantine.reason, QuarantineReason::PublicationAmbiguous)
                    && !state.publication_sagas.iter().any(|saga| {
                        saga.event_id == quarantine.event_id
                            && saga.generation_id == quarantine.observed_generation_id
                            && matches!(saga.publication, PublicationState::Ambiguous)
                    })
                {
                    return Err(domain::DomainError::InvalidPublicationReference.into());
                }
            }
        }
        Ok(())
    }

    fn authorize_logical_generation(
        &self,
        logical_name: &LogicalConsumerName,
        renewal_secret_hash: &RenewalSecretHash,
        generation_id: &GenerationId,
        now: DateTime<Utc>,
    ) -> Result<ConsumerId, CodexQueueError> {
        let logical = self
            .state
            .logical_consumers
            .iter()
            .find(|candidate| candidate.name == *logical_name)
            .ok_or(CodexQueueError::LogicalGenerationMismatch)?;
        if logical.renewal_secret_hash != *renewal_secret_hash {
            return Err(CodexQueueError::RenewalSecretMismatch);
        }
        match &logical.lifecycle {
            LogicalConsumerState::Quarantined { .. } => {
                return Err(CodexQueueError::LogicalConsumerQuarantined);
            }
            LogicalConsumerState::Retired => return Err(CodexQueueError::LogicalConsumerRetired),
            LogicalConsumerState::Active { current_generation }
                if current_generation.as_ref() != Some(generation_id) =>
            {
                return Err(CodexQueueError::LogicalGenerationMismatch);
            }
            LogicalConsumerState::Active { .. } => {}
        }
        let generation = self
            .state
            .generations
            .iter()
            .find(|candidate| {
                candidate.id == *generation_id
                    && candidate.logical_consumer == *logical_name
                    && candidate.expires_at.get() > now
            })
            .ok_or(CodexQueueError::LogicalGenerationMismatch)?;
        self.state
            .consumers
            .iter()
            .find(|registration| {
                registration.id.as_str() == generation.runtime_consumer_id.as_str()
                    && registration.expires_at > now
            })
            .map(|registration| registration.id.clone())
            .ok_or(CodexQueueError::UnknownConsumer)
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "the read-only fence checks every event authority coordinate before policy work"
    )]
    fn validate_publication_authority(
        &self,
        logical_name: &LogicalConsumerName,
        renewal_secret_hash: &RenewalSecretHash,
        generation_id: &GenerationId,
        event_id: EventId,
        delivery_token: &DeliveryToken,
        target_id: u64,
        reply_to_message_id: u64,
        now: DateTime<Utc>,
    ) -> Result<(), CodexQueueError> {
        let consumer_id = self.authorize_logical_generation(
            logical_name,
            renewal_secret_hash,
            generation_id,
            now,
        )?;
        let event = self
            .state
            .entries
            .iter()
            .find(|event| event.id == event_id)
            .ok_or(CodexQueueError::LogicalEventNotOwned)?;
        let owned = event.consumer_id.as_ref() == Some(&consumer_id)
            && event.lease.as_ref().is_some_and(|lease| {
                lease.token == *delivery_token
                    && lease.expires_at > now
                    && lease.consumer_id.as_ref() == Some(&consumer_id)
            });
        if !owned
            || event_target_id(&event.payload) != Some(target_id)
            || event_message_id(&event.payload) != Some(reply_to_message_id)
        {
            return Err(CodexQueueError::LogicalEventNotOwned);
        }
        Ok(())
    }

    fn load(state_dir: &Utf8Path) -> Result<Self, CodexQueueError> {
        std::fs::create_dir_all(state_dir.as_std_path()).map_err(|source| {
            CodexQueueError::InboxIo {
                path: state_dir.to_owned(),
                source,
            }
        })?;

        let lock_path = state_dir.join(LOCK_FILE_NAME);
        let lock_file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(lock_path.as_std_path())
            .map_err(|source| CodexQueueError::InboxIo {
                path: lock_path.clone(),
                source,
            })?;
        lock_file
            .try_lock_exclusive()
            .map_err(|_| CodexQueueError::InboxLocked {
                path: lock_path.clone(),
            })?;

        let path = state_dir.join(INBOX_FILE_NAME);
        let temporary_path = state_dir.join(format!("{INBOX_FILE_NAME}.tmp"));
        let mut state: InboxState = match std::fs::read(path.as_std_path()) {
            Ok(bytes) => {
                serde_json::from_slice(&bytes).map_err(|source| CodexQueueError::InboxDecode {
                    path: path.clone(),
                    source,
                })?
            }
            Err(source) if source.kind() == io::ErrorKind::NotFound => InboxState::default(),
            Err(source) => {
                return Err(CodexQueueError::InboxIo {
                    path: path.clone(),
                    source,
                });
            }
        };
        if state.schema_version == 1 {
            state.next_id = state
                .entries
                .iter()
                .map(|event| event.id.0.saturating_add(1))
                .max()
                .unwrap_or(state.next_id)
                .max(state.next_id);
            state.next_consumer_generation = state
                .consumers
                .iter()
                .filter_map(|consumer| {
                    consumer
                        .id
                        .as_str()
                        .strip_prefix("codex-consumer-")?
                        .parse::<u64>()
                        .ok()
                        .map(|generation| generation.saturating_add(1))
                })
                .chain(state.generations.iter().filter_map(|generation| {
                    generation
                        .id
                        .as_str()
                        .strip_prefix("generation-")?
                        .parse::<u64>()
                        .ok()
                        .map(|generation| generation.saturating_add(1))
                }))
                .max()
                .unwrap_or(state.next_consumer_generation)
                .max(state.next_consumer_generation);
            state.next_lease_generation = state
                .entries
                .iter()
                .filter_map(|event| event.lease.as_ref())
                .filter_map(|lease| {
                    lease
                        .token
                        .as_str()
                        .rsplit('-')
                        .next()?
                        .parse::<u64>()
                        .ok()
                        .map(|generation| generation.saturating_add(1))
                })
                .max()
                .unwrap_or(state.next_lease_generation)
                .max(state.next_lease_generation);
            state.schema_version = RUNTIME_SCHEMA_VERSION;
        }
        for event in &mut state.entries {
            if event.discord_message_id.is_none() {
                event.discord_message_id = discord_message_id(&event.payload);
            }
        }
        Self::validate_persisted_state(&state)?;
        let message_ids = state
            .entries
            .iter()
            .filter_map(|event| event.discord_message_id)
            .collect();
        let processed_message_ids = state.processed_message_ids.iter().cloned().collect();
        Ok(Self {
            path,
            temporary_path,
            _lock_file: lock_file,
            state,
            message_ids,
            processed_message_ids,
        })
    }

    fn enqueue(&mut self, payload: Value) -> Result<bool, CodexQueueError> {
        let now = Utc::now();
        self.expire_consumers(now);
        let discord_message_id = discord_message_id(&payload);
        if discord_message_id.as_ref().is_some_and(|id| {
            self.message_ids.contains(id) || self.processed_message_ids.contains(id)
        }) {
            return Ok(false);
        }

        self.transaction(move |inbox| {
            let id = EventId::new(inbox.state.next_id);
            inbox.state.next_id = inbox
                .state
                .next_id
                .checked_add(1)
                .filter(|next| *next != u64::MAX)
                .ok_or(domain::DomainError::DuplicateEvent)?;
            if let Some(message_id) = &discord_message_id {
                inbox.message_ids.insert(*message_id);
            }
            inbox.state.entries.push_back(QueuedEvent {
                id,
                payload,
                discord_message_id,
                consumer_id: inbox.state.primary_consumer.clone(),
                live_thread_id: inbox.live_event_thread_id(),
                lease: None,
            });
            Ok(true)
        })
    }

    fn lease_next(
        &mut self,
        consumer_id: &ConsumerId,
        now: DateTime<Utc>,
        lease_duration: Duration,
        live_thread_id: Option<&CodexThreadId>,
    ) -> Result<Option<LeasedEvent>, CodexQueueError> {
        self.transaction(|inbox| {
            inbox.touch_consumer(consumer_id, now)?;
            for event in &mut inbox.state.entries {
                if event
                    .lease
                    .as_ref()
                    .is_some_and(|lease| lease.expires_at <= now)
                {
                    event.lease = None;
                }
            }

            let Some(index) = inbox.state.entries.iter().position(|event| {
                event.lease.is_none()
                    && event.consumer_id.as_ref() == Some(consumer_id)
                    && live_thread_id
                        .is_none_or(|thread_id| event.live_thread_id.as_ref() == Some(thread_id))
            }) else {
                return Ok(None);
            };

            let generation = inbox.state.next_lease_generation;
            inbox.state.next_lease_generation = generation
                .checked_add(1)
                .filter(|next| *next != u64::MAX)
                .ok_or(domain::DomainError::InvalidNativeAssignment)?;
            let event_id = inbox.state.entries[index].id;
            let publication = inbox
                .state
                .publication_sagas
                .iter()
                .find(|saga| saga.event_id == event_id)
                .map(|saga| saga.publication.clone());
            let event = &mut inbox.state.entries[index];
            let token = DeliveryToken::new(event.id, generation);
            let expires_at = now + duration_delta(lease_duration);
            event.lease = Some(Lease {
                token: token.clone(),
                consumer_id: Some(consumer_id.clone()),
                expires_at,
            });
            Ok(Some(LeasedEvent {
                event_id: event.id,
                delivery_token: token,
                lease_expires_at: expires_at,
                consumer_id: consumer_id.clone(),
                event: event.payload.clone(),
                publication,
            }))
        })
    }

    fn lease_next_logical(
        &mut self,
        logical_name: LogicalConsumerName,
        renewal_secret_hash: RenewalSecretHash,
        generation_id: GenerationId,
        now: DateTime<Utc>,
        lease_duration: Duration,
    ) -> Result<Option<LeasedEvent>, CodexQueueError> {
        self.transaction(move |inbox| {
            inbox.expire_consumers(now);
            let consumer_id = inbox.authorize_logical_generation(
                &logical_name,
                &renewal_secret_hash,
                &generation_id,
                now,
            )?;
            inbox.touch_consumer(&consumer_id, now)?;
            for event in &mut inbox.state.entries {
                if event
                    .lease
                    .as_ref()
                    .is_some_and(|lease| lease.expires_at <= now)
                {
                    event.lease = None;
                }
            }
            let Some(index) = inbox.state.entries.iter().position(|event| {
                event.lease.is_none() && event.consumer_id.as_ref() == Some(&consumer_id)
            }) else {
                return Ok(None);
            };
            let lease_generation = inbox.state.next_lease_generation;
            inbox.state.next_lease_generation = lease_generation
                .checked_add(1)
                .filter(|next| *next != u64::MAX)
                .ok_or(domain::DomainError::InvalidNativeAssignment)?;
            let event_id = inbox.state.entries[index].id;
            let publication = inbox
                .state
                .publication_sagas
                .iter()
                .find(|saga| saga.event_id == event_id)
                .map(|saga| saga.publication.clone());
            let event = &mut inbox.state.entries[index];
            let token = DeliveryToken::new(event.id, lease_generation);
            let expires_at = now + duration_delta(lease_duration);
            event.lease = Some(Lease {
                token: token.clone(),
                consumer_id: Some(consumer_id.clone()),
                expires_at,
            });
            Ok(Some(LeasedEvent {
                event_id: event.id,
                delivery_token: token,
                lease_expires_at: expires_at,
                consumer_id,
                event: event.payload.clone(),
                publication,
            }))
        })
    }

    fn bind_live_thread(
        &mut self,
        thread_id: Option<CodexThreadId>,
    ) -> Result<(), CodexQueueError> {
        self.transaction(move |inbox| {
            inbox.state.live_thread_id = thread_id;
            Ok(())
        })
    }

    fn live_event_thread_id(&self) -> Option<CodexThreadId> {
        let primary = self.state.primary_consumer.as_ref()?;
        self.state
            .consumers
            .iter()
            .find(|consumer| consumer.id == *primary && consumer.label == LIVE_CONSUMER_LABEL)?;
        self.state.live_thread_id.clone()
    }

    fn acknowledge(
        &mut self,
        consumer_id: &ConsumerId,
        token: &DeliveryToken,
        now: DateTime<Utc>,
    ) -> Result<(), CodexQueueError> {
        self.transaction(|inbox| {
            inbox.touch_consumer(consumer_id, now)?;
            let Some(index) = inbox.state.entries.iter().position(|event| {
                event.lease.as_ref().is_some_and(|lease| {
                    lease.token == *token && lease.consumer_id.as_ref() == Some(consumer_id)
                })
            }) else {
                return Err(CodexQueueError::UnknownDeliveryToken);
            };
            if inbox
                .state
                .publication_sagas
                .iter()
                .any(|saga| saga.event_id == inbox.state.entries[index].id)
            {
                return Err(CodexQueueError::PublicationNotSettled);
            }
            let Some(removed) = inbox.state.entries.remove(index) else {
                return Err(CodexQueueError::UnknownDeliveryToken);
            };
            if let Some(message_id) = removed.discord_message_id {
                inbox.message_ids.remove(&message_id);
                inbox.remember_processed_message(message_id);
            }
            Ok(())
        })
    }

    fn acknowledge_logical_silence(
        &mut self,
        logical_name: LogicalConsumerName,
        renewal_secret_hash: RenewalSecretHash,
        generation_id: GenerationId,
        token: DeliveryToken,
        now: DateTime<Utc>,
    ) -> Result<(), CodexQueueError> {
        self.transaction(move |inbox| {
            inbox.expire_consumers(now);
            let consumer_id = inbox.authorize_logical_generation(
                &logical_name,
                &renewal_secret_hash,
                &generation_id,
                now,
            )?;
            inbox.touch_consumer(&consumer_id, now)?;
            let Some(index) = inbox.state.entries.iter().position(|event| {
                event.lease.as_ref().is_some_and(|lease| {
                    lease.token == token
                        && lease.expires_at > now
                        && lease.consumer_id.as_ref() == Some(&consumer_id)
                })
            }) else {
                return Err(CodexQueueError::UnknownDeliveryToken);
            };
            if inbox
                .state
                .publication_sagas
                .iter()
                .any(|saga| saga.event_id == inbox.state.entries[index].id)
            {
                return Err(CodexQueueError::PublicationNotSettled);
            }
            let removed = inbox
                .state
                .entries
                .remove(index)
                .ok_or(CodexQueueError::UnknownDeliveryToken)?;
            if let Some(message_id) = removed.discord_message_id {
                inbox.message_ids.remove(&message_id);
                inbox.remember_processed_message(message_id);
            }
            Ok(())
        })
    }

    fn acknowledge_logical_published(
        &mut self,
        logical_name: LogicalConsumerName,
        renewal_secret_hash: RenewalSecretHash,
        generation_id: GenerationId,
        token: DeliveryToken,
        now: DateTime<Utc>,
    ) -> Result<DiscordPublishedMessageId, CodexQueueError> {
        self.transaction(move |inbox| {
            inbox.expire_consumers(now);
            let consumer_id = inbox.authorize_logical_generation(
                &logical_name,
                &renewal_secret_hash,
                &generation_id,
                now,
            )?;
            inbox.touch_consumer(&consumer_id, now)?;
            let Some(index) = inbox.state.entries.iter().position(|event| {
                event.lease.as_ref().is_some_and(|lease| {
                    lease.token == token
                        && lease.expires_at > now
                        && lease.consumer_id.as_ref() == Some(&consumer_id)
                })
            }) else {
                return Err(CodexQueueError::UnknownDeliveryToken);
            };
            let event_id = inbox.state.entries[index].id;
            let message_id = inbox
                .state
                .publication_sagas
                .iter()
                .find_map(|saga| {
                    (saga.event_id == event_id && saga.generation_id == generation_id)
                        .then_some(&saga.publication)
                })
                .and_then(|publication| match publication {
                    PublicationState::Published { message_id } => Some(*message_id),
                    _ => None,
                })
                .ok_or(CodexQueueError::PublicationNotSettled)?;
            let removed = inbox
                .state
                .entries
                .remove(index)
                .ok_or(CodexQueueError::UnknownDeliveryToken)?;
            inbox
                .state
                .publication_sagas
                .retain(|saga| saga.event_id != event_id || saga.generation_id != generation_id);
            if let Some(discord_message_id) = removed.discord_message_id {
                inbox.message_ids.remove(&discord_message_id);
                inbox.remember_processed_message(discord_message_id);
            }
            Ok(message_id)
        })
    }

    fn status(&mut self, now: DateTime<Utc>) -> QueueStatus {
        let active_consumers: Vec<_> = self
            .state
            .consumers
            .iter()
            .filter(|consumer| consumer.expires_at > now)
            .collect();
        let primary_consumer = self.state.primary_consumer.clone().filter(|primary| {
            active_consumers
                .iter()
                .any(|consumer| consumer.id == *primary)
        });
        QueueStatus {
            queued: self.state.entries.len(),
            leased: self
                .state
                .entries
                .iter()
                .filter(|event| {
                    event
                        .lease
                        .as_ref()
                        .is_some_and(|lease| lease.expires_at > now)
                })
                .count(),
            next_event_id: EventId::new(self.state.next_id),
            primary_consumer: primary_consumer.clone(),
            consumers: active_consumers
                .into_iter()
                .map(|consumer| ConsumerStatus {
                    consumer_id: consumer.id.clone(),
                    label: consumer.label.clone(),
                    expires_at: consumer.expires_at,
                    primary: primary_consumer.as_ref() == Some(&consumer.id),
                })
                .collect(),
            unassigned: self
                .state
                .entries
                .iter()
                .filter(|event| event.consumer_id.is_none())
                .count(),
        }
    }

    fn register_consumer(
        &mut self,
        label: String,
        now: DateTime<Utc>,
        ttl: Duration,
        make_primary: bool,
        claim_unassigned: bool,
    ) -> Result<ConsumerRegistrationResult, CodexQueueError> {
        self.transaction(move |inbox| {
            inbox.expire_consumers(now);
            if make_primary && inbox.state.primary_consumer.is_some() {
                return Err(CodexQueueError::PrimaryConsumerExists);
            }
            let generation = inbox.state.next_consumer_generation;
            inbox.state.next_consumer_generation = generation
                .checked_add(1)
                .filter(|next| *next != u64::MAX)
                .ok_or(domain::DomainError::DuplicateRuntimeConsumer)?;
            let consumer_id = ConsumerId::new(generation);
            let expires_at = now + duration_delta(ttl);
            inbox.state.consumers.push(ConsumerRegistration {
                id: consumer_id.clone(),
                label,
                expires_at,
                ttl_seconds: ttl.as_secs(),
            });
            if make_primary {
                inbox.state.primary_consumer = Some(consumer_id.clone());
                if claim_unassigned {
                    for event in &mut inbox.state.entries {
                        if event.consumer_id.is_none() {
                            event.consumer_id = Some(consumer_id.clone());
                        }
                    }
                }
            }
            Ok(ConsumerRegistrationResult {
                consumer_id,
                primary: make_primary,
                expires_at,
            })
        })
    }

    fn ensure_logical_consumer(
        &mut self,
        logical_name: LogicalConsumerName,
        renewal_secret_hash: RenewalSecretHash,
        now: DateTime<Utc>,
        ttl: Duration,
    ) -> Result<LogicalConsumerRegistrationResult, CodexQueueError> {
        self.transaction(move |inbox| {
            inbox.expire_consumers(now);
            let existing_index = inbox
                .state
                .logical_consumers
                .iter()
                .position(|consumer| consumer.name == logical_name);

            if let Some(index) = existing_index {
                let existing = &inbox.state.logical_consumers[index];
                if existing.renewal_secret_hash != renewal_secret_hash {
                    return Err(CodexQueueError::RenewalSecretMismatch);
                }
                match &existing.lifecycle {
                    LogicalConsumerState::Quarantined { .. } => {
                        return Err(CodexQueueError::LogicalConsumerQuarantined);
                    }
                    LogicalConsumerState::Retired => {
                        return Err(CodexQueueError::LogicalConsumerRetired);
                    }
                    LogicalConsumerState::Active {
                        current_generation: Some(generation_id),
                    } => {
                        if let Some(generation_index) = inbox
                            .state
                            .generations
                            .iter()
                            .position(|generation| generation.id == *generation_id)
                        {
                            let runtime_id = inbox.state.generations[generation_index]
                                .runtime_consumer_id
                                .as_str();
                            if let Some(registration_index) =
                                inbox.state.consumers.iter().position(|registration| {
                                    registration.id.as_str() == runtime_id
                                        && registration.expires_at > now
                                })
                            {
                                let expires_at = now + duration_delta(ttl);
                                inbox.state.consumers[registration_index].expires_at = expires_at;
                                inbox.state.consumers[registration_index].ttl_seconds =
                                    ttl.as_secs();
                                inbox.state.generations[generation_index].expires_at =
                                    GenerationExpiry::new(expires_at);
                                let consumer_id =
                                    inbox.state.consumers[registration_index].id.clone();
                                let primary =
                                    inbox.state.primary_consumer.as_ref() == Some(&consumer_id);
                                return Ok(LogicalConsumerRegistrationResult {
                                    logical_consumer: logical_name,
                                    generation_id: generation_id.clone(),
                                    consumer_id,
                                    primary,
                                    expires_at,
                                });
                            }
                        }
                    }
                    LogicalConsumerState::Active {
                        current_generation: None,
                    } => {}
                }
            }

            let generation_number = inbox.state.next_consumer_generation;
            inbox.state.next_consumer_generation = generation_number
                .checked_add(1)
                .filter(|next| *next != u64::MAX)
                .ok_or(domain::DomainError::DuplicateRuntimeConsumer)?;
            let consumer_id = ConsumerId::new(generation_number);
            let generation_id = GenerationId::parse(&format!("generation-{generation_number}"))?;
            let runtime_consumer_id = RuntimeConsumerId::parse(consumer_id.as_str())?;
            let expires_at = now + duration_delta(ttl);
            inbox.state.consumers.push(ConsumerRegistration {
                id: consumer_id.clone(),
                label: logical_name.as_str().to_owned(),
                expires_at,
                ttl_seconds: ttl.as_secs(),
            });
            inbox.state.generations.push(Generation {
                id: generation_id.clone(),
                logical_consumer: logical_name.clone(),
                runtime_consumer_id,
                expires_at: GenerationExpiry::new(expires_at),
                primary: false,
            });
            match existing_index {
                Some(index) => {
                    inbox.state.logical_consumers[index].lifecycle = LogicalConsumerState::Active {
                        current_generation: Some(generation_id.clone()),
                    };
                }
                None => inbox.state.logical_consumers.push(LogicalConsumer {
                    name: logical_name.clone(),
                    renewal_secret_hash,
                    lifecycle: LogicalConsumerState::Active {
                        current_generation: Some(generation_id.clone()),
                    },
                }),
            }
            Ok(LogicalConsumerRegistrationResult {
                logical_consumer: logical_name,
                generation_id,
                consumer_id,
                primary: false,
                expires_at,
            })
        })
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "each argument is a separately validated part of the durable quarantine receipt"
    )]
    fn enter_logical_quarantine(
        &mut self,
        logical_name: LogicalConsumerName,
        renewal_secret_hash: RenewalSecretHash,
        generation_id: GenerationId,
        event_id: EventId,
        delivery_token: DeliveryToken,
        reason: QuarantineReason,
        terminal_output_digest: EvidenceDigest,
        evidence_pointer: PrivateEvidencePointer,
        session: SessionCoordinate,
        turn: TurnCoordinate,
        now: DateTime<Utc>,
    ) -> Result<(), CodexQueueError> {
        self.transaction(move |inbox| {
            let consumer_index = inbox
                .state
                .logical_consumers
                .iter()
                .position(|consumer| consumer.name == logical_name)
                .ok_or(CodexQueueError::LogicalGenerationMismatch)?;
            let consumer = &inbox.state.logical_consumers[consumer_index];
            if consumer.renewal_secret_hash != renewal_secret_hash {
                return Err(CodexQueueError::RenewalSecretMismatch);
            }
            match &consumer.lifecycle {
                LogicalConsumerState::Quarantined { .. } => {
                    return Err(CodexQueueError::LogicalConsumerQuarantined);
                }
                LogicalConsumerState::Retired => {
                    return Err(CodexQueueError::LogicalConsumerRetired);
                }
                LogicalConsumerState::Active { current_generation }
                    if current_generation.as_ref() != Some(&generation_id) =>
                {
                    return Err(CodexQueueError::LogicalGenerationMismatch);
                }
                LogicalConsumerState::Active { .. } => {}
            }
            let generation = inbox
                .state
                .generations
                .iter()
                .find(|candidate| {
                    candidate.id == generation_id && candidate.logical_consumer == logical_name
                })
                .ok_or(CodexQueueError::LogicalGenerationMismatch)?;
            let runtime_id = generation.runtime_consumer_id.as_str();
            let event = inbox
                .state
                .entries
                .iter()
                .find(|event| event.id == event_id)
                .ok_or(CodexQueueError::LogicalEventNotOwned)?;
            let owned = event
                .consumer_id
                .as_ref()
                .is_some_and(|owner| owner.as_str() == runtime_id)
                && event.lease.as_ref().is_some_and(|lease| {
                    lease.token == delivery_token
                        && lease.expires_at > now
                        && lease
                            .consumer_id
                            .as_ref()
                            .is_some_and(|owner| owner.as_str() == runtime_id)
                });
            if !owned {
                return Err(CodexQueueError::LogicalEventNotOwned);
            }
            inbox.state.logical_consumers[consumer_index].lifecycle =
                LogicalConsumerState::Quarantined {
                    current_generation: Some(generation_id.clone()),
                    quarantine: Quarantine {
                        event_id,
                        observed_generation_id: generation_id.clone(),
                        reason,
                        evidence: QuarantineEvidence::ParserViolation {
                            terminal_output_digest,
                            evidence_pointer,
                        },
                        session,
                        turn,
                        created_at: QuarantineCreatedAt::new(now),
                    },
                };
            inbox.clear_primary_generation(&generation_id);
            Ok(())
        })
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "the durable saga binds every authority and publication coordinate explicitly"
    )]
    fn begin_publication(
        &mut self,
        logical_name: LogicalConsumerName,
        renewal_secret_hash: RenewalSecretHash,
        generation_id: GenerationId,
        event_id: EventId,
        delivery_token: DeliveryToken,
        target_id: DiscordTargetId,
        reply_to_message_id: u64,
        content_hash: ContentHash,
        session: SessionCoordinate,
        turn: TurnCoordinate,
        now: DateTime<Utc>,
    ) -> Result<PublicationAttemptResult, CodexQueueError> {
        self.transaction(move |inbox| {
            let consumer_index = inbox
                .state
                .logical_consumers
                .iter()
                .position(|consumer| consumer.name == logical_name)
                .ok_or(CodexQueueError::LogicalGenerationMismatch)?;
            let consumer = &inbox.state.logical_consumers[consumer_index];
            if consumer.renewal_secret_hash != renewal_secret_hash {
                return Err(CodexQueueError::RenewalSecretMismatch);
            }
            match &consumer.lifecycle {
                LogicalConsumerState::Quarantined { .. } => {
                    return Err(CodexQueueError::LogicalConsumerQuarantined);
                }
                LogicalConsumerState::Retired => {
                    return Err(CodexQueueError::LogicalConsumerRetired);
                }
                LogicalConsumerState::Active { current_generation }
                    if current_generation.as_ref() != Some(&generation_id) =>
                {
                    return Err(CodexQueueError::LogicalGenerationMismatch);
                }
                LogicalConsumerState::Active { .. } => {}
            }
            let generation = inbox
                .state
                .generations
                .iter()
                .find(|candidate| {
                    candidate.id == generation_id && candidate.logical_consumer == logical_name
                })
                .ok_or(CodexQueueError::LogicalGenerationMismatch)?;
            let runtime_id = generation.runtime_consumer_id.as_str();
            let event = inbox
                .state
                .entries
                .iter()
                .find(|event| event.id == event_id)
                .ok_or(CodexQueueError::LogicalEventNotOwned)?;
            let owned = event
                .consumer_id
                .as_ref()
                .is_some_and(|owner| owner.as_str() == runtime_id)
                && event.lease.as_ref().is_some_and(|lease| {
                    lease.token == delivery_token
                        && lease.expires_at > now
                        && lease
                            .consumer_id
                            .as_ref()
                            .is_some_and(|owner| owner.as_str() == runtime_id)
                });
            if !owned
                || event_target_id(&event.payload) != Some(target_id.get())
                || event_message_id(&event.payload) != Some(reply_to_message_id)
            {
                return Err(CodexQueueError::LogicalEventNotOwned);
            }

            if let Some(saga_index) = inbox
                .state
                .publication_sagas
                .iter()
                .position(|saga| saga.event_id == event_id)
            {
                let saga = &inbox.state.publication_sagas[saga_index];
                if saga.generation_id != generation_id
                    || saga.target_id != target_id
                    || saga.content_hash != content_hash
                {
                    let nonce = saga.nonce.clone();
                    if let PublicationState::Published { message_id } = saga.publication {
                        inbox.quarantine_publication_contradiction(
                            consumer_index,
                            event_id,
                            generation_id,
                            nonce,
                            session,
                            turn,
                            now,
                        )?;
                        return Ok(PublicationAttemptResult::Published { message_id });
                    }
                    inbox.state.publication_sagas[saga_index].publication =
                        PublicationState::Ambiguous;
                    inbox.quarantine_publication(
                        consumer_index,
                        event_id,
                        generation_id,
                        nonce,
                        session,
                        turn,
                        now,
                    )?;
                    return Ok(PublicationAttemptResult::Ambiguous);
                }
                match saga.publication {
                    PublicationState::Published { message_id } => {
                        return Ok(PublicationAttemptResult::Published { message_id });
                    }
                    PublicationState::Ambiguous => {
                        return Ok(PublicationAttemptResult::Ambiguous);
                    }
                    PublicationState::Intent {
                        active_attempt: Some(_),
                        attempt_expires_at: Some(expires_at),
                    } if expires_at.get() > now => {
                        return Ok(PublicationAttemptResult::InFlight);
                    }
                    PublicationState::Intent { .. } => {}
                }
                let expired = now
                    .signed_duration_since(saga.started_at.get())
                    .to_std()
                    .map_or(true, |age| age > PUBLICATION_HORIZON);
                if expired || saga.attempts_started >= 2 {
                    let nonce = saga.nonce.clone();
                    inbox.state.publication_sagas[saga_index].publication =
                        PublicationState::Ambiguous;
                    inbox.quarantine_publication(
                        consumer_index,
                        event_id,
                        generation_id,
                        nonce,
                        session,
                        turn,
                        now,
                    )?;
                    return Ok(PublicationAttemptResult::Ambiguous);
                }
                inbox.state.publication_sagas[saga_index].attempts_started += 1;
                let attempt = inbox.state.publication_sagas[saga_index].attempts_started;
                inbox.state.publication_sagas[saga_index].publication = PublicationState::Intent {
                    active_attempt: Some(attempt),
                    attempt_expires_at: Some(PublicationAttemptExpiry::new(
                        now + duration_delta(PUBLICATION_HORIZON),
                    )),
                };
                return Ok(PublicationAttemptResult::Send {
                    nonce: inbox.state.publication_sagas[saga_index].nonce.clone(),
                    attempt,
                    content_hash,
                });
            }

            let nonce = deterministic_publication_nonce(
                event_id,
                &generation_id,
                target_id,
                &content_hash,
            )?;
            inbox.state.publication_sagas.push(PublicationSaga {
                event_id,
                generation_id,
                target_id,
                content_hash: content_hash.clone(),
                nonce: nonce.clone(),
                started_at: PublicationStartedAt::new(now),
                session,
                turn,
                attempts_started: 1,
                publication: PublicationState::Intent {
                    active_attempt: Some(1),
                    attempt_expires_at: Some(PublicationAttemptExpiry::new(
                        now + duration_delta(PUBLICATION_HORIZON),
                    )),
                },
            });
            Ok(PublicationAttemptResult::Send {
                nonce,
                attempt: 1,
                content_hash,
            })
        })
    }

    fn complete_publication(
        &mut self,
        event_id: EventId,
        nonce: &PublicationNonce,
        attempt: u8,
        message_id: DiscordPublishedMessageId,
        now: DateTime<Utc>,
    ) -> Result<bool, CodexQueueError> {
        self.transaction(|inbox| {
            let saga = inbox
                .state
                .publication_sagas
                .iter_mut()
                .find(|saga| saga.event_id == event_id)
                .ok_or(CodexQueueError::PublicationContradiction)?;
            if matches!(saga.publication, PublicationState::Published { .. }) {
                return Ok(false);
            }
            if &saga.nonce != nonce
                || !matches!(saga.publication, PublicationState::Intent { active_attempt: Some(active), .. } if active == attempt)
            {
                let generation_id = saga.generation_id.clone();
                let stored_nonce = saga.nonce.clone();
                let session = saga.session.clone();
                let turn = saga.turn.clone();
                let consumer_index = inbox
                    .state
                    .logical_consumers
                    .iter()
                    .position(|consumer| {
                        matches!(&consumer.lifecycle, LogicalConsumerState::Active { current_generation: Some(current) } if current == &generation_id)
                    })
                    .ok_or(CodexQueueError::LogicalGenerationMismatch)?;
                saga.publication = PublicationState::Ambiguous;
                inbox.quarantine_publication(
                    consumer_index,
                    event_id,
                    generation_id,
                    stored_nonce,
                    session,
                    turn,
                    now,
                )?;
                return Ok(true);
            }
            saga.publication = PublicationState::Published { message_id };
            Ok(false)
        })
    }

    fn fail_publication_attempt(
        &mut self,
        event_id: EventId,
        nonce: &PublicationNonce,
        attempt: u8,
    ) -> Result<(), CodexQueueError> {
        self.transaction(|inbox| {
            let saga = inbox
                .state
                .publication_sagas
                .iter_mut()
                .find(|saga| saga.event_id == event_id)
                .ok_or(CodexQueueError::PublicationContradiction)?;
            if matches!(saga.publication, PublicationState::Published { .. }) {
                return Ok(());
            }
            if &saga.nonce != nonce
                || !matches!(saga.publication, PublicationState::Intent { active_attempt: Some(active), .. } if active == attempt)
            {
                return Err(CodexQueueError::PublicationContradiction);
            }
            saga.publication = PublicationState::Intent {
                active_attempt: None,
                attempt_expires_at: None,
            };
            Ok(())
        })
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "ambiguity settlement binds the exact saga and private evidence coordinates"
    )]
    fn mark_publication_ambiguous(
        &mut self,
        logical_name: &LogicalConsumerName,
        generation_id: &GenerationId,
        event_id: EventId,
        nonce: &PublicationNonce,
        attempt: u8,
        session: SessionCoordinate,
        turn: TurnCoordinate,
        now: DateTime<Utc>,
    ) -> Result<(), CodexQueueError> {
        self.transaction(|inbox| {
            let consumer_index = inbox
                .state
                .logical_consumers
                .iter()
                .position(|consumer| consumer.name == *logical_name)
                .ok_or(CodexQueueError::LogicalGenerationMismatch)?;
            let saga_index = inbox
                .state
                .publication_sagas
                .iter()
                .position(|saga| saga.event_id == event_id && saga.generation_id == *generation_id)
                .ok_or(CodexQueueError::PublicationContradiction)?;
            if matches!(inbox.state.publication_sagas[saga_index].publication, PublicationState::Published { .. }) {
                return Ok(());
            }
            if inbox.state.publication_sagas[saga_index].nonce != *nonce
                || !matches!(inbox.state.publication_sagas[saga_index].publication, PublicationState::Intent { active_attempt: Some(active), .. } if active == attempt)
            {
                return Err(CodexQueueError::PublicationContradiction);
            }
            inbox.state.publication_sagas[saga_index].publication = PublicationState::Ambiguous;
            inbox.quarantine_publication(
                consumer_index,
                event_id,
                generation_id.clone(),
                nonce.clone(),
                session,
                turn,
                now,
            )
        })
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "the quarantine receipt is deliberately complete and privacy bounded"
    )]
    fn quarantine_publication(
        &mut self,
        consumer_index: usize,
        event_id: EventId,
        generation_id: GenerationId,
        nonce: PublicationNonce,
        session: SessionCoordinate,
        turn: TurnCoordinate,
        now: DateTime<Utc>,
    ) -> Result<(), CodexQueueError> {
        self.state.logical_consumers[consumer_index].lifecycle =
            LogicalConsumerState::Quarantined {
                current_generation: Some(generation_id.clone()),
                quarantine: Quarantine {
                    event_id,
                    observed_generation_id: generation_id.clone(),
                    reason: QuarantineReason::PublicationAmbiguous,
                    evidence: QuarantineEvidence::PublicationAmbiguous { nonce },
                    session,
                    turn,
                    created_at: QuarantineCreatedAt::new(now),
                },
            };
        self.clear_primary_generation(&generation_id);
        Ok(())
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "contradiction quarantine binds the exact saga and private coordinates"
    )]
    fn quarantine_publication_contradiction(
        &mut self,
        consumer_index: usize,
        event_id: EventId,
        generation_id: GenerationId,
        nonce: PublicationNonce,
        session: SessionCoordinate,
        turn: TurnCoordinate,
        now: DateTime<Utc>,
    ) -> Result<(), CodexQueueError> {
        self.state.logical_consumers[consumer_index].lifecycle =
            LogicalConsumerState::Quarantined {
                current_generation: Some(generation_id.clone()),
                quarantine: Quarantine {
                    event_id,
                    observed_generation_id: generation_id.clone(),
                    reason: QuarantineReason::PublicationContradiction,
                    evidence: QuarantineEvidence::PublicationContradiction { nonce },
                    session,
                    turn,
                    created_at: QuarantineCreatedAt::new(now),
                },
            };
        self.clear_primary_generation(&generation_id);
        Ok(())
    }

    fn clear_primary_generation(&mut self, generation_id: &GenerationId) {
        let runtime_id = self
            .state
            .generations
            .iter_mut()
            .find(|generation| generation.id == *generation_id)
            .map(|generation| {
                generation.primary = false;
                generation.runtime_consumer_id.as_str().to_owned()
            });
        if runtime_id.as_ref().is_some_and(|runtime_id| {
            self.state
                .primary_consumer
                .as_ref()
                .is_some_and(|primary| primary.as_str() == runtime_id)
        }) {
            self.state.primary_consumer = None;
        }
    }

    fn register_live_consumer(
        &mut self,
        now: DateTime<Utc>,
    ) -> Result<ConsumerId, CodexQueueError> {
        self.transaction(|inbox| {
            if let Some(primary) = inbox.state.primary_consumer.clone()
                && let Some(consumer) = inbox
                    .state
                    .consumers
                    .iter_mut()
                    .find(|consumer| consumer.id == primary)
                && consumer.label == LIVE_CONSUMER_LABEL
            {
                // The inbox lock proves the previous Dione process is gone,
                // so the live worker may resume its durable identity even
                // after a long outage. Keeping the identity also keeps its
                // already-routed events deliverable.
                consumer.expires_at = now + duration_delta(MAX_CONSUMER_TTL);
                consumer.ttl_seconds = MAX_CONSUMER_TTL.as_secs();
                return Ok(primary);
            }
            inbox.expire_consumers(now);
            if inbox.state.primary_consumer.is_some() {
                return Err(CodexQueueError::PrimaryConsumerExists);
            }
            let generation = inbox.state.next_consumer_generation;
            inbox.state.next_consumer_generation = generation
                .checked_add(1)
                .filter(|next| *next != u64::MAX)
                .ok_or(domain::DomainError::DuplicateRuntimeConsumer)?;
            let consumer_id = ConsumerId::new(generation);
            inbox.state.consumers.push(ConsumerRegistration {
                id: consumer_id.clone(),
                label: LIVE_CONSUMER_LABEL.to_owned(),
                expires_at: now + duration_delta(MAX_CONSUMER_TTL),
                ttl_seconds: MAX_CONSUMER_TTL.as_secs(),
            });
            // Existing unassigned/orphaned events are intentionally not moved.
            // Enabling live delivery must not replay an arbitrary old backlog.
            inbox.state.primary_consumer = Some(consumer_id.clone());
            Ok(consumer_id)
        })
    }

    fn handoff(
        &mut self,
        from: &ConsumerId,
        to: &ConsumerId,
        now: DateTime<Utc>,
        move_pending: bool,
    ) -> Result<HandoffResult, CodexQueueError> {
        self.transaction(|inbox| {
            inbox.expire_consumers(now);
            if inbox.state.primary_consumer.as_ref() != Some(from) {
                return Err(CodexQueueError::NotPrimaryConsumer);
            }
            inbox.touch_consumer(to, now)?;
            let mut moved_pending = 0;
            let mut invalidated_leases = 0;
            if move_pending {
                for event in &mut inbox.state.entries {
                    if event.consumer_id.as_ref() == Some(from) {
                        if event.lease.take().is_some() {
                            invalidated_leases += 1;
                        }
                        event.consumer_id = Some(to.clone());
                        moved_pending += 1;
                    }
                }
            }
            inbox.state.primary_consumer = Some(to.clone());
            for generation in &mut inbox.state.generations {
                generation.primary = generation.runtime_consumer_id.as_str() == to.as_str();
            }
            Ok(HandoffResult {
                previous_consumer_id: from.clone(),
                primary_consumer_id: to.clone(),
                moved_pending,
                invalidated_leases,
            })
        })
    }

    fn claim_primary(
        &mut self,
        consumer_id: &ConsumerId,
        now: DateTime<Utc>,
        claim_orphaned: bool,
    ) -> Result<usize, CodexQueueError> {
        self.transaction(|inbox| {
            inbox.expire_consumers(now);
            if inbox.state.primary_consumer.is_some() {
                return Err(CodexQueueError::PrimaryConsumerExists);
            }
            inbox.touch_consumer(consumer_id, now)?;
            let active_consumers: HashSet<_> = inbox
                .state
                .consumers
                .iter()
                .filter(|consumer| consumer.expires_at > now)
                .map(|consumer| consumer.id.clone())
                .collect();
            let protected_historical_owners: HashSet<_> = inbox
                .state
                .generations
                .iter()
                .filter(|generation| {
                    inbox.state.logical_consumers.iter().any(|logical| {
                        logical.name == generation.logical_consumer
                            && matches!(
                                logical.lifecycle,
                                LogicalConsumerState::Quarantined { .. }
                                    | LogicalConsumerState::Retired
                            )
                    })
                })
                .map(|generation| generation.runtime_consumer_id.as_str().to_owned())
                .collect();
            let mut claimed = 0;
            if claim_orphaned {
                for event in &mut inbox.state.entries {
                    let protected = event
                        .consumer_id
                        .as_ref()
                        .is_some_and(|owner| protected_historical_owners.contains(owner.as_str()));
                    if !protected
                        && event
                            .consumer_id
                            .as_ref()
                            .is_none_or(|owner| !active_consumers.contains(owner))
                    {
                        event.lease = None;
                        event.consumer_id = Some(consumer_id.clone());
                        claimed += 1;
                    }
                }
            }
            inbox.state.primary_consumer = Some(consumer_id.clone());
            for generation in &mut inbox.state.generations {
                generation.primary =
                    generation.runtime_consumer_id.as_str() == consumer_id.as_str();
            }
            Ok(claimed)
        })
    }

    fn touch_consumer(
        &mut self,
        consumer_id: &ConsumerId,
        now: DateTime<Utc>,
    ) -> Result<(), CodexQueueError> {
        self.expire_consumers(now);
        if let Some(generation) = self
            .state
            .generations
            .iter()
            .find(|generation| generation.runtime_consumer_id.as_str() == consumer_id.as_str())
            && let Some(logical) = self
                .state
                .logical_consumers
                .iter()
                .find(|logical| logical.name == generation.logical_consumer)
        {
            match &logical.lifecycle {
                LogicalConsumerState::Quarantined { .. } => {
                    return Err(CodexQueueError::LogicalConsumerQuarantined);
                }
                LogicalConsumerState::Retired => {
                    return Err(CodexQueueError::LogicalConsumerRetired);
                }
                LogicalConsumerState::Active { .. } => {}
            }
        }
        let Some(consumer) = self
            .state
            .consumers
            .iter_mut()
            .find(|consumer| consumer.id == *consumer_id)
        else {
            return Err(CodexQueueError::UnknownConsumer);
        };
        let expires_at = now + duration_delta(consumer.ttl());
        consumer.expires_at = expires_at;
        if let Some(generation) = self
            .state
            .generations
            .iter_mut()
            .find(|generation| generation.runtime_consumer_id.as_str() == consumer_id.as_str())
        {
            generation.expires_at = GenerationExpiry::new(expires_at);
        }
        Ok(())
    }

    fn expire_consumers(&mut self, now: DateTime<Utc>) {
        if self.state.primary_consumer.as_ref().is_some_and(|primary| {
            self.state
                .consumers
                .iter()
                .find(|consumer| consumer.id == *primary)
                .is_none_or(|consumer| consumer.expires_at <= now)
        }) {
            self.state.primary_consumer = None;
        }
        let active_runtime_ids: HashSet<_> = self
            .state
            .consumers
            .iter()
            .filter(|consumer| consumer.expires_at > now)
            .map(|consumer| consumer.id.as_str())
            .collect();
        for generation in &mut self.state.generations {
            if !active_runtime_ids.contains(generation.runtime_consumer_id.as_str()) {
                generation.primary = false;
            }
        }
    }

    fn remember_processed_message(&mut self, message_id: DiscordMessageId) {
        self.processed_message_ids.insert(message_id);
        self.state.processed_message_ids.push_back(message_id);
        while self.state.processed_message_ids.len() > MAX_PROCESSED_MESSAGE_IDS {
            if let Some(expired) = self.state.processed_message_ids.pop_front() {
                self.processed_message_ids.remove(&expired);
            }
        }
    }

    fn transaction<T>(
        &mut self,
        mutate: impl FnOnce(&mut Self) -> Result<T, CodexQueueError>,
    ) -> Result<T, CodexQueueError> {
        let state = self.state.clone();
        let message_ids = self.message_ids.clone();
        let processed_message_ids = self.processed_message_ids.clone();
        let result = mutate(self);
        match result {
            Ok(value) => match self.persist() {
                Ok(()) => Ok(value),
                Err(error) => {
                    self.state = state;
                    self.message_ids = message_ids;
                    self.processed_message_ids = processed_message_ids;
                    Err(error)
                }
            },
            Err(error) => {
                self.state = state;
                self.message_ids = message_ids;
                self.processed_message_ids = processed_message_ids;
                Err(error)
            }
        }
    }

    fn persist(&self) -> Result<(), CodexQueueError> {
        let bytes = serde_json::to_vec_pretty(&self.state).map_err(|source| {
            CodexQueueError::InboxDecode {
                path: self.path.clone(),
                source,
            }
        })?;
        let mut temporary = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(self.temporary_path.as_std_path())
            .map_err(|source| CodexQueueError::InboxIo {
                path: self.temporary_path.clone(),
                source,
            })?;
        temporary
            .write_all(&bytes)
            .and_then(|()| temporary.sync_all())
            .map_err(|source| CodexQueueError::InboxIo {
                path: self.temporary_path.clone(),
                source,
            })?;
        std::fs::rename(self.temporary_path.as_std_path(), self.path.as_std_path()).map_err(
            |source| CodexQueueError::InboxIo {
                path: self.path.clone(),
                source,
            },
        )?;
        let Some(parent) = self.path.parent() else {
            return Ok(());
        };
        File::open(parent.as_std_path())
            .and_then(|directory| directory.sync_all())
            .map_err(|source| CodexQueueError::InboxIo {
                path: parent.to_owned(),
                source,
            })
    }
}

impl CodexEventQueue {
    pub fn load(state_dir: &Utf8Path) -> Result<Self, CodexQueueError> {
        Ok(Self {
            inbox: Arc::new(Mutex::new(DurableInbox::load(state_dir)?)),
            changed: Arc::new(Notify::new()),
        })
    }

    /// Persist an event before making it visible to consumers.
    ///
    /// Returns `false` when the Discord message id is already queued.
    pub async fn enqueue(&self, payload: Value) -> Result<bool, CodexQueueError> {
        let inserted = self.inbox.lock().await.enqueue(payload)?;
        if inserted {
            self.changed.notify_waiters();
        }
        Ok(inserted)
    }

    pub async fn next_event(
        &self,
        consumer_id: &ConsumerId,
        wait: Duration,
        lease: Duration,
    ) -> Result<Option<LeasedEvent>, CodexQueueError> {
        let wait = wait.min(MAX_WAIT);
        let lease = lease.min(MAX_LEASE);
        let deadline = tokio::time::Instant::now() + wait;
        loop {
            // Register the waiter before checking the queue. `notify_waiters`
            // does not retain a permit when no waiter is registered, so doing
            // this after `lease_next` leaves a lost-wake window.
            let notified = self.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(event) =
                self.inbox
                    .lock()
                    .await
                    .lease_next(consumer_id, Utc::now(), lease, None)?
            {
                return Ok(Some(event));
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() || tokio::time::timeout(remaining, notified).await.is_err() {
                return Ok(None);
            }
        }
    }

    pub(crate) async fn next_live_event(
        &self,
        consumer_id: &ConsumerId,
        thread_id: &CodexThreadId,
        wait: Duration,
        lease: Duration,
    ) -> Result<Option<LeasedEvent>, CodexQueueError> {
        let wait = wait.min(MAX_WAIT);
        let lease = lease.min(MAX_LEASE);
        let deadline = tokio::time::Instant::now() + wait;
        loop {
            let notified = self.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(event) = self.inbox.lock().await.lease_next(
                consumer_id,
                Utc::now(),
                lease,
                Some(thread_id),
            )? {
                return Ok(Some(event));
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() || tokio::time::timeout(remaining, notified).await.is_err() {
                return Ok(None);
            }
        }
    }

    pub async fn bind_live_thread(
        &self,
        thread_id: Option<CodexThreadId>,
    ) -> Result<(), CodexQueueError> {
        self.inbox.lock().await.bind_live_thread(thread_id)?;
        self.changed.notify_waiters();
        Ok(())
    }

    pub async fn acknowledge(
        &self,
        consumer_id: &ConsumerId,
        token: &DeliveryToken,
    ) -> Result<(), CodexQueueError> {
        self.inbox
            .lock()
            .await
            .acknowledge(consumer_id, token, Utc::now())?;
        self.changed.notify_waiters();
        Ok(())
    }

    pub async fn status(&self) -> QueueStatus {
        self.inbox.lock().await.status(Utc::now())
    }

    pub async fn register_consumer(
        &self,
        label: String,
        ttl: Duration,
        make_primary: bool,
        claim_unassigned: bool,
    ) -> Result<ConsumerRegistrationResult, CodexQueueError> {
        let result = self.inbox.lock().await.register_consumer(
            label,
            Utc::now(),
            ttl.min(MAX_CONSUMER_TTL),
            make_primary,
            claim_unassigned,
        )?;
        self.changed.notify_waiters();
        Ok(result)
    }

    /// Idempotently ensure or renew one stable logical consumer generation.
    /// This operation never grants primary authority or moves events.
    pub async fn ensure_logical_consumer(
        &self,
        logical_name: &str,
        renewal_secret: &str,
        ttl: Duration,
    ) -> Result<LogicalConsumerRegistrationResult, CodexQueueError> {
        let logical_name = LogicalConsumerName::parse(logical_name)?;
        let renewal_secret_hash = hash_renewal_secret(renewal_secret)?;
        let result = self.inbox.lock().await.ensure_logical_consumer(
            logical_name,
            renewal_secret_hash,
            Utc::now(),
            ttl.min(MAX_CONSUMER_TTL),
        )?;
        self.changed.notify_waiters();
        Ok(result)
    }

    pub async fn next_logical_event(
        &self,
        logical_name: &str,
        renewal_secret: &str,
        generation_id: &str,
        wait: Duration,
        lease: Duration,
    ) -> Result<Option<LeasedEvent>, CodexQueueError> {
        let logical_name = LogicalConsumerName::parse(logical_name)?;
        let renewal_secret_hash = hash_renewal_secret(renewal_secret)?;
        let generation_id = GenerationId::parse(generation_id)?;
        let deadline = tokio::time::Instant::now() + wait.min(MAX_WAIT);
        loop {
            let notified = self.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(event) = self.inbox.lock().await.lease_next_logical(
                logical_name.clone(),
                renewal_secret_hash.clone(),
                generation_id.clone(),
                Utc::now(),
                lease.min(MAX_LEASE),
            )? {
                return Ok(Some(event));
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() || tokio::time::timeout(remaining, notified).await.is_err() {
                return Ok(None);
            }
        }
    }

    pub async fn acknowledge_logical_silence(
        &self,
        logical_name: &str,
        renewal_secret: &str,
        generation_id: &str,
        delivery_token: &str,
    ) -> Result<(), CodexQueueError> {
        let logical_name = LogicalConsumerName::parse(logical_name)?;
        let renewal_secret_hash = hash_renewal_secret(renewal_secret)?;
        let generation_id = GenerationId::parse(generation_id)?;
        let token = DeliveryToken::parse(delivery_token)?;
        self.inbox.lock().await.acknowledge_logical_silence(
            logical_name,
            renewal_secret_hash,
            generation_id,
            token,
            Utc::now(),
        )?;
        self.changed.notify_waiters();
        Ok(())
    }

    pub async fn acknowledge_logical_published(
        &self,
        logical_name: &str,
        renewal_secret: &str,
        generation_id: &str,
        delivery_token: &str,
    ) -> Result<DiscordPublishedMessageId, CodexQueueError> {
        let logical_name = LogicalConsumerName::parse(logical_name)?;
        let renewal_secret_hash = hash_renewal_secret(renewal_secret)?;
        let generation_id = GenerationId::parse(generation_id)?;
        let token = DeliveryToken::parse(delivery_token)?;
        let message_id = self.inbox.lock().await.acknowledge_logical_published(
            logical_name,
            renewal_secret_hash,
            generation_id,
            token,
            Utc::now(),
        )?;
        self.changed.notify_waiters();
        Ok(message_id)
    }

    pub async fn logical_consumer_status(
        &self,
        logical_name: &str,
        renewal_secret: &str,
        generation_id: &str,
    ) -> Result<LogicalConsumerStatus, CodexQueueError> {
        let logical_name = LogicalConsumerName::parse(logical_name)?;
        let renewal_secret_hash = hash_renewal_secret(renewal_secret)?;
        let generation_id = GenerationId::parse(generation_id)?;
        let now = Utc::now();
        let inbox = self.inbox.lock().await;
        let consumer_id = inbox.authorize_logical_generation(
            &logical_name,
            &renewal_secret_hash,
            &generation_id,
            now,
        )?;
        let registration = inbox
            .state
            .consumers
            .iter()
            .find(|candidate| candidate.id == consumer_id)
            .ok_or(CodexQueueError::UnknownConsumer)?;
        Ok(LogicalConsumerStatus {
            logical_consumer: logical_name,
            generation_id,
            expires_at: registration.expires_at,
            queued: inbox
                .state
                .entries
                .iter()
                .filter(|event| event.consumer_id.as_ref() == Some(&consumer_id))
                .count(),
            leased: inbox
                .state
                .entries
                .iter()
                .filter(|event| {
                    event.consumer_id.as_ref() == Some(&consumer_id)
                        && event
                            .lease
                            .as_ref()
                            .is_some_and(|lease| lease.expires_at > now)
                })
                .count(),
        })
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "wire validation supplies each privacy-bounded quarantine receipt field"
    )]
    pub async fn enter_logical_quarantine(
        &self,
        logical_name: &str,
        renewal_secret: &str,
        generation_id: &str,
        event_id: EventId,
        delivery_token: &str,
        reason: QuarantineReason,
        terminal_output_digest: &str,
        evidence_pointer: &str,
        session: &str,
        turn: &str,
    ) -> Result<(), CodexQueueError> {
        let logical_name = LogicalConsumerName::parse(logical_name)?;
        let renewal_secret_hash = hash_renewal_secret(renewal_secret)?;
        let generation_id = GenerationId::parse(generation_id)?;
        let delivery_token = DeliveryToken::parse(delivery_token)?;
        let terminal_output_digest = EvidenceDigest::parse(terminal_output_digest)?;
        let evidence_pointer = PrivateEvidencePointer::parse(evidence_pointer)?;
        let session = SessionCoordinate::parse(session)?;
        let turn = TurnCoordinate::parse(turn)?;
        self.inbox.lock().await.enter_logical_quarantine(
            logical_name,
            renewal_secret_hash,
            generation_id,
            event_id,
            delivery_token,
            reason,
            terminal_output_digest,
            evidence_pointer,
            session,
            turn,
            Utc::now(),
        )?;
        self.changed.notify_waiters();
        Ok(())
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "the public boundary validates every saga authority and evidence coordinate"
    )]
    pub async fn begin_publication(
        &self,
        logical_name: &str,
        renewal_secret: &str,
        generation_id: &str,
        event_id: EventId,
        delivery_token: &str,
        target_id: u64,
        reply_to_message_id: u64,
        prepared_content: &str,
        session: &str,
        turn: &str,
    ) -> Result<PublicationAttemptResult, CodexQueueError> {
        let logical_name = LogicalConsumerName::parse(logical_name)?;
        let renewal_secret_hash = hash_renewal_secret(renewal_secret)?;
        let generation_id = GenerationId::parse(generation_id)?;
        let delivery_token = DeliveryToken::parse(delivery_token)?;
        let target_id = DiscordTargetId::new(target_id)?;
        let content_hash = ContentHash::parse(&format!(
            "{:x}",
            Sha256::digest(prepared_content.as_bytes())
        ))?;
        let session = SessionCoordinate::parse(session)?;
        let turn = TurnCoordinate::parse(turn)?;
        self.inbox.lock().await.begin_publication(
            logical_name,
            renewal_secret_hash,
            generation_id,
            event_id,
            delivery_token,
            target_id,
            reply_to_message_id,
            content_hash,
            session,
            turn,
            Utc::now(),
        )
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "the pre-policy fence validates every event authority coordinate"
    )]
    pub async fn validate_publication_authority(
        &self,
        logical_name: &str,
        renewal_secret: &str,
        generation_id: &str,
        event_id: EventId,
        delivery_token: &str,
        target_id: u64,
        reply_to_message_id: u64,
    ) -> Result<(), CodexQueueError> {
        let logical_name = LogicalConsumerName::parse(logical_name)?;
        let renewal_secret_hash = hash_renewal_secret(renewal_secret)?;
        let generation_id = GenerationId::parse(generation_id)?;
        let delivery_token = DeliveryToken::parse(delivery_token)?;
        self.inbox.lock().await.validate_publication_authority(
            &logical_name,
            &renewal_secret_hash,
            &generation_id,
            event_id,
            &delivery_token,
            target_id,
            reply_to_message_id,
            Utc::now(),
        )
    }

    pub async fn complete_publication(
        &self,
        event_id: EventId,
        nonce: &str,
        attempt: u8,
        message_id: u64,
    ) -> Result<(), CodexQueueError> {
        let nonce = PublicationNonce::parse(nonce)?;
        let message_id = DiscordPublishedMessageId::new(message_id)?;
        let contradicted = self.inbox.lock().await.complete_publication(
            event_id,
            &nonce,
            attempt,
            message_id,
            Utc::now(),
        )?;
        if contradicted {
            Err(CodexQueueError::PublicationContradiction)
        } else {
            Ok(())
        }
    }

    pub async fn fail_publication_attempt(
        &self,
        event_id: EventId,
        nonce: &str,
        attempt: u8,
    ) -> Result<(), CodexQueueError> {
        let nonce = PublicationNonce::parse(nonce)?;
        self.inbox
            .lock()
            .await
            .fail_publication_attempt(event_id, &nonce, attempt)
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "ambiguity settlement binds the exact durable attempt and evidence coordinates"
    )]
    pub async fn mark_publication_ambiguous(
        &self,
        logical_name: &str,
        generation_id: &str,
        event_id: EventId,
        nonce: &str,
        attempt: u8,
        session: &str,
        turn: &str,
    ) -> Result<(), CodexQueueError> {
        let logical_name = LogicalConsumerName::parse(logical_name)?;
        let generation_id = GenerationId::parse(generation_id)?;
        let nonce = PublicationNonce::parse(nonce)?;
        let session = SessionCoordinate::parse(session)?;
        let turn = TurnCoordinate::parse(turn)?;
        self.inbox.lock().await.mark_publication_ambiguous(
            &logical_name,
            &generation_id,
            event_id,
            &nonce,
            attempt,
            session,
            turn,
            Utc::now(),
        )?;
        self.changed.notify_waiters();
        Ok(())
    }

    pub(crate) async fn register_live_consumer(&self) -> Result<ConsumerId, CodexQueueError> {
        let consumer_id = self.inbox.lock().await.register_live_consumer(Utc::now())?;
        self.changed.notify_waiters();
        Ok(consumer_id)
    }

    pub async fn handoff(
        &self,
        from: &ConsumerId,
        to: &ConsumerId,
        move_pending: bool,
    ) -> Result<HandoffResult, CodexQueueError> {
        let result = self
            .inbox
            .lock()
            .await
            .handoff(from, to, Utc::now(), move_pending)?;
        self.changed.notify_waiters();
        Ok(result)
    }

    pub async fn claim_primary(
        &self,
        consumer_id: &ConsumerId,
        claim_orphaned: bool,
    ) -> Result<usize, CodexQueueError> {
        let claimed =
            self.inbox
                .lock()
                .await
                .claim_primary(consumer_id, Utc::now(), claim_orphaned)?;
        self.changed.notify_waiters();
        Ok(claimed)
    }
}

pub fn wait_duration(seconds: Option<u64>) -> Duration {
    seconds
        .map(Duration::from_secs)
        .unwrap_or(DEFAULT_WAIT)
        .min(MAX_WAIT)
}

pub fn lease_duration(seconds: Option<u64>) -> Duration {
    seconds
        .map(Duration::from_secs)
        .unwrap_or(DEFAULT_LEASE)
        .clamp(Duration::from_secs(1), MAX_LEASE)
}

pub fn consumer_ttl(seconds: Option<u64>) -> Duration {
    seconds
        .map(Duration::from_secs)
        .unwrap_or(DEFAULT_CONSUMER_TTL)
        .clamp(Duration::from_secs(60), MAX_CONSUMER_TTL)
}

fn hash_renewal_secret(secret: &str) -> Result<RenewalSecretHash, CodexQueueError> {
    if !(32..=512).contains(&secret.len()) || !secret.bytes().all(|byte| byte.is_ascii_graphic()) {
        return Err(CodexQueueError::InvalidRenewalSecret);
    }
    RenewalSecretHash::parse(&format!("{:x}", Sha256::digest(secret.as_bytes())))
        .map_err(CodexQueueError::from)
}

fn deterministic_publication_nonce(
    event_id: EventId,
    generation_id: &GenerationId,
    target_id: DiscordTargetId,
    content_hash: &ContentHash,
) -> Result<PublicationNonce, CodexQueueError> {
    let digest = Sha256::digest(
        format!(
            "{event_id}:{}:{}:{}",
            generation_id.as_str(),
            target_id.get(),
            content_hash.as_str()
        )
        .as_bytes(),
    );
    let hex = format!("{digest:x}");
    PublicationNonce::parse(&format!("d{}", &hex[..24])).map_err(CodexQueueError::from)
}

fn event_target_id(payload: &Value) -> Option<u64> {
    payload
        .pointer("/params/meta/chat_id")
        .and_then(Value::as_str)
        .and_then(|value| value.parse().ok())
}

fn event_message_id(payload: &Value) -> Option<u64> {
    payload
        .pointer("/params/meta/message_id")
        .and_then(Value::as_str)
        .and_then(|value| value.parse().ok())
}

const fn default_consumer_ttl_seconds() -> u64 {
    DEFAULT_CONSUMER_TTL.as_secs()
}

fn duration_delta(duration: Duration) -> TimeDelta {
    TimeDelta::from_std(duration).unwrap_or_else(|_| TimeDelta::hours(1))
}

fn discord_message_id(payload: &Value) -> Option<DiscordMessageId> {
    payload
        .pointer("/params/meta/message_id")
        .and_then(Value::as_str)
        .and_then(|value| value.parse::<u64>().ok())
        .and_then(crate::mcp::ids::Snowflake::new)
        .map(crate::mcp::ids::Snowflake::message)
        .map(DiscordMessageId)
}

pub fn timeout_response() -> Value {
    json!({ "event": null, "timed_out": true })
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn temp_path(dir: &TempDir) -> Utf8PathBuf {
        Utf8PathBuf::from_path_buf(dir.path().to_path_buf()).unwrap()
    }

    fn message(id: &str, content: &str) -> Value {
        json!({
            "jsonrpc": "2.0",
            "method": "notifications/claude/channel",
            "params": {
                "content": content,
                "meta": { "message_id": id, "chat_id": "123" }
            }
        })
    }

    async fn primary_consumer(queue: &CodexEventQueue) -> ConsumerId {
        queue
            .register_consumer("test thread".to_owned(), DEFAULT_CONSUMER_TTL, true, true)
            .await
            .unwrap()
            .consumer_id
    }

    #[tokio::test]
    async fn logical_consumer_ensure_is_idempotent_non_primary_and_durable() {
        let dir = TempDir::new().unwrap();
        let path = temp_path(&dir);
        let queue = CodexEventQueue::load(&path).unwrap();
        queue.enqueue(message("1", "preserved")).await.unwrap();
        let secret = "0123456789abcdef0123456789abcdef";

        let first = queue
            .ensure_logical_consumer("janus-dsh", secret, Duration::from_secs(300))
            .await
            .unwrap();
        let second = queue
            .ensure_logical_consumer("janus-dsh", secret, Duration::from_secs(600))
            .await
            .unwrap();
        assert_eq!(first.consumer_id, second.consumer_id);
        assert_eq!(first.generation_id, second.generation_id);
        assert!(!first.primary && !second.primary);
        assert_eq!(queue.status().await.unassigned, 1);
        drop(queue);

        let reloaded = CodexEventQueue::load(&path).unwrap();
        let third = reloaded
            .ensure_logical_consumer("janus-dsh", secret, Duration::from_secs(600))
            .await
            .unwrap();
        assert_eq!(third.consumer_id, first.consumer_id);
        assert_eq!(third.generation_id, first.generation_id);
    }

    #[tokio::test]
    async fn logical_consumer_wrong_or_invalid_secret_fails_closed() {
        let dir = TempDir::new().unwrap();
        let queue = CodexEventQueue::load(&temp_path(&dir)).unwrap();
        let secret = "0123456789abcdef0123456789abcdef";
        queue
            .ensure_logical_consumer("janus-dsh", secret, Duration::from_secs(300))
            .await
            .unwrap();

        assert!(matches!(
            queue
                .ensure_logical_consumer(
                    "janus-dsh",
                    "fedcba9876543210fedcba9876543210",
                    Duration::from_secs(300),
                )
                .await,
            Err(CodexQueueError::RenewalSecretMismatch)
        ));
        assert!(matches!(
            queue
                .ensure_logical_consumer("janus-dsh", "short", Duration::from_secs(300))
                .await,
            Err(CodexQueueError::InvalidRenewalSecret)
        ));
    }

    #[tokio::test]
    async fn logical_lease_and_status_require_the_exact_secret_and_generation() {
        let dir = TempDir::new().unwrap();
        let queue = CodexEventQueue::load(&temp_path(&dir)).unwrap();
        let previous = primary_consumer(&queue).await;
        queue.enqueue(message("1", "owned")).await.unwrap();
        let secret = "0123456789abcdef0123456789abcdef";
        let logical = queue
            .ensure_logical_consumer("janus-dsh", secret, Duration::from_secs(300))
            .await
            .unwrap();
        queue
            .handoff(&previous, &logical.consumer_id, true)
            .await
            .unwrap();

        assert!(matches!(
            queue
                .logical_consumer_status(
                    "janus-dsh",
                    "fedcba9876543210fedcba9876543210",
                    logical.generation_id.as_str(),
                )
                .await,
            Err(CodexQueueError::RenewalSecretMismatch)
        ));
        assert!(matches!(
            queue
                .next_logical_event(
                    "janus-dsh",
                    secret,
                    "generation-999",
                    Duration::ZERO,
                    DEFAULT_LEASE,
                )
                .await,
            Err(CodexQueueError::LogicalGenerationMismatch)
        ));
        let leased = queue
            .next_logical_event(
                "janus-dsh",
                secret,
                logical.generation_id.as_str(),
                Duration::ZERO,
                DEFAULT_LEASE,
            )
            .await
            .unwrap()
            .unwrap();
        queue
            .acknowledge_logical_silence(
                "janus-dsh",
                secret,
                logical.generation_id.as_str(),
                leased.delivery_token.as_str(),
            )
            .await
            .unwrap();
    }

    #[test]
    fn production_load_rejects_unknown_fields_without_rewriting_source() {
        let dir = TempDir::new().unwrap();
        let path = temp_path(&dir);
        std::fs::create_dir_all(path.as_std_path()).unwrap();
        let inbox_path = path.join(INBOX_FILE_NAME);
        let bytes = br#"{"next_id":0,"entries":[],"unexpected_authority":true}"#;
        std::fs::write(inbox_path.as_std_path(), bytes).unwrap();

        assert!(matches!(
            CodexEventQueue::load(&path),
            Err(CodexQueueError::InboxDecode { .. })
        ));
        assert_eq!(std::fs::read(inbox_path.as_std_path()).unwrap(), bytes);
    }

    #[test]
    fn production_load_rejects_crossed_saga_ownership_and_invalid_primary() {
        fn hostile_state(crossed_saga: bool) -> InboxState {
            let now = Utc::now();
            let consumer_a = ConsumerId::parse("codex-consumer-0").unwrap();
            let consumer_b = ConsumerId::parse("codex-consumer-1").unwrap();
            let logical_a = LogicalConsumerName::parse("logical-a").unwrap();
            let logical_b = LogicalConsumerName::parse("logical-b").unwrap();
            let generation_a = GenerationId::parse("generation-0").unwrap();
            let generation_b = GenerationId::parse("generation-1").unwrap();
            let mut state = InboxState {
                schema_version: RUNTIME_SCHEMA_VERSION,
                next_id: 1,
                next_lease_generation: 1,
                next_consumer_generation: 2,
                primary_consumer: Some(consumer_a.clone()),
                live_thread_id: None,
                consumers: vec![
                    ConsumerRegistration {
                        id: consumer_a.clone(),
                        label: "logical-a".to_owned(),
                        expires_at: now + TimeDelta::minutes(5),
                        ttl_seconds: 300,
                    },
                    ConsumerRegistration {
                        id: consumer_b.clone(),
                        label: "logical-b".to_owned(),
                        expires_at: now + TimeDelta::minutes(5),
                        ttl_seconds: 300,
                    },
                ],
                processed_message_ids: VecDeque::new(),
                logical_consumers: vec![
                    LogicalConsumer {
                        name: logical_a.clone(),
                        renewal_secret_hash: RenewalSecretHash::parse(&"a".repeat(64)).unwrap(),
                        lifecycle: LogicalConsumerState::Active {
                            current_generation: Some(generation_a.clone()),
                        },
                    },
                    LogicalConsumer {
                        name: logical_b.clone(),
                        renewal_secret_hash: RenewalSecretHash::parse(&"b".repeat(64)).unwrap(),
                        lifecycle: LogicalConsumerState::Active {
                            current_generation: Some(generation_b.clone()),
                        },
                    },
                ],
                generations: vec![
                    Generation {
                        id: generation_a.clone(),
                        logical_consumer: logical_a,
                        runtime_consumer_id: RuntimeConsumerId::parse(consumer_a.as_str()).unwrap(),
                        expires_at: GenerationExpiry::new(now + TimeDelta::minutes(5)),
                        primary: !crossed_saga,
                    },
                    Generation {
                        id: generation_b.clone(),
                        logical_consumer: logical_b,
                        runtime_consumer_id: RuntimeConsumerId::parse(consumer_b.as_str()).unwrap(),
                        expires_at: GenerationExpiry::new(now + TimeDelta::minutes(5)),
                        primary: false,
                    },
                ],
                publication_sagas: Vec::new(),
                entries: VecDeque::from([QueuedEvent {
                    id: EventId::new(0),
                    payload: message("1", "owned by a"),
                    discord_message_id: None,
                    consumer_id: Some(consumer_a),
                    live_thread_id: None,
                    lease: None,
                }]),
            };
            if crossed_saga {
                state.publication_sagas.push(PublicationSaga {
                    event_id: EventId::new(0),
                    generation_id: generation_b,
                    target_id: DiscordTargetId::new(123).unwrap(),
                    content_hash: ContentHash::parse(&"c".repeat(64)).unwrap(),
                    nonce: PublicationNonce::parse("nonce-0").unwrap(),
                    started_at: PublicationStartedAt::new(now),
                    session: SessionCoordinate::parse("session-1").unwrap(),
                    turn: TurnCoordinate::parse("turn-1").unwrap(),
                    attempts_started: 1,
                    publication: PublicationState::Intent {
                        active_attempt: Some(1),
                        attempt_expires_at: Some(PublicationAttemptExpiry::new(
                            now + TimeDelta::minutes(2),
                        )),
                    },
                });
            } else {
                state.primary_consumer = Some(consumer_b);
            }
            state
        }

        for state in [hostile_state(true), hostile_state(false)] {
            let dir = TempDir::new().unwrap();
            let path = temp_path(&dir);
            std::fs::create_dir_all(path.as_std_path()).unwrap();
            std::fs::write(
                path.join(INBOX_FILE_NAME).as_std_path(),
                serde_json::to_vec_pretty(&state).unwrap(),
            )
            .unwrap();
            assert!(matches!(
                CodexEventQueue::load(&path),
                Err(CodexQueueError::NativeDomain(_))
            ));
        }

        let mut inverse_primary = hostile_state(true);
        inverse_primary.publication_sagas.clear();
        inverse_primary.primary_consumer = Some(ConsumerId::parse("codex-consumer-0").unwrap());
        let mut generation_collision = inverse_primary.clone();
        generation_collision.primary_consumer = None;
        generation_collision.generations[1].id = GenerationId::parse("generation-2").unwrap();
        if let LogicalConsumerState::Active { current_generation } =
            &mut generation_collision.logical_consumers[1].lifecycle
        {
            *current_generation = Some(GenerationId::parse("generation-2").unwrap());
        }
        let mut counter_base = generation_collision.clone();
        counter_base.generations[1].id = GenerationId::parse("generation-1").unwrap();
        if let LogicalConsumerState::Active { current_generation } =
            &mut counter_base.logical_consumers[1].lifecycle
        {
            *current_generation = Some(GenerationId::parse("generation-1").unwrap());
        }
        let mut exhausted_event = counter_base.clone();
        exhausted_event.next_id = u64::MAX;
        let mut exhausted_consumer = counter_base.clone();
        exhausted_consumer.next_consumer_generation = u64::MAX;
        let mut exhausted_lease = counter_base;
        exhausted_lease.next_lease_generation = u64::MAX;

        for state in [
            inverse_primary,
            generation_collision,
            exhausted_event,
            exhausted_consumer,
            exhausted_lease,
        ] {
            let dir = TempDir::new().unwrap();
            let path = temp_path(&dir);
            std::fs::create_dir_all(path.as_std_path()).unwrap();
            std::fs::write(
                path.join(INBOX_FILE_NAME).as_std_path(),
                serde_json::to_vec_pretty(&state).unwrap(),
            )
            .unwrap();
            assert!(matches!(
                CodexEventQueue::load(&path),
                Err(CodexQueueError::NativeDomain(_))
            ));
        }
    }

    #[tokio::test]
    async fn logical_generation_rollover_reloads_with_historical_generation() {
        let dir = TempDir::new().unwrap();
        let path = temp_path(&dir);
        let secret = "0123456789abcdef0123456789abcdef";
        let queue = CodexEventQueue::load(&path).unwrap();
        let first = queue
            .ensure_logical_consumer("janus-dsh", secret, Duration::from_millis(1))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(5)).await;
        let second = queue
            .ensure_logical_consumer("janus-dsh", secret, Duration::from_secs(300))
            .await
            .unwrap();
        assert_ne!(first.generation_id, second.generation_id);
        drop(queue);
        CodexEventQueue::load(&path).unwrap();
    }

    #[tokio::test]
    async fn parser_quarantine_is_sticky_and_preserves_the_leased_event() {
        let dir = TempDir::new().unwrap();
        let path = temp_path(&dir);
        let queue = CodexEventQueue::load(&path).unwrap();
        let previous = primary_consumer(&queue).await;
        queue.enqueue(message("1", "poisoned")).await.unwrap();
        let secret = "0123456789abcdef0123456789abcdef";
        let logical = queue
            .ensure_logical_consumer("janus-dsh", secret, Duration::from_secs(300))
            .await
            .unwrap();
        queue
            .handoff(&previous, &logical.consumer_id, true)
            .await
            .unwrap();
        let leased = queue
            .next_event(
                &logical.consumer_id,
                Duration::ZERO,
                Duration::from_secs(300),
            )
            .await
            .unwrap()
            .unwrap();

        queue
            .enter_logical_quarantine(
                "janus-dsh",
                secret,
                logical.generation_id.as_str(),
                leased.event_id,
                leased.delivery_token.as_str(),
                QuarantineReason::ParserViolation,
                &"a".repeat(64),
                &format!("private-evidence:{}", "b".repeat(64)),
                "session-1",
                "turn-1",
            )
            .await
            .unwrap();
        assert_eq!(queue.status().await.queued, 1);
        assert!(matches!(
            queue
                .ensure_logical_consumer("janus-dsh", secret, Duration::from_secs(300))
                .await,
            Err(CodexQueueError::LogicalConsumerQuarantined)
        ));
        assert!(matches!(
            queue
                .next_event(&logical.consumer_id, Duration::ZERO, DEFAULT_LEASE)
                .await,
            Err(CodexQueueError::LogicalConsumerQuarantined)
        ));
        drop(queue);

        let reloaded = CodexEventQueue::load(&path).unwrap();
        assert!(matches!(
            reloaded
                .ensure_logical_consumer("janus-dsh", secret, Duration::from_secs(300))
                .await,
            Err(CodexQueueError::LogicalConsumerQuarantined)
        ));
        let claimant = reloaded
            .register_consumer(
                "recovery claimant".to_owned(),
                Duration::from_secs(60 * 60),
                false,
                false,
            )
            .await
            .unwrap()
            .consumer_id;
        let claimed = reloaded
            .inbox
            .lock()
            .await
            .claim_primary(&claimant, Utc::now() + TimeDelta::minutes(10), true)
            .unwrap();
        assert_eq!(claimed, 0);
        assert!(
            reloaded
                .next_event(&claimant, Duration::ZERO, DEFAULT_LEASE)
                .await
                .unwrap()
                .is_none()
        );
        drop(reloaded);
        CodexEventQueue::load(&path).unwrap();
    }

    #[tokio::test]
    async fn quarantine_requires_the_exact_live_lease_token() {
        let dir = TempDir::new().unwrap();
        let queue = CodexEventQueue::load(&temp_path(&dir)).unwrap();
        let previous = primary_consumer(&queue).await;
        queue.enqueue(message("1", "poisoned")).await.unwrap();
        let secret = "0123456789abcdef0123456789abcdef";
        let logical = queue
            .ensure_logical_consumer("janus-dsh", secret, Duration::from_secs(300))
            .await
            .unwrap();
        queue
            .handoff(&previous, &logical.consumer_id, true)
            .await
            .unwrap();
        let leased = queue
            .next_event(
                &logical.consumer_id,
                Duration::ZERO,
                Duration::from_secs(300),
            )
            .await
            .unwrap()
            .unwrap();

        assert!(matches!(
            queue
                .enter_logical_quarantine(
                    "janus-dsh",
                    secret,
                    logical.generation_id.as_str(),
                    leased.event_id,
                    "wrong-token",
                    QuarantineReason::ParserViolation,
                    &"a".repeat(64),
                    &format!("private-evidence:{}", "b".repeat(64)),
                    "session-1",
                    "turn-1",
                )
                .await,
            Err(CodexQueueError::LogicalEventNotOwned)
        ));
        assert!(
            queue
                .ensure_logical_consumer("janus-dsh", secret, Duration::from_secs(300))
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn publication_retry_reuses_nonce_then_closes_ambiguous() {
        let dir = TempDir::new().unwrap();
        let queue = CodexEventQueue::load(&temp_path(&dir)).unwrap();
        let previous = primary_consumer(&queue).await;
        queue.enqueue(message("1", "reply to me")).await.unwrap();
        let secret = "0123456789abcdef0123456789abcdef";
        let logical = queue
            .ensure_logical_consumer("janus-dsh", secret, Duration::from_secs(300))
            .await
            .unwrap();
        queue
            .handoff(&previous, &logical.consumer_id, true)
            .await
            .unwrap();
        let leased = queue
            .next_event(
                &logical.consumer_id,
                Duration::ZERO,
                Duration::from_secs(300),
            )
            .await
            .unwrap()
            .unwrap();

        let first = queue
            .begin_publication(
                "janus-dsh",
                secret,
                logical.generation_id.as_str(),
                leased.event_id,
                leased.delivery_token.as_str(),
                123,
                1,
                "prepared reply",
                "session-1",
                "turn-1",
            )
            .await
            .unwrap();
        let PublicationAttemptResult::Send {
            nonce: first_nonce,
            attempt: 1,
            ..
        } = first
        else {
            panic!("first publication must create intent");
        };
        assert_eq!(first_nonce.as_str().len(), 25);
        assert!(matches!(
            queue
                .acknowledge(&logical.consumer_id, &leased.delivery_token)
                .await,
            Err(CodexQueueError::PublicationNotSettled)
        ));
        queue
            .fail_publication_attempt(leased.event_id, first_nonce.as_str(), 1)
            .await
            .unwrap();

        let second = queue
            .begin_publication(
                "janus-dsh",
                secret,
                logical.generation_id.as_str(),
                leased.event_id,
                leased.delivery_token.as_str(),
                123,
                1,
                "prepared reply",
                "session-1",
                "turn-2",
            )
            .await
            .unwrap();
        let PublicationAttemptResult::Send {
            nonce: second_nonce,
            attempt: 2,
            ..
        } = second
        else {
            panic!("second publication must reuse the intent");
        };
        assert_eq!(second_nonce, first_nonce);

        queue
            .mark_publication_ambiguous(
                "janus-dsh",
                logical.generation_id.as_str(),
                leased.event_id,
                second_nonce.as_str(),
                2,
                "session-1",
                "turn-3",
            )
            .await
            .unwrap();
        assert!(matches!(
            queue
                .ensure_logical_consumer("janus-dsh", secret, Duration::from_secs(300))
                .await,
            Err(CodexQueueError::LogicalConsumerQuarantined)
        ));
    }

    #[tokio::test]
    async fn concurrent_publication_attempt_is_in_flight_and_cannot_regress_published() {
        let dir = TempDir::new().unwrap();
        let path = temp_path(&dir);
        let queue = CodexEventQueue::load(&path).unwrap();
        let previous = primary_consumer(&queue).await;
        queue.enqueue(message("1", "reply to me")).await.unwrap();
        let secret = "0123456789abcdef0123456789abcdef";
        let logical = queue
            .ensure_logical_consumer("janus-dsh", secret, Duration::from_secs(300))
            .await
            .unwrap();
        queue
            .handoff(&previous, &logical.consumer_id, true)
            .await
            .unwrap();
        let leased = queue
            .next_event(&logical.consumer_id, Duration::ZERO, DEFAULT_LEASE)
            .await
            .unwrap()
            .unwrap();
        let first = queue
            .begin_publication(
                "janus-dsh",
                secret,
                logical.generation_id.as_str(),
                leased.event_id,
                leased.delivery_token.as_str(),
                123,
                1,
                "reply",
                "session-1",
                "turn-1",
            )
            .await
            .unwrap();
        let PublicationAttemptResult::Send { nonce, attempt, .. } = first else {
            panic!("first caller owns the attempt");
        };
        assert!(matches!(
            queue
                .begin_publication(
                    "janus-dsh",
                    secret,
                    logical.generation_id.as_str(),
                    leased.event_id,
                    leased.delivery_token.as_str(),
                    123,
                    1,
                    "reply",
                    "session-1",
                    "turn-2",
                )
                .await,
            Ok(PublicationAttemptResult::InFlight)
        ));
        queue
            .complete_publication(leased.event_id, nonce.as_str(), attempt, 456)
            .await
            .unwrap();
        assert!(matches!(
            queue
                .acknowledge(&logical.consumer_id, &leased.delivery_token)
                .await,
            Err(CodexQueueError::PublicationNotSettled)
        ));
        queue
            .mark_publication_ambiguous(
                "janus-dsh",
                logical.generation_id.as_str(),
                leased.event_id,
                nonce.as_str(),
                attempt,
                "session-1",
                "turn-3",
            )
            .await
            .unwrap();
        assert!(matches!(
            queue
                .begin_publication(
                    "janus-dsh", secret, logical.generation_id.as_str(), leased.event_id,
                    leased.delivery_token.as_str(), 123, 1, "reply", "session-1", "turn-4",
                )
                .await,
            Ok(PublicationAttemptResult::Published { message_id }) if message_id.get() == 456
        ));
        queue
            .acknowledge_logical_published(
                "janus-dsh",
                secret,
                logical.generation_id.as_str(),
                leased.delivery_token.as_str(),
            )
            .await
            .unwrap();
        drop(queue);
        let reloaded = CodexEventQueue::load(&path).unwrap();
        assert_eq!(reloaded.status().await.queued, 0);
    }

    #[tokio::test]
    async fn expired_logical_silence_token_cannot_settle() {
        let dir = TempDir::new().unwrap();
        let queue = CodexEventQueue::load(&temp_path(&dir)).unwrap();
        let previous = primary_consumer(&queue).await;
        queue.enqueue(message("1", "owned")).await.unwrap();
        let secret = "0123456789abcdef0123456789abcdef";
        let logical = queue
            .ensure_logical_consumer("janus-dsh", secret, Duration::from_secs(300))
            .await
            .unwrap();
        queue
            .handoff(&previous, &logical.consumer_id, true)
            .await
            .unwrap();
        let leased = queue
            .next_logical_event(
                "janus-dsh",
                secret,
                logical.generation_id.as_str(),
                Duration::ZERO,
                Duration::from_millis(1),
            )
            .await
            .unwrap()
            .unwrap();
        tokio::time::sleep(Duration::from_millis(5)).await;
        assert!(matches!(
            queue
                .acknowledge_logical_silence(
                    "janus-dsh",
                    secret,
                    logical.generation_id.as_str(),
                    leased.delivery_token.as_str(),
                )
                .await,
            Err(CodexQueueError::UnknownDeliveryToken)
        ));
        assert_eq!(queue.status().await.queued, 1);
    }

    #[tokio::test]
    async fn completion_contradiction_commits_ambiguity_and_quarantine_across_restart() {
        let dir = TempDir::new().unwrap();
        let path = temp_path(&dir);
        let queue = CodexEventQueue::load(&path).unwrap();
        let previous = primary_consumer(&queue).await;
        queue.enqueue(message("1", "reply")).await.unwrap();
        let secret = "0123456789abcdef0123456789abcdef";
        let logical = queue
            .ensure_logical_consumer("janus-dsh", secret, Duration::from_secs(300))
            .await
            .unwrap();
        queue
            .handoff(&previous, &logical.consumer_id, true)
            .await
            .unwrap();
        let leased = queue
            .next_event(&logical.consumer_id, Duration::ZERO, DEFAULT_LEASE)
            .await
            .unwrap()
            .unwrap();
        let started = queue
            .begin_publication(
                "janus-dsh",
                secret,
                logical.generation_id.as_str(),
                leased.event_id,
                leased.delivery_token.as_str(),
                123,
                1,
                "reply",
                "session-1",
                "turn-1",
            )
            .await
            .unwrap();
        let PublicationAttemptResult::Send { nonce, .. } = started else {
            panic!("intent expected");
        };
        assert!(matches!(
            queue
                .complete_publication(leased.event_id, nonce.as_str(), 2, 456)
                .await,
            Err(CodexQueueError::PublicationContradiction)
        ));
        drop(queue);
        let reloaded = CodexEventQueue::load(&path).unwrap();
        assert!(matches!(
            reloaded
                .ensure_logical_consumer("janus-dsh", secret, Duration::from_secs(300))
                .await,
            Err(CodexQueueError::LogicalConsumerQuarantined)
        ));
        let inbox = reloaded.inbox.lock().await;
        assert!(matches!(
            inbox.state.publication_sagas[0].publication,
            PublicationState::Ambiguous
        ));
    }

    #[tokio::test]
    async fn published_saga_survives_contradictory_replay_without_regression() {
        let dir = TempDir::new().unwrap();
        let queue = CodexEventQueue::load(&temp_path(&dir)).unwrap();
        let previous = primary_consumer(&queue).await;
        queue.enqueue(message("1", "reply to me")).await.unwrap();
        let secret = "0123456789abcdef0123456789abcdef";
        let logical = queue
            .ensure_logical_consumer("janus-dsh", secret, Duration::from_secs(300))
            .await
            .unwrap();
        queue
            .handoff(&previous, &logical.consumer_id, true)
            .await
            .unwrap();
        let leased = queue
            .next_event(
                &logical.consumer_id,
                Duration::ZERO,
                Duration::from_secs(300),
            )
            .await
            .unwrap()
            .unwrap();
        let started = queue
            .begin_publication(
                "janus-dsh",
                secret,
                logical.generation_id.as_str(),
                leased.event_id,
                leased.delivery_token.as_str(),
                123,
                1,
                "prepared reply",
                "session-1",
                "turn-1",
            )
            .await
            .unwrap();
        let PublicationAttemptResult::Send { nonce, .. } = started else {
            panic!("publication must create intent");
        };
        queue
            .complete_publication(leased.event_id, nonce.as_str(), 1, 456)
            .await
            .unwrap();
        assert!(matches!(
            queue
                .begin_publication(
                    "janus-dsh",
                    secret,
                    logical.generation_id.as_str(),
                    leased.event_id,
                    leased.delivery_token.as_str(),
                    123,
                    1,
                    "prepared reply",
                    "session-1",
                    "turn-3",
                )
                .await,
            Ok(PublicationAttemptResult::Published { message_id }) if message_id.get() == 456
        ));
        assert!(matches!(
            queue
                .begin_publication(
                    "janus-dsh",
                    secret,
                    logical.generation_id.as_str(),
                    leased.event_id,
                    leased.delivery_token.as_str(),
                    123,
                    1,
                    "contradictory reply",
                    "session-1",
                    "turn-4",
                )
                .await,
            Ok(PublicationAttemptResult::Published { message_id }) if message_id.get() == 456
        ));
        let inbox = queue.inbox.lock().await;
        assert!(matches!(
            inbox.state.publication_sagas[0].publication,
            PublicationState::Published { message_id } if message_id.get() == 456
        ));
        assert!(matches!(
            inbox.state.logical_consumers[0].lifecycle,
            LogicalConsumerState::Quarantined { .. }
        ));
    }

    #[tokio::test]
    async fn durable_payload_preserves_optional_evidence_projection() {
        let dir = TempDir::new().unwrap();
        let queue = CodexEventQueue::load(&temp_path(&dir)).unwrap();
        let consumer = primary_consumer(&queue).await;
        let mut payload = message("1", "claim [🔍=v1:AAAAAAAAAAw]");
        payload["params"]["meta"]["evidence"] = json!([{
            "locator": "v1:AAAAAAAAAAw",
            "author_id": "300"
        }]);

        assert!(queue.enqueue(payload.clone()).await.unwrap());
        let leased = queue
            .next_event(&consumer, Duration::ZERO, DEFAULT_LEASE)
            .await
            .unwrap()
            .expect("leased event");
        assert_eq!(leased.event, payload);
    }

    #[tokio::test]
    async fn lease_ack_removes_event_durably() {
        let dir = TempDir::new().unwrap();
        let path = temp_path(&dir);
        let queue = CodexEventQueue::load(&path).unwrap();
        let consumer = primary_consumer(&queue).await;
        queue.enqueue(message("1", "hello")).await.unwrap();
        let event = queue
            .next_event(&consumer, Duration::ZERO, Duration::from_secs(60))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(event.event["params"]["content"], "hello");
        queue
            .acknowledge(&consumer, &event.delivery_token)
            .await
            .unwrap();
        assert_eq!(queue.status().await.queued, 0);
    }

    #[tokio::test]
    async fn lease_and_ack_refresh_the_registered_consumer_ttl() {
        let dir = TempDir::new().unwrap();
        let queue = CodexEventQueue::load(&temp_path(&dir)).unwrap();
        let registered_at = Utc::now();
        let ttl = Duration::from_secs(60);
        let consumer = queue
            .inbox
            .lock()
            .await
            .register_consumer("short lived".to_owned(), registered_at, ttl, true, true)
            .unwrap()
            .consumer_id;
        queue.enqueue(message("1", "hello")).await.unwrap();

        let leased_at = registered_at + TimeDelta::seconds(30);
        let event = queue
            .inbox
            .lock()
            .await
            .lease_next(&consumer, leased_at, DEFAULT_LEASE, None)
            .unwrap()
            .unwrap();
        let lease_refresh = queue
            .inbox
            .lock()
            .await
            .state
            .consumers
            .iter()
            .find(|registration| registration.id == consumer)
            .unwrap()
            .expires_at;
        assert_eq!(lease_refresh, leased_at + TimeDelta::seconds(60));

        let acknowledged_at = registered_at + TimeDelta::seconds(40);
        queue
            .inbox
            .lock()
            .await
            .acknowledge(&consumer, &event.delivery_token, acknowledged_at)
            .unwrap();
        let ack_refresh = queue
            .inbox
            .lock()
            .await
            .state
            .consumers
            .iter()
            .find(|registration| registration.id == consumer)
            .unwrap()
            .expires_at;
        assert_eq!(ack_refresh, acknowledged_at + TimeDelta::seconds(60));
    }

    #[tokio::test]
    async fn expired_lease_is_redelivered_with_new_token() {
        let dir = TempDir::new().unwrap();
        let queue = CodexEventQueue::load(&temp_path(&dir)).unwrap();
        let consumer = primary_consumer(&queue).await;
        queue.enqueue(message("1", "hello")).await.unwrap();
        let first = queue
            .next_event(&consumer, Duration::ZERO, Duration::from_millis(1))
            .await
            .unwrap()
            .unwrap();
        tokio::time::sleep(Duration::from_millis(5)).await;
        let second = queue
            .next_event(&consumer, Duration::ZERO, Duration::from_secs(60))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first.event_id, second.event_id);
        assert_ne!(first.delivery_token, second.delivery_token);
    }

    #[tokio::test]
    async fn duplicate_discord_message_is_not_enqueued_twice() {
        let dir = TempDir::new().unwrap();
        let queue = CodexEventQueue::load(&temp_path(&dir)).unwrap();
        primary_consumer(&queue).await;
        assert!(queue.enqueue(message("1", "first")).await.unwrap());
        assert!(!queue.enqueue(message("1", "duplicate")).await.unwrap());
        assert_eq!(queue.status().await.queued, 1);
    }

    #[test]
    fn second_process_owner_is_rejected() {
        let dir = TempDir::new().unwrap();
        let path = temp_path(&dir);
        let _first = CodexEventQueue::load(&path).unwrap();
        let second = CodexEventQueue::load(&path);
        assert!(matches!(second, Err(CodexQueueError::InboxLocked { .. })));
    }

    #[tokio::test]
    async fn existing_v1_inbox_is_backward_compatible() {
        let dir = TempDir::new().unwrap();
        let path = temp_path(&dir);
        std::fs::write(
            path.join(INBOX_FILE_NAME),
            serde_json::to_vec(&json!({
                "next_id": 2,
                "entries": [{ "id": 1, "payload": message("1", "legacy") }]
            }))
            .unwrap(),
        )
        .unwrap();
        let queue = CodexEventQueue::load(&path).unwrap();
        queue
            .bind_live_thread(Some(CodexThreadId::parse("legacy-thread").unwrap()))
            .await
            .unwrap();
        drop(queue);

        let persisted: Value =
            serde_json::from_slice(&std::fs::read(path.join(INBOX_FILE_NAME)).unwrap()).unwrap();
        assert_eq!(persisted["entries"][0]["id"], 1);
        assert_eq!(persisted["entries"][0]["discord_message_id"], "1");
        assert_eq!(persisted["live_thread_id"], "legacy-thread");

        let reloaded = CodexEventQueue::load(&path).unwrap();
        let inbox = reloaded.inbox.lock().await;
        assert_eq!(inbox.state.entries[0].id, EventId::new(1));
        assert_eq!(
            inbox.state.entries[0].discord_message_id,
            Some(DiscordMessageId(MessageId::new(1)))
        );
        assert_eq!(
            inbox
                .state
                .live_thread_id
                .as_ref()
                .map(CodexThreadId::as_str),
            Some("legacy-thread")
        );
    }

    #[tokio::test]
    async fn legacy_consumer_without_stored_ttl_uses_the_default() {
        let dir = TempDir::new().unwrap();
        let path = temp_path(&dir);
        let now = Utc::now();
        std::fs::write(
            path.join(INBOX_FILE_NAME),
            serde_json::to_vec(&json!({
                "next_id": 1,
                "primary_consumer": "codex-consumer-0",
                "consumers": [{
                    "id": "codex-consumer-0",
                    "label": "legacy consumer",
                    "expires_at": now + TimeDelta::hours(1)
                }],
                "entries": []
            }))
            .unwrap(),
        )
        .unwrap();

        let queue = CodexEventQueue::load(&path).unwrap();
        let consumer = ConsumerId::parse("codex-consumer-0").unwrap();
        let refreshed_at = now + TimeDelta::minutes(1);
        let mut inbox = queue.inbox.lock().await;
        inbox.touch_consumer(&consumer, refreshed_at).unwrap();
        let registration = inbox
            .state
            .consumers
            .iter()
            .find(|registration| registration.id == consumer)
            .unwrap();
        assert_eq!(registration.ttl_seconds, DEFAULT_CONSUMER_TTL.as_secs());
        assert_eq!(
            registration.expires_at,
            refreshed_at + duration_delta(DEFAULT_CONSUMER_TTL)
        );
    }

    #[tokio::test]
    async fn registered_consumer_ttl_survives_restart() {
        let dir = TempDir::new().unwrap();
        let path = temp_path(&dir);
        let registered_at = Utc::now();
        let consumer = {
            let queue = CodexEventQueue::load(&path).unwrap();
            queue
                .inbox
                .lock()
                .await
                .register_consumer(
                    "short lived".to_owned(),
                    registered_at,
                    Duration::from_secs(60),
                    true,
                    true,
                )
                .unwrap()
                .consumer_id
        };

        let queue = CodexEventQueue::load(&path).unwrap();
        let refreshed_at = registered_at + TimeDelta::seconds(30);
        let mut inbox = queue.inbox.lock().await;
        inbox.touch_consumer(&consumer, refreshed_at).unwrap();
        let registration = inbox
            .state
            .consumers
            .iter()
            .find(|registration| registration.id == consumer)
            .unwrap();
        assert_eq!(registration.ttl_seconds, 60);
        assert_eq!(
            registration.expires_at,
            refreshed_at + TimeDelta::seconds(60)
        );
    }

    #[tokio::test]
    async fn handoff_moves_future_and_pending_events_to_new_consumer() {
        let dir = TempDir::new().unwrap();
        let queue = CodexEventQueue::load(&temp_path(&dir)).unwrap();
        let first = primary_consumer(&queue).await;
        queue.enqueue(message("1", "pending")).await.unwrap();
        let second = queue
            .register_consumer(
                "replacement thread".to_owned(),
                DEFAULT_CONSUMER_TTL,
                false,
                false,
            )
            .await
            .unwrap()
            .consumer_id;
        let handoff = queue.handoff(&first, &second, true).await.unwrap();
        assert_eq!(handoff.moved_pending, 1);
        assert!(
            queue
                .next_event(&first, Duration::ZERO, Duration::from_secs(60))
                .await
                .unwrap()
                .is_none()
        );
        let event = queue
            .next_event(&second, Duration::ZERO, Duration::from_secs(60))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(event.event["params"]["content"], "pending");
        queue.enqueue(message("2", "future")).await.unwrap();
        queue
            .acknowledge(&second, &event.delivery_token)
            .await
            .unwrap();
        let future = queue
            .next_event(&second, Duration::ZERO, Duration::from_secs(60))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(future.event["params"]["content"], "future");
    }

    #[tokio::test]
    async fn acknowledged_discord_message_remains_deduplicated() {
        let dir = TempDir::new().unwrap();
        let queue = CodexEventQueue::load(&temp_path(&dir)).unwrap();
        let consumer = primary_consumer(&queue).await;
        queue.enqueue(message("1", "first")).await.unwrap();
        let event = queue
            .next_event(&consumer, Duration::ZERO, Duration::from_secs(60))
            .await
            .unwrap()
            .unwrap();
        queue
            .acknowledge(&consumer, &event.delivery_token)
            .await
            .unwrap();
        assert!(!queue.enqueue(message("1", "duplicate")).await.unwrap());
    }

    #[tokio::test]
    async fn registered_consumer_can_claim_after_primary_expires() {
        let dir = TempDir::new().unwrap();
        let queue = CodexEventQueue::load(&temp_path(&dir)).unwrap();
        let first = queue
            .register_consumer(
                "short lived".to_owned(),
                Duration::from_secs(60),
                true,
                true,
            )
            .await
            .unwrap()
            .consumer_id;
        let second = queue
            .register_consumer(
                "waiting thread".to_owned(),
                Duration::from_secs(60 * 60),
                false,
                false,
            )
            .await
            .unwrap()
            .consumer_id;
        queue.enqueue(message("1", "orphaned")).await.unwrap();

        let claimed = queue
            .inbox
            .lock()
            .await
            .claim_primary(&second, Utc::now() + TimeDelta::minutes(2), true)
            .unwrap();
        assert_eq!(claimed, 1);
        assert_ne!(first, second);
    }

    #[tokio::test]
    async fn live_consumer_is_reused_after_process_restart() {
        let dir = TempDir::new().unwrap();
        let queue = CodexEventQueue::load(&temp_path(&dir)).unwrap();

        let first = queue.register_live_consumer().await.unwrap();
        let resumed = queue.register_live_consumer().await.unwrap();

        assert_eq!(resumed, first);
        let status = queue.status().await;
        assert_eq!(status.primary_consumer.as_ref(), Some(&first));
        assert_eq!(status.consumers.len(), 1);
    }

    #[tokio::test]
    async fn expired_live_consumer_keeps_routed_events_after_long_outage() {
        let dir = TempDir::new().unwrap();
        let queue = CodexEventQueue::load(&temp_path(&dir)).unwrap();
        let first = queue.register_live_consumer().await.unwrap();
        queue.enqueue(message("1", "still pending")).await.unwrap();
        {
            let mut inbox = queue.inbox.lock().await;
            inbox
                .state
                .consumers
                .iter_mut()
                .find(|consumer| consumer.id == first)
                .unwrap()
                .expires_at = Utc::now() - TimeDelta::seconds(1);
        }

        let resumed = queue.register_live_consumer().await.unwrap();

        assert_eq!(resumed, first);
        assert!(
            queue
                .next_event(&resumed, Duration::ZERO, DEFAULT_LEASE)
                .await
                .unwrap()
                .is_some()
        );
    }

    #[tokio::test]
    async fn live_rebind_does_not_replay_unleased_event_into_new_thread() {
        let dir = TempDir::new().unwrap();
        let queue = CodexEventQueue::load(&temp_path(&dir)).unwrap();
        queue
            .bind_live_thread(Some(CodexThreadId::parse("thread-a").unwrap()))
            .await
            .unwrap();
        let consumer = queue.register_live_consumer().await.unwrap();
        queue.enqueue(message("1", "for a")).await.unwrap();

        queue
            .bind_live_thread(Some(CodexThreadId::parse("thread-b").unwrap()))
            .await
            .unwrap();
        queue.enqueue(message("2", "for b")).await.unwrap();

        let for_b = queue
            .next_live_event(
                &consumer,
                &CodexThreadId::parse("thread-b").unwrap(),
                Duration::ZERO,
                DEFAULT_LEASE,
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(for_b.event["params"]["content"], "for b");
        assert!(
            queue
                .next_live_event(
                    &consumer,
                    &CodexThreadId::parse("thread-a").unwrap(),
                    Duration::ZERO,
                    DEFAULT_LEASE,
                )
                .await
                .unwrap()
                .is_some()
        );
    }

    #[tokio::test]
    async fn live_rebind_does_not_replay_leased_event_into_new_thread() {
        let dir = TempDir::new().unwrap();
        let queue = CodexEventQueue::load(&temp_path(&dir)).unwrap();
        queue
            .bind_live_thread(Some(CodexThreadId::parse("thread-a").unwrap()))
            .await
            .unwrap();
        let consumer = queue.register_live_consumer().await.unwrap();
        queue.enqueue(message("1", "leased for a")).await.unwrap();
        let _leased = queue
            .next_live_event(
                &consumer,
                &CodexThreadId::parse("thread-a").unwrap(),
                Duration::ZERO,
                DEFAULT_LEASE,
            )
            .await
            .unwrap()
            .unwrap();

        queue
            .bind_live_thread(Some(CodexThreadId::parse("thread-b").unwrap()))
            .await
            .unwrap();

        assert!(
            queue
                .next_live_event(
                    &consumer,
                    &CodexThreadId::parse("thread-b").unwrap(),
                    Duration::ZERO,
                    DEFAULT_LEASE,
                )
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn failed_ack_persistence_rolls_back_in_memory_state() {
        let dir = TempDir::new().unwrap();
        let path = temp_path(&dir);
        let queue = CodexEventQueue::load(&path).unwrap();
        let consumer = primary_consumer(&queue).await;
        queue.enqueue(message("1", "keep me")).await.unwrap();
        let event = queue
            .next_event(&consumer, Duration::ZERO, Duration::from_secs(60))
            .await
            .unwrap()
            .unwrap();

        let valid_temporary_path = {
            let mut inbox = queue.inbox.lock().await;
            let valid = inbox.temporary_path.clone();
            inbox.temporary_path = path.join("missing").join("inbox.tmp");
            valid
        };
        assert!(
            queue
                .acknowledge(&consumer, &event.delivery_token)
                .await
                .is_err()
        );
        assert_eq!(queue.status().await.queued, 1);

        queue.inbox.lock().await.temporary_path = valid_temporary_path;
        queue
            .acknowledge(&consumer, &event.delivery_token)
            .await
            .unwrap();
        assert_eq!(queue.status().await.queued, 0);
    }
}
