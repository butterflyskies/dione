//! Unwired candidate records for Dione-native consumers.
//!
//! Legacy conversion is deliberately pure. It uses the production inbox
//! decoder as its compatibility authority, but performs no filesystem writes,
//! backups, fsyncs, or runtime adoption.

pub use super::EventId;
use super::{InboxState, QueuedEvent};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;
use std::{
    collections::{HashMap, HashSet, VecDeque},
    fmt,
};
use thiserror::Error;

const NATIVE_SCHEMA_VERSION: u8 = 2;
const MAX_IDENTIFIER_LEN: usize = 128;
const SHA256_HEX_LEN: usize = 64;
const PRIVATE_EVIDENCE_PREFIX: &str = "private-evidence:";

/// Error returned when candidate state is invalid or cannot migrate.
#[derive(Debug, Error)]
pub enum DomainError {
    #[error("invalid logical consumer name")]
    InvalidLogicalConsumerName,
    #[error("invalid generation identity")]
    InvalidGenerationId,
    #[error("invalid runtime consumer identity")]
    InvalidRuntimeConsumerId,
    #[error("invalid renewal-secret hash")]
    InvalidRenewalSecretHash,
    #[error("invalid evidence digest")]
    InvalidEvidenceDigest,
    #[error("invalid private evidence pointer")]
    InvalidEvidencePointer,
    #[error("invalid publication nonce")]
    InvalidPublicationNonce,
    #[error("invalid content hash")]
    InvalidContentHash,
    #[error("invalid session coordinate")]
    InvalidSessionCoordinate,
    #[error("invalid turn coordinate")]
    InvalidTurnCoordinate,
    #[error("invalid Discord snowflake")]
    InvalidDiscordSnowflake,
    #[error("failed to decode legacy Codex inbox")]
    LegacyDecode(#[source] serde_json::Error),
    #[error("failed to preserve typed legacy state")]
    LegacyPreservation(#[source] serde_json::Error),
    #[error("unsupported native inbox schema version")]
    UnsupportedSchemaVersion,
    #[error("duplicate logical consumer name")]
    DuplicateLogicalConsumer,
    #[error("duplicate generation identity")]
    DuplicateGeneration,
    #[error("duplicate event identity")]
    DuplicateEvent,
    #[error("duplicate publication saga event identity")]
    DuplicatePublicationSaga,
    #[error("generation references an unknown logical consumer")]
    UnknownGenerationOwner,
    #[error("logical consumer references an invalid current generation")]
    InvalidCurrentGeneration,
    #[error("quarantine references an invalid event or generation")]
    InvalidQuarantineReference,
    #[error("quarantine event assignment does not match its observed owner")]
    InvalidQuarantineAssignment,
    #[error("native event assignment references an invalid owner or generation")]
    InvalidNativeAssignment,
    #[error("multiple primary generations are present")]
    MultiplePrimaryGenerations,
    #[error("primary generation does not match an active logical consumer")]
    InvalidPrimaryGeneration,
    #[error("publication saga references unknown state")]
    InvalidPublicationReference,
    #[error("duplicate runtime consumer identity")]
    DuplicateRuntimeConsumer,
    #[error("duplicate publication nonce")]
    DuplicatePublicationNonce,
    #[error("duplicate published Discord message identity")]
    DuplicatePublishedMessage,
    #[error("publication attempt count is outside the closed one-or-two range")]
    InvalidPublicationAttempts,
    #[error("legacy inbox contains an unknown field")]
    UnknownLegacyField,
}

fn valid_identifier(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_IDENTIFIER_LEN
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
}

fn valid_runtime_consumer_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_IDENTIFIER_LEN
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
}

fn valid_digest(value: &str) -> bool {
    value.len() == SHA256_HEX_LEN
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
}

macro_rules! validated_string {
    ($name:ident, $error:ident, $validator:expr, $debug:literal) => {
        #[derive(Clone, PartialEq, Eq, Hash, Serialize)]
        #[serde(transparent)]
        pub struct $name(String);

        impl $name {
            /// Parses the closed domain value.
            pub fn parse(value: &str) -> Result<Self, DomainError> {
                if !($validator)(value) {
                    return Err(DomainError::$error);
                }
                Ok(Self(value.to_owned()))
            }

            /// Returns the validated value.
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
            where
                D: Deserializer<'de>,
            {
                Self::parse(&String::deserialize(deserializer)?).map_err(serde::de::Error::custom)
            }
        }

        impl fmt::Debug for $name {
            fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str($debug)
            }
        }
    };
}

validated_string!(
    LogicalConsumerName,
    InvalidLogicalConsumerName,
    valid_identifier,
    "LogicalConsumerName(..)"
);
validated_string!(
    GenerationId,
    InvalidGenerationId,
    valid_identifier,
    "GenerationId(..)"
);
validated_string!(
    RuntimeConsumerId,
    InvalidRuntimeConsumerId,
    valid_runtime_consumer_id,
    "RuntimeConsumerId(..)"
);
validated_string!(
    RenewalSecretHash,
    InvalidRenewalSecretHash,
    valid_digest,
    "RenewalSecretHash([REDACTED])"
);
validated_string!(
    EvidenceDigest,
    InvalidEvidenceDigest,
    valid_digest,
    "EvidenceDigest([REDACTED])"
);
validated_string!(
    ContentHash,
    InvalidContentHash,
    valid_digest,
    "ContentHash([REDACTED])"
);
validated_string!(
    PublicationNonce,
    InvalidPublicationNonce,
    valid_identifier,
    "PublicationNonce([REDACTED])"
);
validated_string!(
    SessionCoordinate,
    InvalidSessionCoordinate,
    valid_identifier,
    "SessionCoordinate(..)"
);
validated_string!(
    TurnCoordinate,
    InvalidTurnCoordinate,
    valid_identifier,
    "TurnCoordinate(..)"
);

/// Opaque coordinate into the private evidence store.
#[derive(Clone, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub struct PrivateEvidencePointer(String);

impl PrivateEvidencePointer {
    /// Parses `private-evidence:<lowercase sha256>`.
    pub fn parse(value: &str) -> Result<Self, DomainError> {
        let Some(digest) = value.strip_prefix(PRIVATE_EVIDENCE_PREFIX) else {
            return Err(DomainError::InvalidEvidencePointer);
        };
        if !valid_digest(digest) {
            return Err(DomainError::InvalidEvidencePointer);
        }
        Ok(Self(value.to_owned()))
    }
}

impl fmt::Debug for PrivateEvidencePointer {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("PrivateEvidencePointer([REDACTED])")
    }
}

impl<'de> Deserialize<'de> for PrivateEvidencePointer {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        Self::parse(&String::deserialize(deserializer)?).map_err(serde::de::Error::custom)
    }
}

macro_rules! timestamp_newtype {
    ($name:ident) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(DateTime<Utc>);
        impl $name {
            /// Wraps the timestamp for its exact semantic role.
            pub fn new(value: DateTime<Utc>) -> Self {
                Self(value)
            }
            /// Returns the timestamp.
            pub fn get(self) -> DateTime<Utc> {
                self.0
            }
        }
    };
}

timestamp_newtype!(GenerationExpiry);
timestamp_newtype!(QuarantineCreatedAt);
timestamp_newtype!(PublicationStartedAt);
timestamp_newtype!(PublicationAttemptExpiry);

macro_rules! snowflake_newtype {
    ($name:ident) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
        #[serde(transparent)]
        pub struct $name(u64);
        impl $name {
            /// Creates a non-zero Discord snowflake.
            pub fn new(value: u64) -> Result<Self, DomainError> {
                if value == 0 {
                    return Err(DomainError::InvalidDiscordSnowflake);
                }
                Ok(Self(value))
            }
            /// Returns the snowflake.
            pub fn get(self) -> u64 {
                self.0
            }
        }
        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
            where
                D: Deserializer<'de>,
            {
                Self::new(u64::deserialize(deserializer)?).map_err(serde::de::Error::custom)
            }
        }
    };
}

snowflake_newtype!(DiscordTargetId);
snowflake_newtype!(DiscordPublishedMessageId);

// Target kind, audience, and publication authority are intentionally deferred
// to the later bounded publisher operation; this unwired record proves only a
// non-zero Discord coordinate.

/// Durable state of a stable logical consumer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum LogicalConsumerState {
    Active {
        current_generation: Option<GenerationId>,
    },
    Quarantined {
        current_generation: Option<GenerationId>,
        quarantine: Quarantine,
    },
    Retired,
}

/// Stable logical consumer record, separate from runtime generations.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LogicalConsumer {
    pub name: LogicalConsumerName,
    pub renewal_secret_hash: RenewalSecretHash,
    pub lifecycle: LogicalConsumerState,
}

/// One ephemeral runtime generation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Generation {
    pub id: GenerationId,
    pub logical_consumer: LogicalConsumerName,
    pub runtime_consumer_id: RuntimeConsumerId,
    pub expires_at: GenerationExpiry,
    pub primary: bool,
}

/// Closed quarantine reason.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QuarantineReason {
    ParserViolation,
    PublicationAmbiguous,
    PublicationContradiction,
    OperatorHold,
}

/// Privacy-bounded durable quarantine evidence.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Quarantine {
    pub event_id: EventId,
    pub observed_generation_id: GenerationId,
    pub reason: QuarantineReason,
    pub evidence: QuarantineEvidence,
    pub session: SessionCoordinate,
    pub turn: TurnCoordinate,
    pub created_at: QuarantineCreatedAt,
}

/// Evidence is shaped by the event that caused quarantine. Publication
/// ambiguity is not parser output and therefore cannot manufacture a parser
/// artifact pointer merely to fill the same fields.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum QuarantineEvidence {
    ParserViolation {
        terminal_output_digest: EvidenceDigest,
        evidence_pointer: PrivateEvidencePointer,
    },
    PublicationAmbiguous {
        nonce: PublicationNonce,
    },
    PublicationContradiction {
        nonce: PublicationNonce,
    },
    OperatorHold {
        evidence_pointer: PrivateEvidencePointer,
    },
}

/// Monotonic publication state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum PublicationState {
    Intent {
        active_attempt: Option<u8>,
        attempt_expires_at: Option<PublicationAttemptExpiry>,
    },
    Published {
        message_id: DiscordPublishedMessageId,
    },
    Ambiguous,
}

/// Durable publication saga record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PublicationSaga {
    pub event_id: EventId,
    pub generation_id: GenerationId,
    pub target_id: DiscordTargetId,
    pub content_hash: ContentHash,
    pub nonce: PublicationNonce,
    pub started_at: PublicationStartedAt,
    pub session: SessionCoordinate,
    pub turn: TurnCoordinate,
    pub attempts_started: u8,
    pub publication: PublicationState,
}

/// Authority-preserving assignment translated from the legacy queue.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum MigratedAssignment {
    Unassigned,
    LegacyRuntimeConsumer {
        runtime_consumer_id: RuntimeConsumerId,
    },
    Native {
        logical_consumer: LogicalConsumerName,
        generation_id: GenerationId,
    },
}

/// One event preserved by candidate conversion.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MigratedEvent {
    pub id: EventId,
    pub payload: Value,
    pub discord_message_id: Option<Value>,
    pub live_thread_id: Option<Value>,
    pub assignment: MigratedAssignment,
    pub legacy_lease: Option<Value>,
}

/// Inert non-authoritative legacy queue bookkeeping.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LegacyMetadata {
    pub next_id: u64,
    pub next_lease_generation: u64,
    pub next_consumer_generation: u64,
    pub live_thread_id: Option<Value>,
    pub consumers: Vec<Value>,
    pub processed_message_ids: VecDeque<Value>,
}

/// Validated, versioned candidate inbox graph.
#[derive(Clone, PartialEq, Serialize)]
pub struct NativeInbox {
    schema_version: u8,
    logical_consumers: Vec<LogicalConsumer>,
    generations: Vec<Generation>,
    events: VecDeque<MigratedEvent>,
    publication_sagas: Vec<PublicationSaga>,
    legacy_primary_consumer: Option<RuntimeConsumerId>,
    legacy_metadata: LegacyMetadata,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawNativeInbox {
    schema_version: u8,
    logical_consumers: Vec<LogicalConsumer>,
    generations: Vec<Generation>,
    events: VecDeque<MigratedEvent>,
    publication_sagas: Vec<PublicationSaga>,
    legacy_primary_consumer: Option<RuntimeConsumerId>,
    legacy_metadata: LegacyMetadata,
}

impl NativeInbox {
    /// Validates and constructs a closed candidate graph.
    pub fn new(
        logical_consumers: Vec<LogicalConsumer>,
        generations: Vec<Generation>,
        events: VecDeque<MigratedEvent>,
        publication_sagas: Vec<PublicationSaga>,
        legacy_primary_consumer: Option<RuntimeConsumerId>,
        legacy_metadata: LegacyMetadata,
    ) -> Result<Self, DomainError> {
        validate_graph(
            &logical_consumers,
            &generations,
            &events,
            &publication_sagas,
        )?;
        Ok(Self {
            schema_version: NATIVE_SCHEMA_VERSION,
            logical_consumers,
            generations,
            events,
            publication_sagas,
            legacy_primary_consumer,
            legacy_metadata,
        })
    }
    pub fn schema_version(&self) -> u8 {
        self.schema_version
    }
    pub fn logical_consumers(&self) -> &[LogicalConsumer] {
        &self.logical_consumers
    }
    pub fn generations(&self) -> &[Generation] {
        &self.generations
    }
    pub fn events(&self) -> &VecDeque<MigratedEvent> {
        &self.events
    }
    pub fn publication_sagas(&self) -> &[PublicationSaga] {
        &self.publication_sagas
    }
    pub fn legacy_primary_consumer(&self) -> Option<&RuntimeConsumerId> {
        self.legacy_primary_consumer.as_ref()
    }
    pub fn legacy_metadata(&self) -> &LegacyMetadata {
        &self.legacy_metadata
    }
}

impl<'de> Deserialize<'de> for NativeInbox {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = RawNativeInbox::deserialize(deserializer)?;
        if raw.schema_version != NATIVE_SCHEMA_VERSION {
            return Err(serde::de::Error::custom(
                DomainError::UnsupportedSchemaVersion,
            ));
        }
        Self::new(
            raw.logical_consumers,
            raw.generations,
            raw.events,
            raw.publication_sagas,
            raw.legacy_primary_consumer,
            raw.legacy_metadata,
        )
        .map_err(serde::de::Error::custom)
    }
}

fn validate_graph(
    consumers: &[LogicalConsumer],
    generations: &[Generation],
    events: &VecDeque<MigratedEvent>,
    sagas: &[PublicationSaga],
) -> Result<(), DomainError> {
    let consumer_names: HashSet<_> = consumers.iter().map(|c| c.name.clone()).collect();
    if consumer_names.len() != consumers.len() {
        return Err(DomainError::DuplicateLogicalConsumer);
    }
    let generation_ids: HashSet<_> = generations.iter().map(|g| g.id.clone()).collect();
    if generation_ids.len() != generations.len() {
        return Err(DomainError::DuplicateGeneration);
    }
    if generations
        .iter()
        .any(|g| !consumer_names.contains(&g.logical_consumer))
    {
        return Err(DomainError::UnknownGenerationOwner);
    }
    let runtime_ids: HashSet<_> = generations
        .iter()
        .map(|g| g.runtime_consumer_id.clone())
        .collect();
    if runtime_ids.len() != generations.len() {
        return Err(DomainError::DuplicateRuntimeConsumer);
    }
    let generation_map: HashMap<_, _> = generations.iter().map(|g| (g.id.clone(), g)).collect();
    for consumer in consumers {
        let current = match &consumer.lifecycle {
            LogicalConsumerState::Active { current_generation }
            | LogicalConsumerState::Quarantined {
                current_generation, ..
            } => current_generation,
            LogicalConsumerState::Retired => &None,
        };
        if let Some(id) = current
            && generation_map
                .get(id)
                .is_none_or(|g| g.logical_consumer != consumer.name)
        {
            return Err(DomainError::InvalidCurrentGeneration);
        }
    }
    let primaries: Vec<_> = generations.iter().filter(|g| g.primary).collect();
    if primaries.len() > 1 {
        return Err(DomainError::MultiplePrimaryGenerations);
    }
    if let Some(primary) = primaries.first() {
        let valid = consumers.iter().any(|c| {
            c.name == primary.logical_consumer
                && matches!(&c.lifecycle, LogicalConsumerState::Active {
                    current_generation: Some(id)
                } if id == &primary.id)
        });
        if !valid {
            return Err(DomainError::InvalidPrimaryGeneration);
        }
    }
    let event_ids: HashSet<_> = events.iter().map(|e| e.id).collect();
    if event_ids.len() != events.len() {
        return Err(DomainError::DuplicateEvent);
    }
    let event_map: HashMap<_, _> = events.iter().map(|event| (event.id, event)).collect();
    for event in events {
        if let MigratedAssignment::Native {
            logical_consumer,
            generation_id,
        } = &event.assignment
            && generation_map
                .get(generation_id)
                .is_none_or(|generation| generation.logical_consumer != *logical_consumer)
        {
            return Err(DomainError::InvalidNativeAssignment);
        }
    }
    for consumer in consumers {
        if let LogicalConsumerState::Quarantined {
            current_generation,
            quarantine,
        } = &consumer.lifecycle
        {
            if current_generation
                .as_ref()
                .is_some_and(|current| current != &quarantine.observed_generation_id)
            {
                return Err(DomainError::InvalidQuarantineReference);
            }
            let Some(observed) = generation_map.get(&quarantine.observed_generation_id) else {
                return Err(DomainError::InvalidQuarantineReference);
            };
            if observed.logical_consumer != consumer.name {
                return Err(DomainError::InvalidQuarantineReference);
            }
            let Some(event) = event_map.get(&quarantine.event_id) else {
                return Err(DomainError::InvalidQuarantineReference);
            };
            if !matches!(&event.assignment, MigratedAssignment::Native { logical_consumer, generation_id }
                if logical_consumer == &consumer.name && generation_id == &quarantine.observed_generation_id)
            {
                return Err(DomainError::InvalidQuarantineAssignment);
            }
        }
    }
    let saga_events: HashSet<_> = sagas.iter().map(|s| s.event_id).collect();
    if saga_events.len() != sagas.len() {
        return Err(DomainError::DuplicatePublicationSaga);
    }
    if sagas
        .iter()
        .any(|s| !event_ids.contains(&s.event_id) || !generation_ids.contains(&s.generation_id))
    {
        return Err(DomainError::InvalidPublicationReference);
    }
    let nonces: HashSet<_> = sagas.iter().map(|s| s.nonce.clone()).collect();
    if nonces.len() != sagas.len() {
        return Err(DomainError::DuplicatePublicationNonce);
    }
    if sagas
        .iter()
        .any(|saga| !(1..=2).contains(&saga.attempts_started))
    {
        return Err(DomainError::InvalidPublicationAttempts);
    }
    let published: Vec<_> = sagas
        .iter()
        .filter_map(|s| match s.publication {
            PublicationState::Published { message_id } => Some(message_id),
            PublicationState::Intent { .. } | PublicationState::Ambiguous => None,
        })
        .collect();
    if published.iter().copied().collect::<HashSet<_>>().len() != published.len() {
        return Err(DomainError::DuplicatePublishedMessage);
    }
    for saga in sagas {
        let generation = generation_map
            .get(&saga.generation_id)
            .ok_or(DomainError::InvalidPublicationReference)?;
        let event = event_map
            .get(&saga.event_id)
            .ok_or(DomainError::InvalidPublicationReference)?;
        if !matches!(
            &event.assignment,
            MigratedAssignment::Native {
                logical_consumer,
                generation_id,
            } if logical_consumer == &generation.logical_consumer
                && generation_id == &saga.generation_id
        ) {
            return Err(DomainError::InvalidPublicationReference);
        }
        if matches!(saga.publication, PublicationState::Ambiguous) {
            let correlated = consumers.iter().any(|consumer| {
                consumer.name == generation.logical_consumer
                    && matches!(&consumer.lifecycle, LogicalConsumerState::Quarantined { quarantine, .. }
                        if quarantine.reason == QuarantineReason::PublicationAmbiguous
                            && quarantine.event_id == saga.event_id
                            && quarantine.observed_generation_id == saga.generation_id)
            });
            if !correlated {
                return Err(DomainError::InvalidPublicationReference);
            }
        }
    }
    for consumer in consumers {
        if let LogicalConsumerState::Quarantined { quarantine, .. } = &consumer.lifecycle
            && quarantine.reason == QuarantineReason::PublicationAmbiguous
            && !sagas.iter().any(|saga| {
                saga.event_id == quarantine.event_id
                    && saga.generation_id == quarantine.observed_generation_id
                    && matches!(saga.publication, PublicationState::Ambiguous)
            })
        {
            return Err(DomainError::InvalidPublicationReference);
        }
    }
    Ok(())
}

fn inert<T: Serialize>(value: &T) -> Result<Value, DomainError> {
    serde_json::to_value(value).map_err(DomainError::LegacyPreservation)
}

fn runtime_id<T: Serialize>(value: &T) -> Result<RuntimeConsumerId, DomainError> {
    let serialized = inert(value)?;
    RuntimeConsumerId::parse(serialized.as_str().unwrap_or_default())
}

fn migrate_event(event: QueuedEvent) -> Result<MigratedEvent, DomainError> {
    let assignment = match event.consumer_id {
        Some(id) => MigratedAssignment::LegacyRuntimeConsumer {
            runtime_consumer_id: runtime_id(&id)?,
        },
        None => MigratedAssignment::Unassigned,
    };
    Ok(MigratedEvent {
        id: event.id,
        payload: event.payload,
        discord_message_id: event.discord_message_id.as_ref().map(inert).transpose()?,
        live_thread_id: event.live_thread_id.as_ref().map(inert).transpose()?,
        assignment,
        legacy_lease: event.lease.as_ref().map(inert).transpose()?,
    })
}

fn audit_object_keys(value: &Value, allowed: &[&str]) -> Result<(), DomainError> {
    let object = value.as_object().ok_or(DomainError::UnknownLegacyField)?;
    if object.keys().any(|key| !allowed.contains(&key.as_str())) {
        return Err(DomainError::UnknownLegacyField);
    }
    Ok(())
}

fn audit_legacy_shape(value: &Value) -> Result<(), DomainError> {
    audit_object_keys(
        value,
        &[
            "next_id",
            "next_lease_generation",
            "next_consumer_generation",
            "primary_consumer",
            "live_thread_id",
            "consumers",
            "processed_message_ids",
            "entries",
        ],
    )?;
    let object = value.as_object().ok_or(DomainError::UnknownLegacyField)?;
    if let Some(consumers) = object.get("consumers") {
        let consumers = consumers
            .as_array()
            .ok_or(DomainError::UnknownLegacyField)?;
        for consumer in consumers {
            audit_object_keys(consumer, &["id", "label", "expires_at", "ttl_seconds"])?;
        }
    }
    let entries = object
        .get("entries")
        .and_then(Value::as_array)
        .ok_or(DomainError::UnknownLegacyField)?;
    for event in entries {
        audit_object_keys(
            event,
            &[
                "id",
                "payload",
                "discord_message_id",
                "consumer_id",
                "live_thread_id",
                "lease",
            ],
        )?;
        if let Some(lease) = event.get("lease").filter(|lease| !lease.is_null()) {
            audit_object_keys(lease, &["token", "consumer_id", "expires_at"])?;
        }
    }
    Ok(())
}

/// Purely converts bytes accepted by the exact current production inbox decoder.
pub fn migrate_legacy_inbox(bytes: &[u8]) -> Result<NativeInbox, DomainError> {
    let raw: Value = serde_json::from_slice(bytes).map_err(DomainError::LegacyDecode)?;
    audit_legacy_shape(&raw)?;
    let legacy: InboxState = serde_json::from_slice(bytes).map_err(DomainError::LegacyDecode)?;
    let legacy_primary_consumer = legacy
        .primary_consumer
        .as_ref()
        .map(runtime_id)
        .transpose()?;
    let legacy_metadata = LegacyMetadata {
        next_id: legacy.next_id,
        next_lease_generation: legacy.next_lease_generation,
        next_consumer_generation: legacy.next_consumer_generation,
        live_thread_id: legacy.live_thread_id.as_ref().map(inert).transpose()?,
        consumers: legacy
            .consumers
            .iter()
            .map(inert)
            .collect::<Result<_, _>>()?,
        processed_message_ids: legacy
            .processed_message_ids
            .iter()
            .map(inert)
            .collect::<Result<_, _>>()?,
    };
    let events = legacy
        .entries
        .into_iter()
        .map(migrate_event)
        .collect::<Result<_, _>>()?;
    NativeInbox::new(
        Vec::new(),
        Vec::new(),
        events,
        Vec::new(),
        legacy_primary_consumer,
        legacy_metadata,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sensitive_debug_is_redacted() {
        let hash = RenewalSecretHash::parse(&"a".repeat(64)).unwrap();
        let pointer =
            PrivateEvidencePointer::parse(&format!("private-evidence:{}", "b".repeat(64))).unwrap();
        let nonce = PublicationNonce::parse("secret-nonce").unwrap();
        let rendered = format!("{hash:?} {pointer:?} {nonce:?}");
        assert!(
            !rendered.contains(&"a".repeat(64))
                && !rendered.contains(&"b".repeat(64))
                && !rendered.contains("secret-nonce")
        );
    }
}
