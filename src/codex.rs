//! Durable delivery for Codex.
//!
//! Codex cannot turn unsolicited MCP notifications into new turns. In Codex
//! mode, Dione therefore persists accepted Discord events. Codex conversations
//! may pull them explicitly, or a live app-server worker may inject them into
//! one exact thread. Consumers lease an event, handle it, then acknowledge the
//! lease. Expired leases become eligible for redelivery.

mod app_server;

pub use app_server::{CodexDeliveryConfig, CodexDeliveryError, run_delivery_worker};
use camino::{Utf8Path, Utf8PathBuf};
use chrono::{DateTime, TimeDelta, Utc};
use clap::ValueEnum;
use fs2::FileExt;
use serde::{
    Deserialize, Deserializer, Serialize,
    de::{self, IgnoredAny, MapAccess, Visitor},
};
use serde_json::{Value, json};
use serenity::model::id::MessageId;
use std::{
    collections::{HashSet, VecDeque},
    fmt,
    fs::{File, OpenOptions},
    io::{self, Write},
    sync::Arc,
    time::Duration,
};
use thiserror::Error;
use tokio::sync::{Mutex, Notify, Semaphore};

const INBOX_FILE_NAME: &str = "codex-inbox.json";
const LOCK_FILE_NAME: &str = "codex-inbox.lock";
const MAX_WAIT: Duration = Duration::from_secs(55);
const DEFAULT_WAIT: Duration = Duration::from_secs(45);
const MAX_LEASE: Duration = Duration::from_secs(60 * 60);
const DEFAULT_LEASE: Duration = Duration::from_secs(2 * 60);
const MAX_CONSUMER_TTL: Duration = Duration::from_secs(24 * 60 * 60);
const DEFAULT_CONSUMER_TTL: Duration = Duration::from_secs(15 * 60);
const MAX_PROCESSED_MESSAGE_IDS: usize = 10_000;
const MAX_RETAINED_TEAMS_EVENT_KEYS: usize = 10_000;
const PROCESSED_TEAMS_RETENTION: Duration = Duration::from_secs(30 * 24 * 60 * 60);
const LIVE_CONSUMER_LABEL: &str = "dione-live-app-server";

/// Determines how inbound Discord events are delivered to an agent harness.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum, Default)]
pub enum TransportMode {
    /// Emit Claude Code channel notifications on MCP stdout.
    #[default]
    ClaudeCode,
    /// Persist events for explicit pull through MCP tools.
    Codex,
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
pub(crate) struct DiscordMessageId(MessageId);

impl Serialize for DiscordMessageId {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.collect_str(&self.0)
    }
}

/// Transport-scoped identity for one externally delivered event.
///
/// The provider is part of the key so equal opaque identifiers from different
/// transports never collide in the durable inbox.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "provider", content = "id", rename_all = "snake_case")]
pub(crate) enum ProviderEventKey {
    Discord(DiscordMessageId),
    Teams {
        tenant_id: String,
        bot_id: String,
        conversation_id: String,
        activity_id: String,
    },
}

impl ProviderEventKey {
    pub(crate) fn teams(
        tenant_id: &str,
        bot_id: &str,
        conversation_id: &str,
        activity_id: &str,
    ) -> Result<Self, CodexQueueError> {
        if [tenant_id, bot_id, conversation_id, activity_id]
            .into_iter()
            .any(|value| {
                value.is_empty() || value.len() > 512 || value.chars().any(char::is_control)
            })
        {
            return Err(CodexQueueError::InvalidProviderEventId);
        }
        Ok(Self::Teams {
            tenant_id: tenant_id.to_owned(),
            bot_id: bot_id.to_owned(),
            conversation_id: conversation_id.to_owned(),
            activity_id: activity_id.to_owned(),
        })
    }

    pub(crate) fn matches_teams_reference(
        &self,
        tenant_id: &str,
        bot_id: &str,
        conversation_id: &str,
        activity_id: &str,
    ) -> bool {
        matches!(
            self,
            Self::Teams {
                tenant_id: key_tenant,
                bot_id: key_bot,
                conversation_id: key_conversation,
                activity_id: key_activity,
            } if key_tenant == tenant_id
                && key_bot == bot_id
                && key_conversation == conversation_id
                && key_activity == activity_id
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EnqueueOutcome {
    Inserted,
    Duplicate,
}

#[derive(Debug, Clone, Serialize)]
struct ProcessedProviderEvent {
    key: ProviderEventKey,
    acknowledged_at: DateTime<Utc>,
    #[serde(skip)]
    migrated_legacy: bool,
}

impl<'de> Deserialize<'de> for ProcessedProviderEvent {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct ProcessedProviderEventVisitor;

        impl<'de> Visitor<'de> for ProcessedProviderEventVisitor {
            type Value = ProcessedProviderEvent;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a current or legacy processed provider event")
            }

            fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
            where
                A: MapAccess<'de>,
            {
                let mut key = None;
                let mut acknowledged_at = None;
                let mut legacy_provider = None;
                let mut legacy_id = None;
                while let Some(field) = map.next_key::<String>()? {
                    match field.as_str() {
                        "key" => {
                            if key.is_some() {
                                return Err(de::Error::duplicate_field("key"));
                            }
                            key = Some(map.next_value()?);
                        }
                        "acknowledged_at" => {
                            if acknowledged_at.is_some() {
                                return Err(de::Error::duplicate_field("acknowledged_at"));
                            }
                            acknowledged_at = Some(map.next_value()?);
                        }
                        "provider" => {
                            if legacy_provider.is_some() {
                                return Err(de::Error::duplicate_field("provider"));
                            }
                            legacy_provider = Some(map.next_value::<String>()?);
                        }
                        "id" => {
                            if legacy_id.is_some() {
                                return Err(de::Error::duplicate_field("id"));
                            }
                            legacy_id = Some(map.next_value::<Value>()?);
                        }
                        _ => {
                            map.next_value::<IgnoredAny>()?;
                        }
                    }
                }

                match (key, acknowledged_at, legacy_provider, legacy_id) {
                    (Some(key), Some(acknowledged_at), None, None) => Ok(ProcessedProviderEvent {
                        key,
                        acknowledged_at,
                        migrated_legacy: false,
                    }),
                    (None, None, Some(provider), Some(id)) => {
                        let key = serde_json::from_value(json!({
                            "provider": provider,
                            "id": id,
                        }))
                        .map_err(de::Error::custom)?;
                        // Legacy keys have no trustworthy ACK clock, so the
                        // upgrade itself starts their conservative retention.
                        Ok(ProcessedProviderEvent {
                            key,
                            acknowledged_at: Utc::now(),
                            migrated_legacy: true,
                        })
                    }
                    _ => Err(de::Error::custom(
                        "processed provider event mixes or omits current and legacy fields",
                    )),
                }
            }
        }

        deserializer.deserialize_map(ProcessedProviderEventVisitor)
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
}

#[derive(Debug, Clone, Serialize, Deserialize)]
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
struct Lease {
    token: DeliveryToken,
    #[serde(default)]
    consumer_id: Option<ConsumerId>,
    expires_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct QueuedEvent {
    id: EventId,
    payload: Value,
    #[serde(default)]
    discord_message_id: Option<DiscordMessageId>,
    #[serde(default)]
    provider_event_key: Option<ProviderEventKey>,
    #[serde(default)]
    consumer_id: Option<ConsumerId>,
    /// Exact live thread binding at ingress. Pull consumers leave this unset.
    #[serde(default)]
    live_thread_id: Option<CodexThreadId>,
    #[serde(default)]
    lease: Option<Lease>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct InboxState {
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
    processed_provider_event_keys: VecDeque<ProcessedProviderEvent>,
    entries: VecDeque<QueuedEvent>,
}

struct DurableInbox {
    path: Utf8PathBuf,
    temporary_path: Utf8PathBuf,
    _lock_file: File,
    state: InboxState,
    provider_event_keys: HashSet<ProviderEventKey>,
    processed_message_ids: HashSet<DiscordMessageId>,
    processed_provider_event_keys: HashSet<ProviderEventKey>,
    #[cfg(test)]
    persist_delay: Option<Duration>,
}

/// A single-owner, durable queue shared by Discord ingress and MCP pull tools.
#[derive(Clone)]
pub struct CodexEventQueue {
    inbox: Arc<Mutex<DurableInbox>>,
    changed: Arc<Notify>,
    persistence_worker: Arc<Semaphore>,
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
    #[error("invalid provider event id")]
    InvalidProviderEventId,
    #[error("consumer is unknown or expired")]
    UnknownConsumer,
    #[error("consumer is not the active primary")]
    NotPrimaryConsumer,
    #[error("an active primary consumer already exists")]
    PrimaryConsumerExists,
    #[error("no exact live resident route is ready")]
    LiveResidentUnavailable,
    #[error("delivery token is unknown or its lease expired")]
    UnknownDeliveryToken,
    #[error("processed Teams activity retention is at capacity")]
    ProcessedTeamsCapacity,
    #[error("Codex inbox persistence worker is unavailable")]
    PersistenceWorkerUnavailable,
    #[error("Codex inbox persistence worker failed")]
    PersistenceWorkerFailed(#[source] tokio::task::JoinError),
}

impl DurableInbox {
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
        for event in &mut state.entries {
            if event.discord_message_id.is_none() {
                event.discord_message_id = discord_message_id(&event.payload);
            }
            if event.provider_event_key.is_none() {
                event.provider_event_key = provider_event_key(&event.payload);
            }
            migrate_legacy_evidence_projection(&mut event.payload);
        }
        let migrated_legacy = state
            .processed_provider_event_keys
            .iter()
            .any(|event| event.migrated_legacy);
        let provider_event_keys = state
            .entries
            .iter()
            .filter_map(|event| event.provider_event_key.clone())
            .collect();
        let processed_message_ids = state.processed_message_ids.iter().cloned().collect();
        let processed_provider_event_keys: HashSet<_> = state
            .processed_provider_event_keys
            .iter()
            .map(|event| event.key.clone())
            .collect();
        let mut inbox = Self {
            path,
            temporary_path,
            _lock_file: lock_file,
            state,
            provider_event_keys,
            processed_message_ids,
            processed_provider_event_keys,
            #[cfg(test)]
            persist_delay: None,
        };
        let before_prune = inbox.state.processed_provider_event_keys.len();
        inbox.prune_processed_provider_events(Utc::now());
        if inbox.teams_event_capacity_used() > MAX_RETAINED_TEAMS_EVENT_KEYS {
            return Err(CodexQueueError::ProcessedTeamsCapacity);
        }
        if migrated_legacy || inbox.state.processed_provider_event_keys.len() != before_prune {
            inbox.persist()?;
        }
        Ok(inbox)
    }

    fn enqueue(&mut self, payload: Value) -> Result<bool, CodexQueueError> {
        let now = Utc::now();
        self.expire_consumers(now);
        let discord_message_id = discord_message_id(&payload);
        let provider_event_key = discord_message_id.map(ProviderEventKey::Discord);
        if provider_event_key
            .as_ref()
            .is_some_and(|key| self.contains_provider_event(key))
        {
            return Ok(false);
        }

        self.transaction(move |inbox| {
            let id = EventId::new(inbox.state.next_id);
            inbox.state.next_id = inbox.state.next_id.saturating_add(1);
            if let Some(event_key) = &provider_event_key {
                inbox.provider_event_keys.insert(event_key.clone());
            }
            inbox.state.entries.push_back(QueuedEvent {
                id,
                payload,
                discord_message_id,
                provider_event_key,
                consumer_id: inbox.state.primary_consumer.clone(),
                live_thread_id: inbox.live_event_thread_id(),
                lease: None,
            });
            Ok(true)
        })
    }

    fn enqueue_live(
        &mut self,
        payload: Value,
        provider_event_key: ProviderEventKey,
    ) -> Result<EnqueueOutcome, CodexQueueError> {
        let now = Utc::now();
        if self.preflight_live_event(&provider_event_key, now)? == EnqueueOutcome::Duplicate {
            return Ok(EnqueueOutcome::Duplicate);
        }
        let Some(consumer_id) = self.state.primary_consumer.clone() else {
            return Err(CodexQueueError::LiveResidentUnavailable);
        };
        let Some(consumer) = self
            .state
            .consumers
            .iter()
            .find(|consumer| consumer.id == consumer_id)
        else {
            return Err(CodexQueueError::LiveResidentUnavailable);
        };
        if consumer.label != LIVE_CONSUMER_LABEL {
            return Err(CodexQueueError::LiveResidentUnavailable);
        }
        let Some(live_thread_id) = self.state.live_thread_id.clone() else {
            return Err(CodexQueueError::LiveResidentUnavailable);
        };

        self.transaction(move |inbox| {
            let id = EventId::new(inbox.state.next_id);
            inbox.state.next_id = inbox.state.next_id.saturating_add(1);
            inbox.provider_event_keys.insert(provider_event_key.clone());
            inbox.state.entries.push_back(QueuedEvent {
                id,
                payload,
                discord_message_id: None,
                provider_event_key: Some(provider_event_key),
                consumer_id: Some(consumer_id),
                live_thread_id: Some(live_thread_id),
                lease: None,
            });
            Ok(EnqueueOutcome::Inserted)
        })
    }

    fn preflight_live_event(
        &mut self,
        provider_event_key: &ProviderEventKey,
        now: DateTime<Utc>,
    ) -> Result<EnqueueOutcome, CodexQueueError> {
        self.expire_consumers(now);
        self.prune_processed_provider_events(now);
        if self.contains_provider_event(provider_event_key) {
            return Ok(EnqueueOutcome::Duplicate);
        }
        if matches!(provider_event_key, ProviderEventKey::Teams { .. })
            && self.teams_event_capacity_used() >= MAX_RETAINED_TEAMS_EVENT_KEYS
        {
            return Err(CodexQueueError::ProcessedTeamsCapacity);
        }
        let Some(primary) = self.state.primary_consumer.as_ref() else {
            return Err(CodexQueueError::LiveResidentUnavailable);
        };
        if !self
            .state
            .consumers
            .iter()
            .any(|consumer| consumer.id == *primary && consumer.label == LIVE_CONSUMER_LABEL)
            || self.state.live_thread_id.is_none()
        {
            return Err(CodexQueueError::LiveResidentUnavailable);
        }
        Ok(EnqueueOutcome::Inserted)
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
            inbox.state.next_lease_generation = generation.saturating_add(1);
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
            let Some(removed) = inbox.state.entries.remove(index) else {
                return Err(CodexQueueError::UnknownDeliveryToken);
            };
            if let Some(event_key) = removed.provider_event_key {
                inbox.provider_event_keys.remove(&event_key);
                inbox.remember_processed_provider_event(event_key, now)?;
            }
            Ok(())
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
            inbox.state.next_consumer_generation = generation.saturating_add(1);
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
            inbox.state.next_consumer_generation = generation.saturating_add(1);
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
                .map(|consumer| consumer.id.clone())
                .collect();
            let mut claimed = 0;
            if claim_orphaned {
                for event in &mut inbox.state.entries {
                    if event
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
            Ok(claimed)
        })
    }

    fn touch_consumer(
        &mut self,
        consumer_id: &ConsumerId,
        now: DateTime<Utc>,
    ) -> Result<(), CodexQueueError> {
        self.expire_consumers(now);
        let Some(consumer) = self
            .state
            .consumers
            .iter_mut()
            .find(|consumer| consumer.id == *consumer_id)
        else {
            return Err(CodexQueueError::UnknownConsumer);
        };
        consumer.expires_at = now + duration_delta(consumer.ttl());
        Ok(())
    }

    fn expire_consumers(&mut self, now: DateTime<Utc>) {
        self.state
            .consumers
            .retain(|consumer| consumer.expires_at > now);
        if self.state.primary_consumer.as_ref().is_some_and(|primary| {
            !self
                .state
                .consumers
                .iter()
                .any(|consumer| consumer.id == *primary)
        }) {
            self.state.primary_consumer = None;
        }
    }

    fn contains_provider_event(&self, key: &ProviderEventKey) -> bool {
        self.provider_event_keys.contains(key)
            || self.processed_provider_event_keys.contains(key)
            || matches!(key, ProviderEventKey::Discord(message_id) if self.processed_message_ids.contains(message_id))
    }

    fn remember_processed_provider_event(
        &mut self,
        event_key: ProviderEventKey,
        now: DateTime<Utc>,
    ) -> Result<(), CodexQueueError> {
        match event_key {
            ProviderEventKey::Discord(message_id) => {
                self.processed_message_ids.insert(message_id);
                self.state.processed_message_ids.push_back(message_id);
                while self.state.processed_message_ids.len() > MAX_PROCESSED_MESSAGE_IDS {
                    if let Some(expired) = self.state.processed_message_ids.pop_front() {
                        self.processed_message_ids.remove(&expired);
                    }
                }
            }
            event_key @ ProviderEventKey::Teams { .. } => {
                self.prune_processed_provider_events(now);
                if self.teams_event_capacity_used() >= MAX_RETAINED_TEAMS_EVENT_KEYS {
                    return Err(CodexQueueError::ProcessedTeamsCapacity);
                }
                self.processed_provider_event_keys.insert(event_key.clone());
                self.state
                    .processed_provider_event_keys
                    .push_back(ProcessedProviderEvent {
                        key: event_key,
                        acknowledged_at: now,
                        migrated_legacy: false,
                    });
            }
        }
        Ok(())
    }

    fn prune_processed_provider_events(&mut self, now: DateTime<Utc>) {
        let cutoff = now - duration_delta(PROCESSED_TEAMS_RETENTION);
        while self
            .state
            .processed_provider_event_keys
            .front()
            .is_some_and(|event| event.acknowledged_at <= cutoff)
        {
            if let Some(expired) = self.state.processed_provider_event_keys.pop_front() {
                self.processed_provider_event_keys.remove(&expired.key);
            }
        }
    }

    fn teams_event_capacity_used(&self) -> usize {
        self.processed_provider_event_keys.len()
            + self
                .state
                .entries
                .iter()
                .filter(|event| {
                    matches!(
                        event.provider_event_key.as_ref(),
                        Some(ProviderEventKey::Teams { .. })
                    )
                })
                .count()
    }

    fn transaction<T>(
        &mut self,
        mutate: impl FnOnce(&mut Self) -> Result<T, CodexQueueError>,
    ) -> Result<T, CodexQueueError> {
        let state = self.state.clone();
        let provider_event_keys = self.provider_event_keys.clone();
        let processed_message_ids = self.processed_message_ids.clone();
        let processed_provider_event_keys = self.processed_provider_event_keys.clone();
        let result = mutate(self);
        match result {
            Ok(value) => match self.persist() {
                Ok(()) => Ok(value),
                Err(error) => {
                    self.state = state;
                    self.provider_event_keys = provider_event_keys;
                    self.processed_message_ids = processed_message_ids;
                    self.processed_provider_event_keys = processed_provider_event_keys;
                    Err(error)
                }
            },
            Err(error) => {
                self.state = state;
                self.provider_event_keys = provider_event_keys;
                self.processed_message_ids = processed_message_ids;
                self.processed_provider_event_keys = processed_provider_event_keys;
                Err(error)
            }
        }
    }

    fn persist(&self) -> Result<(), CodexQueueError> {
        #[cfg(test)]
        if let Some(delay) = self.persist_delay {
            std::thread::sleep(delay);
        }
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
            persistence_worker: Arc::new(Semaphore::new(1)),
        })
    }

    /// Open and migrate the durable inbox without performing filesystem I/O
    /// on an asynchronous runtime worker.
    pub async fn load_async(state_dir: &Utf8Path) -> Result<Self, CodexQueueError> {
        let state_dir = state_dir.to_owned();
        tokio::task::spawn_blocking(move || Self::load(&state_dir))
            .await
            .map_err(CodexQueueError::PersistenceWorkerFailed)?
    }

    async fn with_inbox<T, F>(&self, operation: F) -> Result<T, CodexQueueError>
    where
        T: Send + 'static,
        F: FnOnce(&mut DurableInbox) -> Result<T, CodexQueueError> + Send + 'static,
    {
        let permit = self
            .persistence_worker
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| CodexQueueError::PersistenceWorkerUnavailable)?;
        let inbox = self.inbox.clone();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let mut inbox = inbox.blocking_lock();
            operation(&mut inbox)
        })
        .await
        .map_err(CodexQueueError::PersistenceWorkerFailed)?
    }

    /// Persist an event before making it visible to consumers.
    ///
    /// Returns `false` when the Discord message id is already queued.
    pub async fn enqueue(&self, payload: Value) -> Result<bool, CodexQueueError> {
        let inserted = self.with_inbox(move |inbox| inbox.enqueue(payload)).await?;
        if inserted {
            self.changed.notify_waiters();
        }
        Ok(inserted)
    }

    /// Persist an event only when an exact live resident route is ready.
    ///
    /// The consumer and thread are snapshotted atomically with insertion, so
    /// callers can fail closed instead of accepting an unroutable event.
    pub(crate) async fn enqueue_live(
        &self,
        payload: Value,
        provider_event_key: ProviderEventKey,
    ) -> Result<EnqueueOutcome, CodexQueueError> {
        let outcome = self
            .with_inbox(move |inbox| inbox.enqueue_live(payload, provider_event_key))
            .await?;
        if outcome == EnqueueOutcome::Inserted {
            self.changed.notify_waiters();
        }
        Ok(outcome)
    }

    pub(crate) async fn preflight_live_event(
        &self,
        key: &ProviderEventKey,
    ) -> Result<EnqueueOutcome, CodexQueueError> {
        let key = key.clone();
        self.with_inbox(move |inbox| inbox.preflight_live_event(&key, Utc::now()))
            .await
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
            let consumer_id = consumer_id.clone();
            if let Some(event) = self
                .with_inbox(move |inbox| inbox.lease_next(&consumer_id, Utc::now(), lease, None))
                .await?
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
            let consumer_id = consumer_id.clone();
            let thread_id = thread_id.clone();
            if let Some(event) = self
                .with_inbox(move |inbox| {
                    inbox.lease_next(&consumer_id, Utc::now(), lease, Some(&thread_id))
                })
                .await?
            {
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
        self.with_inbox(move |inbox| inbox.bind_live_thread(thread_id))
            .await?;
        self.changed.notify_waiters();
        Ok(())
    }

    pub async fn acknowledge(
        &self,
        consumer_id: &ConsumerId,
        token: &DeliveryToken,
    ) -> Result<(), CodexQueueError> {
        let consumer_id = consumer_id.clone();
        let token = token.clone();
        self.with_inbox(move |inbox| inbox.acknowledge(&consumer_id, &token, Utc::now()))
            .await?;
        self.changed.notify_waiters();
        Ok(())
    }

    pub async fn status(&self) -> QueueStatus {
        self.inbox.lock().await.status(Utc::now())
    }

    #[cfg(test)]
    pub(crate) async fn fill_processed_teams_capacity_for_test(
        &self,
    ) -> Result<(), CodexQueueError> {
        self.with_inbox(move |inbox| {
            let now = Utc::now();
            let mut index = 0usize;
            while inbox.teams_event_capacity_used() < MAX_RETAINED_TEAMS_EVENT_KEYS {
                let key = ProviderEventKey::teams(
                    "capacity-tenant",
                    "capacity-bot",
                    "capacity-conversation",
                    &format!("capacity-activity-{index}"),
                )?;
                inbox.remember_processed_provider_event(key, now)?;
                index += 1;
            }
            inbox.persist()
        })
        .await
    }

    pub async fn register_consumer(
        &self,
        label: String,
        ttl: Duration,
        make_primary: bool,
        claim_unassigned: bool,
    ) -> Result<ConsumerRegistrationResult, CodexQueueError> {
        let ttl = ttl.min(MAX_CONSUMER_TTL);
        let result = self
            .with_inbox(move |inbox| {
                inbox.register_consumer(label, Utc::now(), ttl, make_primary, claim_unassigned)
            })
            .await?;
        self.changed.notify_waiters();
        Ok(result)
    }

    pub(crate) async fn register_live_consumer(&self) -> Result<ConsumerId, CodexQueueError> {
        let consumer_id = self
            .with_inbox(move |inbox| inbox.register_live_consumer(Utc::now()))
            .await?;
        self.changed.notify_waiters();
        Ok(consumer_id)
    }

    pub async fn handoff(
        &self,
        from: &ConsumerId,
        to: &ConsumerId,
        move_pending: bool,
    ) -> Result<HandoffResult, CodexQueueError> {
        let from = from.clone();
        let to = to.clone();
        let result = self
            .with_inbox(move |inbox| inbox.handoff(&from, &to, Utc::now(), move_pending))
            .await?;
        self.changed.notify_waiters();
        Ok(result)
    }

    pub async fn claim_primary(
        &self,
        consumer_id: &ConsumerId,
        claim_orphaned: bool,
    ) -> Result<usize, CodexQueueError> {
        let consumer_id = consumer_id.clone();
        let claimed = self
            .with_inbox(move |inbox| inbox.claim_primary(&consumer_id, Utc::now(), claim_orphaned))
            .await?;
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

const fn default_consumer_ttl_seconds() -> u64 {
    DEFAULT_CONSUMER_TTL.as_secs()
}

fn duration_delta(duration: Duration) -> TimeDelta {
    TimeDelta::from_std(duration).unwrap_or_else(|_| TimeDelta::hours(1))
}

fn discord_message_id(payload: &Value) -> Option<DiscordMessageId> {
    if payload
        .pointer("/params/meta/provider")
        .and_then(Value::as_str)
        .is_some_and(|provider| provider != "discord")
    {
        return None;
    }
    payload
        .pointer("/params/meta/message_id")
        .and_then(Value::as_str)
        .and_then(|value| value.parse::<u64>().ok())
        .and_then(crate::mcp::ids::Snowflake::new)
        .map(crate::mcp::ids::Snowflake::message)
        .map(DiscordMessageId)
}

fn provider_event_key(payload: &Value) -> Option<ProviderEventKey> {
    match payload
        .pointer("/params/meta/provider")
        .and_then(Value::as_str)
    {
        Some("teams") => ProviderEventKey::teams(
            payload
                .pointer("/params/meta/tenant_id")
                .and_then(Value::as_str)?,
            payload
                .pointer("/params/meta/bot_id")
                .and_then(Value::as_str)?,
            payload
                .pointer("/params/meta/conversation_id")
                .and_then(Value::as_str)?,
            payload
                .pointer("/params/meta/message_id")
                .and_then(Value::as_str)?,
        )
        .ok(),
        Some(provider) if provider != "discord" => None,
        _ => discord_message_id(payload).map(ProviderEventKey::Discord),
    }
}

/// Renames the pre-v2 structured projection on queued notifications.
///
/// Existing v2 citations keep their order. Any distinct legacy citations are
/// appended, so a mixed-version payload loses neither representation while the
/// retired field name disappears from consumer-visible delivery.
fn migrate_legacy_evidence_projection(payload: &mut Value) -> bool {
    let Some(meta) = payload
        .pointer_mut("/params/meta")
        .and_then(Value::as_object_mut)
    else {
        return false;
    };
    let Some(legacy) = meta.remove("evidence") else {
        return false;
    };

    match meta.entry("citation_locators") {
        serde_json::map::Entry::Vacant(entry) => {
            entry.insert(legacy);
        }
        serde_json::map::Entry::Occupied(mut entry) => {
            if let (Some(current), Some(legacy)) =
                (entry.get_mut().as_array_mut(), legacy.as_array())
            {
                for citation in legacy {
                    if !current.contains(citation) {
                        current.push(citation.clone());
                    }
                }
            }
        }
    }
    true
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

    fn teams_message(id: &str, content: &str) -> Value {
        json!({
            "jsonrpc": "2.0",
            "method": "notifications/claude/channel",
            "params": {
                "content": content,
                "meta": {
                    "provider": "teams",
                    "message_id": id,
                    "conversation_id": "conversation/id",
                    "bot_id": "bot/id",
                    "tenant_id": "tenant/id"
                }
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

    async fn live_consumer(queue: &CodexEventQueue, thread: &str) -> ConsumerId {
        queue
            .bind_live_thread(Some(CodexThreadId::parse(thread).unwrap()))
            .await
            .unwrap();
        queue.register_live_consumer().await.unwrap()
    }

    #[tokio::test(flavor = "current_thread")]
    async fn durable_queue_persistence_does_not_block_the_async_worker() {
        let dir = TempDir::new().unwrap();
        let queue = CodexEventQueue::load(&temp_path(&dir)).unwrap();
        queue.inbox.lock().await.persist_delay = Some(Duration::from_millis(150));
        let writer = tokio::spawn({
            let queue = queue.clone();
            async move { queue.enqueue(message("1", "slow persistence")).await }
        });
        tokio::task::yield_now().await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(
            !writer.is_finished(),
            "the single-thread Tokio worker must stay responsive while persistence blocks"
        );
        assert!(writer.await.unwrap().unwrap());
    }

    #[test]
    fn non_discord_provider_ids_do_not_enter_discord_dedup_namespace() {
        let mut payload = message("1545158063651168376", "Teams message");
        payload["params"]["meta"]["provider"] = json!("teams");
        assert_eq!(discord_message_id(&payload), None);
    }

    #[test]
    fn teams_activity_id_accepts_url_opaque_values_but_rejects_invalid_values() {
        assert!(ProviderEventKey::teams("tenant", "bot", "conversation", "activity/id").is_ok());
        assert!(ProviderEventKey::teams("tenant", "bot", "conversation", "").is_err());
        assert!(ProviderEventKey::teams("tenant", "bot", "conversation", "activity\nid").is_err());
        assert!(
            ProviderEventKey::teams("tenant", "bot", "conversation", &"a".repeat(513)).is_err()
        );
    }

    #[tokio::test]
    async fn queued_teams_activity_remains_deduplicated_across_reload() {
        let dir = TempDir::new().unwrap();
        let path = temp_path(&dir);
        {
            let queue = CodexEventQueue::load(&path).unwrap();
            live_consumer(&queue, "thread-janus").await;
            let key = provider_event_key(&teams_message("activity/id", "key")).unwrap();
            assert_eq!(
                queue
                    .enqueue_live(teams_message("activity/id", "first"), key.clone())
                    .await
                    .unwrap(),
                EnqueueOutcome::Inserted
            );
            assert_eq!(
                queue
                    .enqueue_live(teams_message("activity/id", "duplicate"), key)
                    .await
                    .unwrap(),
                EnqueueOutcome::Duplicate
            );
            assert_eq!(queue.status().await.queued, 1);
        }

        let queue = CodexEventQueue::load(&path).unwrap();
        assert_eq!(
            queue
                .enqueue_live(
                    teams_message("activity/id", "duplicate after reload"),
                    provider_event_key(&teams_message("activity/id", "key")).unwrap(),
                )
                .await
                .unwrap(),
            EnqueueOutcome::Duplicate
        );
        assert_eq!(queue.status().await.queued, 1);
    }

    #[tokio::test]
    async fn acknowledged_teams_activity_remains_deduplicated_across_reload() {
        let dir = TempDir::new().unwrap();
        let path = temp_path(&dir);
        {
            let queue = CodexEventQueue::load(&path).unwrap();
            let consumer = live_consumer(&queue, "thread-janus").await;
            queue
                .enqueue_live(
                    teams_message("activity/id", "first"),
                    provider_event_key(&teams_message("activity/id", "key")).unwrap(),
                )
                .await
                .unwrap();
            let event = queue
                .next_live_event(
                    &consumer,
                    &CodexThreadId::parse("thread-janus").unwrap(),
                    Duration::ZERO,
                    DEFAULT_LEASE,
                )
                .await
                .unwrap()
                .unwrap();
            queue
                .acknowledge(&consumer, &event.delivery_token)
                .await
                .unwrap();
        }

        let queue = CodexEventQueue::load(&path).unwrap();
        assert_eq!(
            queue
                .enqueue_live(
                    teams_message("activity/id", "duplicate after ack and reload"),
                    provider_event_key(&teams_message("activity/id", "key")).unwrap(),
                )
                .await
                .unwrap(),
            EnqueueOutcome::Duplicate
        );
        assert_eq!(queue.status().await.queued, 0);
    }

    #[test]
    fn acknowledged_teams_ids_fail_closed_at_capacity_and_survive_reload() {
        let dir = TempDir::new().unwrap();
        let path = temp_path(&dir);
        let first = ProviderEventKey::teams("tenant", "bot", "conversation", "activity-0")
            .expect("valid first Teams key");
        let now = Utc::now();
        {
            let mut inbox = DurableInbox::load(&path).unwrap();
            for index in 0..MAX_RETAINED_TEAMS_EVENT_KEYS {
                inbox
                    .remember_processed_provider_event(
                        ProviderEventKey::teams(
                            "tenant",
                            "bot",
                            "conversation",
                            &format!("activity-{index}"),
                        )
                        .expect("valid Teams key"),
                        now,
                    )
                    .expect("retain acknowledged Teams identity within capacity");
            }
            assert!(matches!(
                inbox.remember_processed_provider_event(
                    ProviderEventKey::teams(
                        "tenant",
                        "bot",
                        "conversation",
                        "activity-over-capacity",
                    )
                    .expect("valid over-capacity key"),
                    now,
                ),
                Err(CodexQueueError::ProcessedTeamsCapacity)
            ));
            inbox.persist().expect("persist processed Teams identities");
        }

        let inbox = DurableInbox::load(&path).expect("reload processed Teams identities");
        assert_eq!(
            inbox.state.processed_provider_event_keys.len(),
            MAX_RETAINED_TEAMS_EVENT_KEYS
        );
        assert!(
            inbox.contains_provider_event(&first),
            "an unexpired acknowledged Teams Activity must remain deduplicated"
        );
    }

    #[test]
    fn acknowledged_teams_ids_expire_after_thirty_days_from_local_ack() {
        let dir = TempDir::new().unwrap();
        let path = temp_path(&dir);
        let now = Utc::now();
        let expired = ProviderEventKey::teams("tenant", "bot", "conversation", "expired")
            .expect("valid expired key");
        let retained = ProviderEventKey::teams("tenant", "bot", "conversation", "retained")
            .expect("valid retained key");
        let mut inbox = DurableInbox::load(&path).unwrap();
        inbox
            .remember_processed_provider_event(
                expired.clone(),
                now - duration_delta(PROCESSED_TEAMS_RETENTION) - TimeDelta::seconds(1),
            )
            .unwrap();
        inbox
            .remember_processed_provider_event(retained.clone(), now)
            .unwrap();
        inbox.prune_processed_provider_events(now);
        assert!(!inbox.contains_provider_event(&expired));
        assert!(inbox.contains_provider_event(&retained));
    }

    #[test]
    fn legacy_untimestamped_teams_ids_start_retention_at_upgrade_load() {
        let dir = TempDir::new().unwrap();
        let path = temp_path(&dir);
        std::fs::write(
            path.join(INBOX_FILE_NAME),
            serde_json::to_vec(&json!({
                "next_id": 0,
                "processed_provider_event_keys": [{
                    "provider": "teams",
                    "id": {
                        "tenant_id": "tenant",
                        "bot_id": "bot",
                        "conversation_id": "conversation",
                        "activity_id": "legacy-activity"
                    }
                }],
                "entries": []
            }))
            .unwrap(),
        )
        .unwrap();
        let loaded_at = Utc::now();
        let inbox = DurableInbox::load(&path).expect("load and migrate legacy Teams identity");
        let migrated = inbox
            .state
            .processed_provider_event_keys
            .front()
            .expect("migrated identity");
        assert!(migrated.acknowledged_at >= loaded_at);
        drop(inbox);

        let persisted: Value = serde_json::from_slice(
            &std::fs::read(path.join(INBOX_FILE_NAME)).expect("read migrated inbox"),
        )
        .expect("decode migrated inbox");
        assert!(
            persisted["processed_provider_event_keys"][0]
                .get("acknowledged_at")
                .is_some(),
            "upgrade load must persist the conservative local retention start"
        );
    }

    #[tokio::test]
    async fn equal_discord_and_teams_ids_do_not_collide() {
        let dir = TempDir::new().unwrap();
        let queue = CodexEventQueue::load(&temp_path(&dir)).unwrap();
        live_consumer(&queue, "thread-janus").await;
        assert!(queue.enqueue(message("1", "Discord")).await.unwrap());
        assert_eq!(
            queue
                .enqueue_live(
                    teams_message("1", "Teams"),
                    provider_event_key(&teams_message("1", "key")).unwrap(),
                )
                .await
                .unwrap(),
            EnqueueOutcome::Inserted
        );
        assert_eq!(queue.status().await.queued, 2);
    }

    #[tokio::test]
    async fn equal_teams_activity_ids_in_different_conversations_do_not_collide() {
        let dir = TempDir::new().unwrap();
        let queue = CodexEventQueue::load(&temp_path(&dir)).unwrap();
        live_consumer(&queue, "thread-janus").await;
        let first = teams_message("1", "first conversation");
        let mut second = teams_message("1", "second conversation");
        second["params"]["meta"]["conversation_id"] = json!("conversation/other");
        assert_eq!(
            queue
                .enqueue_live(first.clone(), provider_event_key(&first).unwrap())
                .await
                .unwrap(),
            EnqueueOutcome::Inserted
        );
        assert_eq!(
            queue
                .enqueue_live(second.clone(), provider_event_key(&second).unwrap())
                .await
                .unwrap(),
            EnqueueOutcome::Inserted
        );
        assert_eq!(queue.status().await.queued, 2);
    }

    #[tokio::test]
    async fn durable_payload_migrates_legacy_evidence_projection_to_citations() {
        let dir = TempDir::new().unwrap();
        let path = temp_path(&dir);
        let queue = CodexEventQueue::load(&path).unwrap();
        let consumer = primary_consumer(&queue).await;
        let mut payload = message("1", "claim [🔍=v1:AAAAAAAAAAw]");
        payload["params"]["meta"]["evidence"] = json!([{
            "locator": "v1:AAAAAAAAAAw",
            "author_id": "300"
        }]);

        assert!(queue.enqueue(payload).await.unwrap());
        drop(queue);

        let reloaded = CodexEventQueue::load(&path).unwrap();
        let leased = reloaded
            .next_event(&consumer, Duration::ZERO, DEFAULT_LEASE)
            .await
            .unwrap()
            .expect("leased event");
        assert!(leased.event["params"]["meta"].get("evidence").is_none());
        assert_eq!(
            leased.event["params"]["meta"]["citation_locators"],
            json!([{
                "locator": "v1:AAAAAAAAAAw",
                "author_id": "300"
            }])
        );
        assert!(
            leased.event["params"]["meta"]
                .get("claim_locators")
                .is_none()
        );

        drop(reloaded);
        let persisted: Value =
            serde_json::from_slice(&std::fs::read(path.join(INBOX_FILE_NAME)).unwrap()).unwrap();
        assert!(
            persisted["entries"][0]["payload"]["params"]["meta"]
                .get("evidence")
                .is_none()
        );
        assert_eq!(
            persisted["entries"][0]["payload"]["params"]["meta"]["citation_locators"],
            leased.event["params"]["meta"]["citation_locators"]
        );
    }

    #[test]
    fn legacy_evidence_projection_merges_without_overwriting_v2_citations() {
        let mut payload = message("1", "mixed");
        payload["params"]["meta"]["citation_locators"] = json!([
            { "locator": "v2:citation:AAAAAAAAAAI", "author_id": "300" },
            { "locator": "v1:AAAAAAAAAAw", "author_id": "300" }
        ]);
        payload["params"]["meta"]["evidence"] = json!([
            { "locator": "v1:AAAAAAAAAAw", "author_id": "300" },
            { "locator": "v1:AAAAAAAAAAQ", "author_id": "300" }
        ]);

        assert!(migrate_legacy_evidence_projection(&mut payload));
        assert!(payload["params"]["meta"].get("evidence").is_none());
        assert_eq!(
            payload["params"]["meta"]["citation_locators"],
            json!([
                { "locator": "v2:citation:AAAAAAAAAAI", "author_id": "300" },
                { "locator": "v1:AAAAAAAAAAw", "author_id": "300" },
                { "locator": "v1:AAAAAAAAAAQ", "author_id": "300" }
            ])
        );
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
