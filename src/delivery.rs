//! The resident inbox contract between platforms and hosts.
//!
//! A platform builds one [`InboxEvent`] and hands it to an [`Inbox`]. A host
//! implements [`ResidentInbox`], stores the event, and renders it in its own
//! wire format. Neither side names the other.

use crate::{
    durable::QueueErrorKind,
    periapsis::{self, BodyName, TurnNumber},
    slack::{SlackChannelId, SlackRevision, SlackTeamId, SlackTs},
    teams::{ActivityId, BotId, ConversationId, TenantId},
};
use chrono::{DateTime, Utc};
use futures_util::future::BoxFuture;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, sync::Arc};
use thiserror::Error;

pub(crate) type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// The largest event body any host accepts.
pub(crate) const MAX_CONTENT_BYTES: usize = 262_144;
const MAX_META_KEY_BYTES: usize = 64;
/// Lifecycle keys that hosts add when they render. A platform cannot set them.
const HOST_META_KEYS: [&str; 4] = ["mcp_session_id", "binding_id", "event_id", "delivery_token"];

/// One admitted platform event, ready for any host. Fields are private.
/// `new` and deserialization both run the same checks.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "RawInboxEvent")]
pub(crate) struct InboxEvent {
    /// Dedupe identity. The host compares it and stores it, never reads it.
    key: ProviderEventKey,
    /// Message body. At most 262_144 bytes.
    content: String,
    /// Platform metadata, including `provider`, `reply_handle`, and `timestamp`.
    meta: InboxMeta,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawInboxEvent {
    key: ProviderEventKey,
    content: String,
    meta: InboxMeta,
}

impl TryFrom<RawInboxEvent> for InboxEvent {
    type Error = InboxEventError;

    fn try_from(raw: RawInboxEvent) -> Result<Self, Self::Error> {
        Self::new(raw.key, raw.content, raw.meta)
    }
}

impl InboxEvent {
    pub(crate) fn new(
        key: ProviderEventKey,
        content: String,
        meta: InboxMeta,
    ) -> Result<Self, InboxEventError> {
        if content.len() > MAX_CONTENT_BYTES {
            return Err(InboxEventError::ContentTooLong);
        }
        Ok(Self { key, content, meta })
    }

    pub(crate) fn key(&self) -> &ProviderEventKey {
        &self.key
    }

    pub(crate) fn content(&self) -> &str {
        &self.content
    }

    pub(crate) fn meta(&self) -> &InboxMeta {
        &self.meta
    }
}

/// Sorted so that every host serializes the same bytes. Rejects the
/// host-reserved keys on `insert` and on deserialization.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "BTreeMap<MetaKey, MetaValue>")]
pub(crate) struct InboxMeta(BTreeMap<MetaKey, MetaValue>);

impl TryFrom<BTreeMap<MetaKey, MetaValue>> for InboxMeta {
    type Error = InboxEventError;

    fn try_from(entries: BTreeMap<MetaKey, MetaValue>) -> Result<Self, Self::Error> {
        if let Some(key) = entries.keys().find(|key| key.is_host_reserved()) {
            return Err(InboxEventError::ReservedMetaKey(key.0.clone()));
        }
        Ok(Self(entries))
    }
}

impl InboxMeta {
    pub(crate) fn new<K: AsRef<str>>(
        entries: impl IntoIterator<Item = (K, MetaValue)>,
    ) -> Result<Self, InboxEventError> {
        let mut meta = Self::default();
        meta.extend(entries)?;
        Ok(meta)
    }

    /// The keys every platform sets: `provider`, `timestamp`, and
    /// `reply_handle` when the event can be answered.
    pub(crate) fn platform(
        provider: &str,
        timestamp: String,
        reply_handle: Option<&str>,
    ) -> Result<Self, InboxEventError> {
        let mut meta = Self::new([
            ("provider", provider.into()),
            ("timestamp", timestamp.into()),
        ])?;
        if let Some(handle) = reply_handle {
            meta.insert("reply_handle", handle)?;
        }
        Ok(meta)
    }

    pub(crate) fn extend<K: AsRef<str>>(
        &mut self,
        entries: impl IntoIterator<Item = (K, MetaValue)>,
    ) -> Result<(), InboxEventError> {
        for (key, value) in entries {
            self.insert(key.as_ref(), value)?;
        }
        Ok(())
    }

    pub(crate) fn insert(
        &mut self,
        key: &str,
        value: impl Into<MetaValue>,
    ) -> Result<(), InboxEventError> {
        let key = MetaKey::try_from(key.to_owned())?;
        if key.is_host_reserved() {
            return Err(InboxEventError::ReservedMetaKey(key.0));
        }
        self.0.insert(key, value.into());
        Ok(())
    }

    /// Visits each entry in key order.
    pub(crate) fn iter(&self) -> impl Iterator<Item = (&str, &MetaValue)> {
        self.0.iter().map(|(key, value)| (key.0.as_str(), value))
    }
}

/// ASCII letters, digits, and underscores, 1 to 64 bytes. Claude Code drops
/// any other channel attribute key without an error.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub(crate) struct MetaKey(String);

impl TryFrom<String> for MetaKey {
    type Error = InboxEventError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        if value.is_empty()
            || value.len() > MAX_META_KEY_BYTES
            || !value
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
        {
            return Err(InboxEventError::MetaKey);
        }
        Ok(Self(value))
    }
}

impl MetaKey {
    fn is_host_reserved(&self) -> bool {
        HOST_META_KEYS.contains(&self.0.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub(crate) enum MetaValue {
    Text(String),
    Flag(bool),
}

impl From<String> for MetaValue {
    fn from(value: String) -> Self {
        Self::Text(value)
    }
}

impl From<&str> for MetaValue {
    fn from(value: &str) -> Self {
        Self::Text(value.to_owned())
    }
}

impl From<bool> for MetaValue {
    fn from(value: bool) -> Self {
        Self::Flag(value)
    }
}

/// A platform built an event that no host may store.
#[derive(Debug, Error)]
pub enum InboxEventError {
    #[error("event content exceeds {MAX_CONTENT_BYTES} bytes")]
    ContentTooLong,
    #[error("inbox meta keys are 1 to 64 ASCII letters, digits, or underscores")]
    MetaKey,
    #[error("inbox meta key `{0}` is reserved for the host")]
    ReservedMetaKey(String),
}

/// What the host's inbox reports for one admission. These are facts. Each
/// platform decides which ones it acknowledges.
#[derive(Debug)]
pub(crate) enum Admission {
    /// The event and its parent directory are synchronized.
    Committed,
    /// The key was already retained. Nothing was inserted.
    Duplicate,
    /// The event is visible, but its directory sync failed.
    CommittedDurabilityUncertain(BoxError),
    /// The inbox accepted the request, and its answer was lost.
    CompletionUnknown(BoxError),
}

/// The inbox refused the event before committing it.
#[derive(Debug, Error)]
#[error("resident inbox refused the event: {kind}")]
pub struct InboxError {
    pub(crate) kind: InboxErrorKind,
    #[source]
    pub(crate) source: BoxError,
}

impl InboxError {
    pub(crate) fn new(kind: InboxErrorKind, source: impl Into<BoxError>) -> Self {
        Self {
            kind,
            source: source.into(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum InboxErrorKind {
    /// No bound consumer accepts events now. A later retry can succeed.
    #[error("no resident route is ready")]
    Unavailable,
    /// Replay retention is full.
    #[error("replay capacity is full")]
    ReplayCapacity,
    /// Persistence failed before the commit.
    #[error("resident storage failed")]
    Storage,
}

impl From<&QueueErrorKind> for InboxErrorKind {
    /// Classifies a durable queue failure the same way for every host.
    fn from(kind: &QueueErrorKind) -> Self {
        match kind {
            QueueErrorKind::ReplayCapacity => Self::ReplayCapacity,
            QueueErrorKind::ResidentUnavailable
            | QueueErrorKind::UnknownConsumer
            | QueueErrorKind::NotPrimaryConsumer
            | QueueErrorKind::PrimaryConsumerExists => Self::Unavailable,
            QueueErrorKind::InvalidStorageLayout
            | QueueErrorKind::Io(_)
            | QueueErrorKind::Locked(_)
            | QueueErrorKind::Codec(_)
            | QueueErrorKind::PriorSync(_)
            | QueueErrorKind::DurabilityUncertain(_)
            | QueueErrorKind::CompletionUnknown(_)
            | QueueErrorKind::Identity(_)
            | QueueErrorKind::Integrity(_)
            | QueueErrorKind::AllocationExhausted { .. }
            | QueueErrorKind::UnknownDeliveryToken
            | QueueErrorKind::NotDeferrable => Self::Storage,
        }
    }
}

pub(crate) trait ResidentInbox: Send + Sync {
    /// Stores `event` durably. The host is not handed it before
    /// `deliver_after`, which a platform sets to delay delivery after
    /// admission; `None` delivers it as soon as the host asks.
    fn admit(
        &self,
        event: InboxEvent,
        deliver_after: Option<DateTime<Utc>>,
    ) -> BoxFuture<'_, Result<Admission, InboxError>>;
}

/// The cloneable handle that platform bridges hold.
#[derive(Clone)]
pub(crate) struct Inbox(Arc<dyn ResidentInbox>);

impl Inbox {
    pub(crate) fn new(inbox: impl ResidentInbox + 'static) -> Self {
        Self(Arc::new(inbox))
    }

    pub(crate) async fn admit(&self, event: InboxEvent) -> Result<Admission, InboxError> {
        self.0.admit(event, None).await
    }

    /// Admits `event` now and holds it from the host until `deliver_after`.
    pub(crate) async fn admit_held(
        &self,
        event: InboxEvent,
        deliver_after: Option<DateTime<Utc>>,
    ) -> Result<Admission, InboxError> {
        self.0.admit(event, deliver_after).await
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "provider", content = "id", rename_all = "snake_case")]
pub(crate) enum ProviderEventKey {
    Teams {
        tenant_id: TenantId,
        bot_id: BotId,
        conversation_id: ConversationId,
        activity_id: ActivityId,
    },
    /// One revision of one Slack message. Distinct channels may reuse a `ts`.
    Slack {
        team_id: SlackTeamId,
        channel_id: SlackChannelId,
        message_ts: SlackTs,
        revision: SlackRevision,
    },
    /// One thing a voice body reported for one turn of one conversation.
    Periapsis {
        body: BodyName,
        conversation: periapsis::ConversationId,
        turn: TurnNumber,
        kind: PeriapsisEventKind,
    },
}

/// Which of a voice turn's frames an event records.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum PeriapsisEventKind {
    /// A person finished saying something; the turn opened.
    Heard,
    /// The body stopped playing the reply for a reason other than speech.
    Played,
    /// The person spoke before the turn finished.
    Interrupted,
}

impl ProviderEventKey {
    pub(crate) fn teams(
        tenant_id: TenantId,
        bot_id: BotId,
        conversation_id: ConversationId,
        activity_id: ActivityId,
    ) -> Self {
        Self::Teams {
            tenant_id,
            bot_id,
            conversation_id,
            activity_id,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn provider_event_key_deserialization_validates_every_id() {
        for field in ["tenant_id", "bot_id", "conversation_id", "activity_id"] {
            for invalid in [String::new(), "id\n".to_owned(), "x".repeat(513)] {
                let mut value = json!({
                    "provider": "teams",
                    "id": { "tenant_id": "tenant", "bot_id": "bot", "conversation_id": "conversation", "activity_id": "activity" }
                });
                value["id"][field] = json!(invalid);
                let error = serde_json::from_value::<ProviderEventKey>(value).unwrap_err();
                assert!(
                    error.to_string().contains("invalid Teams"),
                    "{field}: {error}"
                );
            }
        }
    }

    #[test]
    fn provider_event_key_retains_wire_shape_and_boundary_values() {
        let longest = "x".repeat(512);
        let expected = json!({
            "provider": "teams",
            "id": { "tenant_id": longest, "bot_id": longest, "conversation_id": longest, "activity_id": longest }
        });
        let key = ProviderEventKey::teams(
            longest.parse().unwrap(),
            longest.parse().unwrap(),
            longest.parse().unwrap(),
            longest.parse().unwrap(),
        );
        assert_eq!(serde_json::to_value(&key).unwrap(), expected);
        let mut extended = expected;
        extended["id"]["future_field"] = json!(true);
        assert_eq!(
            serde_json::from_value::<ProviderEventKey>(extended).unwrap(),
            key
        );
    }

    #[test]
    fn slack_keys_round_trip_and_separate_channels_and_revisions() {
        let key = |channel: &str, revision: SlackRevision| ProviderEventKey::Slack {
            team_id: "T1".parse().unwrap(),
            channel_id: channel.parse().unwrap(),
            message_ts: "1700000000.000100".parse().unwrap(),
            revision,
        };
        let edited = key(
            "C1",
            SlackRevision::Edited {
                edited_ts: "1700000009.000000".parse().unwrap(),
            },
        );
        let wire = json!({
            "provider": "slack",
            "id": {
                "team_id": "T1", "channel_id": "C1", "message_ts": "1700000000.000100",
                "revision": { "kind": "edited", "edited_ts": "1700000009.000000" }
            }
        });
        assert_eq!(serde_json::to_value(&edited).unwrap(), wire);
        assert_eq!(
            serde_json::from_value::<ProviderEventKey>(wire).unwrap(),
            edited
        );
        assert_ne!(
            key("C1", SlackRevision::Posted),
            key("C2", SlackRevision::Posted)
        );
        assert_ne!(key("C1", SlackRevision::Posted), edited);
        let mut float = serde_json::to_value(key("C1", SlackRevision::Posted)).unwrap();
        float["id"]["message_ts"] = json!(1700000000.0001);
        assert!(serde_json::from_value::<ProviderEventKey>(float).is_err());
    }

    #[test]
    fn periapsis_keys_round_trip_and_separate_kinds_and_turns() {
        let key = |turn: u32, kind: PeriapsisEventKind| ProviderEventKey::Periapsis {
            body: "test-body".parse().unwrap(),
            conversation: "00000000-0000-4000-8000-000000000001".parse().unwrap(),
            turn: TurnNumber::new(turn).unwrap(),
            kind,
        };
        let heard = key(3, PeriapsisEventKind::Heard);
        let wire = json!({
            "provider": "periapsis",
            "id": {
                "body": "test-body",
                "conversation": "00000000-0000-4000-8000-000000000001",
                "turn": 3,
                "kind": "heard"
            }
        });
        assert_eq!(serde_json::to_value(&heard).unwrap(), wire);
        assert_eq!(
            serde_json::from_value::<ProviderEventKey>(wire.clone()).unwrap(),
            heard
        );
        assert_ne!(heard, key(3, PeriapsisEventKind::Played));
        assert_ne!(heard, key(4, PeriapsisEventKind::Heard));
        assert_ne!(
            key(3, PeriapsisEventKind::Played),
            key(3, PeriapsisEventKind::Interrupted)
        );
        for (field, invalid) in [
            ("body", json!("Test Body")),
            ("conversation", json!("not-a-uuid")),
            ("turn", json!(0)),
            ("kind", json!("ended")),
        ] {
            let mut value = wire.clone();
            value["id"][field] = invalid;
            assert!(
                serde_json::from_value::<ProviderEventKey>(value).is_err(),
                "{field}"
            );
        }
    }

    fn teams_key() -> ProviderEventKey {
        ProviderEventKey::teams(
            "tenant".parse().unwrap(),
            "bot".parse().unwrap(),
            "conversation".parse().unwrap(),
            "activity".parse().unwrap(),
        )
    }

    #[test]
    fn inbox_meta_serializes_sorted_and_round_trips() {
        let meta = InboxMeta::new([
            ("timestamp", MetaValue::from("2026-01-01T00:00:00+00:00")),
            ("is_admin", MetaValue::from(true)),
            ("provider", MetaValue::from("slack")),
        ])
        .unwrap();
        assert_eq!(
            serde_json::to_string(&meta).unwrap(),
            r#"{"is_admin":true,"provider":"slack","timestamp":"2026-01-01T00:00:00+00:00"}"#
        );
        let event = InboxEvent::new(teams_key(), "hello".into(), meta).unwrap();
        let stored = serde_json::to_value(&event).unwrap();
        assert_eq!(stored["content"], "hello");
        assert_eq!(stored["key"]["provider"], "teams");
        assert_eq!(serde_json::from_value::<InboxEvent>(stored).unwrap(), event);
    }

    #[test]
    fn inbox_meta_rejects_host_keys_and_unrenderable_keys() {
        for key in HOST_META_KEYS {
            assert!(matches!(
                InboxMeta::new([(key, MetaValue::from("spoof"))]),
                Err(InboxEventError::ReservedMetaKey(_))
            ));
            assert!(serde_json::from_value::<InboxMeta>(json!({ key: "spoof" })).is_err());
        }
        for key in [
            String::new(),
            "x".repeat(65),
            "reply-handle".into(),
            "ts ".into(),
        ] {
            assert!(matches!(
                InboxMeta::new([(&key, MetaValue::from("value"))]),
                Err(InboxEventError::MetaKey)
            ));
            assert!(serde_json::from_value::<InboxMeta>(json!({ key: "value" })).is_err());
        }
        assert!(InboxMeta::new([("x".repeat(64), MetaValue::from(false))]).is_ok());
        assert!(InboxMeta::new([("edited_ts", MetaValue::from("1700000005.000000"))]).is_ok());
        assert!(serde_json::from_value::<InboxMeta>(json!({ "count": 3 })).is_err());
    }

    #[test]
    fn inbox_event_bounds_content_on_new_and_on_load() {
        let longest = "x".repeat(MAX_CONTENT_BYTES);
        assert!(InboxEvent::new(teams_key(), longest.clone(), InboxMeta::default()).is_ok());
        let too_long = format!("{longest}x");
        assert!(matches!(
            InboxEvent::new(teams_key(), too_long.clone(), InboxMeta::default()),
            Err(InboxEventError::ContentTooLong)
        ));
        let stored = json!({ "key": teams_key(), "content": too_long, "meta": {} });
        assert!(serde_json::from_value::<InboxEvent>(stored).is_err());
        let extra = json!({ "key": teams_key(), "content": "", "meta": {}, "extra": 1 });
        assert!(serde_json::from_value::<InboxEvent>(extra).is_err());
    }
}
