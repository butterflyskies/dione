//! Private Slack wire shapes for Socket Mode frames and Events API callbacks.
//!
//! Slack adds fields over time, so these shapes ignore unknown fields. Domain
//! code receives them only through [`super::event::classify`].

use serde::Deserialize;
use serde_json::Value;

/// The fields every Socket Mode frame shares.
#[derive(Deserialize)]
pub(super) struct FrameHeader {
    #[serde(rename = "type")]
    pub(super) kind: String,
    pub(super) envelope_id: Option<String>,
    pub(super) reason: Option<String>,
    pub(super) payload: Option<Value>,
    /// How many times Slack sent this envelope before, unacknowledged.
    #[serde(default)]
    pub(super) retry_attempt: u32,
}

/// A Socket Mode frame Dione acts on.
pub(super) enum Frame {
    /// The connection is ready.
    Hello,
    /// Slack will close this connection; open another.
    Disconnect { reason: Option<String> },
    /// An Events API callback that must be acknowledged by envelope.
    /// `redelivered` when Slack sent it before and no acknowledgement came.
    Event {
        envelope_id: String,
        payload: Value,
        redelivered: bool,
    },
    /// Any other enveloped frame, acknowledged and ignored.
    Ignored { envelope_id: String },
    /// A frame without an envelope that needs no response.
    Unknown,
}

impl Frame {
    pub(super) fn parse(text: &str) -> Result<Self, serde_json::Error> {
        let header: FrameHeader = serde_json::from_str(text)?;
        Ok(match (header.kind.as_str(), header.envelope_id) {
            ("hello", _) => Self::Hello,
            ("disconnect", _) => Self::Disconnect {
                reason: header.reason,
            },
            ("events_api", Some(envelope_id)) => Self::Event {
                envelope_id,
                payload: header.payload.unwrap_or(Value::Null),
                redelivered: header.retry_attempt > 0,
            },
            (_, Some(envelope_id)) => Self::Ignored { envelope_id },
            (_, None) => Self::Unknown,
        })
    }
}

/// The `event_callback` body inside an `events_api` envelope.
#[derive(Deserialize)]
pub(crate) struct EventCallback {
    #[serde(rename = "type")]
    pub(crate) kind: String,
    pub(crate) team_id: String,
    pub(crate) is_ext_shared_channel: Option<bool>,
    pub(crate) event: WireEvent,
}

/// The `edited` marker Slack attaches to a message a user changed.
#[derive(Clone, Deserialize)]
pub(crate) struct WireEdited {
    pub(crate) ts: Option<String>,
}

/// The sender profile Slack attaches to many message events.
#[derive(Clone, Default, Deserialize)]
pub(crate) struct WireProfile {
    pub(crate) display_name: Option<String>,
    pub(crate) real_name: Option<String>,
    pub(crate) name: Option<String>,
}

impl WireProfile {
    /// The name Slack shows: the display name, else the real name, else the
    /// username.
    pub(crate) fn shown_name(&self) -> Option<String> {
        [&self.display_name, &self.real_name, &self.name]
            .into_iter()
            .flatten()
            .map(|name| name.trim())
            .find(|name| !name.is_empty())
            .map(str::to_owned)
    }
}

/// The message fields Dione reads, wherever Slack nests them.
#[derive(Clone, Default, Deserialize)]
pub(crate) struct WireMessage {
    pub(crate) user: Option<String>,
    pub(crate) bot_id: Option<String>,
    pub(crate) text: Option<String>,
    pub(crate) ts: Option<String>,
    pub(crate) thread_ts: Option<String>,
    pub(crate) user_team: Option<String>,
    pub(crate) source_team: Option<String>,
    pub(crate) edited: Option<WireEdited>,
    pub(crate) user_profile: Option<WireProfile>,
}

/// One inner event. Top-level message fields are gathered into `message`.
#[derive(Deserialize)]
#[serde(from = "RawEvent")]
pub(crate) struct WireEvent {
    pub(crate) kind: String,
    pub(crate) subtype: Option<String>,
    pub(crate) channel: Option<String>,
    pub(crate) channel_type: Option<String>,
    pub(crate) deleted_ts: Option<String>,
    /// When the event happened: the post, edit, or deletion.
    pub(crate) event_ts: Option<String>,
    pub(crate) message: WireMessage,
    /// The new message of a `message_changed` event.
    pub(crate) changed: Option<Box<WireMessage>>,
    /// The prior message of a `message_changed` or `message_deleted` event.
    pub(crate) previous: Option<Box<WireMessage>>,
}

#[derive(Deserialize)]
struct RawEvent {
    #[serde(rename = "type")]
    kind: String,
    subtype: Option<String>,
    channel: Option<String>,
    channel_type: Option<String>,
    deleted_ts: Option<String>,
    event_ts: Option<String>,
    user: Option<String>,
    bot_id: Option<String>,
    text: Option<String>,
    ts: Option<String>,
    thread_ts: Option<String>,
    user_team: Option<String>,
    source_team: Option<String>,
    edited: Option<WireEdited>,
    user_profile: Option<WireProfile>,
    message: Option<Box<WireMessage>>,
    previous_message: Option<Box<WireMessage>>,
}

impl From<RawEvent> for WireEvent {
    fn from(raw: RawEvent) -> Self {
        Self {
            kind: raw.kind,
            subtype: raw.subtype,
            channel: raw.channel,
            channel_type: raw.channel_type,
            deleted_ts: raw.deleted_ts,
            event_ts: raw.event_ts,
            message: WireMessage {
                user: raw.user,
                bot_id: raw.bot_id,
                text: raw.text,
                ts: raw.ts,
                thread_ts: raw.thread_ts,
                user_team: raw.user_team,
                source_team: raw.source_team,
                edited: raw.edited,
                user_profile: raw.user_profile,
            },
            changed: raw.message,
            previous: raw.previous_message,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frames_classify_by_type_and_envelope() {
        assert!(matches!(
            Frame::parse(r#"{"type":"hello","num_connections":1}"#).unwrap(),
            Frame::Hello
        ));
        assert!(matches!(
            Frame::parse(r#"{"type":"disconnect","reason":"refresh_requested"}"#).unwrap(),
            Frame::Disconnect { reason: Some(reason) } if reason == "refresh_requested"
        ));
        assert!(matches!(
            Frame::parse(r#"{"type":"events_api","envelope_id":"e1","payload":{"a":1}}"#).unwrap(),
            Frame::Event { envelope_id, payload, redelivered: false } if envelope_id == "e1" && payload["a"] == 1
        ));
        assert!(matches!(
            Frame::parse(r#"{"type":"events_api","envelope_id":"e1","retry_attempt":2,"retry_reason":"timeout","payload":{}}"#).unwrap(),
            Frame::Event { redelivered: true, .. }
        ));
        assert!(matches!(
            Frame::parse(r#"{"type":"slash_commands","envelope_id":"e2"}"#).unwrap(),
            Frame::Ignored { envelope_id } if envelope_id == "e2"
        ));
        assert!(matches!(
            Frame::parse(r#"{"type":"future"}"#).unwrap(),
            Frame::Unknown
        ));
        assert!(Frame::parse("not json").is_err());
    }
}
