//! The resident inbox event that every host receives for a Slack message.

use super::{SlackReplyHandle, SlackRevision, event::SlackMessage};
use crate::{
    delivery::{InboxEvent, InboxEventError, InboxMeta, MetaValue},
    timestamp::Timestamp,
};
use serde_json::{Value, json};

impl SlackMessage {
    /// Builds the host-neutral event, keyed by this message revision.
    pub(crate) fn inbox_event(
        &self,
        reply_handle: &SlackReplyHandle,
        timestamp: &Timestamp,
    ) -> Result<InboxEvent, InboxEventError> {
        let mut meta = InboxMeta::new([
            ("provider", MetaValue::from("slack")),
            ("team_id", self.team_id.as_str().into()),
            ("channel_id", self.channel_id.as_str().into()),
            ("user_id", self.user_id.as_str().into()),
            ("surface", self.surface.label().into()),
            ("message_ts", self.message_ts.as_str().into()),
            ("thread_ts", self.thread_ts.as_str().into()),
            ("revision", self.revision.label().into()),
            ("is_admin", self.is_admin.into()),
            ("reply_handle", reply_handle.as_str().into()),
            ("timestamp", timestamp.to_string().into()),
        ])?;
        if let SlackRevision::Edited { edited_ts } = &self.revision {
            meta.insert("edited_ts", edited_ts.as_str())?;
        }
        InboxEvent::new(self.key(), self.text.clone(), meta)
    }
}

pub(crate) fn notification_meta(
    message: &SlackMessage,
    reply_handle: &SlackReplyHandle,
    timestamp: &Timestamp,
) -> Value {
    let mut meta = json!({
        "provider": "slack",
        "team_id": message.team_id,
        "channel_id": message.channel_id,
        "user_id": message.user_id,
        "surface": message.surface,
        "message_ts": message.message_ts,
        "thread_ts": message.thread_ts,
        "revision": message.revision.label(),
        "is_admin": message.is_admin,
        "reply_handle": reply_handle,
        "timestamp": timestamp,
    });
    if let (SlackRevision::Edited { edited_ts }, Some(object)) =
        (&message.revision, meta.as_object_mut())
    {
        object.insert("edited_ts".into(), json!(edited_ts));
    }
    meta
}

#[cfg(test)]
mod tests {
    use crate::{
        slack::{SlackMessage, SlackReplyHandle, SlackRevision, SlackSurface},
        timestamp::Timestamp,
    };
    use serde_json::Value;

    fn message(revision: SlackRevision) -> SlackMessage {
        SlackMessage {
            team_id: "T1".parse().unwrap(),
            channel_id: "C1".parse().unwrap(),
            user_id: "U1".parse().unwrap(),
            surface: SlackSurface::Mention,
            message_ts: "1700000000.000100".parse().unwrap(),
            thread_ts: "1700000000.000100".parse().unwrap(),
            revision,
            text: "<@UBOT> status?".into(),
            is_admin: false,
        }
    }

    #[test]
    fn inbox_event_matches_the_pinned_slack_fixture() {
        let edited = message(SlackRevision::Edited {
            edited_ts: "1700000005.000000".parse().unwrap(),
        });
        let event = edited
            .inbox_event(
                &SlackReplyHandle::parse("slack-e30.AA").unwrap(),
                &Timestamp::parse("2026-01-01T00:00:00Z").unwrap(),
            )
            .unwrap();
        let fixture: Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/resident-inbox/slack-event.json"
        ))
        .unwrap();
        assert_eq!(serde_json::to_value(&event).unwrap(), fixture);
        assert_eq!(event.key(), &edited.key());
    }
}
