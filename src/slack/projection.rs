//! The resident inbox event that every host receives for a Slack message.

use super::{SlackReplyHandle, SlackRevision, event::SlackMessage};
use crate::{
    core::identity_display::format_identity,
    delivery::{InboxEvent, InboxEventError, InboxMeta, MetaValue},
    timestamp::Timestamp,
};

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
        if let Some(name) = &self.sender_name {
            meta.insert(
                "user",
                format_identity(self.user_id.as_str(), Some(name)).as_str(),
            )?;
        }
        if let SlackRevision::Edited { edited_ts } = &self.revision {
            meta.insert("edited_ts", edited_ts.as_str())?;
        }
        InboxEvent::new(self.key(), self.text.clone(), meta)
    }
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
            bot_id: None,
            external: false,
            surface: SlackSurface::Mention,
            message_ts: "1700000000.000100".parse().unwrap(),
            thread_ts: "1700000000.000100".parse().unwrap(),
            revision,
            event_ts: None,
            text: "<@UBOT> status?".into(),
            is_admin: false,
            sender_name: None,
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

    #[test]
    fn named_direct_message_matches_the_pinned_slack_dm_fixture() {
        let dm = SlackMessage {
            channel_id: "D1".parse().unwrap(),
            surface: SlackSurface::DirectMessage,
            text: "synthetic Slack DM".into(),
            sender_name: Some("Ada".into()),
            ..message(SlackRevision::Posted)
        };
        let event = dm
            .inbox_event(
                &SlackReplyHandle::parse("slack-e30.AA").unwrap(),
                &Timestamp::parse("2026-01-01T00:00:00Z").unwrap(),
            )
            .unwrap();
        let fixture: Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/resident-inbox/slack-dm-event.json"
        ))
        .unwrap();
        assert_eq!(serde_json::to_value(&event).unwrap(), fixture);
    }
}
