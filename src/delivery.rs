//! Provider-qualified event identities shared by platforms and resident delivery.

use crate::{
    slack::{SlackChannelId, SlackRevision, SlackTeamId, SlackTs, delivery::SlackResidentEvent},
    teams::{ActivityId, BotId, ConversationId, TenantId, delivery::TeamsResidentEvent},
};
use serde::{Deserialize, Serialize};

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

/// An event from any resident provider on its way to the host's durable inbox.
pub(crate) enum ResidentEvent {
    Teams(TeamsResidentEvent),
    Slack(SlackResidentEvent),
}

impl ResidentEvent {
    pub(crate) fn provider_key(&self) -> ProviderEventKey {
        match self {
            Self::Teams(event) => event.provider_key.clone(),
            Self::Slack(event) => event.message.key(),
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
}
