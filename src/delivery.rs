//! Provider-qualified event identities shared by platforms and resident delivery.

use serde::{Deserialize, Deserializer, Serialize};
use thiserror::Error;

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "provider", content = "id", rename_all = "snake_case")]
pub(crate) enum ProviderEventKey {
    Teams {
        #[serde(deserialize_with = "deserialize_provider_id")]
        tenant_id: String,
        #[serde(deserialize_with = "deserialize_provider_id")]
        bot_id: String,
        #[serde(deserialize_with = "deserialize_provider_id")]
        conversation_id: String,
        #[serde(deserialize_with = "deserialize_provider_id")]
        activity_id: String,
    },
}

#[derive(Debug, Error, PartialEq, Eq)]
#[error("invalid provider event id")]
pub(crate) struct InvalidProviderEventId;

impl ProviderEventKey {
    pub(crate) fn teams(
        tenant_id: &str,
        bot_id: &str,
        conversation_id: &str,
        activity_id: &str,
    ) -> Result<Self, InvalidProviderEventId> {
        for value in [tenant_id, bot_id, conversation_id, activity_id] {
            validate_provider_id(value)?;
        }
        Ok(Self::Teams {
            tenant_id: tenant_id.to_owned(),
            bot_id: bot_id.to_owned(),
            conversation_id: conversation_id.to_owned(),
            activity_id: activity_id.to_owned(),
        })
    }
}

fn validate_provider_id(value: &str) -> Result<(), InvalidProviderEventId> {
    if value.is_empty() || value.len() > 512 || value.chars().any(char::is_control) {
        Err(InvalidProviderEventId)
    } else {
        Ok(())
    }
}

fn deserialize_provider_id<'de, D: Deserializer<'de>>(deserializer: D) -> Result<String, D::Error> {
    let value = String::deserialize(deserializer)?;
    validate_provider_id(&value).map_err(serde::de::Error::custom)?;
    Ok(value)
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
                    error.to_string().contains("invalid provider event id"),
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
        let key = ProviderEventKey::teams(&longest, &longest, &longest, &longest).unwrap();
        assert_eq!(serde_json::to_value(&key).unwrap(), expected);
        let mut extended = expected;
        extended["id"]["future_field"] = json!(true);
        assert_eq!(
            serde_json::from_value::<ProviderEventKey>(extended).unwrap(),
            key
        );
    }
}
