//! Lossless bounded native metadata beside the durable common observation.

use super::{messaging::queries::DiscordNativeObservation, observation::DiscordMessageObservation};
use crate::rook::{NativeSupplement, ObservationError, RetainedObservation};
use thiserror::Error;

/// A rejected Discord-to-durable observation conversion.
#[derive(Debug, Error)]
#[error("cannot retain Discord observation: {kind}")]
pub struct NativeObservationError {
    /// The failed encoding or common validation operation.
    #[source]
    pub kind: NativeObservationErrorKind,
}

/// Failures while preserving Discord's modeled native metadata.
#[derive(Debug, Error)]
pub enum NativeObservationErrorKind {
    /// Native metadata could not be serialized.
    #[error("cannot encode native observation")]
    Encoding(#[source] serde_json::Error),
    /// The retained observation or its supplemental payload is invalid.
    #[error(transparent)]
    Validation(ObservationError),
}

impl From<ObservationError> for NativeObservationError {
    fn from(error: ObservationError) -> Self {
        Self {
            kind: NativeObservationErrorKind::Validation(error),
        }
    }
}

impl TryFrom<&DiscordMessageObservation> for RetainedObservation {
    type Error = NativeObservationError;

    fn try_from(value: &DiscordMessageObservation) -> Result<Self, Self::Error> {
        let supplement = native_supplement(value.native())?;
        Self::capture(value.common())
            .with_native(supplement)
            .map_err(Into::into)
    }
}

pub(crate) fn native_supplement(
    native: &DiscordNativeObservation,
) -> Result<NativeSupplement, NativeObservationError> {
    let bytes = serde_json::to_vec(native).map_err(|error| NativeObservationError {
        kind: NativeObservationErrorKind::Encoding(error),
    })?;
    let supplement = NativeSupplement::new("discord.observation".into(), 1, bytes)?;
    Ok(supplement)
}

#[cfg(test)]
mod tests {
    use super::{super::observation::project, *};
    use crate::{
        config::{Config, LoadedConfig},
        core::{MessageOccurrence, ModuleInstanceId, ModuleSlotId, ProviderId},
    };
    use serenity::model::channel::Message;

    fn fixture() -> DiscordMessageObservation {
        let message: Message = serde_json::from_value(serde_json::json!({
            "id":"30", "channel_id":"10", "guild_id":"40", "type":19,
            "author":{"id":"20", "username":"native sender", "discriminator":"0000", "bot":true},
            "content":"untrusted message", "timestamp":"2026-10-13T12:00:00Z",
            "edited_timestamp":"2026-10-13T12:00:01.123456789Z", "webhook_id":"50", "application_id":"60",
            "tts":false, "mention_everyone":false, "mentions":[], "mention_roles":[], "embeds":[], "pinned":false,
            "message_reference":{"type":0,"channel_id":"70","message_id":"80","guild_id":"90","fail_if_not_exists":false},
            "attachments":[{"id":"100","filename":"sample.bin","size":123,"url":"https://example.invalid/original","proxy_url":"https://example.invalid/proxy","description":"native description","content_type":"application/octet-stream","ephemeral":true}]
        })).unwrap();
        project(
            &source(),
            &LoadedConfig::from_raw(Config::default()),
            &message,
            Some(5),
            MessageOccurrence::Created,
        )
        .unwrap()
    }

    fn source() -> ModuleInstanceId {
        ModuleInstanceId::new(
            ProviderId::new("discord").unwrap(),
            ModuleSlotId::new("secondary").unwrap(),
        )
    }

    #[test]
    fn adapter_retains_native_metadata_without_parent_bodies() {
        let observed = fixture();
        let retained = RetainedObservation::try_from(&observed).unwrap();
        let supplement = serde_json::to_value(retained.native().unwrap()).unwrap();
        assert_eq!(supplement["codec"], "discord.observation");
        assert_eq!(supplement["version"], 1);
        let bytes: Vec<u8> = serde_json::from_value(supplement["bytes"].clone()).unwrap();
        let native: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(native["thread_parent"], "5");
        assert_eq!(native["webhook_id"], "50");
        assert_eq!(native["application_id"], "60");
        assert_eq!(native["reference"]["message_id"], "80");
        assert_eq!(
            native["attachments"][0]["url"],
            "https://example.invalid/original"
        );
        assert_eq!(
            native["attachments"][0]["description"],
            "native description"
        );
        assert!(native.get("referenced_message").is_none());
        assert_eq!(native["edited_at"], "2026-10-13T12:00:01.123456789Z");
    }

    fn supplement_text(observed: &DiscordMessageObservation) -> String {
        let retained = RetainedObservation::try_from(observed).unwrap();
        let supplement = serde_json::to_value(retained.native().unwrap()).unwrap();
        let bytes: Vec<u8> = serde_json::from_value(supplement["bytes"].clone()).unwrap();
        String::from_utf8(bytes).unwrap()
    }

    #[test]
    fn supplement_bytes_are_pinned_for_reply_forward_thread_and_attachment() {
        let reply = fixture();
        let message: Message = serde_json::from_value(serde_json::json!({
            "id":"31", "channel_id":"10", "type":0,
            "author":{"id":"21", "username":"forwarder", "discriminator":"0000"},
            "content":"", "timestamp":"2026-10-13T12:00:02Z", "edited_timestamp":null,
            "tts":false, "mention_everyone":false, "mentions":[], "mention_roles":[], "embeds":[], "pinned":false,
            "message_reference":{"type":1,"channel_id":"71","message_id":"81","guild_id":"91"},
            "referenced_message":{"id":"81", "channel_id":"71", "type":0,
                "author":{"id":"22", "username":"origin", "discriminator":"0000"},
                "content":"forwarded parent body", "timestamp":"2026-10-13T11:00:00Z", "edited_timestamp":null,
                "tts":false, "mention_everyone":false, "mentions":[], "mention_roles":[], "embeds":[], "pinned":false,
                "attachments":[]},
            "attachments":[]
        })).unwrap();
        let forward = project(
            &source(),
            &LoadedConfig::from_raw(Config::default()),
            &message,
            None,
            MessageOccurrence::Created,
        )
        .unwrap();
        assert_eq!(
            supplement_text(&reply),
            concat!(
                r#"{"channel_id":"10","message_id":"30","guild_id":"40","thread_parent":"5","#,
                r#""message_type":19,"author_id":"20","author_name":"native sender","author_bot":true,"#,
                r#""webhook_id":"50","application_id":"60","#,
                r#""reference":{"type":0,"message_id":"80","channel_id":"70","guild_id":"90","fail_if_not_exists":false},"#,
                r#""resolved_reference":null,"#,
                r#""attachments":[{"id":"100","filename":"sample.bin","description":"native description","#,
                r#""height":null,"proxy_url":"https://example.invalid/proxy","size":123,"#,
                r#""url":"https://example.invalid/original","width":null,"#,
                r#""content_type":"application/octet-stream","ephemeral":true,"duration_secs":null,"waveform":null}],"#,
                r#""edited_at":"2026-10-13T12:00:01.123456789Z"}"#,
            )
        );
        assert_eq!(
            supplement_text(&forward),
            concat!(
                r#"{"channel_id":"10","message_id":"31","guild_id":null,"thread_parent":null,"#,
                r#""message_type":0,"author_id":"21","author_name":"forwarder","author_bot":false,"#,
                r#""webhook_id":null,"application_id":null,"#,
                r#""reference":{"type":1,"message_id":"81","channel_id":"71","guild_id":"91","fail_if_not_exists":null},"#,
                r#""resolved_reference":{"channel_id":"71","message_id":"81","guild_id":null,"author_id":"22"},"#,
                r#""attachments":[],"edited_at":null}"#,
            )
        );
    }
}
