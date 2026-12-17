//! Validated Discord IDs for external input boundaries, and their common refs.

use crate::core::{
    ActorId, ActorRef, ConversationId, ConversationRef, MessageRef, ModuleInstanceId,
};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;
use serenity::model::id::{ChannelId, GuildId, MessageId, UserId};
use std::{
    fmt,
    num::{NonZeroU64, ParseIntError},
    str::FromStr,
};
use thiserror::Error;

/// A Discord snowflake parsed from external input.
///
/// Rejects `0`, which would make serenity's `*Id::new` panic at construction
/// (its wrappers hold a `NonZeroU64`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Snowflake(NonZeroU64);

/// Why a value is not a Discord snowflake. The supplied value is not retained.
#[derive(Debug, Error)]
pub enum SnowflakeError {
    /// JSON `null` stands in for an omitted field.
    #[error("null is not a valid snowflake; omit the field instead")]
    Null,
    /// The text is empty.
    #[error("empty string is not a valid snowflake")]
    Empty,
    /// The text is not a decimal `u64`.
    #[error("not a valid u64")]
    Decimal(#[source] ParseIntError),
    /// Snowflakes are nonzero.
    #[error("must be a nonzero Discord snowflake")]
    Zero,
    /// The JSON value is neither a string nor a nonnegative integer.
    #[error("expected a Discord snowflake (string or integer), got unexpected type")]
    Type,
}

impl Snowflake {
    /// Returns `None` if `n` is zero.
    pub fn new(n: u64) -> Option<Self> {
        NonZeroU64::new(n).map(Self)
    }

    /// Decodes a JSON string of decimal digits or a JSON integer.
    pub fn from_json(value: &Value) -> Result<Self, SnowflakeError> {
        match value {
            Value::Null => Err(SnowflakeError::Null),
            Value::String(text) => text.parse(),
            value => {
                Self::new(value.as_u64().ok_or(SnowflakeError::Type)?).ok_or(SnowflakeError::Zero)
            }
        }
    }

    /// Returns the nonzero integer.
    pub fn get(self) -> u64 {
        self.0.get()
    }

    /// Converts to a serenity [`ChannelId`].
    pub fn channel(self) -> ChannelId {
        ChannelId::new(self.0.get())
    }

    /// Converts to a serenity [`MessageId`].
    pub fn message(self) -> MessageId {
        MessageId::new(self.0.get())
    }

    /// Converts to a serenity [`UserId`].
    pub fn user(self) -> UserId {
        UserId::new(self.0.get())
    }

    /// Converts to a serenity [`GuildId`].
    pub fn guild(self) -> GuildId {
        GuildId::new(self.0.get())
    }
}

impl FromStr for Snowflake {
    type Err = SnowflakeError;

    /// Parses decimal text with `u64::from_str` and refuses zero.
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        if text.is_empty() {
            return Err(SnowflakeError::Empty);
        }
        let number = text.parse::<u64>().map_err(SnowflakeError::Decimal)?;
        Self::new(number).ok_or(SnowflakeError::Zero)
    }
}

impl fmt::Display for Snowflake {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

/// Persists as decimal text.
impl Serialize for Snowflake {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

/// Reads decimal text through [`FromStr`].
impl<'de> Deserialize<'de> for Snowflake {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        String::deserialize(deserializer)?
            .parse()
            .map_err(serde::de::Error::custom)
    }
}

/// The common conversation for a Discord channel in one configured module.
pub(crate) fn conversation_ref(module: &ModuleInstanceId, channel: ChannelId) -> ConversationRef {
    ConversationRef::new(module.clone(), ConversationId::numeric(channel.into()))
}
/// The common message ref for a Discord message in one configured module.
pub(crate) fn message_ref(
    module: &ModuleInstanceId,
    channel: ChannelId,
    message: MessageId,
) -> MessageRef {
    MessageRef::new(
        conversation_ref(module, channel),
        crate::core::MessageId::numeric(message.into()),
    )
}
/// The common actor ref for a Discord user in one configured module.
pub(crate) fn actor_ref(module: &ModuleInstanceId, user: UserId) -> ActorRef {
    ActorRef::new(module.clone(), ActorId::numeric(user.into()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn rejects_zero() {
        assert!(Snowflake::new(0).is_none());
        assert!(matches!(
            "0".parse::<Snowflake>(),
            Err(SnowflakeError::Zero)
        ));
    }

    #[test]
    fn accepts_nonzero() {
        let s = Snowflake::new(42).unwrap();
        assert_eq!(s.get(), 42);
    }

    #[test]
    fn round_trips_to_serenity_ids() {
        let s = Snowflake::new(12345).unwrap();
        assert_eq!(s.channel(), ChannelId::new(12345));
        assert_eq!(s.message(), MessageId::new(12345));
        assert_eq!(s.user(), UserId::new(12345));
        assert_eq!(s.guild(), GuildId::new(12345));
    }

    #[test]
    fn text_accepts_valid_snowflake_and_displays_it_unchanged() {
        let id = "1508300070599000225".parse::<Snowflake>().unwrap();
        assert_eq!(id.to_string(), "1508300070599000225");
    }

    #[test]
    fn text_rejects_non_numeric_without_echoing_it() {
        for invalid in ["not-a-number", "", "-1", " 1"] {
            let error = invalid.parse::<Snowflake>().unwrap_err().to_string();
            assert!(
                invalid.is_empty() || !error.contains(invalid),
                "{invalid:?}: {error}"
            );
        }
    }

    #[test]
    fn serde_uses_decimal_text_and_refuses_zero_and_integers() {
        let id = Snowflake::new(42).unwrap();
        assert_eq!(serde_json::to_value(id).unwrap(), json!("42"));
        assert_eq!(
            serde_json::from_value::<Snowflake>(json!("42")).unwrap(),
            id
        );
        assert!(serde_json::from_value::<Snowflake>(json!("0")).is_err());
        assert!(serde_json::from_value::<Snowflake>(json!(42)).is_err());
    }

    #[test]
    fn json_accepts_string_or_integer_and_names_each_refusal() {
        assert_eq!(Snowflake::from_json(&json!("42")).unwrap().get(), 42);
        assert_eq!(Snowflake::from_json(&json!(42)).unwrap().get(), 42);
        for (value, expected) in [
            (json!(null), "Null"),
            (json!(""), "Empty"),
            (json!("abc"), "Decimal"),
            (json!(0), "Zero"),
            (json!("0"), "Zero"),
            (json!(-1), "Type"),
            (json!(true), "Type"),
            (json!({}), "Type"),
            (json!([]), "Type"),
        ] {
            let error = Snowflake::from_json(&value).unwrap_err();
            assert!(
                format!("{error:?}").starts_with(expected),
                "{value}: {error:?}"
            );
        }
    }
}
