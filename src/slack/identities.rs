//! Slack coordinates kept as their native strings; syntax never grants authority.

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::{fmt, marker::PhantomData, str::FromStr};
use thiserror::Error;

/// The semantic coordinate whose syntax was invalid.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SlackIdentityKind {
    /// A Slack workspace, such as `T0123ABCD`.
    Team,
    /// A channel, private channel, or DM, such as `C0123ABCD` or `D0123ABCD`.
    Channel,
    /// A user or bot user, such as `U0123ABCD`.
    User,
    /// A bot integration, such as `B0123ABCD`.
    Bot,
    /// A message timestamp, such as `1700000000.000100`.
    Timestamp,
}

/// A Slack coordinate failed validation without retaining its supplied value.
#[derive(Debug, Error, Eq, PartialEq)]
#[error("invalid Slack {identity:?} identity")]
pub struct SlackIdentityError {
    /// The coordinate being parsed.
    pub identity: SlackIdentityKind,
}

/// Binds one coordinate type to its validation rule.
pub trait SlackIdKind {
    /// The coordinate this marker names.
    const KIND: SlackIdentityKind;
}

/// Marker for workspace IDs.
#[derive(Debug)]
pub enum Team {}
/// Marker for channel and DM IDs.
#[derive(Debug)]
pub enum Channel {}
/// Marker for user IDs.
#[derive(Debug)]
pub enum User {}
/// Marker for bot integration IDs.
#[derive(Debug)]
pub enum Bot {}

impl SlackIdKind for Team {
    const KIND: SlackIdentityKind = SlackIdentityKind::Team;
}
impl SlackIdKind for Channel {
    const KIND: SlackIdentityKind = SlackIdentityKind::Channel;
}
impl SlackIdKind for User {
    const KIND: SlackIdentityKind = SlackIdentityKind::User;
}
impl SlackIdKind for Bot {
    const KIND: SlackIdentityKind = SlackIdentityKind::Bot;
}

/// An uppercase alphanumeric Slack ID of one kind, preserving its spelling.
pub struct SlackId<K> {
    value: String,
    kind: PhantomData<fn() -> K>,
}

/// A Slack workspace ID.
pub type SlackTeamId = SlackId<Team>;
/// A Slack channel, private channel, or DM ID.
pub type SlackChannelId = SlackId<Channel>;
/// A Slack user ID.
pub type SlackUserId = SlackId<User>;
/// A Slack bot integration ID.
pub type SlackBotId = SlackId<Bot>;

impl<K: SlackIdKind> SlackId<K> {
    /// Validates an ID without normalizing its spelling.
    pub fn parse(value: impl Into<String>) -> Result<Self, SlackIdentityError> {
        let value = value.into();
        if value.is_empty()
            || value.len() > 64
            || !value
                .bytes()
                .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
        {
            return Err(SlackIdentityError { identity: K::KIND });
        }
        Ok(Self {
            value,
            kind: PhantomData,
        })
    }
}

impl<K> SlackId<K> {
    /// Returns the original value at a wire boundary.
    pub fn as_str(&self) -> &str {
        &self.value
    }
}

impl<K> Clone for SlackId<K> {
    fn clone(&self) -> Self {
        Self {
            value: self.value.clone(),
            kind: PhantomData,
        }
    }
}
impl<K> PartialEq for SlackId<K> {
    fn eq(&self, other: &Self) -> bool {
        self.value == other.value
    }
}
impl<K> Eq for SlackId<K> {}
impl<K> PartialOrd for SlackId<K> {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl<K> Ord for SlackId<K> {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.value.cmp(&other.value)
    }
}
impl<K> std::hash::Hash for SlackId<K> {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.value.hash(state);
    }
}
impl<K> fmt::Debug for SlackId<K> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&self.value, formatter)
    }
}
impl<K> fmt::Display for SlackId<K> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.value)
    }
}
impl<K: SlackIdKind> FromStr for SlackId<K> {
    type Err = SlackIdentityError;
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::parse(value)
    }
}
impl<K> Serialize for SlackId<K> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.value)
    }
}
impl<'de, K: SlackIdKind> Deserialize<'de> for SlackId<K> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = String::deserialize(deserializer)?;
        Self::parse(value).map_err(serde::de::Error::custom)
    }
}

/// A Slack message timestamp, which is also the message's identity within a channel.
///
/// Slack spells these as decimal seconds and microseconds. They stay strings so
/// that no float conversion can merge two distinct messages.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct SlackTs(String);

impl SlackTs {
    /// Validates a `seconds.fraction` timestamp without normalizing it.
    pub fn parse(value: impl Into<String>) -> Result<Self, SlackIdentityError> {
        let value = value.into();
        let valid = value.len() <= 32
            && value.split_once('.').is_some_and(|(seconds, fraction)| {
                !seconds.is_empty()
                    && !fraction.is_empty()
                    && seconds.bytes().all(|byte| byte.is_ascii_digit())
                    && fraction.bytes().all(|byte| byte.is_ascii_digit())
            });
        if !valid {
            return Err(SlackIdentityError {
                identity: SlackIdentityKind::Timestamp,
            });
        }
        Ok(Self(value))
    }

    /// Returns the original value at a wire boundary.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// The instant this timestamp names, to the microsecond. `None` when it
    /// is outside chrono's range.
    pub(crate) fn to_utc(&self) -> Option<chrono::DateTime<chrono::Utc>> {
        let (seconds, fraction) = self.0.split_once('.')?;
        let micros: String = fraction
            .chars()
            .chain(std::iter::repeat('0'))
            .take(6)
            .collect();
        chrono::DateTime::from_timestamp(seconds.parse().ok()?, micros.parse::<u32>().ok()? * 1000)
    }
}

impl TryFrom<String> for SlackTs {
    type Error = SlackIdentityError;
    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::parse(value)
    }
}
impl From<SlackTs> for String {
    fn from(value: SlackTs) -> Self {
        value.0
    }
}
impl FromStr for SlackTs {
    type Err = SlackIdentityError;
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::parse(value)
    }
}
impl fmt::Display for SlackTs {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ids_keep_native_spelling_and_reject_other_shapes() {
        let team: SlackTeamId = "T0123ABCD".parse().unwrap();
        assert_eq!(team.as_str(), "T0123ABCD");
        assert_eq!(serde_json::to_value(&team).unwrap(), "T0123ABCD");
        assert_eq!(
            serde_json::from_value::<SlackChannelId>(serde_json::json!("C01")).unwrap(),
            "C01".parse::<SlackChannelId>().unwrap()
        );
        for invalid in ["", "t0123", "C01 ", "C01\n", &"C".repeat(65)] {
            assert_eq!(
                SlackChannelId::parse(invalid).unwrap_err(),
                SlackIdentityError {
                    identity: SlackIdentityKind::Channel
                }
            );
            assert!(serde_json::from_value::<SlackUserId>(serde_json::json!(invalid)).is_err());
        }
    }

    #[test]
    fn timestamps_stay_exact_strings() {
        let ts: SlackTs = "1700000000.000100".parse().unwrap();
        assert_eq!(ts.as_str(), "1700000000.000100");
        assert_ne!(ts, "1700000000.0001".parse::<SlackTs>().unwrap());
        for invalid in ["", "1700000000", ".1", "1.", "1.2.3", "1e9.0", "-1.0"] {
            assert!(SlackTs::parse(invalid).is_err(), "{invalid}");
            assert!(serde_json::from_value::<SlackTs>(serde_json::json!(invalid)).is_err());
        }
    }
}
