//! What a Periapsis endpoint serves, validated where the config loads, so
//! the connection tasks never see an empty or oversized value.

use super::{BodyName, TurnTimeout};
use std::fmt;
use thiserror::Error;

/// The longest `[periapsis] timeout_notice`, in bytes.
pub const MAX_TIMEOUT_NOTICE_BYTES: usize = 1024;

/// What a Periapsis endpoint serves. Secrets are not part of it.
#[derive(Debug, Clone)]
pub struct PeriapsisSettings {
    /// The one body this endpoint speaks for.
    pub body: BodyName,
    /// The construct name sent to the bridge in `ready`.
    pub construct: ConstructName,
    /// How long the seat has to answer a turn.
    pub turn_timeout: TurnTimeout,
    /// Spoken when a turn times out. `None` times out in silence.
    pub timeout_notice: Option<TimeoutNotice>,
}

/// The words spoken when a turn times out: 1 to 1,024 bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TimeoutNotice(String);

/// A timeout notice that is empty or longer than 1,024 bytes.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum TimeoutNoticeError {
    /// An empty notice is written as no notice, which times out in silence.
    #[error("periapsis.timeout_notice must not be empty")]
    Empty,
    /// The notice is longer than [`MAX_TIMEOUT_NOTICE_BYTES`].
    #[error("periapsis.timeout_notice exceeds {MAX_TIMEOUT_NOTICE_BYTES} bytes")]
    TooLong,
}

impl TimeoutNotice {
    /// Accepts 1 to 1,024 bytes.
    pub fn new(notice: impl Into<String>) -> Result<Self, TimeoutNoticeError> {
        let notice = notice.into();
        if notice.is_empty() {
            Err(TimeoutNoticeError::Empty)
        } else if notice.len() > MAX_TIMEOUT_NOTICE_BYTES {
            Err(TimeoutNoticeError::TooLong)
        } else {
            Ok(Self(notice))
        }
    }

    /// The notice as written.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// The construct name sent to the bridge in `ready`: not blank.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConstructName(String);

/// A construct name that is empty or only whitespace.
#[derive(Debug, Error, PartialEq, Eq)]
#[error("periapsis.construct must not be blank")]
pub struct BlankConstructName;

impl ConstructName {
    /// Accepts any name with a non-whitespace character.
    pub fn new(name: impl Into<String>) -> Result<Self, BlankConstructName> {
        let name = name.into();
        if name.trim().is_empty() {
            Err(BlankConstructName)
        } else {
            Ok(Self(name))
        }
    }

    /// The name as written.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ConstructName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_timeout_notice_holds_one_to_1024_bytes() {
        assert_eq!(TimeoutNotice::new(""), Err(TimeoutNoticeError::Empty));
        assert_eq!(TimeoutNotice::new("x").unwrap().as_str(), "x");
        let longest = "x".repeat(MAX_TIMEOUT_NOTICE_BYTES);
        assert_eq!(
            TimeoutNotice::new(longest.clone()).unwrap().as_str(),
            longest
        );
        assert_eq!(
            TimeoutNotice::new(format!("{longest}x")),
            Err(TimeoutNoticeError::TooLong)
        );
    }

    #[test]
    fn a_construct_name_is_not_blank() {
        for blank in ["", " ", "\t\n"] {
            assert_eq!(
                ConstructName::new(blank),
                Err(BlankConstructName),
                "{blank:?}"
            );
        }
        assert_eq!(
            ConstructName::new("TestConstruct").unwrap().as_str(),
            "TestConstruct"
        );
    }
}
