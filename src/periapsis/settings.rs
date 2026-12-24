//! What a Periapsis endpoint serves, validated where the config loads, so
//! the connection tasks never see an empty or oversized value.

use super::{BodyName, TurnTimeout, TurnTimeoutError};
use serde::Deserialize;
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

/// The voice body this Dione speaks for. `PERIAPSIS_BODY_TOKEN` turns
/// Periapsis on; the token stays in the environment.
#[derive(Debug, Clone, Deserialize)]
#[serde(try_from = "RawPeriapsisConfig")]
pub struct PeriapsisConfig {
    /// The one body the bridge may connect as. Required when Periapsis is on.
    pub body: Option<BodyName>,
    /// The construct name sent to the bridge in `ready`. Required when
    /// Periapsis is on.
    pub construct: Option<ConstructName>,
    /// How long the seat has to answer a turn.
    pub turn_timeout: TurnTimeout,
    /// Spoken when a turn times out. `None`, from an empty value, times out
    /// in silence.
    pub timeout_notice: Option<TimeoutNotice>,
}

impl Default for PeriapsisConfig {
    fn default() -> Self {
        Self {
            body: None,
            construct: None,
            turn_timeout: TurnTimeout::DEFAULT,
            timeout_notice: None,
        }
    }
}

/// `[periapsis]` as written.
#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
struct RawPeriapsisConfig {
    body: Option<BodyName>,
    construct: Option<String>,
    turn_timeout_secs: u64,
    timeout_notice: String,
}

impl Default for RawPeriapsisConfig {
    fn default() -> Self {
        Self {
            body: None,
            construct: None,
            turn_timeout_secs: TurnTimeout::DEFAULT.as_secs(),
            timeout_notice: String::new(),
        }
    }
}

/// Why `[periapsis]` was refused.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum PeriapsisConfigError {
    /// The timeout notice is longer than 1,024 bytes.
    #[error(transparent)]
    TimeoutNotice(TimeoutNoticeError),
    /// The construct name is empty or blank.
    #[error(transparent)]
    Construct(BlankConstructName),
    /// The turn timeout is out of range.
    #[error(transparent)]
    TurnTimeout(TurnTimeoutError),
}

impl TryFrom<RawPeriapsisConfig> for PeriapsisConfig {
    type Error = PeriapsisConfigError;

    fn try_from(raw: RawPeriapsisConfig) -> Result<Self, PeriapsisConfigError> {
        let construct = raw
            .construct
            .map(ConstructName::new)
            .transpose()
            .map_err(PeriapsisConfigError::Construct)?;
        // An empty notice is written as no notice: a turn times out in silence.
        let timeout_notice = Some(raw.timeout_notice)
            .filter(|notice| !notice.is_empty())
            .map(TimeoutNotice::new)
            .transpose()
            .map_err(PeriapsisConfigError::TimeoutNotice)?;
        Ok(Self {
            body: raw.body,
            construct,
            turn_timeout: TurnTimeout::from_secs(raw.turn_timeout_secs)
                .map_err(PeriapsisConfigError::TurnTimeout)?,
            timeout_notice,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;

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

    #[test]
    fn periapsis_section_defaults_and_validates() {
        let config: Config = toml::from_str("").unwrap();
        assert_eq!(config.periapsis.body, None);
        assert_eq!(config.periapsis.turn_timeout, TurnTimeout::DEFAULT);
        assert_eq!(config.periapsis.timeout_notice, None);
        let config: Config = toml::from_str(
            "[periapsis]
body = 'test-body'
construct = 'TestConstruct'
turn_timeout_secs = 5
timeout_notice = 'Sorry, I lost my thread.'",
        )
        .unwrap();
        let periapsis = config.periapsis;
        assert_eq!(periapsis.body, Some("test-body".parse().unwrap()));
        assert_eq!(
            periapsis.construct.as_ref().map(ConstructName::as_str),
            Some("TestConstruct")
        );
        assert_eq!(periapsis.turn_timeout, TurnTimeout::from_secs(5).unwrap());
        assert_eq!(
            periapsis.timeout_notice.as_ref().map(TimeoutNotice::as_str),
            Some("Sorry, I lost my thread.")
        );
        let config: Config = toml::from_str("[periapsis]\ntimeout_notice = ''").unwrap();
        assert_eq!(config.periapsis.timeout_notice, None);
        let longest = "x".repeat(crate::periapsis::MAX_TIMEOUT_NOTICE_BYTES);
        let config: Config =
            toml::from_str(&format!("[periapsis]\ntimeout_notice = '{longest}'")).unwrap();
        assert_eq!(
            config
                .periapsis
                .timeout_notice
                .as_ref()
                .map(TimeoutNotice::as_str),
            Some(longest.as_str())
        );
        let refused = RawPeriapsisConfig {
            timeout_notice: format!("{longest}x"),
            ..RawPeriapsisConfig::default()
        };
        assert_eq!(
            PeriapsisConfig::try_from(refused).unwrap_err(),
            PeriapsisConfigError::TimeoutNotice(TimeoutNoticeError::TooLong)
        );
        let blank = RawPeriapsisConfig {
            construct: Some(" ".to_owned()),
            ..RawPeriapsisConfig::default()
        };
        assert_eq!(
            PeriapsisConfig::try_from(blank).unwrap_err(),
            PeriapsisConfigError::Construct(BlankConstructName)
        );
        assert!(
            toml::from_str::<Config>(&format!("[periapsis]\ntimeout_notice = '{longest}x'"))
                .is_err()
        );
        for refused in [
            "[periapsis]\nbody = 'Test Body'",
            "[periapsis]\nconstruct = ' '",
            "[periapsis]\nturn_timeout_secs = 0",
            "[periapsis]\nturn_timeout_secs = 3601",
            "[periapsis]\nunknown = true",
        ] {
            assert!(toml::from_str::<Config>(refused).is_err(), "{refused}");
        }
    }
}
