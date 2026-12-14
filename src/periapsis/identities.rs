//! Periapsis coordinates, validated where they enter Dione.
//!
//! A body name and a conversation come from the bridge; a reply handle is
//! minted here. Syntax never grants reply authority: the connection task
//! checks every handle against the turn it owns.

use ring::rand::{SecureRandom, SystemRandom};
use serde::{Deserialize, Serialize};
use std::{fmt, str::FromStr};
use thiserror::Error;
use uuid::Uuid;

const MAX_BODY_NAME_BYTES: usize = 64;
const HANDLE_PREFIX: &str = "periapsis-";
const HANDLE_RANDOM_BYTES: usize = 32;
/// Where the hyphens fall in the canonical 8-4-4-4-12 UUID spelling.
const UUID_HYPHENS: [usize; 4] = [8, 13, 18, 23];
const UUID_BYTES: usize = 36;

/// The Periapsis coordinate whose syntax was invalid.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IdentityKind {
    /// The body the bridge speaks for.
    Body,
    /// The conversation the bridge started.
    Conversation,
    /// The turn within a conversation.
    Turn,
    /// The reply handle Dione minted for a turn.
    ReplyHandle,
}

/// A coordinate failed validation. The supplied value is not retained.
#[derive(Debug, Error, Eq, PartialEq)]
#[error("invalid Periapsis {identity:?} identity")]
pub struct IdentityError {
    /// The coordinate being parsed.
    pub identity: IdentityKind,
    /// The violated constraint.
    #[source]
    pub kind: IdentityErrorKind,
}

/// The constraints a Periapsis coordinate can violate.
#[derive(Debug, Error, Eq, PartialEq)]
pub enum IdentityErrorKind {
    /// A body name holds at least one byte.
    #[error("identity is empty")]
    Empty,
    /// A body name holds at most 64 bytes.
    #[error("identity exceeds 64 bytes")]
    TooLong,
    /// A body name holds only lowercase ASCII letters, digits, and hyphens.
    #[error("identity holds a byte other than a-z, 0-9, or a hyphen")]
    InvalidCharacter,
    /// A conversation is a UUID in its canonical spelling: lowercase hex,
    /// hyphenated 8-4-4-4-12.
    #[error("identity is not a lowercase hyphenated UUID")]
    NotUuid,
    /// Turns start at 1.
    #[error("turn is zero")]
    ZeroTurn,
    /// A reply handle is `periapsis-` and 64 lowercase hex digits.
    #[error("identity is not `periapsis-` and 64 lowercase hex digits")]
    HandleShape,
}

fn invalid(identity: IdentityKind, kind: IdentityErrorKind) -> IdentityError {
    IdentityError { identity, kind }
}

/// The name of the one body a Periapsis endpoint speaks for.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct BodyName(String);

impl BodyName {
    /// Accepts 1 to 64 bytes of `a-z`, `0-9`, and `-`.
    pub fn parse(value: impl Into<String>) -> Result<Self, IdentityError> {
        let value = value.into();
        let kind = if value.is_empty() {
            IdentityErrorKind::Empty
        } else if value.len() > MAX_BODY_NAME_BYTES {
            IdentityErrorKind::TooLong
        } else if !value
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
        {
            IdentityErrorKind::InvalidCharacter
        } else {
            return Ok(Self(value));
        };
        Err(invalid(IdentityKind::Body, kind))
    }

    /// Returns the name for a wire boundary.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl FromStr for BodyName {
    type Err = IdentityError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::parse(value)
    }
}

impl TryFrom<String> for BodyName {
    type Error = IdentityError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::parse(value)
    }
}

impl From<BodyName> for String {
    fn from(value: BodyName) -> Self {
        value.0
    }
}

impl fmt::Display for BodyName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// The conversation UUID the bridge created, in its one canonical
/// spelling: lowercase hex, hyphenated 8-4-4-4-12.
///
/// Any other spelling of the same UUID is refused, not normalised, so one
/// conversation has one key and every frame Dione sends back names it
/// exactly as the bridge did.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct ConversationId(String);

impl ConversationId {
    /// Accepts only the canonical spelling: lowercase hex, hyphenated
    /// 8-4-4-4-12.
    pub fn parse(value: impl Into<String>) -> Result<Self, IdentityError> {
        let value = value.into();
        let canonical = value.len() == UUID_BYTES
            && value.bytes().enumerate().all(|(index, byte)| {
                if UUID_HYPHENS.contains(&index) {
                    byte == b'-'
                } else {
                    byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)
                }
            });
        if !canonical || Uuid::try_parse(&value).is_err() {
            return Err(invalid(
                IdentityKind::Conversation,
                IdentityErrorKind::NotUuid,
            ));
        }
        Ok(Self(value))
    }

    /// Returns the bridge's spelling for a wire boundary.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl FromStr for ConversationId {
    type Err = IdentityError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::parse(value)
    }
}

impl TryFrom<String> for ConversationId {
    type Error = IdentityError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::parse(value)
    }
}

impl From<ConversationId> for String {
    fn from(value: ConversationId) -> Self {
        value.0
    }
}

impl fmt::Display for ConversationId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// A turn within one conversation. The first turn is 1.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(try_from = "u32", into = "u32")]
pub struct TurnNumber(u32);

impl TurnNumber {
    /// Accepts any turn from 1.
    pub fn new(value: u32) -> Result<Self, IdentityError> {
        if value == 0 {
            return Err(invalid(IdentityKind::Turn, IdentityErrorKind::ZeroTurn));
        }
        Ok(Self(value))
    }

    /// Returns the number for a wire boundary.
    pub fn get(self) -> u32 {
        self.0
    }
}

impl TryFrom<u32> for TurnNumber {
    type Error = IdentityError;

    fn try_from(value: u32) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl From<TurnNumber> for u32 {
    fn from(value: TurnNumber) -> Self {
        value.0
    }
}

impl fmt::Display for TurnNumber {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

/// A syntactically valid reference to one turn's reply authority.
/// Possession alone does not authorize a reply.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct ReplyHandle(String);

impl ReplyHandle {
    /// Checks the handle's shape: `periapsis-` and 64 lowercase hex digits.
    pub fn parse(value: impl Into<String>) -> Result<Self, IdentityError> {
        let value = value.into();
        let valid = value.strip_prefix(HANDLE_PREFIX).is_some_and(|suffix| {
            suffix.len() == HANDLE_RANDOM_BYTES * 2
                && suffix
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        });
        if !valid {
            return Err(invalid(
                IdentityKind::ReplyHandle,
                IdentityErrorKind::HandleShape,
            ));
        }
        Ok(Self(value))
    }

    /// Mints a handle from 32 bytes of system randomness.
    pub fn generate() -> Result<Self, HandleMintError> {
        let mut bytes = [0_u8; HANDLE_RANDOM_BYTES];
        SystemRandom::new()
            .fill(&mut bytes)
            .map_err(|_| HandleMintError)?;
        let mut handle = String::with_capacity(HANDLE_PREFIX.len() + HANDLE_RANDOM_BYTES * 2);
        handle.push_str(HANDLE_PREFIX);
        for byte in bytes {
            handle.push(hex_digit(byte >> 4));
            handle.push(hex_digit(byte & 0x0f));
        }
        Ok(Self(handle))
    }

    /// Returns the handle for a transport boundary.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

fn hex_digit(nibble: u8) -> char {
    char::from(b"0123456789abcdef"[usize::from(nibble & 0x0f)])
}

impl TryFrom<String> for ReplyHandle {
    type Error = IdentityError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::parse(value)
    }
}

impl From<ReplyHandle> for String {
    fn from(value: ReplyHandle) -> Self {
        value.0
    }
}

/// System randomness was unavailable, so no reply handle could be minted.
#[derive(Debug, Error, Eq, PartialEq)]
#[error("system randomness is unavailable for a Periapsis reply handle")]
pub struct HandleMintError;

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn body_names_accept_the_contract_alphabet_and_refuse_the_rest() {
        for name in ["test-body", "a", "0-9", &"x".repeat(64)] {
            let body = BodyName::parse(name).unwrap();
            assert_eq!(body.as_str(), name);
            assert_eq!(
                serde_json::from_value::<BodyName>(json!(name)).unwrap(),
                body
            );
        }
        for (name, kind) in [
            ("", IdentityErrorKind::Empty),
            (&"x".repeat(65), IdentityErrorKind::TooLong),
            ("Test-Body", IdentityErrorKind::InvalidCharacter),
            ("test_body", IdentityErrorKind::InvalidCharacter),
            ("test body", IdentityErrorKind::InvalidCharacter),
        ] {
            let error = BodyName::parse(name).unwrap_err();
            assert_eq!(error.identity, IdentityKind::Body);
            assert_eq!(error.kind, kind, "{name:?}");
            assert!(serde_json::from_value::<BodyName>(json!(name)).is_err());
        }
    }

    #[test]
    fn conversations_are_canonical_lowercase_hyphenated_uuids() {
        for spelling in [
            "6f1c0000-0000-4000-8000-000000000001",
            "6f1c0000-0000-4000-8000-00000000000a",
        ] {
            let conversation = ConversationId::parse(spelling).unwrap();
            assert_eq!(conversation.as_str(), spelling);
            assert_eq!(
                serde_json::from_value::<ConversationId>(json!(spelling)).unwrap(),
                conversation
            );
        }
        for spelling in [
            "",
            "6f1c",
            "6f1c00000000400080000000000000001",
            "{6f1c0000-0000-4000-8000-000000000001}",
            "6f1c0000-0000-4000-8000-00000000000g",
            "6F1C0000-0000-4000-8000-00000000000A",
            "6f1c0000-0000-4000-8000-00000000000A",
            "6f1c00000-000-4000-8000-000000000001",
            "urn:uuid:6f1c0000-0000-4000-8000-000000000001",
        ] {
            let error = ConversationId::parse(spelling).unwrap_err();
            assert_eq!(error.kind, IdentityErrorKind::NotUuid, "{spelling:?}");
            assert!(serde_json::from_value::<ConversationId>(json!(spelling)).is_err());
        }
    }

    #[test]
    fn turns_start_at_one() {
        assert_eq!(TurnNumber::new(1).unwrap().get(), 1);
        assert_eq!(TurnNumber::new(u32::MAX).unwrap().to_string(), "4294967295");
        assert_eq!(
            TurnNumber::new(0).unwrap_err().kind,
            IdentityErrorKind::ZeroTurn
        );
        assert_eq!(
            serde_json::from_value::<TurnNumber>(json!(3)).unwrap(),
            TurnNumber::new(3).unwrap()
        );
        for invalid in [json!(0), json!(-1), json!(1.5), json!("3")] {
            assert!(serde_json::from_value::<TurnNumber>(invalid).is_err());
        }
    }

    #[test]
    fn minted_handles_parse_and_differ() {
        let first = ReplyHandle::generate().unwrap();
        let second = ReplyHandle::generate().unwrap();
        assert_ne!(first, second);
        assert_eq!(first.as_str().len(), "periapsis-".len() + 64);
        assert_eq!(ReplyHandle::parse(first.as_str()).unwrap(), first);
        let encoded = serde_json::to_value(&first).unwrap();
        assert_eq!(
            serde_json::from_value::<ReplyHandle>(encoded).unwrap(),
            first
        );
    }

    #[test]
    fn handles_refuse_other_shapes() {
        let digits = "ab".repeat(32);
        assert!(ReplyHandle::parse(format!("periapsis-{digits}")).is_ok());
        for invalid in [
            String::new(),
            digits.clone(),
            format!("teams-{digits}"),
            format!("periapsis-{}", "AB".repeat(32)),
            format!("periapsis-{}", &digits[1..]),
            format!("periapsis-{digits}0"),
            format!("periapsis-{}g", &digits[1..]),
        ] {
            let error = ReplyHandle::parse(invalid.as_str()).unwrap_err();
            assert_eq!(error.kind, IdentityErrorKind::HandleShape, "{invalid:?}");
            assert!(serde_json::from_value::<ReplyHandle>(json!(invalid)).is_err());
        }
    }
}
