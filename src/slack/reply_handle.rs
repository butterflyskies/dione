//! Sealed Slack reply handles that carry their own destination.
//!
//! A handle is `slack-<claims>.<tag>`: base64url JSON claims and an HMAC-SHA256
//! tag under a key only this Dione state directory holds. The host can pass a
//! handle back but cannot forge or redirect one, and handles survive restarts
//! without a store. Possession still does not authorize a send: the runtime
//! rechecks expiry and current policy every time.

use super::event::SlackDestination;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use camino::{Utf8Path, Utf8PathBuf};
use ring::{
    hmac,
    rand::{SecureRandom, SystemRandom},
};
use serde::{Deserialize, Serialize};
use std::{
    fmt,
    fs::OpenOptions,
    io::{self, Read, Write},
    os::unix::fs::OpenOptionsExt,
};
use thiserror::Error;

const PREFIX: &str = "slack-";
const KEY_FILE: &str = "slack-reply.key";
const KEY_BYTES: usize = 32;
const MAX_HANDLE_BYTES: usize = 2048;

/// A syntactically valid reply handle; it proves nothing until opened.
#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct SlackReplyHandle(String);

impl SlackReplyHandle {
    /// Checks the handle's shape without verifying its seal.
    pub fn parse(value: impl Into<String>) -> Result<Self, SlackReplyHandleError> {
        let value = value.into();
        let valid = value.len() <= MAX_HANDLE_BYTES
            && value
                .strip_prefix(PREFIX)
                .and_then(|rest| rest.split_once('.'))
                .is_some_and(|(claims, tag)| {
                    URL_SAFE_NO_PAD.decode(claims).is_ok() && URL_SAFE_NO_PAD.decode(tag).is_ok()
                });
        if !valid {
            return Err(SlackReplyHandleError {
                kind: SlackReplyHandleErrorKind::Malformed,
            });
        }
        Ok(Self(value))
    }

    /// Returns the handle spelling for a transport boundary.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for SlackReplyHandle {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("SlackReplyHandle(..)")
    }
}
impl TryFrom<String> for SlackReplyHandle {
    type Error = SlackReplyHandleError;
    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::parse(value)
    }
}
impl From<SlackReplyHandle> for String {
    fn from(handle: SlackReplyHandle) -> Self {
        handle.0
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Claims {
    destination: SlackDestination,
    expires_at: i64,
}

/// The secret that seals and opens reply handles.
pub(crate) struct SlackReplyKey(hmac::Key);

impl fmt::Debug for SlackReplyKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("SlackReplyKey(..)")
    }
}

impl SlackReplyKey {
    /// Loads the state directory's key, creating it on first use.
    pub(crate) fn load_or_create(state_dir: &Utf8Path) -> Result<Self, SlackReplyHandleError> {
        let path = state_dir.join(KEY_FILE);
        let key_error = |source| SlackReplyHandleError {
            kind: SlackReplyHandleErrorKind::Key {
                path: path.clone(),
                source,
            },
        };
        std::fs::create_dir_all(state_dir).map_err(key_error)?;
        let mut bytes = [0_u8; KEY_BYTES];
        match OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)
        {
            Ok(mut file) => {
                SystemRandom::new()
                    .fill(&mut bytes)
                    .map_err(|_| key_error(io::Error::other("system randomness is unavailable")))?;
                file.write_all(&bytes)
                    .and_then(|()| file.sync_all())
                    .map_err(key_error)?;
            }
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                let mut file = std::fs::File::open(&path).map_err(key_error)?;
                let mut contents = Vec::new();
                file.read_to_end(&mut contents).map_err(key_error)?;
                bytes = contents.try_into().map_err(|_| {
                    key_error(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "reply key must be exactly 32 bytes",
                    ))
                })?;
            }
            Err(error) => return Err(key_error(error)),
        }
        Ok(Self::from_bytes(&bytes))
    }

    pub(crate) fn from_bytes(bytes: &[u8; KEY_BYTES]) -> Self {
        Self(hmac::Key::new(hmac::HMAC_SHA256, bytes))
    }

    pub(crate) fn seal(
        &self,
        destination: SlackDestination,
        expires_at: chrono::DateTime<chrono::Utc>,
    ) -> Result<SlackReplyHandle, SlackReplyHandleError> {
        let claims = serde_json::to_vec(&Claims {
            destination,
            expires_at: expires_at.timestamp(),
        })
        .map_err(|source| SlackReplyHandleError {
            kind: SlackReplyHandleErrorKind::Encode(source),
        })?;
        let claims = URL_SAFE_NO_PAD.encode(claims);
        let tag = URL_SAFE_NO_PAD.encode(hmac::sign(&self.0, claims.as_bytes()));
        SlackReplyHandle::parse(format!("{PREFIX}{claims}.{tag}"))
    }

    /// Verifies the seal and expiry and returns the sealed destination.
    pub(crate) fn open(
        &self,
        handle: &SlackReplyHandle,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<SlackDestination, SlackReplyHandleError> {
        let error = |kind| SlackReplyHandleError { kind };
        let (claims, tag) = handle
            .0
            .strip_prefix(PREFIX)
            .and_then(|rest| rest.split_once('.'))
            .ok_or(error(SlackReplyHandleErrorKind::Malformed))?;
        let tag = URL_SAFE_NO_PAD
            .decode(tag)
            .map_err(|_| error(SlackReplyHandleErrorKind::Malformed))?;
        hmac::verify(&self.0, claims.as_bytes(), &tag)
            .map_err(|_| error(SlackReplyHandleErrorKind::Forged))?;
        let claims = URL_SAFE_NO_PAD
            .decode(claims)
            .map_err(|_| error(SlackReplyHandleErrorKind::Malformed))?;
        let claims: Claims = serde_json::from_slice(&claims)
            .map_err(|_| error(SlackReplyHandleErrorKind::Malformed))?;
        if now.timestamp() >= claims.expires_at {
            return Err(error(SlackReplyHandleErrorKind::Expired));
        }
        Ok(claims.destination)
    }
}

/// A reply handle could not be created, parsed, or opened.
#[derive(Debug, Error)]
#[error("invalid Slack reply handle")]
pub struct SlackReplyHandleError {
    /// Why the handle was refused, without retaining it.
    #[source]
    pub kind: SlackReplyHandleErrorKind,
}

/// Reply handle failures.
#[derive(Debug, Error)]
pub enum SlackReplyHandleErrorKind {
    /// The handle does not have the `slack-<claims>.<tag>` shape.
    #[error("malformed handle")]
    Malformed,
    /// The seal does not match this installation's key.
    #[error("handle was not issued by this installation")]
    Forged,
    /// The handle's lifetime has passed.
    #[error("handle expired")]
    Expired,
    /// The claims could not be encoded.
    #[error("failed to encode handle claims")]
    Encode(#[source] serde_json::Error),
    /// The sealing key could not be read or created.
    #[error("failed to load the reply key at `{path}`")]
    Key {
        /// The key file.
        path: Utf8PathBuf,
        /// The underlying failure.
        #[source]
        source: io::Error,
    },
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::slack::SlackSurface;
    use chrono::{TimeDelta, Utc};

    fn destination() -> SlackDestination {
        SlackDestination {
            team_id: "T1".parse().unwrap(),
            channel_id: "C1".parse().unwrap(),
            thread_ts: "1700000000.000100".parse().unwrap(),
            recipient: "U1".parse().unwrap(),
            recipient_bot: None,
            recipient_external: false,
            surface: SlackSurface::Mention,
        }
    }

    #[test]
    fn sealed_handles_open_only_under_their_key_and_before_expiry() {
        let key = SlackReplyKey::from_bytes(&[7; 32]);
        let now = Utc::now();
        let handle = key.seal(destination(), now + TimeDelta::hours(1)).unwrap();
        assert!(handle.as_str().starts_with("slack-"));
        let reparsed = SlackReplyHandle::parse(handle.as_str()).unwrap();
        assert_eq!(key.open(&reparsed, now).unwrap(), destination());
        assert!(matches!(
            key.open(&handle, now + TimeDelta::hours(1))
                .unwrap_err()
                .kind,
            SlackReplyHandleErrorKind::Expired
        ));
        let other = SlackReplyKey::from_bytes(&[8; 32]);
        assert!(matches!(
            other.open(&handle, now).unwrap_err().kind,
            SlackReplyHandleErrorKind::Forged
        ));
    }

    #[test]
    fn edited_claims_fail_the_seal() {
        let key = SlackReplyKey::from_bytes(&[7; 32]);
        let now = Utc::now();
        let handle = key.seal(destination(), now + TimeDelta::hours(1)).unwrap();
        let (_, tag) = handle.as_str().split_once('.').unwrap();
        let mut redirected = destination();
        redirected.channel_id = "C2".parse().unwrap();
        let claims = URL_SAFE_NO_PAD.encode(
            serde_json::to_vec(&Claims {
                destination: redirected,
                expires_at: (now + TimeDelta::hours(1)).timestamp(),
            })
            .unwrap(),
        );
        let forged = SlackReplyHandle::parse(format!("slack-{claims}.{tag}")).unwrap();
        assert!(matches!(
            key.open(&forged, now).unwrap_err().kind,
            SlackReplyHandleErrorKind::Forged
        ));
        for invalid in ["", "slack-", "teams-abc.def", "slack-abc", "slack-a!.b"] {
            assert!(SlackReplyHandle::parse(invalid).is_err(), "{invalid}");
        }
    }

    #[test]
    fn key_persists_across_loads_with_private_permissions() {
        use std::os::unix::fs::PermissionsExt;
        let temp = tempfile::TempDir::new().unwrap();
        let dir = Utf8Path::from_path(temp.path()).unwrap();
        let first = SlackReplyKey::load_or_create(dir).unwrap();
        let now = Utc::now();
        let handle = first
            .seal(destination(), now + TimeDelta::hours(1))
            .unwrap();
        let second = SlackReplyKey::load_or_create(dir).unwrap();
        assert_eq!(second.open(&handle, now).unwrap(), destination());
        let mode = std::fs::metadata(dir.join(KEY_FILE))
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600);
        std::fs::write(dir.join(KEY_FILE), b"short").unwrap();
        assert!(matches!(
            SlackReplyKey::load_or_create(dir).unwrap_err().kind,
            SlackReplyHandleErrorKind::Key { .. }
        ));
    }
}
