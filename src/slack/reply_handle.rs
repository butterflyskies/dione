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
use std::{fmt, io};
use thiserror::Error;
use tokio::io::AsyncWriteExt;

const PREFIX: &str = "slack-";
const KEY_FILE: &str = "slack-reply.key";
const KEY_BYTES: usize = 32;
const MAX_HANDLE_BYTES: usize = 2048;

/// A syntactically valid reply handle; it proves nothing until opened.
#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct SlackReplyHandle {
    spelling: String,
    /// The tag signs the claims text, `spelling[PREFIX.len()..claims_end]`.
    claims_end: usize,
    claims: Vec<u8>,
    tag: Vec<u8>,
}

impl SlackReplyHandle {
    /// Checks the handle's shape without verifying its seal.
    pub fn parse(value: impl Into<String>) -> Result<Self, SlackReplyHandleError> {
        let spelling = value.into();
        let parts = spelling
            .strip_prefix(PREFIX)
            .filter(|_| spelling.len() <= MAX_HANDLE_BYTES)
            .and_then(|rest| rest.split_once('.'))
            .and_then(|(claims_text, tag)| {
                Some((
                    PREFIX.len() + claims_text.len(),
                    URL_SAFE_NO_PAD.decode(claims_text).ok()?,
                    URL_SAFE_NO_PAD.decode(tag).ok()?,
                ))
            });
        let Some((claims_end, claims, tag)) = parts else {
            return Err(SlackReplyHandleError {
                kind: SlackReplyHandleErrorKind::Malformed,
            });
        };
        Ok(Self {
            spelling,
            claims_end,
            claims,
            tag,
        })
    }

    /// Returns the handle spelling for a transport boundary.
    pub fn as_str(&self) -> &str {
        &self.spelling
    }

    fn claims_text(&self) -> &[u8] {
        &self.spelling.as_bytes()[PREFIX.len()..self.claims_end]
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
        handle.spelling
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
    ///
    /// A new key is written to a private temporary file, synchronized, and
    /// hard-linked into place, so a crash never leaves a short key behind. A
    /// link, unlike a rename, never replaces a key another process placed
    /// first; whichever key is in place is the one loaded.
    pub(crate) async fn load_or_create(
        state_dir: &Utf8Path,
    ) -> Result<Self, SlackReplyHandleError> {
        let path = state_dir.join(KEY_FILE);
        let key_error = |source| SlackReplyHandleError {
            kind: SlackReplyHandleErrorKind::Key {
                path: path.clone(),
                source,
            },
        };
        tokio::fs::create_dir_all(state_dir)
            .await
            .map_err(key_error)?;
        match tokio::fs::read(&path).await {
            Ok(stored) => return Self::from_stored(stored).map_err(key_error),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(key_error(error)),
        }
        let temporary = state_dir.join(format!("{KEY_FILE}.{}.tmp", std::process::id()));
        let written = write_new_key(&temporary).await;
        let linked = match written {
            Ok(()) => match tokio::fs::hard_link(&temporary, &path).await {
                Err(error) if error.kind() != io::ErrorKind::AlreadyExists => Err(error),
                _ => Ok(()),
            },
            Err(error) => Err(error),
        };
        let removed = tokio::fs::remove_file(&temporary).await;
        linked.map_err(key_error)?;
        removed.map_err(key_error)?;
        let directory = tokio::fs::File::open(state_dir).await.map_err(key_error)?;
        directory.sync_all().await.map_err(key_error)?;
        Self::from_stored(tokio::fs::read(&path).await.map_err(key_error)?).map_err(key_error)
    }

    fn from_stored(stored: Vec<u8>) -> io::Result<Self> {
        let bytes: [u8; KEY_BYTES] = stored.try_into().map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "reply key must be exactly 32 bytes",
            )
        })?;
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
        hmac::verify(&self.0, handle.claims_text(), &handle.tag)
            .map_err(|_| error(SlackReplyHandleErrorKind::Forged))?;
        let claims: Claims = serde_json::from_slice(&handle.claims)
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
    /// The handle is not `slack-<claims>.<tag>`, or its sealed claims do not decode.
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

/// Writes fresh random key bytes to `temporary`, replacing a file a crashed
/// earlier attempt left, and synchronizes them.
async fn write_new_key(temporary: &Utf8Path) -> io::Result<()> {
    let mut bytes = [0_u8; KEY_BYTES];
    SystemRandom::new()
        .fill(&mut bytes)
        .map_err(|_| io::Error::other("system randomness is unavailable"))?;
    match tokio::fs::remove_file(temporary).await {
        Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(error),
        _ => {}
    }
    let mut file = tokio::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(temporary)
        .await?;
    file.write_all(&bytes).await?;
    file.sync_all().await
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

    #[tokio::test]
    async fn key_persists_across_loads_with_private_permissions() {
        use std::os::unix::fs::PermissionsExt;
        let temp = tempfile::TempDir::new().unwrap();
        let dir = Utf8Path::from_path(temp.path()).unwrap();
        let first = SlackReplyKey::load_or_create(dir).await.unwrap();
        let now = Utc::now();
        let handle = first
            .seal(destination(), now + TimeDelta::hours(1))
            .unwrap();
        let second = SlackReplyKey::load_or_create(dir).await.unwrap();
        assert_eq!(second.open(&handle, now).unwrap(), destination());
        let mode = std::fs::metadata(dir.join(KEY_FILE))
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600);
        std::fs::write(dir.join(KEY_FILE), b"short").unwrap();
        assert!(matches!(
            SlackReplyKey::load_or_create(dir).await.unwrap_err().kind,
            SlackReplyHandleErrorKind::Key { .. }
        ));
    }

    #[tokio::test]
    async fn a_write_a_crash_interrupted_never_becomes_the_key() {
        use std::os::unix::fs::PermissionsExt;
        let temp = tempfile::TempDir::new().unwrap();
        let dir = Utf8Path::from_path(temp.path()).unwrap();
        let interrupted = dir.join(format!("{KEY_FILE}.{}.tmp", std::process::id()));
        std::fs::write(&interrupted, b"short").unwrap();
        SlackReplyKey::load_or_create(dir).await.unwrap();
        assert_eq!(std::fs::read(dir.join(KEY_FILE)).unwrap().len(), KEY_BYTES);
        assert_eq!(
            std::fs::metadata(dir.join(KEY_FILE))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
        assert!(!interrupted.exists());
    }
}
