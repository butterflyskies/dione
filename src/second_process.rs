//! Notices that another Dione process already runs with this bot token (#46).
//!
//! Every process holds a shared lock on a file named for a hash of its token.
//! The file is under `HOME`, not the state directory, so that seats with
//! separate state directories still meet. Nothing is written to it, no process
//! is signalled, and neither the token nor its hash is logged.

use crate::private_dir::{Legacy, PrivateDir, StorageError};
use fs2::FileExt;
use sha2::{Digest, Sha256};
use std::{fs::File, io, path::Path, time::Duration};

/// What the seat and the log are told.
pub(crate) const WARNING: &str = "Another Dione process on this machine was already running with this \
     bot token when this one started. While both run, both can answer the same message, and a button click \
     counts for whichever answers it first, so this session may not get it. Tell the user: end the session \
     that runs the other one, or give each seat its own token. Dione has not stopped anything.";

const DIRECTORY: &str = ".dione-instances";

/// This process's mark on its token, held until it is dropped.
pub(crate) struct TokenLock {
    held: Option<File>,
    pub(crate) shared_with_another: bool,
}

impl Drop for TokenLock {
    fn drop(&mut self) {
        // A child forked meanwhile may still share the descriptor.
        if let Some(file) = &self.held {
            let _ = FileExt::unlock(file);
        }
    }
}

/// Marks `token` as in use and reports whether another process had. A failure
/// only warns: Dione starts without the check.
pub(crate) fn join(home: Option<&Path>, token: &str) -> TokenLock {
    let joined = match home {
        Some(home) => try_join(home, token).map_err(|error| format!("{:?}", error.kind)),
        None => Err("HOME is not set".to_owned()),
    };
    joined.unwrap_or_else(|error| {
        tracing::warn!(%error, "cannot check for a second Dione process with this bot token");
        TokenLock {
            held: None,
            shared_with_another: false,
        }
    })
}

fn try_join(home: &Path, token: &str) -> Result<TokenLock, StorageError> {
    // `PrivateDir` refuses a path that goes through a symlink.
    let home = std::fs::canonicalize(home)?;
    let directory = PrivateDir::open(&home)?.owned_child(DIRECTORY)?;
    let name = format!(
        "{:x}.lock",
        Sha256::new()
            .chain_update(b"dione bot token\0")
            .chain_update(token)
            .finalize()
    );
    let file = directory.open_file(&name, libc::O_RDWR | libc::O_CREAT, Legacy::Refuse)?;
    let shared_with_another = match FileExt::try_lock_exclusive(&file) {
        Ok(()) => false,
        Err(error) if error.kind() == io::ErrorKind::WouldBlock => true,
        Err(error) => return Err(error.into()),
    };
    // Keeps a shared lock, so that a later process finds this one even after
    // the others exit. A process that is starting holds the exclusive lock only
    // for a moment.
    let mut attempts = 0;
    while let Err(error) = FileExt::try_lock_shared(&file) {
        attempts += 1;
        if error.kind() != io::ErrorKind::WouldBlock || attempts == 50 {
            return Err(error.into());
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    Ok(TokenLock {
        held: Some(file),
        shared_with_another,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_second_process_with_the_same_token_is_noticed_and_other_tokens_are_not() {
        let home = tempfile::TempDir::new().unwrap();
        let join = |token| join(Some(home.path()), token);

        let first = join("token-a");
        assert!(!first.shared_with_another);
        let other = join("token-b");
        assert!(!other.shared_with_another);
        let second = join("token-a");
        assert!(second.shared_with_another);

        // The later process still counts once the first has gone.
        drop(first);
        assert!(join("token-a").shared_with_another);
        drop(second);
        assert!(!join("token-a").shared_with_another);

        for entry in std::fs::read_dir(home.path().join(DIRECTORY)).unwrap() {
            let entry = entry.unwrap();
            assert_eq!(entry.metadata().unwrap().len(), 0);
            assert!(!entry.file_name().to_string_lossy().contains("token"));
        }
    }

    #[test]
    fn a_home_reached_through_a_symlink_is_still_checked() {
        let home = tempfile::TempDir::new().unwrap();
        let links = tempfile::TempDir::new().unwrap();
        let link = links.path().join("home");
        std::os::unix::fs::symlink(home.path(), &link).unwrap();
        let first = join(Some(home.path()), "token-a");
        assert!(!first.shared_with_another);
        assert!(join(Some(&link), "token-a").shared_with_another);
    }

    #[test]
    fn an_unusable_home_only_skips_the_check() {
        let home = tempfile::TempDir::new().unwrap();
        for home in [None, Some(home.path().join("missing").as_path())] {
            let lock = join(home, "token-a");
            assert!(!lock.shared_with_another);
        }
    }
}
