//! Rook's recipient store: one owned 0700 directory per recipient that holds a
//! single snapshot, kept through the shared private-directory module.

#[cfg(test)]
pub(crate) use crate::private_dir::PersistFailure as Failure;
use crate::private_dir::{Legacy, OwnerLock, PrivateDir};
pub use crate::private_dir::{StorageError, StorageErrorKind};
use std::path::Path;

const SNAPSHOT: &str = "snapshot.json";
const TEMPORARY: &str = "snapshot.tmp";
const LOCK: &str = "owner.lock";

pub(crate) struct PrivateStore {
    directory: PrivateDir,
    _lock: OwnerLock,
}

impl PrivateStore {
    pub(crate) fn open(root: &Path, recipient: &str) -> Result<Self, StorageError> {
        if recipient.is_empty()
            || recipient.len() > 128
            || !recipient
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
        {
            return Err(StorageError::new(StorageErrorKind::UnsafeLayout));
        }
        let root = PrivateDir::open(root)?;
        let directory = root.owned_child(recipient)?;
        let lock = directory.lock(LOCK, Legacy::Refuse)?;
        directory.remove_stale(TEMPORARY, Legacy::Refuse)?;
        directory.existing(SNAPSHOT, Legacy::Refuse)?;
        root.sync_now()?;
        let mut store = Self {
            directory,
            _lock: lock,
        };
        store.directory.mark_sync_pending();
        store.sync_pending()?;
        Ok(store)
    }

    pub(crate) fn read(&self, max_bytes: usize) -> Result<Option<Vec<u8>>, StorageError> {
        self.directory.read(SNAPSHOT, Legacy::Refuse, max_bytes)
    }

    pub(crate) fn write(&mut self, bytes: &[u8]) -> Result<(), StorageError> {
        self.directory.sync_pending()?;
        self.directory.existing(SNAPSHOT, Legacy::Refuse)?;
        let temporary = self.directory.create_new(TEMPORARY)?;
        self.directory.commit(temporary, TEMPORARY, SNAPSHOT, bytes)
    }

    pub(crate) fn sync_pending(&mut self) -> Result<(), StorageError> {
        self.directory.sync_pending()
    }

    #[cfg(test)]
    pub(crate) fn fail_at(&mut self, failure: Option<Failure>) {
        self.directory.failure = failure;
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::{Failure, PrivateStore, StorageErrorKind};
    use std::{
        fs,
        os::unix::fs::{PermissionsExt, symlink},
    };
    use tempfile::TempDir;

    fn error_kind<T>(result: Result<T, super::StorageError>) -> StorageErrorKind {
        match result {
            Ok(_) => panic!("expected storage refusal"),
            Err(error) => error.kind,
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn partial_write_failure_preserves_snapshot_and_recovers_after_reopen() {
        const CHILD: &str = "DIONE_ROOK_FSIZE_TEST_CHILD";
        if std::env::var_os(CHILD).is_none() {
            // Reaping also runs during assertion unwinding, so this test never
            // leaves its resource-limited child behind.
            struct ReapChild(std::process::Child);
            impl Drop for ReapChild {
                fn drop(&mut self) {
                    let _ = self.0.kill();
                    let _ = self.0.wait();
                }
            }
            let proof = TempDir::new().unwrap();
            let receipt = proof.path().join("completed");
            let mut child = ReapChild(std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "rook::private_dir::tests::partial_write_failure_preserves_snapshot_and_recovers_after_reopen",
                    "--nocapture",
                    "--test-threads=1",
                ])
                .env(CHILD, "1")
                .env("DIONE_ROOK_FSIZE_TEST_RECEIPT", &receipt)
                // No captured pipes can fill while the parent waits. The receipt
                // proves the exact test ran rather than accepting zero selection.
                .stdout(std::process::Stdio::inherit())
                .stderr(std::process::Stdio::inherit())
                .spawn()
                .unwrap());
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
            let status = loop {
                match child.0.try_wait() {
                    Ok(Some(status)) => break status,
                    Ok(None) if std::time::Instant::now() < deadline => {
                        std::thread::sleep(std::time::Duration::from_millis(10));
                    }
                    Ok(None) => {
                        drop(child);
                        panic!("isolated write-failure test exceeded 30 seconds");
                    }
                    Err(error) => {
                        drop(child);
                        panic!("could not wait for isolated write-failure test: {error}");
                    }
                }
            };
            drop(child);
            assert!(
                status.success(),
                "isolated write-failure test failed: {status}"
            );
            assert_eq!(fs::read(&receipt).unwrap(), b"passed");
            return;
        }

        let root = TempDir::new().unwrap();
        let mut store = PrivateStore::open(root.path(), "recipient").unwrap();
        store.write(b"old").unwrap();
        let mut original = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        // SAFETY: the pointer is writable for one initialized rlimit. This
        // dedicated subprocess isolates process-wide limits from other tests.
        assert_eq!(
            unsafe { libc::getrlimit(libc::RLIMIT_FSIZE, &mut original) },
            0
        );
        assert!(original.rlim_max >= 256);
        // SAFETY: SIG_IGN is a supported signal disposition. Only this child
        // changes SIGXFSZ, letting write report EFBIG instead of killing it.
        let original_signal = unsafe { libc::signal(libc::SIGXFSZ, libc::SIG_IGN) };
        assert_ne!(original_signal, libc::SIG_ERR);
        let limited = libc::rlimit {
            rlim_cur: 256,
            rlim_max: original.rlim_max,
        };
        // SAFETY: limited is a valid rlimit; the hard limit is unchanged.
        assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_FSIZE, &limited) }, 0);

        let bytes = [b'n'; 512];
        let error = store.write(&bytes).unwrap_err();
        assert_eq!(error.kind, StorageErrorKind::BeforeCommit);
        assert_eq!(error.into_io().raw_os_error(), Some(libc::EFBIG));
        assert!(!root.path().join("recipient/snapshot.tmp").exists());
        assert_eq!(store.read(512).unwrap(), Some(b"old".to_vec()));
        drop(store);
        let mut store = PrivateStore::open(root.path(), "recipient").unwrap();
        assert_eq!(store.read(512).unwrap(), Some(b"old".to_vec()));

        // SAFETY: restore the exact limit and signal disposition captured in
        // this child. A panic above exits the child without affecting its parent.
        assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_FSIZE, &original) }, 0);
        // SAFETY: original_signal was returned by the successful signal call.
        assert_ne!(
            unsafe { libc::signal(libc::SIGXFSZ, original_signal) },
            libc::SIG_ERR
        );
        store.write(&bytes).unwrap();
        drop(store);
        let store = PrivateStore::open(root.path(), "recipient").unwrap();
        assert_eq!(store.read(512).unwrap(), Some(bytes.to_vec()));
        fs::write(
            std::env::var_os("DIONE_ROOK_FSIZE_TEST_RECEIPT").unwrap(),
            b"passed",
        )
        .unwrap();
    }

    #[test]
    fn snapshot_roundtrip_restart_and_bounded_read() {
        let root = TempDir::new().unwrap();
        let mut store = PrivateStore::open(root.path(), "recipient").unwrap();
        assert_eq!(store.read(4).unwrap(), None);
        store.write(b"data").unwrap();
        assert_eq!(store.read(4).unwrap(), Some(b"data".to_vec()));
        assert_eq!(error_kind(store.read(3)), StorageErrorKind::TooLarge);
        drop(store);
        let store = PrivateStore::open(root.path(), "recipient").unwrap();
        assert_eq!(store.read(4).unwrap(), Some(b"data".to_vec()));
    }

    #[test]
    fn recipient_lock_lasts_until_owner_drop() {
        let root = TempDir::new().unwrap();
        let store = PrivateStore::open(root.path(), "recipient").unwrap();
        assert_eq!(
            error_kind(PrivateStore::open(root.path(), "recipient")),
            StorageErrorKind::Locked
        );
        drop(store);
        PrivateStore::open(root.path(), "recipient").unwrap();
    }

    #[test]
    fn rejects_wrong_modes_symlinks_and_hardlinks() {
        let root = TempDir::new().unwrap();
        let mut store = PrivateStore::open(root.path(), "recipient").unwrap();
        store.write(b"original").unwrap();
        drop(store);
        let snapshot = root.path().join("recipient/snapshot.json");
        fs::set_permissions(&snapshot, fs::Permissions::from_mode(0o644)).unwrap();
        assert_eq!(
            error_kind(PrivateStore::open(root.path(), "recipient")),
            StorageErrorKind::UnsafeLayout
        );
        fs::set_permissions(&snapshot, fs::Permissions::from_mode(0o600)).unwrap();
        fs::hard_link(&snapshot, root.path().join("alias")).unwrap();
        assert_eq!(
            error_kind(PrivateStore::open(root.path(), "recipient")),
            StorageErrorKind::UnsafeLayout
        );
        fs::remove_file(root.path().join("alias")).unwrap();
        fs::rename(&snapshot, root.path().join("original")).unwrap();
        symlink(root.path().join("original"), &snapshot).unwrap();
        assert_eq!(
            error_kind(PrivateStore::open(root.path(), "recipient")),
            StorageErrorKind::UnsafeLayout
        );
        fs::remove_file(&snapshot).unwrap();
        fs::set_permissions(
            root.path().join("recipient"),
            fs::Permissions::from_mode(0o755),
        )
        .unwrap();
        assert_eq!(
            error_kind(PrivateStore::open(root.path(), "recipient")),
            StorageErrorKind::UnsafeLayout
        );
    }

    #[test]
    fn rejects_directory_symlinks_and_replaceable_ancestors() {
        let root = TempDir::new().unwrap();
        let real = root.path().join("real");
        fs::create_dir(&real).unwrap();
        symlink(&real, root.path().join("alias")).unwrap();
        assert_eq!(
            error_kind(PrivateStore::open(&root.path().join("alias"), "recipient")),
            StorageErrorKind::UnsafeLayout
        );
        fs::set_permissions(&real, fs::Permissions::from_mode(0o777)).unwrap();
        assert_eq!(
            error_kind(PrivateStore::open(&real, "recipient")),
            StorageErrorKind::UnsafeLayout
        );
    }

    #[test]
    fn pinned_directory_does_not_follow_replaced_path() {
        let root = TempDir::new().unwrap();
        let mut store = PrivateStore::open(root.path(), "recipient").unwrap();
        fs::rename(root.path().join("recipient"), root.path().join("moved")).unwrap();
        fs::create_dir(root.path().join("recipient")).unwrap();
        store.write(b"pinned").unwrap();
        assert_eq!(
            fs::read(root.path().join("moved/snapshot.json")).unwrap(),
            b"pinned"
        );
        assert!(!root.path().join("recipient/snapshot.json").exists());
    }

    #[test]
    fn failure_before_rename_retains_previous_snapshot() {
        let root = TempDir::new().unwrap();
        let mut store = PrivateStore::open(root.path(), "recipient").unwrap();
        store.write(b"old").unwrap();
        store.fail_at(Some(Failure::BeforeRename));
        assert_eq!(
            error_kind(store.write(b"new")),
            StorageErrorKind::BeforeCommit
        );
        assert_eq!(store.read(3).unwrap(), Some(b"old".to_vec()));
        drop(store);
        let store = PrivateStore::open(root.path(), "recipient").unwrap();
        assert_eq!(store.read(3).unwrap(), Some(b"old".to_vec()));
    }

    #[test]
    fn failure_after_rename_is_visible_and_blocks_later_writes() {
        let root = TempDir::new().unwrap();
        let mut store = PrivateStore::open(root.path(), "recipient").unwrap();
        store.write(b"old").unwrap();
        store.fail_at(Some(Failure::AfterRename));
        assert_eq!(
            error_kind(store.write(b"new")),
            StorageErrorKind::VisibleDurabilityUncertain
        );
        assert_eq!(store.read(3).unwrap(), Some(b"new".to_vec()));
        assert_eq!(
            error_kind(store.write(b"bad")),
            StorageErrorKind::VisibleDurabilityUncertain
        );
        drop(store);
        let mut store = PrivateStore::open(root.path(), "recipient").unwrap();
        assert_eq!(store.read(3).unwrap(), Some(b"new".to_vec()));
        store.write(b"next").unwrap();
    }

    #[test]
    fn stale_private_temporary_is_removed_after_lock() {
        let root = TempDir::new().unwrap();
        let store = PrivateStore::open(root.path(), "recipient").unwrap();
        drop(store);
        let temporary = root.path().join("recipient/snapshot.tmp");
        fs::write(&temporary, b"partial").unwrap();
        fs::set_permissions(&temporary, fs::Permissions::from_mode(0o600)).unwrap();
        let mut store = PrivateStore::open(root.path(), "recipient").unwrap();
        assert!(!temporary.exists());
        assert_eq!(store.read(20).unwrap(), None);
        store.write(b"complete").unwrap();
    }

    #[test]
    fn stale_temporary_symlink_is_refused_without_touching_target() {
        let root = TempDir::new().unwrap();
        drop(PrivateStore::open(root.path(), "recipient").unwrap());
        let target = root.path().join("outside");
        fs::write(&target, b"untouched").unwrap();
        symlink(&target, root.path().join("recipient/snapshot.tmp")).unwrap();
        assert_eq!(
            error_kind(PrivateStore::open(root.path(), "recipient")),
            StorageErrorKind::UnsafeLayout
        );
        assert_eq!(fs::read(target).unwrap(), b"untouched");
    }
}
