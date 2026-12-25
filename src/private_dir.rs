//! Owner-private storage directories.
//!
//! A store opens its directory by walking from `/` without following
//! symlinks, takes an owner lock, and then reads, writes and renames its files
//! only through the pinned directory descriptor, so a renamed or substituted
//! path cannot redirect a later operation. A replacement is atomic. After a
//! visible rename whose directory sync failed, the next mutation is refused
//! until that sync succeeds.

use std::{io, path::Path};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
/// Private-storage failure classification, including whether replacement became visible.
pub enum StorageErrorKind {
    /// Snapshot replacement failed before rename; the previous snapshot remains authoritative.
    BeforeCommit,
    /// Replacement is visible, but directory synchronization must succeed before granting authority.
    VisibleDurabilityUncertain,
    /// Another owner holds the store's process lock.
    Locked,
    /// Ownership, permissions, links, or object types violate private-storage requirements.
    UnsafeLayout,
    /// This platform cannot provide the required descriptor-relative storage guarantees.
    Unsupported,
    /// The file exceeds the caller's bounded read limit.
    TooLarge,
    /// An underlying filesystem operation failed outside snapshot replacement.
    Io,
}

#[derive(Debug, thiserror::Error)]
#[error("Rook private storage failed: {kind:?}")]
/// Storage refusal with a typed classification and optional underlying I/O cause.
pub struct StorageError {
    /// Classification used to distinguish refusal from visible durability uncertainty.
    pub kind: StorageErrorKind,
    #[source]
    source: Option<io::Error>,
}

impl StorageError {
    pub(crate) fn new(kind: StorageErrorKind) -> Self {
        Self { kind, source: None }
    }

    fn io(kind: StorageErrorKind, source: io::Error) -> Self {
        Self {
            kind,
            source: Some(source),
        }
    }

    /// The filesystem cause, or a permission refusal for a check that has none.
    pub(crate) fn into_io(self) -> io::Error {
        let kind = self.kind;
        self.source.unwrap_or_else(|| {
            io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!("private storage refused: {kind:?}"),
            )
        })
    }
}

impl From<io::Error> for StorageError {
    fn from(source: io::Error) -> Self {
        Self::io(StorageErrorKind::Io, source)
    }
}

/// How a store treats an existing 0644 file inside its owned 0700 directory.
/// Outside such a directory a 0644 file is always refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Legacy {
    /// Refuse it like any other unsafe file.
    Refuse,
    /// Restrict it to 0600 before use.
    Tighten,
    /// Admit it unchanged; the caller restricts it with `tighten_legacy`.
    Admit,
}

/// Test seam: the replacement stage at which a store's next commit fails.
/// An `AfterRename` failure also fails every directory sync while it is set.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PersistFailure {
    BeforeWrite,
    BeforeRename,
    AfterRename,
}

#[cfg(not(unix))]
pub(crate) struct PrivateDir;

#[cfg(not(unix))]
impl PrivateDir {
    /// This platform cannot provide descriptor-relative storage guarantees.
    pub(crate) fn open(_root: &Path) -> Result<Self, StorageError> {
        Err(StorageError::new(StorageErrorKind::Unsupported))
    }
}

#[cfg(unix)]
pub(crate) use unix::{OwnerLock, PrivateDir};

#[cfg(unix)]
mod unix {
    use super::{Legacy, Path, PersistFailure, StorageError, StorageErrorKind};
    use fs2::FileExt;
    use std::{
        ffi::{CStr, CString},
        fs::{File, Metadata, Permissions},
        io::{self, Read, Write},
        ops::Deref,
        os::{
            fd::{AsRawFd, FromRawFd},
            unix::{
                ffi::OsStrExt,
                fs::{MetadataExt, PermissionsExt},
            },
        },
        path::Component,
    };

    /// A store's held owner lock, released when this is dropped.
    ///
    /// A `flock` belongs to the open file description, and a child forked
    /// by any thread of this process shares that description until its
    /// `exec` closes it. Closing our descriptor alone would leave the lock
    /// held for as long as such a child takes to reach `exec`, so the drop
    /// unlocks the description first.
    pub(crate) struct OwnerLock(File);

    impl Deref for OwnerLock {
        type Target = File;

        fn deref(&self) -> &File {
            &self.0
        }
    }

    impl Drop for OwnerLock {
        fn drop(&mut self) {
            // The descriptor closes next whatever this returns.
            let _ = FileExt::unlock(&self.0);
        }
    }

    /// An open directory that every child operation goes through.
    pub(crate) struct PrivateDir {
        directory: File,
        sync_pending: bool,
        #[cfg(test)]
        pub(crate) failure: Option<PersistFailure>,
        #[cfg(test)]
        pub(crate) sync_attempts: usize,
    }

    impl PrivateDir {
        /// Walks `root` from `/` one component at a time. Refuses a symlink and
        /// a component that another user could replace.
        pub(crate) fn open(root: &Path) -> Result<Self, StorageError> {
            Ok(Self::pinned(open_root(root)?))
        }

        fn pinned(directory: File) -> Self {
            Self {
                directory,
                sync_pending: false,
                #[cfg(test)]
                failure: None,
                #[cfg(test)]
                sync_attempts: 0,
            }
        }

        /// Creates the child directory `name` at 0700 when absent, and admits it
        /// only when the effective user owns it at exactly 0700.
        pub(crate) fn owned_child(&self, name: &str) -> Result<Self, StorageError> {
            let name = child_name(name)?;
            // SAFETY: the directory is live and name is NUL terminated.
            let created =
                unsafe { libc::mkdirat(self.directory.as_raw_fd(), name.as_ptr(), 0o700) };
            if created != 0 {
                let error = io::Error::last_os_error();
                if error.kind() != io::ErrorKind::AlreadyExists {
                    return Err(error.into());
                }
            }
            let directory = open_at(
                &self.directory,
                &name,
                libc::O_RDONLY | libc::O_DIRECTORY,
                0,
            )?;
            if !owned_private(&directory.metadata()?) {
                return Err(StorageError::new(StorageErrorKind::UnsafeLayout));
            }
            Ok(Self::pinned(directory))
        }

        /// Whether the effective user owns this directory at exactly 0700.
        pub(crate) fn is_private(&self) -> Result<bool, StorageError> {
            Ok(owned_private(&self.directory.metadata()?))
        }

        /// Whether the effective user owns this directory and is the only one
        /// who can write to it. `open` also admits a root-owned or a sticky
        /// shared directory.
        pub(crate) fn is_exclusive(&self) -> Result<bool, StorageError> {
            let metadata = self.directory.metadata()?;
            Ok(metadata.uid() == effective_uid() && metadata.mode() & 0o022 == 0)
        }

        /// Opens or creates the lock file `name` and takes its exclusive lock.
        pub(crate) fn lock(&self, name: &str, legacy: Legacy) -> Result<OwnerLock, StorageError> {
            let lock = self.open_file(name, libc::O_RDWR | libc::O_CREAT, legacy)?;
            lock.try_lock_exclusive().map_err(|error| {
                let kind = if error.kind() == io::ErrorKind::WouldBlock {
                    StorageErrorKind::Locked
                } else {
                    StorageErrorKind::Io
                };
                StorageError::io(kind, error)
            })?;
            Ok(OwnerLock(lock))
        }

        /// Opens `name` with `flags`, creating it at 0600 under `O_CREAT`, and
        /// refuses the handle unless it is a private regular file.
        pub(crate) fn open_file(
            &self,
            name: &str,
            flags: i32,
            legacy: Legacy,
        ) -> Result<File, StorageError> {
            let file = open_at(&self.directory, &child_name(name)?, flags, 0o600)?;
            self.check(&file, legacy)?;
            Ok(file)
        }

        /// Opens an existing private file for reading, or `None` when absent.
        pub(crate) fn existing(
            &self,
            name: &str,
            legacy: Legacy,
        ) -> Result<Option<File>, StorageError> {
            match self.open_file(name, libc::O_RDONLY, legacy) {
                Ok(file) => Ok(Some(file)),
                Err(error)
                    if error
                        .source
                        .as_ref()
                        .is_some_and(|source| source.kind() == io::ErrorKind::NotFound) =>
                {
                    Ok(None)
                }
                Err(error) => Err(error),
            }
        }

        /// Reads an existing private file of at most `max_bytes`.
        pub(crate) fn read(
            &self,
            name: &str,
            legacy: Legacy,
            max_bytes: usize,
        ) -> Result<Option<Vec<u8>>, StorageError> {
            let Some(file) = self.existing(name, legacy)? else {
                return Ok(None);
            };
            let limit = u64::try_from(max_bytes)
                .unwrap_or(u64::MAX)
                .saturating_add(1);
            let mut bytes = Vec::new();
            file.take(limit).read_to_end(&mut bytes)?;
            if bytes.len() > max_bytes {
                return Err(StorageError::new(StorageErrorKind::TooLarge));
            }
            Ok(Some(bytes))
        }

        /// Creates `name` as a new private file; an existing entry is refused.
        pub(crate) fn create_new(&self, name: &str) -> Result<File, StorageError> {
            self.open_file(
                name,
                libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL,
                Legacy::Refuse,
            )
        }

        /// Removes a stale private file. An unsafe one is refused untouched.
        pub(crate) fn remove_stale(&self, name: &str, legacy: Legacy) -> Result<(), StorageError> {
            if let Some(stale) = self.existing(name, legacy)? {
                drop(stale);
                self.unlink(name)?;
            }
            Ok(())
        }

        pub(crate) fn unlink(&self, name: &str) -> Result<(), StorageError> {
            unlink_at(&self.directory, &child_name(name)?).map_err(StorageError::from)
        }

        /// Hard-links `existing` to `new`. Never replaces an existing `new`:
        /// returns `false` when `new` is already present.
        pub(crate) fn link(&self, existing: &str, new: &str) -> Result<bool, StorageError> {
            let (existing, new) = (child_name(existing)?, child_name(new)?);
            let fd = self.directory.as_raw_fd();
            // SAFETY: the directory is live and both names are NUL terminated.
            if unsafe { libc::linkat(fd, existing.as_ptr(), fd, new.as_ptr(), 0) } != 0 {
                let error = io::Error::last_os_error();
                if error.kind() == io::ErrorKind::AlreadyExists {
                    return Ok(false);
                }
                return Err(error.into());
            }
            Ok(true)
        }

        /// Writes and syncs `bytes` into the open `temporary`, renames it over
        /// `target` and syncs the directory. A failure before the rename removes
        /// the temporary and leaves `target` as it was. A failed directory sync
        /// leaves the replacement visible and the sync pending.
        pub(crate) fn commit(
            &mut self,
            mut temporary: File,
            temporary_name: &str,
            target: &str,
            bytes: &[u8],
        ) -> Result<(), StorageError> {
            let (temporary_name, target) = (child_name(temporary_name)?, child_name(target)?);
            let published = self
                .injected(PersistFailure::BeforeWrite)
                .and_then(|()| temporary.write_all(bytes))
                .and_then(|()| temporary.sync_all())
                .and_then(|()| self.injected(PersistFailure::BeforeRename))
                .and_then(|()| rename_at(&self.directory, &temporary_name, &target));
            drop(temporary);
            if let Err(error) = published {
                unlink_at(&self.directory, &temporary_name)?;
                return Err(StorageError::io(StorageErrorKind::BeforeCommit, error));
            }
            self.sync_pending = true;
            self.sync_pending()
        }

        /// Marks a directory sync as owed, as after finding a snapshot at open.
        pub(crate) fn mark_sync_pending(&mut self) {
            self.sync_pending = true;
        }

        /// The barrier: retries an owed directory sync and fails while it fails.
        pub(crate) fn sync_pending(&mut self) -> Result<(), StorageError> {
            if !self.sync_pending {
                return Ok(());
            }
            #[cfg(test)]
            {
                self.sync_attempts += 1;
            }
            self.injected(PersistFailure::AfterRename)
                .and_then(|()| self.directory.sync_all())
                .map_err(|error| {
                    StorageError::io(StorageErrorKind::VisibleDurabilityUncertain, error)
                })?;
            self.sync_pending = false;
            Ok(())
        }

        /// Syncs the directory now, outside the barrier, for a store that syncs
        /// on every call. The `AfterRename` seam fails it too.
        pub(crate) fn sync_now(&self) -> Result<(), StorageError> {
            self.injected(PersistFailure::AfterRename)
                .and_then(|()| self.directory.sync_all())
                .map_err(StorageError::from)
        }

        #[cfg(test)]
        pub(crate) fn is_sync_pending(&self) -> bool {
            self.sync_pending
        }

        /// Restricts each admitted 0644 file to 0600, so the caller can check
        /// every entry before changing any. Reports whether any changed.
        pub(crate) fn tighten_legacy(&self, files: &[&File]) -> Result<bool, StorageError> {
            let mut tightened = false;
            for file in files {
                if file.metadata()?.mode() & 0o7777 == 0o644 {
                    if !self.is_private()? {
                        return Err(StorageError::new(StorageErrorKind::UnsafeLayout));
                    }
                    tighten(file)?;
                    tightened = true;
                }
            }
            Ok(tightened)
        }

        fn check(&self, file: &File, legacy: Legacy) -> Result<(), StorageError> {
            let metadata = file.metadata()?;
            let mode = metadata.mode() & 0o7777;
            let legacy_file = mode == 0o644 && legacy != Legacy::Refuse && self.is_private()?;
            if !metadata.is_file()
                || metadata.uid() != effective_uid()
                || metadata.nlink() != 1
                || !(mode == 0o600 || legacy_file)
            {
                return Err(StorageError::new(StorageErrorKind::UnsafeLayout));
            }
            if legacy_file && legacy == Legacy::Tighten {
                tighten(file)?;
                tracing::info!(
                    "restricted a legacy store file to 0600 inside its private directory"
                );
            }
            Ok(())
        }

        #[cfg(test)]
        fn injected(&self, stage: PersistFailure) -> io::Result<()> {
            if self.failure == Some(stage) {
                return Err(io::Error::other(format!("injected {stage:?} failure")));
            }
            Ok(())
        }

        #[cfg(not(test))]
        fn injected(&self, _stage: PersistFailure) -> io::Result<()> {
            Ok(())
        }
    }

    fn tighten(file: &File) -> Result<(), StorageError> {
        file.set_permissions(Permissions::from_mode(0o600))
            .and_then(|()| file.sync_all())?;
        let metadata = file.metadata()?;
        if metadata.mode() & 0o7777 != 0o600 {
            return Err(StorageError::new(StorageErrorKind::UnsafeLayout));
        }
        Ok(())
    }

    /// `S_ISVTX` as the `u32` that `Metadata::mode` returns on every platform;
    /// `libc` types it as `mode_t`, which is 16 bits on macOS.
    const STICKY_BIT: u32 = 0o1000;

    fn effective_uid() -> u32 {
        // SAFETY: geteuid has no arguments or memory preconditions.
        unsafe { libc::geteuid() }
    }

    fn owned_private(metadata: &Metadata) -> bool {
        metadata.is_dir() && metadata.uid() == effective_uid() && metadata.mode() & 0o7777 == 0o700
    }

    /// One directory entry name: no separator, and not `.` or `..`.
    fn child_name(name: &str) -> Result<CString, StorageError> {
        if name.is_empty() || name == "." || name == ".." || name.contains('/') {
            return Err(StorageError::new(StorageErrorKind::UnsafeLayout));
        }
        CString::new(name).map_err(|_| StorageError::new(StorageErrorKind::UnsafeLayout))
    }

    /// `mode` is a C `unsigned int` because `openat` takes it as a variadic
    /// argument, and `mode_t` is only 16 bits on macOS.
    fn open_at(
        parent: &File,
        name: &CStr,
        flags: i32,
        mode: libc::c_uint,
    ) -> Result<File, StorageError> {
        // SAFETY: parent is live, name is NUL terminated, and mode is supplied for O_CREAT.
        let descriptor = unsafe {
            libc::openat(
                parent.as_raw_fd(),
                name.as_ptr(),
                flags | libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_NONBLOCK,
                mode,
            )
        };
        if descriptor < 0 {
            let error = io::Error::last_os_error();
            let kind = if matches!(error.raw_os_error(), Some(libc::ELOOP | libc::ENOTDIR)) {
                StorageErrorKind::UnsafeLayout
            } else {
                StorageErrorKind::Io
            };
            return Err(StorageError::io(kind, error));
        }
        // SAFETY: openat returned a new owned descriptor, transferred exactly once.
        Ok(unsafe { File::from_raw_fd(descriptor) })
    }

    fn open_root(root: &Path) -> Result<File, StorageError> {
        let absolute = if root.is_absolute() {
            root.to_owned()
        } else {
            std::env::current_dir()?.join(root)
        };
        let mut directory = File::open("/")?;
        for component in absolute.components() {
            match component {
                Component::RootDir => continue,
                Component::Normal(name) => {
                    let name = CString::new(name.as_bytes())
                        .map_err(|_| StorageError::new(StorageErrorKind::UnsafeLayout))?;
                    directory = open_at(&directory, &name, libc::O_RDONLY | libc::O_DIRECTORY, 0)?;
                    let metadata = directory.metadata()?;
                    let trusted_owner = metadata.uid() == 0 || metadata.uid() == effective_uid();
                    let replaceable =
                        metadata.mode() & 0o022 != 0 && metadata.mode() & STICKY_BIT == 0;
                    if !trusted_owner || replaceable {
                        return Err(StorageError::new(StorageErrorKind::UnsafeLayout));
                    }
                }
                _ => return Err(StorageError::new(StorageErrorKind::UnsafeLayout)),
            }
        }
        Ok(directory)
    }

    fn rename_at(directory: &File, from: &CStr, to: &CStr) -> io::Result<()> {
        let fd = directory.as_raw_fd();
        // SAFETY: the directory is live and both names are NUL terminated.
        if unsafe { libc::renameat(fd, from.as_ptr(), fd, to.as_ptr()) } != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    fn unlink_at(directory: &File, name: &CStr) -> io::Result<()> {
        // SAFETY: the directory is live and name is NUL terminated.
        if unsafe { libc::unlinkat(directory.as_raw_fd(), name.as_ptr(), 0) } != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::{Legacy, PrivateDir, StorageErrorKind};
    use std::{fs, fs::OpenOptions};

    #[test]
    fn a_dropped_owner_lock_is_free_while_a_shared_descriptor_stays_open() {
        let root = tempfile::TempDir::new().unwrap();
        let directory = PrivateDir::open(root.path()).unwrap();
        let held = directory.lock("store.lock", Legacy::Refuse).unwrap();
        // A duplicate shares the open file description, as a descriptor a
        // forked child inherits does until its exec closes it.
        let inherited = held.try_clone().unwrap();
        match directory.lock("store.lock", Legacy::Refuse) {
            Ok(_) => panic!("a second owner took a held lock"),
            Err(error) => assert_eq!(error.kind, StorageErrorKind::Locked),
        }
        drop(held);
        let reopened = directory.lock("store.lock", Legacy::Refuse);
        assert!(
            reopened.is_ok(),
            "the shared descriptor kept a dropped owner's lock"
        );
        drop(inherited);
    }

    #[test]
    fn actual_file_sync_error_does_not_rename_or_sync_the_directory() {
        let root = tempfile::TempDir::new().unwrap();
        let mut directory = PrivateDir::open(root.path()).unwrap();
        fs::write(root.path().join("snapshot"), b"old").unwrap();
        fs::write(root.path().join("replacement"), b"new").unwrap();
        // This device accepts writes but rejects fsync. It tests the commit's
        // syscall boundary, not the private-file admission of the temporary.
        let device = OpenOptions::new().write(true).open("/dev/null").unwrap();
        let error = directory
            .commit(device, "replacement", "snapshot", b"new")
            .unwrap_err();
        assert_eq!(error.kind, StorageErrorKind::BeforeCommit);
        assert_eq!(error.into_io().raw_os_error(), Some(libc::EINVAL));
        assert_eq!(fs::read(root.path().join("snapshot")).unwrap(), b"old");
        assert!(!root.path().join("replacement").exists());
        assert!(!directory.is_sync_pending());
        assert_eq!(directory.sync_attempts, 0);
    }

    #[test]
    fn legacy_file_is_tightened_only_inside_an_owned_private_directory() {
        use std::os::unix::fs::PermissionsExt as _;
        let root = tempfile::TempDir::new().unwrap();
        let parent = PrivateDir::open(root.path()).unwrap();
        let private = parent.owned_child("private").unwrap();
        let file = root.path().join("private/records.json");
        fs::write(&file, b"legacy").unwrap();
        fs::set_permissions(&file, fs::Permissions::from_mode(0o644)).unwrap();
        assert_eq!(
            private
                .read("records.json", Legacy::Refuse, 64)
                .unwrap_err()
                .kind,
            StorageErrorKind::UnsafeLayout
        );
        assert_eq!(
            private.read("records.json", Legacy::Tighten, 64).unwrap(),
            Some(b"legacy".to_vec())
        );
        assert_eq!(
            fs::metadata(&file).unwrap().permissions().mode() & 0o7777,
            0o600
        );

        fs::set_permissions(root.path(), fs::Permissions::from_mode(0o755)).unwrap();
        let shared = PrivateDir::open(root.path()).unwrap();
        let exposed = root.path().join("exposed.json");
        fs::write(&exposed, b"legacy").unwrap();
        fs::set_permissions(&exposed, fs::Permissions::from_mode(0o644)).unwrap();
        assert_eq!(
            shared
                .read("exposed.json", Legacy::Tighten, 64)
                .unwrap_err()
                .kind,
            StorageErrorKind::UnsafeLayout
        );
        assert_eq!(
            fs::metadata(&exposed).unwrap().permissions().mode() & 0o7777,
            0o644
        );
    }
}
