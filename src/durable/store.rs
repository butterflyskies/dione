//! Synchronous persistence owned by the queue's blocking operation.

use super::{EndpointId, QueueCodec, QueueError, QueueErrorKind, QueueOptions, QueueSnapshot};
#[cfg(test)]
pub(crate) use crate::private_dir::PersistFailure;
use crate::private_dir::{Legacy, OwnerLock, PrivateDir, StorageError, StorageErrorKind};
use camino::{Utf8Path, Utf8PathBuf};
use std::{
    fs::{self, File},
    hash::Hash,
    io::Read,
    sync::Arc,
};

pub(super) struct DurableStore<P, K> {
    pub(super) state: QueueSnapshot<P, K>,
    pub(super) options: QueueOptions<K>,
    /// Whether this process has bound an endpoint. The saved one may be an
    /// earlier process's.
    pub(super) bound: bool,
    /// What this process was started to bind, while that isn't saved.
    pub(super) startup: Option<EndpointId>,
    codec: Arc<dyn QueueCodec<Payload = P, Key = K>>,
    path: Utf8PathBuf,
    temporary_name: String,
    pub(super) directory: PrivateDir,
    _lock_file: OwnerLock,
}

impl<P: Clone, K: Clone + Eq + Hash> DurableStore<P, K> {
    pub(super) fn load(
        directory: &Utf8Path,
        codec: Arc<dyn QueueCodec<Payload = P, Key = K>>,
        options: QueueOptions<K>,
    ) -> Result<Self, QueueError> {
        let valid_name = |name: &str| {
            !name.contains(['/', '\\', ':'])
                && Utf8Path::new(name).file_name() == Some(name)
                && Utf8Path::new(name).components().count() == 1
        };
        let temporary_name = format!("{}.tmp", options.file_name);
        if !valid_name(options.file_name)
            || !valid_name(options.lock_name)
            || options.file_name == options.lock_name
            || options.lock_name == temporary_name
        {
            return Err(QueueError::at(
                "validate durable storage layout",
                directory,
                QueueErrorKind::InvalidStorageLayout,
            ));
        }
        fs::create_dir_all(directory).map_err(|source| {
            QueueError::at(
                "create durable directory",
                directory,
                QueueErrorKind::Io(source),
            )
        })?;
        let lock_path = directory.join(options.lock_name);
        let mut private = PrivateDir::open(directory.as_std_path())
            .map_err(|error| io_error("open durable directory", directory, error))?;
        // A legacy 0644 lock inside a 0700 directory is admitted here and
        // restricted only after every other startup entry passes its check.
        let lock_file =
            private
                .lock(options.lock_name, Legacy::Admit)
                .map_err(|error| match error.kind {
                    StorageErrorKind::Locked => QueueError::at(
                        "acquire durable lock",
                        &lock_path,
                        QueueErrorKind::Locked(error.into_io()),
                    ),
                    _ => io_error("open durable lock", &lock_path, error),
                })?;
        let path = directory.join(options.file_name);
        let snapshot_bytes =
            read_startup_snapshot(&private, &lock_file, options.file_name, &temporary_name)
                .map_err(|error| io_error("read durable snapshot", &path, error))?;
        let state = match snapshot_bytes {
            Some(bytes) => {
                private.mark_sync_pending();
                codec.decode(&bytes).map_err(|source| {
                    QueueError::at(
                        "decode durable snapshot",
                        &path,
                        QueueErrorKind::Codec(source),
                    )
                })?
            }
            None => QueueSnapshot::default(),
        };
        super::engine::validate_snapshot(&state, &options).map_err(|mut error| {
            error.operation = "validate durable snapshot";
            error.path = Some(path.clone());
            error
        })?;
        Ok(Self {
            state,
            options,
            bound: false,
            startup: None,
            codec,
            path,
            temporary_name,
            directory: private,
            _lock_file: lock_file,
        })
    }

    pub(super) fn transaction<T>(
        &mut self,
        mutate: impl FnOnce(&mut QueueSnapshot<P, K>, &QueueOptions<K>) -> Result<T, QueueError>,
    ) -> Result<T, QueueError> {
        self.sync_prior()?;
        let previous = self.state.clone();
        let result = match mutate(&mut self.state, &self.options) {
            Ok(result) => result,
            Err(error) => {
                self.state = previous;
                return Err(error);
            }
        };
        match self.persist() {
            Ok(()) => Ok(result),
            Err(error) => {
                if !matches!(&error.kind, QueueErrorKind::DurabilityUncertain(_)) {
                    self.state = previous;
                }
                Err(error)
            }
        }
    }

    /// Binds `endpoint` for this process. A commit that may not be durable
    /// stays in place, so it counts.
    pub(super) fn bind(&mut self, endpoint: Option<EndpointId>) -> Result<(), QueueError> {
        let result = self.transaction(|state, _| {
            state.endpoint = endpoint;
            Ok(())
        });
        self.bound |= match &result {
            Ok(()) => true,
            Err(error) => matches!(error.kind, QueueErrorKind::DurabilityUncertain(_)),
        };
        result
    }

    pub(super) fn sync_prior(&mut self) -> Result<(), QueueError> {
        self.directory.sync_pending().map_err(|error| {
            QueueError::at(
                "sync prior durable commit",
                &self.path,
                QueueErrorKind::PriorSync(error.into_io()),
            )
        })
    }

    fn persist(&mut self) -> Result<(), QueueError> {
        let bytes = self.codec.encode(&self.state).map_err(|source| {
            QueueError::at(
                "encode durable snapshot",
                &self.path,
                QueueErrorKind::Codec(source),
            )
        })?;
        // The fixed temporary is reused. It is checked before it is truncated,
        // so a stale unsafe inode is refused untouched.
        let temporary = self
            .directory
            .open_file(
                &self.temporary_name,
                libc::O_WRONLY | libc::O_CREAT,
                Legacy::Refuse,
            )
            .and_then(|file| {
                file.set_len(0)?;
                Ok(file)
            })
            .map_err(|error| {
                let temporary_path = self.path.with_file_name(&self.temporary_name);
                io_error("write durable temporary file", &temporary_path, error)
            })?;
        self.directory
            .commit(
                temporary,
                &self.temporary_name,
                self.options.file_name,
                &bytes,
            )
            .map_err(|error| match error.kind {
                StorageErrorKind::VisibleDurabilityUncertain => QueueError::at(
                    "sync visible durable commit",
                    &self.path,
                    QueueErrorKind::DurabilityUncertain(error.into_io()),
                ),
                _ => io_error("publish durable snapshot", &self.path, error),
            })
    }

    #[cfg(test)]
    pub(super) fn test_state(&self) -> (QueueSnapshot<P, K>, bool, usize) {
        (
            self.state.clone(),
            self.directory.is_sync_pending(),
            self.directory.sync_attempts,
        )
    }
}

fn io_error(operation: &'static str, path: &Utf8Path, error: StorageError) -> QueueError {
    QueueError::at(operation, path, QueueErrorKind::Io(error.into_io()))
}

/// Reads the snapshot once the lock is held. A temporary left by an earlier
/// writer is never a source of committed bytes. Every existing entry passes its
/// check before any legacy 0644 entry is restricted to 0600.
fn read_startup_snapshot(
    directory: &PrivateDir,
    lock: &File,
    snapshot_name: &str,
    temporary_name: &str,
) -> Result<Option<Vec<u8>>, StorageError> {
    let mut snapshot = directory.existing(snapshot_name, Legacy::Admit)?;
    let temporary = directory.existing(temporary_name, Legacy::Admit)?;
    let entries: Vec<&File> = std::iter::once(lock)
        .chain(snapshot.as_ref())
        .chain(temporary.as_ref())
        .collect();
    if directory.tighten_legacy(&entries)? {
        tracing::info!("restricted legacy durable file permissions inside private state directory");
    }
    let Some(file) = snapshot.as_mut() else {
        return Ok(None);
    };
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)?;
    Ok(Some(bytes))
}

#[cfg(test)]
#[path = "store_tests.rs"]
mod tests;
