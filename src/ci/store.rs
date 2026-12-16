//! Single-process, private wait records; inbox delivery remains the existing host's job.
use super::model::{CiScope, JobStatus, Pins, Selection, WaitId};
use crate::atomic_snapshot::{self, ReplaceError};
use camino::{Utf8Path, Utf8PathBuf};
use fs2::FileExt;
use serde::{Deserialize, Serialize};
use std::{
    fs::{File, OpenOptions},
    io::{self, Read},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
};
use thiserror::Error;

const MAX_RECORDS: usize = 128;
const MAX_BYTES: u64 = 256 * 1024;
const FILE_NAME: &str = "ci-selected-waits.json";
const TEMP_NAME: &str = "ci-selected-waits.tmp";

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum WaitState {
    Pending,
    Withdrawn,
    Stale,
    AdmissionUnknown,
    Committed,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Wait {
    pub(super) request: WaitId,
    pub(super) pins: Pins,
    pub(super) registered_status: JobStatus,
    pub(super) state: WaitState,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Snapshot {
    version: u32,
    scope: CiScope,
    waits: Vec<Wait>,
}
pub(super) struct Store {
    directory: Utf8PathBuf,
    snapshot: Snapshot,
    _lock: File,
    uncertain: bool,
}
impl Store {
    pub(super) fn load(directory: &Utf8Path, scope: CiScope) -> Result<Self, StoreError> {
        let metadata = std::fs::symlink_metadata(directory)?;
        if !metadata.is_dir() || metadata.uid() != effective_uid() || metadata.mode() & 0o022 != 0 {
            return Err(StoreError {
                kind: StoreErrorKind::UnsafeFile,
            });
        }
        let lock = open_private(&directory.join("ci-selected-waits.lock"), true)?;
        lock.try_lock_exclusive()?;
        match std::fs::symlink_metadata(directory.join(TEMP_NAME)) {
            Ok(_) => {
                return Err(StoreError {
                    kind: StoreErrorKind::Uncertain,
                });
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        let snapshot = match open_private(&directory.join(FILE_NAME), false) {
            Ok(mut file) => {
                if file.metadata()?.len() > MAX_BYTES {
                    return Err(StoreError {
                        kind: StoreErrorKind::Invalid,
                    });
                }
                let mut bytes = Vec::new();
                file.by_ref().take(MAX_BYTES + 1).read_to_end(&mut bytes)?;
                if bytes.len() > usize::try_from(MAX_BYTES).map_err(|_| StoreErrorKind::Invalid)? {
                    return Err(StoreError {
                        kind: StoreErrorKind::Invalid,
                    });
                }
                let snapshot: Snapshot = serde_json::from_slice(&bytes)?;
                if snapshot.version != 1
                    || snapshot.scope != scope
                    || snapshot.waits.len() > MAX_RECORDS
                {
                    return Err(StoreError {
                        kind: StoreErrorKind::Invalid,
                    });
                }
                for (index, wait) in snapshot.waits.iter().enumerate() {
                    if snapshot.waits[..index]
                        .iter()
                        .any(|prior| prior.request == wait.request)
                    {
                        return Err(StoreError {
                            kind: StoreErrorKind::Invalid,
                        });
                    }
                }
                snapshot
            }
            Err(StoreError {
                kind: StoreErrorKind::Io(error),
            }) if error.kind() == io::ErrorKind::NotFound => Snapshot {
                version: 1,
                scope,
                waits: Vec::new(),
            },
            Err(error) => return Err(error),
        };
        Ok(Self {
            directory: directory.into(),
            snapshot,
            _lock: lock,
            uncertain: false,
        })
    }
    pub(super) fn healthy(&self) -> Result<(), StoreError> {
        if self.uncertain {
            Err(StoreError {
                kind: StoreErrorKind::Uncertain,
            })
        } else {
            Ok(())
        }
    }
    pub(super) fn waits(&self) -> &[Wait] {
        &self.snapshot.waits
    }
    pub(super) fn find(&self, request: &WaitId) -> Option<&Wait> {
        self.snapshot
            .waits
            .iter()
            .find(|wait| &wait.request == request)
    }
    pub(super) fn ensure_capacity(&self) -> Result<(), StoreError> {
        if self.snapshot.waits.len() >= MAX_RECORDS {
            return Err(StoreError {
                kind: StoreErrorKind::Full,
            });
        }
        Ok(())
    }
    pub(super) fn add(
        &mut self,
        request: WaitId,
        pins: Pins,
        registered_status: JobStatus,
    ) -> Result<(), StoreError> {
        if self.snapshot.waits.len() >= MAX_RECORDS || self.find(&request).is_some() {
            return Err(StoreError {
                kind: StoreErrorKind::Full,
            });
        }
        let mut next = self.snapshot.clone();
        next.waits.push(Wait {
            request,
            pins,
            registered_status,
            state: WaitState::Pending,
        });
        self.replace(next)
    }
    pub(super) fn set(&mut self, request: &WaitId, state: WaitState) -> Result<(), StoreError> {
        let mut next = self.snapshot.clone();
        let wait = next
            .waits
            .iter_mut()
            .find(|wait| &wait.request == request)
            .ok_or(StoreErrorKind::Invalid)?;
        wait.state = state;
        self.replace(next)
    }
    pub(super) fn same_selection(&self, request: &WaitId, selection: &Selection) -> bool {
        self.find(request)
            .is_some_and(|wait| &wait.pins.selection == selection)
    }
    fn replace(&mut self, next: Snapshot) -> Result<(), StoreError> {
        if self.uncertain {
            return Err(StoreError {
                kind: StoreErrorKind::Uncertain,
            });
        }
        let bytes = serde_json::to_vec(&next)?;
        if bytes.len() > usize::try_from(MAX_BYTES).map_err(|_| StoreErrorKind::Invalid)? {
            return Err(StoreError {
                kind: StoreErrorKind::Invalid,
            });
        }
        let temporary_path = self.directory.join(TEMP_NAME);
        let mut temporary = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&temporary_path)?;
        let result = atomic_snapshot::replace(
            &mut temporary,
            &bytes,
            StoreErrorKind::Io,
            || {
                std::fs::rename(&temporary_path, self.directory.join(FILE_NAME))
                    .map_err(StoreErrorKind::Io)
            },
            || {
                File::open(&self.directory)?
                    .sync_all()
                    .map_err(StoreErrorKind::Io)
            },
        );
        match result {
            Ok(()) => {
                self.snapshot = next;
                Ok(())
            }
            Err(ReplaceError::BeforeCommit(error)) => {
                self.uncertain = true;
                Err(error.into())
            }
            Err(ReplaceError::VisibleDurabilityUncertain(_)) => {
                self.snapshot = next;
                self.uncertain = true;
                Err(StoreError {
                    kind: StoreErrorKind::Uncertain,
                })
            }
        }
    }
}
fn effective_uid() -> u32 {
    // SAFETY: geteuid has no arguments or memory-safety preconditions.
    unsafe { libc::geteuid() }
}
fn open_private(path: &Utf8Path, create: bool) -> Result<File, StoreError> {
    let file = OpenOptions::new()
        .read(true)
        .write(create)
        .create(create)
        .truncate(false)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)?;
    let metadata = file.metadata()?;
    if !metadata.is_file()
        || metadata.uid() != effective_uid()
        || metadata.mode() & 0o077 != 0
        || metadata.nlink() != 1
    {
        return Err(StoreError {
            kind: StoreErrorKind::UnsafeFile,
        });
    }
    Ok(file)
}
#[derive(Debug, Error)]
#[error(transparent)]
/// A typed failure at the CI store boundary.
pub struct StoreError {
    #[from]
    pub kind: StoreErrorKind,
}
impl From<io::Error> for StoreError {
    fn from(source: io::Error) -> Self {
        Self {
            kind: StoreErrorKind::Io(source),
        }
    }
}
impl From<serde_json::Error> for StoreError {
    fn from(source: serde_json::Error) -> Self {
        Self {
            kind: StoreErrorKind::Json(source),
        }
    }
}
#[derive(Debug, Error)]
/// A typed failure at the CI store boundary.
pub enum StoreErrorKind {
    #[error("CI wait storage failed")]
    Io(#[from] io::Error),
    #[error("invalid CI wait storage encoding")]
    Json(#[from] serde_json::Error),
    #[error("unsafe CI wait storage file")]
    UnsafeFile,
    #[error("invalid CI wait snapshot")]
    Invalid,
    #[error("CI wait registry is full or request already exists")]
    Full,
    #[error("CI wait persistence is uncertain; restart requires operator review")]
    Uncertain,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::os::unix::fs::PermissionsExt;
    fn scope() -> CiScope {
        CiScope::from_source("https://forgejo.test/", &["owner".into(), "repo".into()])
    }
    fn root(dir: &tempfile::TempDir) -> Utf8PathBuf {
        Utf8PathBuf::from_path_buf(dir.path().to_owned()).unwrap()
    }
    fn pins() -> Pins {
        serde_json::from_value(json!({"selection":{"pull":1,"run":2,"job":3},"head":"a".repeat(40),"base":"b".repeat(40),"task":4})).unwrap()
    }
    fn id() -> WaitId {
        "a68e0022-3afe-414b-9e02-e5c7e9fad701"
            .to_owned()
            .try_into()
            .unwrap()
    }
    #[test]
    fn retained_record_capacity_is_enforced_on_write_and_reload() {
        let dir = tempfile::TempDir::new().unwrap();
        let root = root(&dir);
        let mut store = Store::load(&root, scope()).unwrap();
        for number in 0..128 {
            let id = WaitId::try_from(format!("a68e0022-3afe-414b-9e02-{number:012}")).unwrap();
            store.add(id, pins(), JobStatus::Running).unwrap();
        }
        assert!(matches!(
            store.add(id(), pins(), JobStatus::Running),
            Err(StoreError {
                kind: StoreErrorKind::Full
            })
        ));
        drop(store);
        let store = Store::load(&root, scope()).unwrap();
        assert_eq!(store.waits().len(), 128);
    }
    #[test]
    fn untrusted_snapshot_with_129_unique_records_is_rejected_on_load() {
        let dir = tempfile::TempDir::new().unwrap();
        let root = root(&dir);
        let waits = (0..129)
            .map(|number| Wait {
                request: WaitId::try_from(format!("a68e0022-3afe-414b-9e02-{number:012}")).unwrap(),
                pins: pins(),
                registered_status: JobStatus::Running,
                state: WaitState::Pending,
            })
            .collect();
        let bytes = serde_json::to_vec(&Snapshot {
            version: 1,
            scope: scope(),
            waits,
        })
        .unwrap();
        let file = root.join(FILE_NAME);
        std::fs::write(&file, bytes).unwrap();
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o600)).unwrap();
        assert!(matches!(
            Store::load(&root, scope()),
            Err(StoreError {
                kind: StoreErrorKind::Invalid
            })
        ));
    }
    #[test]
    fn a_private_snapshot_roundtrips_pending_and_committed_and_rejects_wrong_source_scope() {
        let dir = tempfile::TempDir::new().unwrap();
        let root = root(&dir);
        let mut store = Store::load(&root, scope()).unwrap();
        store.add(id(), pins(), JobStatus::Running).unwrap();
        drop(store);
        let mut reopened = Store::load(&root, scope()).unwrap();
        assert_eq!(reopened.find(&id()).unwrap().state, WaitState::Pending);
        reopened.set(&id(), WaitState::Committed).unwrap();
        drop(reopened);
        let reopened = Store::load(&root, scope()).unwrap();
        assert_eq!(reopened.find(&id()).unwrap().state, WaitState::Committed);
        drop(reopened);
        let other = CiScope::from_source("https://other.test/", &["owner".into(), "repo".into()]);
        assert!(matches!(
            Store::load(&root, other),
            Err(StoreError {
                kind: StoreErrorKind::Invalid
            })
        ));
    }
    #[test]
    fn retained_temporary_file_and_symlink_snapshot_refuse_without_cleanup_or_following() {
        let dir = tempfile::TempDir::new().unwrap();
        let root = root(&dir);
        std::fs::write(root.join(TEMP_NAME), b"crash evidence").unwrap();
        assert!(matches!(
            Store::load(&root, scope()),
            Err(StoreError {
                kind: StoreErrorKind::Uncertain
            })
        ));
        assert_eq!(
            std::fs::read(root.join(TEMP_NAME)).unwrap(),
            b"crash evidence"
        );
        let second = tempfile::TempDir::new().unwrap();
        let second = self::root(&second);
        std::os::unix::fs::symlink(root.join(TEMP_NAME), second.join(FILE_NAME)).unwrap();
        assert!(Store::load(&second, scope()).is_err());
        assert_eq!(
            std::fs::read(root.join(TEMP_NAME)).unwrap(),
            b"crash evidence"
        );
    }
    #[test]
    fn lock_duplicate_request_and_invalid_persisted_coordinate_refuse() {
        let dir = tempfile::TempDir::new().unwrap();
        let root = root(&dir);
        let mut store = Store::load(&root, scope()).unwrap();
        assert!(Store::load(&root, scope()).is_err());
        store.add(id(), pins(), JobStatus::Running).unwrap();
        assert!(store.add(id(), pins(), JobStatus::Running).is_err());
        drop(store);
        let mut snapshot: serde_json::Value =
            serde_json::from_slice(&std::fs::read(root.join(FILE_NAME)).unwrap()).unwrap();
        snapshot["waits"][0]["pins"]["task"] = 0.into();
        std::fs::write(root.join(FILE_NAME), serde_json::to_vec(&snapshot).unwrap()).unwrap();
        assert!(Store::load(&root, scope()).is_err());
    }
}
