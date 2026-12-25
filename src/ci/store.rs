//! Single-process, private wait records; inbox delivery remains the existing host's job.
use super::model::{CiScope, JobStatus, Pins, Selection, WaitId};
use crate::private_dir::{Legacy, OwnerLock, PrivateDir, StorageError, StorageErrorKind};
use camino::Utf8Path;
use serde::{Deserialize, Serialize};
use std::io;
use thiserror::Error;

const MAX_RECORDS: usize = 128;
const MAX_BYTES: usize = 256 * 1024;
const FILE_NAME: &str = "ci-selected-waits.json";
const TEMP_NAME: &str = "ci-selected-waits.tmp";
const LOCK_NAME: &str = "ci-selected-waits.lock";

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
    /// The directory that was locked. Every read and write goes through it, so
    /// a new directory at the same path is never touched.
    directory: PrivateDir,
    snapshot: Snapshot,
    _lock: OwnerLock,
    uncertain: bool,
}
impl Store {
    pub(super) fn load(directory: &Utf8Path, scope: CiScope) -> Result<Self, StoreError> {
        let directory = PrivateDir::open(directory.as_std_path())?;
        if !directory.is_exclusive()? {
            return Err(StoreError {
                kind: StoreErrorKind::UnsafeFile,
            });
        }
        let lock = directory.lock(LOCK_NAME, Legacy::Refuse)?;
        // Whatever stands there, safe or not, is left for the operator.
        match directory.existing(TEMP_NAME, Legacy::Refuse) {
            Ok(None) => {}
            Ok(Some(_))
            | Err(StorageError {
                kind: StorageErrorKind::UnsafeLayout,
                ..
            }) => {
                return Err(StoreError {
                    kind: StoreErrorKind::Uncertain,
                });
            }
            Err(error) => return Err(error.into()),
        }
        let snapshot = match directory.read(FILE_NAME, Legacy::Refuse, MAX_BYTES)? {
            Some(bytes) => {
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
            None => Snapshot {
                version: 1,
                scope,
                waits: Vec::new(),
            },
        };
        Ok(Self {
            directory,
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
        if bytes.len() > MAX_BYTES {
            return Err(StoreError {
                kind: StoreErrorKind::Invalid,
            });
        }
        let temporary = self.directory.create_new(TEMP_NAME)?;
        if let Err(error) = self
            .directory
            .commit(temporary, TEMP_NAME, FILE_NAME, &bytes)
        {
            self.uncertain = true;
            if error.kind == StorageErrorKind::VisibleDurabilityUncertain {
                self.snapshot = next;
            }
            return Err(error.into());
        }
        self.snapshot = next;
        Ok(())
    }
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
impl From<StorageError> for StoreError {
    fn from(source: StorageError) -> Self {
        let kind = match source.kind {
            StorageErrorKind::UnsafeLayout => StoreErrorKind::UnsafeFile,
            StorageErrorKind::TooLarge => StoreErrorKind::Invalid,
            StorageErrorKind::VisibleDurabilityUncertain => StoreErrorKind::Uncertain,
            _ => StoreErrorKind::Io(source.into_io()),
        };
        Self { kind }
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
    use crate::private_dir::PersistFailure;
    use camino::Utf8PathBuf;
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
    #[test]
    fn a_store_never_writes_to_a_new_directory_at_its_old_path() {
        let dir = tempfile::TempDir::new().unwrap();
        let (path, moved) = (root(&dir).join("state"), root(&dir).join("moved"));
        let create = || {
            std::fs::create_dir(&path).unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).unwrap();
        };
        create();
        let mut first = Store::load(&path, scope()).unwrap();
        first.add(id(), pins(), JobStatus::Running).unwrap();

        std::fs::rename(&path, &moved).unwrap();
        create();
        let mut second = Store::load(&path, scope()).unwrap();
        second.add(id(), pins(), JobStatus::Running).unwrap();
        let written = std::fs::read(path.join(FILE_NAME)).unwrap();

        first.set(&id(), WaitState::Withdrawn).unwrap();
        assert_eq!(std::fs::read(path.join(FILE_NAME)).unwrap(), written);
        assert!(!path.join(TEMP_NAME).exists());
        assert!(
            Store::load(&moved, scope()).is_err(),
            "the first store still holds the lock of its own directory"
        );
        drop(first);
        let reopened = Store::load(&moved, scope()).unwrap();
        assert_eq!(reopened.find(&id()).unwrap().state, WaitState::Withdrawn);
    }
    #[test]
    fn a_directory_others_can_write_to_is_refused_before_the_lock() {
        let dir = tempfile::TempDir::new().unwrap();
        let root = root(&dir);
        let set_mode = |mode| {
            std::fs::set_permissions(&root, std::fs::Permissions::from_mode(mode)).unwrap();
        };
        for mode in [0o1777, 0o775] {
            set_mode(mode);
            assert!(matches!(
                Store::load(&root, scope()),
                Err(StoreError {
                    kind: StoreErrorKind::UnsafeFile
                })
            ));
            assert!(!root.join(LOCK_NAME).exists(), "{mode:o}");
        }
        set_mode(0o755);
        Store::load(&root, scope()).unwrap();
    }
    #[test]
    fn a_failed_write_freezes_the_store_until_it_is_opened_again() {
        for (failure, on_disk) in [
            (PersistFailure::BeforeRename, WaitState::Pending),
            (PersistFailure::AfterRename, WaitState::Committed),
        ] {
            let dir = tempfile::TempDir::new().unwrap();
            let root = root(&dir);
            let mut store = Store::load(&root, scope()).unwrap();
            store.add(id(), pins(), JobStatus::Running).unwrap();
            store.directory.failure = Some(failure);
            assert!(store.set(&id(), WaitState::Committed).is_err());
            store.directory.failure = None;
            assert!(store.healthy().is_err());
            assert!(matches!(
                store.set(&id(), WaitState::Withdrawn),
                Err(StoreError {
                    kind: StoreErrorKind::Uncertain
                })
            ));
            drop(store);
            let reopened = Store::load(&root, scope()).unwrap();
            assert_eq!(reopened.find(&id()).unwrap().state, on_disk);
        }
    }
}
