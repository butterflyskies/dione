//! A bounded list kept in one JSON file, so that it survives a restart.

use crate::{owned_lane::OwnedLane, recent_map::RecentMap};
use camino::{Utf8Path, Utf8PathBuf};
use serde::{Serialize, de::DeserializeOwned};
use std::{
    hash::Hash,
    io::{self, Write},
    sync::{Arc, Mutex, PoisonError},
    time::Instant,
};

/// The entries on disk, oldest first. Recording one more than the capacity
/// forgets the entry recorded least recently.
pub(crate) struct Remembered<T> {
    known: Arc<Mutex<RecentMap<T, ()>>>,
    /// The file's path, owned by the lane that writes it.
    file: OwnedLane<Utf8PathBuf>,
}

impl<T> Remembered<T>
where
    T: Clone + Eq + Hash + Serialize + DeserializeOwned + Send + 'static,
{
    /// An empty list that the next record writes to `path`.
    pub(crate) fn empty(path: Utf8PathBuf, capacity: usize) -> Self {
        Self {
            known: Arc::new(Mutex::new(RecentMap::new(Some(capacity), None))),
            file: OwnedLane::new(path),
        }
    }

    /// Reads the list from `path`. A missing file is empty.
    pub(crate) async fn load_file(path: Utf8PathBuf, capacity: usize) -> io::Result<Self> {
        let oldest_first: Vec<T> = match tokio::fs::read(&path).await {
            Ok(bytes) => serde_json::from_slice(&bytes)
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?,
            Err(error) if error.kind() == io::ErrorKind::NotFound => Vec::new(),
            Err(error) => return Err(error),
        };
        let mut known = RecentMap::new(Some(capacity), None);
        let now = Instant::now();
        for entry in oldest_first {
            known.insert(entry, (), now);
        }
        Ok(Self {
            known: Arc::new(Mutex::new(known)),
            file: OwnedLane::new(path),
        })
    }

    /// Whether `entry` is on the list.
    pub(crate) fn contains(&self, entry: &T) -> bool {
        self.known
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(entry, Instant::now())
            .is_some()
    }

    /// Every entry, oldest first.
    pub(crate) fn entries(&self) -> Vec<T> {
        self.known
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .map(|(entry, ())| entry.clone())
            .collect()
    }

    /// Adds `entry` as the newest, and writes the list durably. Once the lane
    /// accepts the write, it finishes even if the caller goes away.
    pub(crate) async fn record(&self, entry: T) -> io::Result<()> {
        let known = Arc::clone(&self.known);
        self.file
            .run(move |path| record_and_write(path, &known, entry))
            .await
            .map_err(io::Error::other)?
    }
}

/// Writes the list with `entry` added to `path`, then notes it in memory.
/// A write that fails before the rename leaves memory and file as they were;
/// once the rename lands, memory matches the file even if the directory sync
/// then fails. Only the owning lane calls this, so no other update can land
/// between the copy and the swap.
fn record_and_write<T: Clone + Eq + Hash + Serialize>(
    path: &Utf8Path,
    known: &Mutex<RecentMap<T, ()>>,
    entry: T,
) -> io::Result<()> {
    let mut next = {
        let known = known.lock().unwrap_or_else(PoisonError::into_inner);
        if known.iter().next_back().map(|(newest, ())| newest) == Some(&entry) {
            return Ok(());
        }
        known.clone()
    };
    next.insert(entry, (), Instant::now());
    let oldest_first: Vec<_> = next.iter().map(|(entry, ())| entry).collect();
    let bytes = serde_json::to_vec(&oldest_first)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
    if let Some(directory) = path.parent() {
        std::fs::create_dir_all(directory)?;
    }
    let temporary = path.with_extension("json.tmp");
    let mut file = std::fs::File::create(&temporary)?;
    file.write_all(&bytes)?;
    file.sync_all()?;
    drop(file);
    std::fs::rename(&temporary, path)?;
    *known.lock().unwrap_or_else(PoisonError::into_inner) = next;
    if let Some(directory) = path.parent() {
        std::fs::File::open(directory)?.sync_all()?;
    }
    Ok(())
}
