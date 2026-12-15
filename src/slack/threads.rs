//! The Slack threads Dione has posted in, kept across restarts.
//!
//! Discord treats a reply to the construct's message as directed at it.
//! Slack threads are flat, so a message in a thread Dione has posted in is
//! directed instead. Admission reads this record, never the thread itself,
//! so it adds no Web API call before the acknowledgement.

use super::{SlackChannelId, SlackTeamId, SlackTs};
use crate::{owned_lane::OwnedLane, recent_map::RecentMap};
use camino::{Utf8Path, Utf8PathBuf};
use serde::{Deserialize, Serialize};
use std::{
    io::{self, Write},
    sync::{Arc, Mutex},
    time::Instant,
};

const FILE_NAME: &str = "slack-threads.json";
/// The most threads kept. Posting in one more forgets the thread Dione
/// posted in least recently.
const MAX_THREADS: usize = 4096;

/// One thread, keyed by installation, channel and root `thread_ts`.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SlackThread {
    pub(crate) team_id: SlackTeamId,
    pub(crate) channel_id: SlackChannelId,
    pub(crate) thread_ts: SlackTs,
}

/// The durable record, oldest post first.
pub(crate) struct SlackThreads {
    known: Arc<Mutex<RecentMap<SlackThread, ()>>>,
    /// The record file's path, owned by the lane that writes it.
    file: OwnedLane<Utf8PathBuf>,
}

impl SlackThreads {
    /// Loads the record from the state directory. A missing file is empty.
    pub(crate) async fn load(state_dir: &Utf8Path) -> io::Result<Self> {
        Self::load_keeping(state_dir, MAX_THREADS).await
    }

    async fn load_keeping(state_dir: &Utf8Path, capacity: usize) -> io::Result<Self> {
        let path = state_dir.join(FILE_NAME);
        let oldest_first: Vec<SlackThread> = match tokio::fs::read(&path).await {
            Ok(bytes) => serde_json::from_slice(&bytes)
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?,
            Err(error) if error.kind() == io::ErrorKind::NotFound => Vec::new(),
            Err(error) => return Err(error),
        };
        let mut known = RecentMap::new(Some(capacity), None);
        let now = Instant::now();
        for thread in oldest_first {
            known.insert(thread, (), now);
        }
        Ok(Self {
            known: Arc::new(Mutex::new(known)),
            file: OwnedLane::new(path),
        })
    }

    /// Whether Dione has posted in this thread.
    pub(crate) fn contains(&self, thread: &SlackThread) -> bool {
        self.known
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(thread, Instant::now())
            .is_some()
    }

    /// Records a thread Dione posted in, and writes the record durably. Once
    /// the lane accepts the write, it finishes even if the caller goes away.
    pub(crate) async fn record(&self, thread: SlackThread) -> io::Result<()> {
        let known = Arc::clone(&self.known);
        self.file
            .run(move |path| record_and_write(path, &known, thread))
            .await
            .map_err(io::Error::other)?
    }
}

/// Notes `thread` in memory, then writes the whole record to `path`.
fn record_and_write(
    path: &Utf8Path,
    known: &Mutex<RecentMap<SlackThread, ()>>,
    thread: SlackThread,
) -> io::Result<()> {
    let bytes = {
        let mut known = known
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if known.iter().next_back().map(|(newest, ())| newest) == Some(&thread) {
            return Ok(());
        }
        known.insert(thread, (), Instant::now());
        let oldest_first: Vec<_> = known.iter().map(|(thread, ())| thread).collect();
        serde_json::to_vec(&oldest_first)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?
    };
    let temporary = path.with_extension("json.tmp");
    let mut file = std::fs::File::create(&temporary)?;
    file.write_all(&bytes)?;
    file.sync_all()?;
    drop(file);
    std::fs::rename(&temporary, path)?;
    if let Some(directory) = path.parent() {
        std::fs::File::open(directory)?.sync_all()?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn thread(ts: &str) -> SlackThread {
        SlackThread {
            team_id: "T1".parse().unwrap(),
            channel_id: "C1".parse().unwrap(),
            thread_ts: ts.parse().unwrap(),
        }
    }

    #[tokio::test]
    async fn recorded_threads_survive_a_reload_and_the_oldest_is_forgotten_first() {
        let temp = tempfile::TempDir::new().unwrap();
        let dir = Utf8Path::from_path(temp.path()).unwrap();
        let threads = SlackThreads::load_keeping(dir, 3).await.unwrap();
        assert!(!threads.contains(&thread("1.1")));
        for ts in ["1.1", "2.1", "3.1", "1.1", "4.1"] {
            threads.record(thread(ts)).await.unwrap();
        }

        let reloaded = SlackThreads::load_keeping(dir, 3).await.unwrap();
        assert!(reloaded.contains(&thread("1.1")));
        assert!(!reloaded.contains(&thread("2.1")));
        assert!(reloaded.contains(&thread("3.1")));
        assert!(reloaded.contains(&thread("4.1")));
        let mut elsewhere = thread("2.1");
        elsewhere.channel_id = "C2".parse().unwrap();
        assert!(!reloaded.contains(&elsewhere));
    }
}
