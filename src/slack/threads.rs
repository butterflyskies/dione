//! The Slack threads Dione has posted in, kept across restarts.
//!
//! Discord treats a reply to the construct's message as directed at it.
//! Slack threads are flat, so a message in a thread Dione has posted in is
//! directed instead. Admission reads this record, never the thread itself,
//! so it adds no Web API call before the acknowledgement.

use super::{SlackChannelId, SlackTeamId, SlackTs};
use crate::remembered::Remembered;
use camino::Utf8Path;
use serde::{Deserialize, Serialize};
use std::io;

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
pub(crate) type SlackThreads = Remembered<SlackThread>;

impl SlackThreads {
    /// Loads the record from the state directory. A missing file is empty.
    pub(crate) async fn load(state_dir: &Utf8Path) -> io::Result<Self> {
        Self::load_keeping(state_dir, MAX_THREADS).await
    }

    async fn load_keeping(state_dir: &Utf8Path, capacity: usize) -> io::Result<Self> {
        Self::load_file(state_dir.join(FILE_NAME), capacity).await
    }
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

    #[tokio::test]
    async fn a_write_that_fails_before_the_rename_leaves_memory_as_it_was() {
        let temp = tempfile::TempDir::new().unwrap();
        let dir = Utf8Path::from_path(temp.path()).unwrap();
        let threads = SlackThreads::load(dir).await.unwrap();
        threads.record(thread("1.1")).await.unwrap();
        // A directory where the temporary file goes makes `File::create`
        // fail, as root too, before anything reaches the record file.
        std::fs::create_dir(dir.join("slack-threads.json.tmp")).unwrap();

        assert!(threads.record(thread("2.1")).await.is_err());
        assert!(
            !threads.contains(&thread("2.1")),
            "memory ran ahead of disk"
        );
        assert!(threads.contains(&thread("1.1")));
        let reloaded = SlackThreads::load(dir).await.unwrap();
        assert!(!reloaded.contains(&thread("2.1")));
        assert!(reloaded.contains(&thread("1.1")));

        // Retrying the same thread once the write can succeed must reach
        // disk, not be skipped as a duplicate of what memory already holds.
        std::fs::remove_dir(dir.join("slack-threads.json.tmp")).unwrap();
        threads.record(thread("2.1")).await.unwrap();
        let reloaded = SlackThreads::load(dir).await.unwrap();
        assert!(reloaded.contains(&thread("2.1")), "the retry was swallowed");
    }
}
