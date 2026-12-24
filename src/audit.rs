//! The append-only JSONL writer and text bound shared by the no_rly journal
//! and the contradictionary diary.

use serde::Serialize;
use std::{fs, io, io::Write, path::Path};

/// Maximum number of characters of message text retained per audit record,
/// in the no_rly journal and in the contradictionary diary. Longer messages
/// are truncated with an ellipsis to bound line size.
pub(crate) const AUDIT_TEXT_MAX_CHARS: usize = 2000;

/// Append `record` to `path` as one JSONL line, creating the file and any
/// missing parent directories on demand. The journal and the diary both
/// write through this.
pub(crate) fn append_jsonl(path: &Path, record: &impl Serialize) -> io::Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let mut line = serde_json::to_string(record).map_err(io::Error::other)?;
    line.push('\n');
    let mut file = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)?;
    file.write_all(line.as_bytes())
}
