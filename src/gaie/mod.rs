//! Durable GAIE format-v2 archive support.

mod archive;
mod backfill;
mod model;
mod origin;
mod replay;
mod service;

pub(crate) use archive::is_safe_data_dir;
pub use archive::{
    Archive, ArchiveError, ArchivePaths, Checkpoint, QuarantinedEvent, ReadResult, StreamCheckpoint,
};
pub(crate) use backfill::{AttachmentLimitError, check_attachment_limits};
pub use backfill::{
    BackfillOptions, BackfillRunError, CaptureRoot, CaptureTarget, archive_timestamp, run_backfill,
};
pub use model::{
    Attachment, CorpusId, Event, EventKind, Ingest, Lineage, OriginAdapter, OriginEvidenceRef,
    OriginHarness, Payload, Relations, Source,
};
pub use replay::{LatestMessage, ReplayError, build_latest_state};
pub use service::{DiscordArchiveClient, DiscordArchiveError, MessageContext, message_batch};
