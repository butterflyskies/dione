//! Versioned resident-only OMP inbox schema, separate from the Codex inbox.
//!
//! OMP writes version 2, the shared resident inbox format. It still reads
//! version 1, because pending entries never expire and an installation can
//! skip the release that first writes version 2.
use super::types::SavedSessionId;
use crate::{
    delivery::{InboxEvent, ProviderEventKey},
    durable::{CodecError, CodecErrorKind, QueueCodec, QueueSnapshot},
    harness::inbox_codec::{self, InboxCodec},
};

mod v1;

pub(super) struct OmpCodec(InboxCodec);

impl OmpCodec {
    pub(super) fn new() -> Self {
        Self(InboxCodec::new(|value| {
            SavedSessionId::parse(value).is_ok()
        }))
    }
}

impl QueueCodec for OmpCodec {
    type Payload = InboxEvent;
    type Key = ProviderEventKey;

    fn decode(
        &self,
        bytes: &[u8],
    ) -> Result<QueueSnapshot<InboxEvent, ProviderEventKey>, CodecError> {
        match inbox_codec::version(bytes) {
            Some(1) => v1::decode(&self.0, bytes),
            Some(inbox_codec::VERSION) | None => self.0.decode(bytes),
            Some(_) => Err(CodecError {
                kind: CodecErrorKind::UnsupportedVersion,
            }),
        }
    }

    fn encode(
        &self,
        snapshot: &QueueSnapshot<InboxEvent, ProviderEventKey>,
    ) -> Result<Vec<u8>, CodecError> {
        self.0.encode(snapshot)
    }
}
