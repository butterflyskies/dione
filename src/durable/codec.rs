//! Serialization boundary selected by the queue owner.
use super::{CodecError, QueueSnapshot};
use serde::de::DeserializeOwned;
/// Complete snapshot serialization; implementations preserve their own disk schema.
pub trait QueueCodec: Send + Sync {
    /// Adapter-owned immutable entry payload.
    type Payload;
    /// Exact replay identity, interpreted only by the configured classifier.
    type Key;
    /// Decode and validate adapter-specific fields without modifying the source file.
    fn decode(&self, bytes: &[u8]) -> Result<QueueSnapshot<Self::Payload, Self::Key>, CodecError>;
    /// Encode the complete retained snapshot before any visibility change.
    fn encode(
        &self,
        snapshot: &QueueSnapshot<Self::Payload, Self::Key>,
    ) -> Result<Vec<u8>, CodecError>;
}

/// Why one JSON document did not parse. Each codec names these in its own errors.
#[derive(Debug, thiserror::Error)]
pub(crate) enum ParseError {
    /// The document does not match the expected shape; the path says where.
    #[error(transparent)]
    Decode(serde_path_to_error::Error<serde_json::Error>),
    /// Bytes follow the one document.
    #[error(transparent)]
    Trailing(serde_json::Error),
}

/// Parses one complete JSON document and refuses trailing bytes.
pub(crate) fn parse_document<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, ParseError> {
    let mut decoder = serde_json::Deserializer::from_slice(bytes);
    let value = serde_path_to_error::deserialize(&mut decoder).map_err(ParseError::Decode)?;
    decoder.end().map_err(ParseError::Trailing)?;
    Ok(value)
}
