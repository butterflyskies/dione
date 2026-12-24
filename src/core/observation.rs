//! Source occurrences independent of attention and delivery order.

use super::{
    MessageRef,
    context::{Availability, ContextObservation},
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// Whether a source event is a message's creation or one exact edit revision.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum MessageOccurrence {
    /// The message was created.
    Created,
    /// The message was edited at this exact revision time.
    Edited {
        /// The provider's edit timestamp, at full precision.
        revision: DateTime<Utc>,
    },
}

/// An exact source message occurrence, independent of delivery order.
///
/// Field order fixes the derived ordering; Rook persists this value as its event key.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceEventIdentity {
    message: MessageRef,
    occurrence: MessageOccurrence,
}
impl SourceEventIdentity {
    /// Returns the exact message associated with this occurrence.
    pub fn message(&self) -> &MessageRef {
        &self.message
    }
    /// Returns whether this is the creation or an exact edit revision.
    pub fn occurrence(&self) -> &MessageOccurrence {
        &self.occurrence
    }
}
#[derive(Clone, Debug)]
pub(crate) struct MessageObservation {
    identity: SourceEventIdentity,
    context: ContextObservation,
}

impl MessageObservation {
    pub(crate) fn new(context: ContextObservation, occurrence: MessageOccurrence) -> Option<Self> {
        if let MessageOccurrence::Edited { revision } = &occurrence
            && context.edited_at() != &Availability::Known(Some(*revision))
        {
            return None;
        }
        Some(Self {
            identity: SourceEventIdentity {
                message: context.reference().clone(),
                occurrence,
            },
            context,
        })
    }
    pub(crate) fn identity(&self) -> &SourceEventIdentity {
        &self.identity
    }
    pub(crate) fn context(&self) -> &ContextObservation {
        &self.context
    }
}
