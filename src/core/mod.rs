//! Platform-independent scheduling identities.

pub(crate) mod context;
mod identity;
pub(crate) mod identity_display;
pub(crate) mod observation;

pub use context::{AttachmentSummary, Availability, UnavailableReason};
pub use events::BellStatus;
pub use identity::{
    ActorId, ActorRef, ConversationId, ConversationRef, IdentityError, IdentityErrorKind,
    MessageId, MessageRef, ModuleInstanceId, ModuleSlotId, ProviderId, WorkspaceId, WorkspaceRef,
};
pub use observation::{MessageOccurrence, SourceEventIdentity};

pub(crate) mod delivery;
pub(crate) mod events;

pub(crate) use identity::{LocalIdentityRef, ascii_id, canonical_uuid};
