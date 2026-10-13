//! Platform-independent scheduling identities.

mod identity;

pub use identity::{
    ConversationId, ConversationRef, IdentityError, IdentityErrorKind, ModuleInstanceId,
    ModuleSlotId, ProviderId,
};
