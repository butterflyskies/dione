//! Platform-independent scheduling identities.

mod identity;

pub use identity::{
    ActorId, ActorRef, ConversationId, ConversationRef, IdentityError, IdentityErrorKind,
    MessageId, MessageRef, ModuleInstanceId, ModuleSlotId, ProviderId,
};
