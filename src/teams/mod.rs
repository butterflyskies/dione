//! Teams authentication, ingress, reply authority, and resident delivery.

mod auth;
pub mod edge;
mod identities;
mod reply_handle;
pub(crate) mod reply_store;
pub mod runtime;
mod tools;

pub use auth::{AdmissionPolicy, ChannelPolicy, ProbeError};
pub(crate) use auth::{
    AuthenticatedConversationReference, AuthenticatedTeamsEnvelope, CorrelatedReplyRequest,
    ProbeErrorKind, authenticate_activity, correlated_reply, parse_connector_metadata,
};
pub use edge::TeamsEdgeErrorKind;
pub use identities::{
    ActivityId, ActorId, ApplicationId, BotId, ConversationId, IdentityError, IdentityErrorKind,
    IdentityKind, TenantId,
};
pub use reply_handle::{ReplyHandle, ReplyHandleError, ReplyHandleErrorKind};
pub use reply_store::ReplyStoreError;
pub use runtime::TeamsRuntimeErrorKind;
pub use tools::mcp_tools;
