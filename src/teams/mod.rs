//! Teams authentication, ingress, reply authority, and resident delivery.

mod auth;
pub mod delivery;
pub mod edge;
mod reply_handle;
pub(crate) mod reply_store;
pub mod runtime;
mod tools;

pub use auth::{AdmissionPolicy, ChannelPolicy, ProbeError};
pub(crate) use auth::{
    AuthenticatedConversationReference, AuthenticatedTeamsEnvelope, CorrelatedReplyRequest,
    authenticate_activity, correlated_reply, parse_connector_metadata,
};
pub use reply_handle::{ReplyHandle, ReplyHandleError, ReplyHandleErrorKind};
pub use tools::mcp_tools;
