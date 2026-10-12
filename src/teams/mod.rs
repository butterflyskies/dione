//! Teams authentication, ingress, reply authority, and resident delivery.

mod auth;
pub mod delivery;
pub mod edge;
pub(crate) mod reply_store;
pub mod runtime;
mod tools;

pub use auth::{AdmissionPolicy, ChannelPolicy, ProbeError};
pub(crate) use auth::{
    AuthenticatedConversationReference, AuthenticatedTeamsEnvelope, CorrelatedReplyRequest,
    authenticate_activity, correlated_reply, parse_connector_metadata,
};
pub(crate) use tools::{call_reply_tool, reply_tool_definition};
