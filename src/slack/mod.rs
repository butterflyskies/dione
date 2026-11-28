//! Slack Socket Mode intake, default-deny policy, and handle-bound replies.

mod api;
pub mod delivery;
mod event;
mod identities;
mod projection;
mod reply_handle;
pub mod runtime;
mod tools;
mod wire;

pub(crate) use api::{SlackApi, SlackEndpoints};
pub use api::{SlackApiError, SlackApiErrorKind};
pub(crate) use event::SlackMessage;
pub use event::{SlackInstallation, SlackPolicy, SlackRevision, SlackSurface};
pub use identities::{
    SlackBotId, SlackChannelId, SlackId, SlackIdKind, SlackIdentityError, SlackIdentityKind,
    SlackTeamId, SlackTs, SlackUserId,
};
pub(crate) use projection::notification_meta;
pub use reply_handle::{SlackReplyHandle, SlackReplyHandleError, SlackReplyHandleErrorKind};
pub use runtime::{SlackBridge, SlackRuntimeError, SlackRuntimeErrorKind};
pub use tools::mcp_tools;

#[cfg(test)]
pub(crate) mod test_support;
