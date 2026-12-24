//! Harness delivery and protocol boundaries.

mod claude;
pub(crate) mod claude_inbox;
mod codex;
mod codex_session;
mod connection;
pub(crate) mod frame;
mod inbox_codec;
mod live_delivery;
mod oh_my_pi;
pub(crate) mod omp_session;
mod output;
mod session;
mod supervisor;
pub use codex_session::CodexSessionOptions;
pub(crate) use connection::HarnessError;
pub use connection::{AttentionPolicy, HarnessConnection};
pub(crate) use live_delivery::LiveDelivery;
pub(crate) use output::ProtocolOutput;
pub use session::{
    HarnessSession, HarnessSessionError, HarnessSessionErrorKind, RunningHarnessSession,
};
pub(crate) use supervisor::{supervise, supervise_delivery};

mod selection;
pub(crate) use codex::{CodexTool, SESSION_START_TOOL, add_session_start_context};
pub(crate) use selection::HarnessSelection;

pub(crate) mod presentation;

#[cfg(test)]
pub(crate) mod test_support;

#[cfg(test)]
mod typed_delivery_tests;
