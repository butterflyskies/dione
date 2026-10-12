//! Harness delivery and protocol boundaries.

mod claude;
mod codex;
mod connection;
mod output;
pub use connection::{AttentionPolicy, HarnessConnection};
pub(crate) use connection::{HarnessDelivery, HarnessError};
pub(crate) use output::ProtocolOutput;
