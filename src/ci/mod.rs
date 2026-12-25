//! Explicit, informational waits for one native Forgejo job attempt.
mod api;
mod bridge;
mod config;
mod model;
mod runtime;
mod store;
mod tools;
pub use config::{CiConfig, CiConfigError};
pub(crate) use model::{CiScope, WaitId};
pub use runtime::PrepareError;
pub(crate) use runtime::PreparedCi;
