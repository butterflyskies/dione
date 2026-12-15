//! Explicit, informational waits for one native Forgejo job attempt.
mod api;
mod bridge;
mod model;
mod runtime;
mod store;
mod tools;
pub(crate) use model::{CiScope, WaitId};
pub use runtime::PrepareError;
pub(crate) use runtime::PreparedCi;
