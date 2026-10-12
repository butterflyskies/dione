pub(crate) mod access_wire;
pub mod dispatch;
pub(crate) mod introspection_wire;
pub(crate) mod management_wire;
pub(crate) mod messaging_wire;
pub mod notifications;
pub(crate) mod presence_wire;
pub mod protocol;
pub(crate) mod query_wire;
pub(crate) mod render_wire;
pub(crate) mod search_wire;
pub mod server;
pub mod tools;

/// Compatibility alias for [`crate::discord::ids`].
pub use crate::discord::ids;

pub(crate) mod harness_wire;
