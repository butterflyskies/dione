//! Harness-owned MCP capabilities and tool extensions.
use crate::harness::HarnessError;
use futures_util::future::BoxFuture;
use serde_json::Value;
pub(crate) trait HarnessProtocol: Send + Sync {
    fn capabilities(&self) -> Value;
    fn tools(&self) -> Vec<Value>;
    fn resident_control(&self) -> bool;
    fn permission_relay(&self) -> bool;
    fn call<'a>(
        &'a self,
        name: &'a str,
        args: &'a Value,
    ) -> BoxFuture<'a, Option<Result<Value, HarnessError>>>;
}
