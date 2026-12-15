//! Explicit opt-in and pending-only withdrawal, scoped to this Dione host process.
use super::{
    bridge::{Bridge, Command},
    model::{Selection, WaitId},
};
use crate::mcp::tool_registry::{
    McpTool, RegisteredTool, ToolCallError, ToolCallErrorKind, ToolDefinition, ToolName,
    ToolNameError,
};
use futures_util::future::BoxFuture;
use serde::Deserialize;
use serde_json::{Value, json};
use std::sync::Arc;

pub(super) fn tools(bridge: Option<Arc<Bridge>>) -> Result<Vec<RegisteredTool>, ToolNameError> {
    let Some(bridge) = bridge else {
        return Ok(Vec::new());
    };
    Ok(vec![
        RegisteredTool::new(ToolDefinition::new(ToolName::new("ci_wait_selected_job")?,
            "Opt this Dione host process into one selected Forgejo CI job/task attempt at the current open PR head and base. Provide a fresh canonical UUID request_id; retrying that same ID is idempotent. Reports selected job finished, NOT required checks green or merge readiness. Same-head reruns need a new explicit wait. Notifications follow this host's current resident binding, not a frozen registration thread. A native run-completion hook or explicit registration notices completion; no timer polls.",
            json!({"type":"object","additionalProperties":false,"required":["request_id","pull","run","job"],"properties":{"request_id":{"type":"string"},"pull":{"type":"integer","minimum":1},"run":{"type":"integer","minimum":1},"job":{"type":"integer","minimum":1}}})),
            Arc::new(WaitTool { bridge: bridge.clone(), withdraw: false })).with_resident_access(),
        RegisteredTool::new(ToolDefinition::new(ToolName::new("ci_withdraw_wait")?,
            "Withdraw one pending selected-job wait on this Dione host. Does not retract an already-admitted notification: committed or uncertain admission returns too_late_or_unknown. No automatic re-wait.",
            json!({"type":"object","additionalProperties":false,"required":["request_id"],"properties":{"request_id":{"type":"string"}}})),
            Arc::new(WaitTool { bridge, withdraw: true })).with_resident_access(),
    ])
}
struct WaitTool {
    bridge: Arc<Bridge>,
    withdraw: bool,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Register {
    request_id: WaitId,
    pull: super::model::PullNumber,
    run: super::model::RunId,
    job: super::model::JobId,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Withdraw {
    request_id: WaitId,
}
impl McpTool for WaitTool {
    fn call<'a>(&'a self, arguments: &'a Value) -> BoxFuture<'a, Result<Value, ToolCallError>> {
        Box::pin(async move {
            let command = if self.withdraw {
                let request: Withdraw =
                    serde_path_to_error::deserialize(arguments).map_err(|error| ToolCallError {
                        kind: ToolCallErrorKind::Arguments(Box::new(error)),
                    })?;
                Command::Withdraw(request.request_id)
            } else {
                let request: Register =
                    serde_path_to_error::deserialize(arguments).map_err(|error| ToolCallError {
                        kind: ToolCallErrorKind::Arguments(Box::new(error)),
                    })?;
                Command::Register(
                    request.request_id,
                    Selection {
                        pull: request.pull,
                        run: request.run,
                        job: request.job,
                    },
                )
            };
            self.bridge
                .execute(command)
                .await
                .map_err(|error| ToolCallError {
                    kind: ToolCallErrorKind::Execution(Box::new(error)),
                })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ci::bridge::tests::fixture;
    use std::sync::atomic::Ordering;
    #[tokio::test]
    async fn tool_wire_rejects_arbitrary_recipient_and_zero_ids_then_registers_and_withdraws_owned_wait()
     {
        assert!(tools(None).unwrap().is_empty());
        let f = fixture(true).await;
        let registrations = tools(Some(f.bridge.clone())).unwrap();
        let valid =
            json!({"request_id":"a68e0022-3afe-414b-9e02-e5c7e9fad701","pull":1,"run":2,"job":3});
        let mut recipient = valid.clone();
        recipient["recipient"] = "another-seat".into();
        assert!(registrations[0].call(&recipient).await.is_err());
        let mut zero = valid.clone();
        zero["job"] = 0.into();
        assert!(registrations[0].call(&zero).await.is_err());
        assert_eq!(f.source.calls.load(Ordering::SeqCst), 0);
        let registered = registrations[0].call(&valid).await.unwrap();
        assert_eq!(registered["state"], "pending");
        assert_eq!(registered["registered_status"], "running");
        let withdrawn = registrations[1]
            .call(&json!({"request_id":valid["request_id"]}))
            .await
            .unwrap();
        assert_eq!(withdrawn["state"], "withdrawn");
        assert_eq!(f.queue.status().await.queued, 0);
    }
}
