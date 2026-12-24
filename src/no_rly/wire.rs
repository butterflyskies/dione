//! MCP projections of platform-neutral consent outcomes, shared by the
//! Discord and Slack tools.

use super::{
    consent::{Delivered, RejectedHandle},
    delivery::{DeliveryProgress, PostedMessages},
};
use serde_json::{Value, json};

/// Map a handle rejection to the construct-facing error shape. A still-live
/// handle (failed send) says so explicitly, so the construct knows a retry
/// is possible.
pub(crate) fn rejected_handle_json(error: RejectedHandle) -> Value {
    match error {
        RejectedHandle::SendFailed {
            ref handle,
            ref expires_in,
            ref progress,
            ..
        } => {
            let mut value = json!({
                "error": error.to_string(),
                "handle_still_live": handle,
                "expires_in_secs": expires_in.as_secs(),
            });
            match progress {
                DeliveryProgress::None => {}
                DeliveryProgress::Partial(sent) => add_partial_receipt(&mut value, sent),
                DeliveryProgress::Slack(posted) => {
                    value["partially_delivered"] = json!(true);
                    value["chunk_ts"] = json!(posted);
                }
            }
            value
        }
        RejectedHandle::Unknown(_)
        | RejectedHandle::Expired { .. }
        | RejectedHandle::Interrupted { .. } => {
            json!({ "error": error.to_string() })
        }
    }
}

pub(crate) fn add_partial_receipt(value: &mut Value, sent: &PostedMessages) {
    value["partially_delivered"] = json!(true);
    value["message_ids"] = json!(sent.iter().map(|id| id.get()).collect::<Vec<_>>());
}

/// A released or rephrased send: Discord message IDs, or the Slack reply
/// fields `slack_reply` returns.
pub(crate) fn delivered_json(delivered: &Delivered) -> Value {
    match delivered {
        Delivered::Discord(ids) => {
            json!({"ok": true, "message_ids": ids.iter().map(|id| id.get()).collect::<Vec<_>>()})
        }
        Delivered::Slack(receipt) => {
            let mut value = receipt.to_json();
            value["ok"] = json!(true);
            value
        }
    }
}
