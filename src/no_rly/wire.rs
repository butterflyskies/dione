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
            error: ref cause,
            ..
        } => {
            let mut value = json!({
                "error": error.to_string(),
                "handle_still_live": handle,
                "expires_in_secs": expires_in.as_secs(),
            });
            match progress {
                DeliveryProgress::None => {
                    if cause.may_have_posted() {
                        mark_delivery_ambiguous(&mut value);
                    }
                }
                DeliveryProgress::Partial(sent) => add_partial_receipt(&mut value, sent),
                DeliveryProgress::Slack(posted) => {
                    value["partially_delivered"] = json!(true);
                    value["chunk_ts"] = json!(posted);
                }
            }
            value
        }
        RejectedHandle::Unconfirmed { ref sent, .. } => {
            let mut value = json!({ "error": error.to_string() });
            add_partial_receipt(&mut value, sent);
            mark_delivery_ambiguous(&mut value);
            value
        }
        RejectedHandle::Interrupted { .. } => {
            let mut value = json!({ "error": error.to_string() });
            mark_delivery_ambiguous(&mut value);
            value
        }
        RejectedHandle::Unknown(_) | RejectedHandle::Expired { .. } => {
            json!({ "error": error.to_string() })
        }
    }
}

/// Says on a failed send that the message may be in the channel anyway, in
/// the one-shot sender's words.
pub(crate) fn mark_delivery_ambiguous(value: &mut Value) {
    let error = value["error"].as_str().unwrap_or_default();
    value["error"] = json!(format!(
        "{error}; delivery ambiguous; reconcile before resending"
    ));
    value["delivery_ambiguous"] = json!(true);
}

pub(crate) fn add_partial_receipt(value: &mut Value, sent: &PostedMessages) {
    value["partially_delivered"] = json!(true);
    value["message_ids"] = json!(sent.iter().map(|id| id.to_string()).collect::<Vec<_>>());
}

/// A released or rephrased send: Discord message IDs, or the Slack reply
/// fields `slack_reply` returns.
pub(crate) fn delivered_json(delivered: &Delivered) -> Value {
    match delivered {
        Delivered::Discord(ids) => {
            json!({"ok": true, "message_ids": ids.iter().map(ToString::to_string).collect::<Vec<_>>()})
        }
        Delivered::Slack(receipt) => {
            let mut value = receipt.to_json();
            value["ok"] = json!(true);
            value
        }
    }
}
