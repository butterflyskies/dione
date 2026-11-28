//! The event metadata both Codex and OMP receive for a Slack message.

use super::{SlackReplyHandle, SlackRevision, event::SlackMessage};
use crate::timestamp::Timestamp;
use serde_json::{Value, json};

pub(crate) fn notification_meta(
    message: &SlackMessage,
    reply_handle: &SlackReplyHandle,
    timestamp: &Timestamp,
) -> Value {
    let mut meta = json!({
        "provider": "slack",
        "team_id": message.team_id,
        "channel_id": message.channel_id,
        "user_id": message.user_id,
        "surface": message.surface,
        "message_ts": message.message_ts,
        "thread_ts": message.thread_ts,
        "revision": message.revision.label(),
        "is_admin": message.is_admin,
        "reply_handle": reply_handle,
        "timestamp": timestamp,
    });
    if let (SlackRevision::Edited { edited_ts }, Some(object)) =
        (&message.revision, meta.as_object_mut())
    {
        object.insert("edited_ts".into(), json!(edited_ts));
    }
    meta
}
