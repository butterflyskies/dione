//! MCP response shapes for typed Discord query results.

use crate::{
    discord::{
        messaging::{
            MessagingError,
            queries::{
                FetchedMessages, MessageView, NewMessages, PinnedMessages, RetrievedMessage,
            },
        },
        messaging_wire,
    },
    evidence::project_offered_sentexes,
};
use camino::Utf8PathBuf;
use serde_json::{Value, json};

/// Projects fetched history while preserving optional cursor metadata.
pub(crate) fn fetched(result: Result<FetchedMessages, MessagingError>) -> Value {
    match result {
        Ok(result) => {
            let mut projected =
                json!({"messages": result.messages().iter().map(message).collect::<Vec<_>>()});
            if let Some(has_more) = result.has_more() {
                projected["count"] = json!(result.messages().len());
                projected["has_more"] = json!(has_more);
            }
            projected
        }
        Err(error) => messaging_wire::error(error),
    }
}

/// Projects a forward history page and its pagination hint.
pub(crate) fn new_since(result: Result<NewMessages, MessagingError>) -> Value {
    match result {
        Ok(result) => json!({
            "messages": result.messages().iter().map(message).collect::<Vec<_>>(),
            "count": result.messages().len(),
            "has_more": result.has_more(),
        }),
        Err(error) => messaging_wire::error(error),
    }
}

/// Projects pinned observations and their count.
pub(crate) fn pins(result: Result<PinnedMessages, MessagingError>) -> Value {
    match result {
        Ok(result) => json!({
            "messages": result.messages().iter().map(message).collect::<Vec<_>>(),
            "count": result.messages().len(),
        }),
        Err(error) => messaging_wire::error(error),
    }
}

/// Projects successfully saved attachment paths.
pub(crate) fn downloaded(result: Result<Vec<Utf8PathBuf>, MessagingError>) -> Value {
    match result {
        Ok(paths) => json!({"saved": paths}),
        Err(error) => messaging_wire::error(error),
    }
}

/// Projects a single observation and its optional evidence receipt.
pub(crate) fn retrieved(result: Result<RetrievedMessage, MessagingError>) -> Value {
    let result = match result {
        Ok(result) => result,
        Err(error) => return messaging_wire::error(error),
    };
    let mut projected = project_message(result.message(), AttachmentProjection::Details);
    match result.receipt() {
        Some(Ok(receipt)) => {
            projected["vaelii_receipt"] = json!({
                "ok": true, "invocation": receipt.invocation, "receipt": receipt.receipt,
            })
        }
        Some(Err(error)) => {
            projected["vaelii_receipt"] = json!({"ok": false, "error": error.to_string()})
        }
        None => {}
    }
    projected
}

enum AttachmentProjection {
    Summary,
    Details,
}

/// Projects an observed message with summary attachment metadata.
pub(crate) fn message(message: &MessageView) -> Value {
    project_message(message, AttachmentProjection::Summary)
}

fn project_message(message: &MessageView, attachments: AttachmentProjection) -> Value {
    let mut projected = json!({
        "id": message.id().get().to_string(),
        "author": message.author_name(),
        "author_id": message.author_id().get().to_string(),
        "content": message.content(),
        "timestamp": message.timestamp(),
        "attachments": message.attachments().iter().map(|attachment| match attachments {
            AttachmentProjection::Summary => json!({
                "name": attachment.name(), "url": attachment.url(), "size": attachment.size().get(),
            }),
            AttachmentProjection::Details => json!({
                "name": attachment.name(), "url": attachment.url(), "size": attachment.size().get(),
                "content_type": attachment.content_type(),
            }),
        }).collect::<Vec<_>>(),
    });
    if let Some(id) = message.reply_to_message_id() {
        projected["reply_to_message_id"] = json!(id.get().to_string());
    }
    if let Some(id) = message.reply_to_user_id() {
        projected["reply_to_user_id"] = json!(id.get().to_string());
    }
    project_offered_sentexes(&mut projected, message.offered_sentexes());
    projected
}
