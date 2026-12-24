//! Discord-owned message management registration and request boundary.

use super::{
    ids::Snowflake,
    management::{ManagementCtx, MessageAction, MessageCommand, create_thread, mutate_message},
    management_wire,
    messaging::{ForumPostDraft, create_forum_post},
    messaging_wire,
    reply_tool::ReplyServices,
    tool_arguments::{ArgumentError, ArgumentErrorKind, parse_id, parse_optional_id},
};
use crate::{
    config::load_config,
    mcp::tool_registry::{
        McpTool, RegisteredTool, ToolCallError, ToolCallErrorKind, ToolName, ToolSet, required_str,
        resident_registrations,
    },
};
use futures_util::future::BoxFuture;
use serde_json::{Value, json};
use serenity::model::id::{ChannelId, MessageId};
use std::sync::Arc;

#[derive(Clone, Copy)]
enum ManagementTool {
    Pin,
    Unpin,
    CreateThread,
    Delete,
}

impl ToolSet for ManagementTool {
    const ALL: &'static [Self] = &[Self::Pin, Self::Unpin, Self::CreateThread, Self::Delete];
    fn name(self) -> ToolName {
        match self {
            Self::Pin => const { ToolName::fixed("pin_message") },
            Self::Unpin => const { ToolName::fixed("unpin_message") },
            Self::CreateThread => const { ToolName::fixed("create_thread") },
            Self::Delete => const { ToolName::fixed("delete_message") },
        }
    }
    fn description(self) -> &'static str {
        match self {
            Self::Pin => "Pin a message in a channel",
            Self::Unpin => "Unpin a message",
            Self::CreateThread => {
                "Create a thread, or a post in a forum channel. A forum post needs `content`, its first message. That text is checked like a reply, so it can be held for no_rly or rephrase, and it must fit in one Discord message. The post's thread ID is also its first message's ID."
            }
            Self::Delete => "Delete a message",
        }
    }
    fn schema(self) -> Value {
        match self {
            Self::CreateThread => {
                json!({"type":"object", "required":["channel_id","name"], "properties":{"channel_id":{"type":"string"},"message_id":{"type":"string","description":"If set, creates a thread from this message"},"name":{"type":"string"},"content":{"type":"string","description":"Forum channels only, and required there: the post's first message"},"applied_tags":{"type":"array","items":{"type":"string"},"description":"Forum posts only: the forum's tags to apply, by name or ID"}}})
            }
            Self::Pin | Self::Unpin | Self::Delete => {
                json!({"type":"object", "required":["channel_id","message_id"], "properties":{"channel_id":{"type":"string"},"message_id":{"type":"string"}}})
            }
        }
    }
}

impl ManagementTool {
    fn parse(self, args: &Value) -> Result<ManagementRequest<'_>, ArgumentError> {
        let channel = parse_id(args, "channel_id")?.channel();
        let action = match self {
            Self::Pin => MessageAction::Pin,
            Self::Unpin => MessageAction::Unpin,
            Self::Delete => MessageAction::Delete,
            Self::CreateThread => {
                let message = parse_optional_id(args, "message_id")?.map(Snowflake::message);
                let name = required_str(args, "name")?;
                if let Some(draft) = forum_post(args, name)? {
                    if message.is_some() {
                        return Err(ArgumentErrorKind::ForumPostFromMessage.into());
                    }
                    return Ok(ManagementRequest::ForumPost { channel, draft });
                }
                return Ok(ManagementRequest::Thread {
                    channel,
                    message,
                    name,
                });
            }
        };
        Ok(ManagementRequest::Mutation(MessageCommand {
            channel,
            message: parse_id(args, "message_id")?.message(),
            action,
        }))
    }
}

/// The forum post asked for, if there is text to open one with.
fn forum_post<'a>(
    args: &'a Value,
    name: &'a str,
) -> Result<Option<ForumPostDraft<'a>>, ArgumentError> {
    let tags = match args.get("applied_tags") {
        None | Some(Value::Null) => Vec::new(),
        Some(tags) => tags
            .as_array()
            .and_then(|tags| tags.iter().map(Value::as_str).collect::<Option<Vec<_>>>())
            .ok_or(ArgumentErrorKind::ForumTags)?,
    };
    let content = args
        .get("content")
        .filter(|content| !content.is_null() && content.as_str() != Some(""));
    match content {
        None if tags.is_empty() => Ok(None),
        None => Err(ArgumentErrorKind::ForumTagsWithoutContent.into()),
        Some(content) => Ok(Some(ForumPostDraft {
            name,
            content: content.as_str().ok_or(ArgumentErrorKind::ContentType)?,
            tags,
        })),
    }
}

enum ManagementRequest<'a> {
    Mutation(MessageCommand),
    Thread {
        channel: ChannelId,
        message: Option<MessageId>,
        name: &'a str,
    },
    ForumPost {
        channel: ChannelId,
        draft: ForumPostDraft<'a>,
    },
}

struct RegisteredManagementTool {
    operation: ManagementTool,
    services: Arc<ReplyServices>,
}

/// Registers message mutation and thread tools with their resident authority.
pub(crate) fn registrations(services: Arc<ReplyServices>) -> Vec<RegisteredTool> {
    resident_registrations(|operation: ManagementTool| {
        Arc::new(RegisteredManagementTool {
            operation,
            services: services.clone(),
        })
    })
}

impl McpTool for RegisteredManagementTool {
    fn call<'a>(&'a self, arguments: &'a Value) -> BoxFuture<'a, Result<Value, ToolCallError>> {
        Box::pin(async move {
            let request = self
                .operation
                .parse(arguments)
                .map_err(|source| ToolCallError {
                    kind: ToolCallErrorKind::OwnerInput(Box::new(source)),
                })?;
            let ctx = ManagementCtx {
                http: self.services.http().clone(),
                state: self.services.state().clone(),
                config: load_config(self.services.state_dir()),
                ingress_ledger: self.services.ingress_ledger().clone(),
            };
            Ok(match request {
                ManagementRequest::Mutation(command) => {
                    management_wire::mutation(mutate_message(&ctx, command).await)
                }
                ManagementRequest::Thread {
                    channel,
                    message,
                    name,
                } => management_wire::thread(create_thread(&ctx, channel, message, name).await),
                ManagementRequest::ForumPost { channel, draft } => {
                    let ctx = self.services.messaging_ctx(ctx.config);
                    messaging_wire::forum_post(create_forum_post(&ctx, channel, draft).await)
                }
            })
        })
    }
}
