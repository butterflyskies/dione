//! Discord-owned metadata tool definitions, parsing, and execution.

use super::{
    introspection::{self, IntrospectionCtx, IntrospectionOperation},
    introspection_wire,
    reply_tool::ReplyServices,
    tool_arguments::{ArgumentError, parse_id},
};
use crate::{
    config::load_config,
    mcp::tool_registry::{
        McpTool, RegisteredTool, ToolCallError, ToolCallErrorKind, ToolDefinition, ToolName,
        ToolNameError,
    },
};
use futures_util::future::BoxFuture;
use serde_json::{Value, json};
use std::sync::Arc;

#[derive(Clone, Copy)]
enum MetadataTool {
    Guilds,
    Channels,
    Channel,
    User,
    Member,
    Roles,
    Emojis,
}

impl MetadataTool {
    const ALL: [Self; 7] = [
        Self::Guilds,
        Self::Channels,
        Self::Channel,
        Self::User,
        Self::Member,
        Self::Roles,
        Self::Emojis,
    ];

    fn name(self) -> &'static str {
        match self {
            Self::Guilds => "list_guilds",
            Self::Channels => "list_channels",
            Self::Channel => "get_channel",
            Self::User => "get_user",
            Self::Member => "get_member",
            Self::Roles => "list_roles",
            Self::Emojis => "list_emojis",
        }
    }

    fn description(self) -> &'static str {
        match self {
            Self::Guilds => "List guilds the bot is in",
            Self::Channels => "List channels in a guild",
            Self::Channel => "Get channel details",
            Self::User => "Get user information",
            Self::Member => "Get guild member information",
            Self::Roles => "List roles in a guild",
            Self::Emojis => {
                "List custom emoji available in a guild (name, id, animated flag, and the string to use in reactions/messages)"
            }
        }
    }

    fn schema(self) -> Value {
        match self {
            Self::Guilds => json!({"type":"object","properties":{}}),
            Self::Channels | Self::Roles | Self::Emojis => json!({
                "type":"object", "required":["guild_id"],
                "properties":{"guild_id":{"type":"string"}}
            }),
            Self::Channel => json!({
                "type":"object", "required":["channel_id"],
                "properties":{"channel_id":{"type":"string"}}
            }),
            Self::User => json!({
                "type":"object", "required":["user_id"],
                "properties":{"user_id":{"type":"string"}}
            }),
            Self::Member => json!({
                "type":"object", "required":["guild_id","user_id"],
                "properties":{"guild_id":{"type":"string"},"user_id":{"type":"string"}}
            }),
        }
    }

    fn parse(self, arguments: &Value) -> Result<IntrospectionOperation, ArgumentError> {
        Ok(match self {
            Self::Guilds => IntrospectionOperation::Guilds,
            Self::Channels => {
                IntrospectionOperation::Channels(parse_id(arguments, "guild_id")?.guild())
            }
            Self::Channel => {
                IntrospectionOperation::Channel(parse_id(arguments, "channel_id")?.channel())
            }
            Self::User => IntrospectionOperation::User(parse_id(arguments, "user_id")?.user()),
            Self::Member => IntrospectionOperation::Member {
                guild: parse_id(arguments, "guild_id")?.guild(),
                user: parse_id(arguments, "user_id")?.user(),
            },
            Self::Roles => IntrospectionOperation::Roles(parse_id(arguments, "guild_id")?.guild()),
            Self::Emojis => {
                IntrospectionOperation::Emojis(parse_id(arguments, "guild_id")?.guild())
            }
        })
    }
}

struct IntrospectionTool {
    operation: MetadataTool,
    services: Arc<ReplyServices>,
}

/// Builds the complete Discord metadata registrations with their resident policy.
pub(crate) fn registrations(
    services: Arc<ReplyServices>,
) -> Result<Vec<RegisteredTool>, ToolNameError> {
    MetadataTool::ALL
        .into_iter()
        .map(|operation| {
            Ok(RegisteredTool::new(
                ToolDefinition::new(
                    ToolName::new(operation.name())?,
                    operation.description(),
                    operation.schema(),
                ),
                Arc::new(IntrospectionTool {
                    operation,
                    services: services.clone(),
                }),
            )
            .with_resident_access())
        })
        .collect()
}

impl McpTool for IntrospectionTool {
    fn call<'a>(&'a self, arguments: &'a Value) -> BoxFuture<'a, Result<Value, ToolCallError>> {
        Box::pin(async move {
            let operation = self
                .operation
                .parse(arguments)
                .map_err(|source| ToolCallError {
                    kind: ToolCallErrorKind::OwnerInput(Box::new(source)),
                })?;
            let ctx = IntrospectionCtx {
                http: self.services.http().clone(),
                config: load_config(self.services.state_dir()),
            };
            Ok(match operation {
                IntrospectionOperation::Guilds => {
                    introspection_wire::guilds(introspection::list_guilds(&ctx).await)
                }
                IntrospectionOperation::Channels(guild) => {
                    introspection_wire::channels(introspection::list_channels(&ctx, guild).await)
                }
                IntrospectionOperation::Channel(channel) => {
                    introspection_wire::channel(introspection::get_channel(&ctx, channel).await)
                }
                IntrospectionOperation::User(user) => {
                    introspection_wire::user(introspection::get_user(&ctx, user).await)
                }
                IntrospectionOperation::Member { guild, user } => {
                    introspection_wire::member(introspection::get_member(&ctx, guild, user).await)
                }
                IntrospectionOperation::Roles(guild) => {
                    introspection_wire::roles(introspection::list_roles(&ctx, guild).await)
                }
                IntrospectionOperation::Emojis(guild) => {
                    introspection_wire::emojis(introspection::list_emojis(&ctx, guild).await)
                }
            })
        })
    }
}

/// Returns metadata definitions for the protocol contract fixtures.
pub(crate) fn definitions() -> impl Iterator<Item = Value> {
    MetadataTool::ALL.into_iter().map(|operation| {
        crate::mcp::protocol::tool(
            operation.name(),
            operation.description(),
            operation.schema(),
        )
    })
}
