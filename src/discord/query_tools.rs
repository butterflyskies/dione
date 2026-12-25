//! Discord-owned history, attachment, and search tool boundary.
use super::{
    ids::{Snowflake, SnowflakeError},
    messaging::{
        queries,
        search::{self, SearchPreparationError, SearchRequest},
    },
    query_wire,
    reply_tool::ReplyServices,
    search_wire::{self, SearchInputErrorKind},
    tool_arguments::{ArgumentError, parse_id},
};
use crate::{
    config::load_config,
    core::ModuleInstanceId,
    mcp::tool_registry::{
        McpTool, RegisteredTool, ToolCallError, ToolCallErrorKind, ToolName, ToolSet, required_str,
        resident_registrations,
    },
};
use futures_util::future::BoxFuture;
use serde_json::{Value, json};
use serenity::model::id::{ChannelId, MessageId};
use std::sync::Arc;
use thiserror::Error;

#[derive(Clone, Copy)]
enum QueryTool {
    Messages,
    NewSince,
    Pins,
    Download,
    Message,
    Reactions,
    Search,
}
impl ToolSet for QueryTool {
    const ALL: &'static [Self] = &[
        Self::Messages,
        Self::NewSince,
        Self::Pins,
        Self::Download,
        Self::Message,
        Self::Reactions,
        Self::Search,
    ];
    fn name(self) -> ToolName {
        match self {
            Self::Messages => const { ToolName::fixed("fetch_messages") },
            Self::NewSince => const { ToolName::fixed("fetch_new_since") },
            Self::Pins => const { ToolName::fixed("fetch_pins") },
            Self::Download => const { ToolName::fixed("download_attachment") },
            Self::Message => const { ToolName::fixed("get_message") },
            Self::Reactions => const { ToolName::fixed("get_reactions") },
            Self::Search => const { ToolName::fixed("search_messages") },
        }
    }
    fn description(self) -> &'static str {
        match self {
            Self::Messages => {
                "Fetch messages from a channel. Returns messages oldest-first. Without cursors, returns the most recent messages. With before/after, paginates through history; use the first returned id as the next before cursor (backward) or the last returned id as the next after cursor (forward). before and after are mutually exclusive. count and has_more (a hint, not a guarantee) are included when a cursor is provided."
            }
            Self::NewSince => {
                "Fetch only messages newer than a known message ID (cursor-based). Returns messages oldest-first with a count and a has_more pagination hint; the id of the last returned message is the next cursor."
            }
            Self::Pins => {
                "Fetch every pinned message visible in a channel, oldest-first. Pins are retrieved explicitly and are not injected into context automatically."
            }
            Self::Download => "Download all attachments from a message to the inbox",
            Self::Message => "Retrieve a single message",
            Self::Reactions => {
                "List the IDs of everyone who reacted to a message with one emoji, super reactions included. The list is complete, or the call returns an error. A reaction that was taken back is not listed. People on `ignore_from` are listed too: check the IDs before you take a reaction as approval."
            }
            Self::Search => {
                "Search messages in a guild. At least one filter required. Covers only configured channels and their threads; others named in channel_id are left out. Refused if no channel is left, or if the search covers more than 500 channels and threads: name fewer. Fails if Discord doesn't give the list of the server's channels. A thread Dione hasn't seen since it started may be missed unless you name it. The answer may be incomplete if it has `not_searched`: configured channels that Discord couldn't look up just now. Search again later for those."
            }
        }
    }
    fn schema(self) -> Value {
        match self {
            Self::Messages => json!({
                "type": "object",
                "required": ["channel_id"],
                "properties": {
                    "response_version": { "type": "integer", "enum": [1, 2], "default": 1, "description": "Version 2 includes source-qualified context, native metadata, and explicit availability." },
                    "channel_id": { "type": "string" },
                    "before": { "type": "string", "description": "Discord message ID (snowflake); return messages older than this ID. Mutually exclusive with after." },
                    "after": { "type": "string", "description": "Discord message ID (snowflake); return messages newer than this ID. Mutually exclusive with before." },
                    "limit": { "type": "integer", "default": 20, "maximum": 100 }
                }
            }),
            Self::NewSince => json!({
                "type": "object",
                "required": ["channel_id", "after_message_id"],
                "properties": {
                    "channel_id": { "type": "string", "description": "Discord channel ID" },
                    "after_message_id": { "type": "string", "description": "Discord message ID (snowflake); only messages after this ID are returned" },
                    "limit": { "type": "integer", "default": 20, "maximum": 100 }
                }
            }),
            Self::Pins => json!({
                "type": "object",
                "required": ["channel_id"],
                "properties": {
                    "channel_id": { "type": "string", "description": "Discord channel ID" }
                }
            }),
            Self::Download => json!({
                "type": "object",
                "required": ["channel_id", "message_id"],
                "properties": {
                    "channel_id": { "type": "string" },
                    "message_id": { "type": "string" }
                }
            }),
            Self::Message => json!({
                "type": "object",
                "required": ["channel_id", "message_id"],
                "properties": {
                    "response_version": { "type": "integer", "enum": [1, 2], "default": 1, "description": "Version 2 includes source-qualified context, native metadata, and explicit availability." },
                    "channel_id": { "type": "string" },
                    "message_id": { "type": "string" }
                }
            }),
            Self::Reactions => json!({
                "type": "object",
                "required": ["channel_id", "message_id", "emoji"],
                "properties": {
                    "channel_id": { "type": "string" },
                    "message_id": { "type": "string" },
                    "emoji": { "type": "string", "description": "The emoji exactly as `reactions` shows it on the message: some, such as ▶️ and ❤️, have two spellings that look alike. A custom one is <:name:id>." }
                }
            }),
            Self::Search => json!({
                "type": "object",
                "required": ["guild_id"],
                "properties": {
                    "guild_id": { "type": "string", "description": "Discord guild (server) ID to search" },
                    "content": { "type": "string", "description": "Text content to search for" },
                    "author_id": {
                        "description": "Filter by message author ID(s). Single string/number or array.",
                        "oneOf": [
                            { "type": "string" },
                            { "type": "array", "items": { "type": "string" } }
                        ]
                    },
                    "mentions": {
                        "description": "Filter by mentioned user ID(s). Single string/number or array.",
                        "oneOf": [
                            { "type": "string" },
                            { "type": "array", "items": { "type": "string" } }
                        ]
                    },
                    "has": {
                        "type": "array",
                        "items": { "type": "string", "enum": ["link", "embed", "file", "video", "image", "sound", "sticker"] },
                        "description": "Filter by attachment type"
                    },
                    "before": { "type": "string", "description": "ISO 8601 date (YYYY-MM-DD); return messages before this date" },
                    "after": { "type": "string", "description": "ISO 8601 date (YYYY-MM-DD); return messages after this date" },
                    "channel_id": {
                        "description": "Filter to specific channel ID(s). Single string/number or array.",
                        "oneOf": [
                            { "type": "string" },
                            { "type": "array", "items": { "type": "string" } }
                        ]
                    },
                    "pinned": { "type": "boolean", "description": "Filter to pinned (true) or unpinned (false) messages" },
                    "sort_by": { "type": "string", "enum": ["timestamp", "relevance"], "description": "Sort field (default: timestamp)" },
                    "sort_order": { "type": "string", "enum": ["asc", "desc"], "description": "Sort direction (default: desc)" },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 25, "default": 25, "description": "Results per page (1-25)" },
                    "offset": { "type": "integer", "minimum": 0, "maximum": 9975, "default": 0, "description": "Pagination offset (0-9975)" }
                }
            }),
        }
    }
}

#[derive(Debug, Error)]
#[error("invalid {field}: {kind}")]
struct CursorError {
    field: &'static str,
    #[source]
    kind: SnowflakeError,
}
fn parse_strict_optional_id(
    args: &Value,
    field: &'static str,
) -> Result<Option<Snowflake>, CursorError> {
    args.get(field)
        .map(|value| Snowflake::from_json(value).map_err(|kind| CursorError { field, kind }))
        .transpose()
}
fn parse_limit(args: &Value, default: u8) -> u8 {
    args.get("limit")
        .and_then(Value::as_u64)
        .map(|value| value.clamp(1, 100) as u8)
        .unwrap_or(default)
}
#[derive(Debug, Error)]
#[error("{kind}")]
struct QueryInputError {
    #[source]
    kind: QueryInputErrorKind,
}
#[derive(Debug, Error)]
enum QueryInputErrorKind {
    #[error("response_version must be the integer 1 or 2")]
    ResponseVersion,
    #[error("{0}")]
    Argument(#[source] ArgumentError),
    #[error("{0}")]
    Cursor(#[source] CursorError),
    #[error("invalid search params: {}", .0.inner())]
    Search(#[source] serde_path_to_error::Error<serde_json::Error>),
}
impl From<ArgumentError> for QueryInputError {
    fn from(source: ArgumentError) -> Self {
        Self {
            kind: QueryInputErrorKind::Argument(source),
        }
    }
}
impl From<CursorError> for QueryInputError {
    fn from(source: CursorError) -> Self {
        Self {
            kind: QueryInputErrorKind::Cursor(source),
        }
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ResponseVersion {
    Legacy,
    ContextV2,
}
impl ResponseVersion {
    fn parse(args: &Value) -> Result<Self, QueryInputError> {
        match args.get("response_version") {
            None => Ok(Self::Legacy),
            Some(value) => match value.as_u64() {
                Some(1) => Ok(Self::Legacy),
                Some(2) => Ok(Self::ContextV2),
                _ => Err(QueryInputError {
                    kind: QueryInputErrorKind::ResponseVersion,
                }),
            },
        }
    }
}
enum QueryRequest {
    Messages {
        version: ResponseVersion,
        channel: ChannelId,
        before: Option<MessageId>,
        after: Option<MessageId>,
        limit: u8,
    },
    NewSince {
        channel: ChannelId,
        after: MessageId,
        limit: u8,
    },
    Pins(ChannelId),
    Download {
        channel: ChannelId,
        message: MessageId,
    },
    Message {
        version: ResponseVersion,
        channel: ChannelId,
        message: MessageId,
    },
    Reactions {
        channel: ChannelId,
        message: MessageId,
        emoji: String,
    },
    Search(SearchRequest),
    SearchRejected(SearchPreparationError),
}
impl QueryTool {
    fn parse(self, args: &Value) -> Result<QueryRequest, QueryInputError> {
        Ok(match self {
            Self::Messages => QueryRequest::Messages {
                version: ResponseVersion::parse(args)?,
                channel: parse_id(args, "channel_id")?.channel(),
                before: parse_strict_optional_id(args, "before")?.map(Snowflake::message),
                after: parse_strict_optional_id(args, "after")?.map(Snowflake::message),
                limit: parse_limit(args, 20),
            },
            Self::NewSince => QueryRequest::NewSince {
                channel: parse_id(args, "channel_id")?.channel(),
                after: parse_id(args, "after_message_id")?.message(),
                limit: parse_limit(args, 20),
            },
            Self::Pins => QueryRequest::Pins(parse_id(args, "channel_id")?.channel()),
            Self::Download => QueryRequest::Download {
                channel: parse_id(args, "channel_id")?.channel(),
                message: parse_id(args, "message_id")?.message(),
            },
            Self::Message => QueryRequest::Message {
                version: ResponseVersion::parse(args)?,
                channel: parse_id(args, "channel_id")?.channel(),
                message: parse_id(args, "message_id")?.message(),
            },
            Self::Reactions => QueryRequest::Reactions {
                channel: parse_id(args, "channel_id")?.channel(),
                message: parse_id(args, "message_id")?.message(),
                emoji: required_str(args, "emoji")
                    .map_err(ArgumentError::from)?
                    .to_owned(),
            },
            Self::Search => {
                match search_wire::parse_request(parse_id(args, "guild_id")?.guild(), args) {
                    Ok(request) => QueryRequest::Search(request),
                    Err(error) => match error.kind {
                        SearchInputErrorKind::Preparation(error) => {
                            QueryRequest::SearchRejected(error)
                        }
                        SearchInputErrorKind::Deserialize(source) => {
                            return Err(QueryInputError {
                                kind: QueryInputErrorKind::Search(source),
                            });
                        }
                    },
                }
            }
        })
    }
}
struct QueryHandler {
    source: ModuleInstanceId,
    operation: QueryTool,
    services: Arc<ReplyServices>,
    search: Arc<search::SearchTransport>,
}
/// Registers the seven Discord query tools and their resident access policy.
pub(crate) fn registrations(
    services: Arc<ReplyServices>,
    source: ModuleInstanceId,
) -> Vec<RegisteredTool> {
    registrations_with_search(services, source, search::SearchTransport::default())
}
fn registrations_with_search(
    services: Arc<ReplyServices>,
    source: ModuleInstanceId,
    search: search::SearchTransport,
) -> Vec<RegisteredTool> {
    let search = Arc::new(search);
    resident_registrations(|operation| {
        Arc::new(QueryHandler {
            source: source.clone(),
            operation,
            services: services.clone(),
            search: search.clone(),
        })
    })
}
impl McpTool for QueryHandler {
    fn call<'a>(&'a self, arguments: &'a Value) -> BoxFuture<'a, Result<Value, ToolCallError>> {
        Box::pin(async move {
            let request = self
                .operation
                .parse(arguments)
                .map_err(|source| ToolCallError {
                    kind: ToolCallErrorKind::OwnerInput(Box::new(source)),
                })?;
            let ctx = self
                .services
                .messaging_ctx(load_config(self.services.state_dir()));
            Ok(match request {
                QueryRequest::Messages {
                    version,
                    channel,
                    before,
                    after,
                    limit,
                } => {
                    let result = queries::fetch_messages(&ctx, channel, before, after, limit).await;
                    match version {
                        ResponseVersion::Legacy => query_wire::fetched(result),
                        ResponseVersion::ContextV2 => query_wire::fetched_v2(result, &self.source),
                    }
                }
                QueryRequest::NewSince {
                    channel,
                    after,
                    limit,
                } => query_wire::fetched(
                    queries::fetch_messages(&ctx, channel, None, Some(after), limit).await,
                ),
                QueryRequest::Pins(channel) => {
                    query_wire::pins(queries::fetch_pins(&ctx, channel).await)
                }
                QueryRequest::Download { channel, message } => query_wire::downloaded(
                    queries::download_attachment(&ctx, channel, message).await,
                ),
                QueryRequest::Message {
                    version,
                    channel,
                    message,
                } => {
                    let result = queries::get_message(&ctx, channel, message).await;
                    match version {
                        ResponseVersion::Legacy => query_wire::retrieved(result),
                        ResponseVersion::ContextV2 => {
                            query_wire::retrieved_v2(result, &self.source)
                        }
                    }
                }
                QueryRequest::Reactions {
                    channel,
                    message,
                    emoji,
                } => query_wire::reactions(
                    &emoji,
                    queries::get_reactions(&ctx, channel, message, &emoji).await,
                ),
                QueryRequest::Search(request) => {
                    search_wire::result(self.search.search_messages(&ctx, request).await)
                }
                QueryRequest::SearchRejected(error) => search_wire::invalid_request(error),
            })
        })
    }
}
#[cfg(test)]
#[path = "query_tools_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "query_context_tests.rs"]
mod context_tests;
