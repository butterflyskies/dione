//! Discord metadata reads with typed observations and failure targets.

use super::visibility::VisibilityRequest;
use crate::{config::LoadedConfig, timestamp::Timestamp};
use serenity::{
    http::Http,
    model::{
        channel::{Channel, ChannelType, GuildChannel, PermissionOverwrite},
        guild::{Emoji, GuildInfo, Role},
        id::{ChannelId, GuildId, RoleId, UserId},
        user::User,
    },
};
use std::{fmt, sync::Arc};
use thiserror::Error;

/// Dependencies selected at tool-call entry.
pub(crate) struct IntrospectionCtx {
    pub(crate) http: Arc<Http>,
    pub(crate) config: Arc<LoadedConfig>,
}

/// A channel's category and resolved name.
#[derive(Debug)]
pub(crate) enum ChannelObservation {
    Guild {
        id: ChannelId,
        guild_id: GuildId,
        name: String,
        permission_overwrites: Vec<PermissionOverwrite>,
        thread_parent: Option<ChannelId>,
    },
    Private {
        id: ChannelId,
        name: String,
    },
    Unknown {
        id: ChannelId,
    },
}

/// A guild member with a join time localized using the call's configuration.
#[derive(Debug)]
pub(crate) struct MemberObservation {
    pub(crate) user_id: UserId,
    pub(crate) username: String,
    pub(crate) nick: Option<String>,
    pub(crate) roles: Vec<RoleId>,
    pub(crate) joined_at: Option<Timestamp>,
}

/// A metadata read and its required targets.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum IntrospectionOperation {
    Guilds,
    Channels(GuildId),
    Channel(ChannelId),
    User(UserId),
    Member { guild: GuildId, user: UserId },
    Roles(GuildId),
    Emojis(GuildId),
    Visibility(VisibilityRequest),
    Audience(ChannelId),
}

impl fmt::Display for IntrospectionOperation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Guilds => f.write_str("list guilds"),
            Self::Channels(guild) => write!(f, "list channels in guild {guild}"),
            Self::Channel(channel) => write!(f, "get channel {channel}"),
            Self::User(user) => write!(f, "get user {user}"),
            Self::Member { guild, user } => write!(f, "get member {user} in guild {guild}"),
            Self::Roles(guild) => write!(f, "list roles in guild {guild}"),
            Self::Emojis(guild) => write!(f, "list emojis in guild {guild}"),
            Self::Visibility(request) => {
                write!(f, "check visibility of channel {}", request.channel())
            }
            Self::Audience(channel) => write!(f, "read effective audience of channel {channel}"),
        }
    }
}

/// A metadata read failure with its typed target and original cause.
#[derive(Debug, Error)]
#[error("failed to {operation}")]
pub(crate) struct IntrospectionError {
    pub(crate) operation: IntrospectionOperation,
    #[source]
    pub(crate) kind: IntrospectionErrorKind,
}

/// The cause of a metadata read failure.
#[derive(Debug, Error)]
pub(crate) enum IntrospectionErrorKind {
    #[error(transparent)]
    Discord(Box<serenity::Error>),
}

impl IntrospectionError {
    fn discord(operation: IntrospectionOperation, cause: serenity::Error) -> Self {
        Self {
            operation,
            kind: IntrospectionErrorKind::Discord(Box::new(cause)),
        }
    }
}

/// Lists the SDK's default page of guilds in response order.
pub(crate) async fn list_guilds(
    ctx: &IntrospectionCtx,
) -> Result<Vec<GuildInfo>, IntrospectionError> {
    ctx.http
        .get_guilds(None, None)
        .await
        .map_err(|cause| IntrospectionError::discord(IntrospectionOperation::Guilds, cause))
}

/// Lists a guild's channels in response order.
pub(crate) async fn list_channels(
    ctx: &IntrospectionCtx,
    guild: GuildId,
) -> Result<Vec<GuildChannel>, IntrospectionError> {
    ctx.http.get_channels(guild).await.map_err(|cause| {
        IntrospectionError::discord(IntrospectionOperation::Channels(guild), cause)
    })
}

/// Reads a channel, resolving private-channel names through the SDK.
pub(crate) async fn get_channel(
    ctx: &IntrospectionCtx,
    channel: ChannelId,
) -> Result<ChannelObservation, IntrospectionError> {
    let channel = ctx.http.get_channel(channel).await.map_err(|cause| {
        IntrospectionError::discord(IntrospectionOperation::Channel(channel), cause)
    })?;
    Ok(match channel {
        Channel::Guild(channel) => ChannelObservation::Guild {
            id: channel.id,
            guild_id: channel.guild_id,
            name: channel.name,
            permission_overwrites: channel.permission_overwrites,
            thread_parent: if is_thread(channel.kind) {
                channel.parent_id
            } else {
                None
            },
        },
        Channel::Private(channel) => ChannelObservation::Private {
            id: channel.id,
            name: channel.name(),
        },
        channel => ChannelObservation::Unknown { id: channel.id() },
    })
}

/// Reads a user's metadata.
pub(crate) async fn get_user(
    ctx: &IntrospectionCtx,
    user: UserId,
) -> Result<User, IntrospectionError> {
    ctx.http
        .get_user(user)
        .await
        .map_err(|cause| IntrospectionError::discord(IntrospectionOperation::User(user), cause))
}

/// Reads a guild member and localizes the optional join time.
pub(crate) async fn get_member(
    ctx: &IntrospectionCtx,
    guild: GuildId,
    user: UserId,
) -> Result<MemberObservation, IntrospectionError> {
    let member = ctx.http.get_member(guild, user).await.map_err(|cause| {
        IntrospectionError::discord(IntrospectionOperation::Member { guild, user }, cause)
    })?;
    let joined_at = member
        .joined_at
        .and_then(|timestamp| match timestamp.to_rfc3339() {
            Some(timestamp) => Some(ctx.config.localize_rfc3339(&timestamp)),
            None => {
                tracing::warn!(
                    user_id = user.get(),
                    "joined_at Timestamp failed to_rfc3339(); omitting field"
                );
                None
            }
        });
    Ok(MemberObservation {
        user_id: member.user.id,
        username: member.user.name,
        nick: member.nick,
        roles: member.roles,
        joined_at,
    })
}

/// Lists a guild's roles in response order.
pub(crate) async fn list_roles(
    ctx: &IntrospectionCtx,
    guild: GuildId,
) -> Result<Vec<Role>, IntrospectionError> {
    ctx.http
        .get_guild_roles(guild)
        .await
        .map_err(|cause| IntrospectionError::discord(IntrospectionOperation::Roles(guild), cause))
}

pub(crate) fn is_thread(kind: ChannelType) -> bool {
    matches!(
        kind,
        ChannelType::PublicThread | ChannelType::PrivateThread | ChannelType::NewsThread
    )
}

/// Lists a guild's custom emojis in response order.
pub(crate) async fn list_emojis(
    ctx: &IntrospectionCtx,
    guild: GuildId,
) -> Result<Vec<Emoji>, IntrospectionError> {
    ctx.http
        .get_emojis(guild)
        .await
        .map_err(|cause| IntrospectionError::discord(IntrospectionOperation::Emojis(guild), cause))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_thread_kinds_count_as_threads() {
        assert!(is_thread(ChannelType::PublicThread));
        assert!(is_thread(ChannelType::PrivateThread));
        assert!(is_thread(ChannelType::NewsThread));
        assert!(!is_thread(ChannelType::Text));
        assert!(!is_thread(ChannelType::Category));
    }
}
