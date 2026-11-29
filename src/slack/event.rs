//! Slack domain records and the default-deny admission policy.

use super::{
    SlackChannelId, SlackTeamId, SlackTs, SlackUserId,
    wire::{EventCallback, WireMessage},
};
use crate::delivery::ProviderEventKey;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

/// The workspace and bot identity this process is installed as.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SlackInstallation {
    /// The installing workspace; events from any other workspace are denied.
    pub team_id: SlackTeamId,
    /// The bot user, whose own messages are never admitted.
    pub bot_user_id: SlackUserId,
}

/// Operator-configured access. Every set starts empty, which denies everything.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SlackPolicy {
    /// Channels where a mention of the bot is admitted.
    pub allowed_channels: BTreeSet<SlackChannelId>,
    /// Allowed channels where every message is admitted, mentioned or not.
    pub free_response_channels: BTreeSet<SlackChannelId>,
    /// Users whose mentions and DMs are admitted.
    pub allowed_users: BTreeSet<SlackUserId>,
    /// Users admitted everywhere senders are, and marked as admins to the host.
    pub admins: BTreeSet<SlackUserId>,
    /// The one allowed user or admin whose DMs are admitted. A DM is private,
    /// and this process has one host context, so it serves at most one DM user.
    pub direct_message_user: Option<SlackUserId>,
}

impl SlackPolicy {
    fn admits_sender(&self, user: &SlackUserId, surface: SlackSurface) -> bool {
        (self.allowed_users.contains(user) || self.admins.contains(user))
            && match surface {
                SlackSurface::Mention => true,
                SlackSurface::DirectMessage => self.direct_message_user.as_ref() == Some(user),
            }
    }

    /// Rechecks a destination before Dione sends or reads on a handle's behalf.
    pub(crate) fn admits_destination(&self, destination: &SlackDestination) -> bool {
        self.admits_sender(&destination.recipient, destination.surface)
            && match destination.surface {
                SlackSurface::Mention => self.allowed_channels.contains(&destination.channel_id),
                SlackSurface::DirectMessage => true,
            }
    }
}

/// How a message reached the bot.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SlackSurface {
    /// A message in an allowed channel: an `@` mention, or any message in a
    /// free-response channel.
    Mention,
    /// A direct message to the bot.
    DirectMessage,
}

impl SlackSurface {
    /// The snake-case name hosts show, matching the serialized form.
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Mention => "mention",
            Self::DirectMessage => "direct_message",
        }
    }
}

/// Which lifecycle step of one message an event reports.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum SlackRevision {
    /// The message was first posted.
    Posted,
    /// The sender edited the message; each edit has its own timestamp.
    Edited {
        /// When the edit happened.
        edited_ts: SlackTs,
    },
    /// The sender deleted the message.
    Deleted,
}

impl SlackRevision {
    pub(crate) fn label(&self) -> &'static str {
        match self {
            Self::Posted => "posted",
            Self::Edited { .. } => "edited",
            Self::Deleted => "deleted",
        }
    }
}

/// Where a reply to one admitted message goes, fixed when Dione admits it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SlackDestination {
    pub(crate) team_id: SlackTeamId,
    pub(crate) channel_id: SlackChannelId,
    pub(crate) thread_ts: SlackTs,
    pub(crate) recipient: SlackUserId,
    pub(crate) surface: SlackSurface,
}

/// One admitted message occurrence.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SlackMessage {
    pub(crate) team_id: SlackTeamId,
    pub(crate) channel_id: SlackChannelId,
    pub(crate) user_id: SlackUserId,
    pub(crate) surface: SlackSurface,
    pub(crate) message_ts: SlackTs,
    /// The thread root: the message itself when it did not start in a thread.
    pub(crate) thread_ts: SlackTs,
    pub(crate) revision: SlackRevision,
    /// The message text, empty for a deletion.
    pub(crate) text: String,
    pub(crate) is_admin: bool,
}

impl SlackMessage {
    pub(crate) fn key(&self) -> ProviderEventKey {
        ProviderEventKey::Slack {
            team_id: self.team_id.clone(),
            channel_id: self.channel_id.clone(),
            message_ts: self.message_ts.clone(),
            revision: self.revision.clone(),
        }
    }

    pub(crate) fn destination(&self) -> SlackDestination {
        SlackDestination {
            team_id: self.team_id.clone(),
            channel_id: self.channel_id.clone(),
            thread_ts: self.thread_ts.clone(),
            recipient: self.user_id.clone(),
            surface: self.surface,
        }
    }
}

/// Why an event was not admitted. Logged without message content.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Skip {
    /// The event came from a workspace other than the installation's.
    OtherWorkspace,
    /// The channel is shared with another organization through Slack Connect.
    SharedChannel,
    /// The sender belongs to another workspace.
    ExternalSender,
    /// The bot wrote this message.
    OwnMessage,
    /// Another bot or integration wrote this message.
    BotMessage,
    /// A mention arrived in a channel that is not allowed.
    UnlistedChannel,
    /// The sender is neither an allowed user nor an admin.
    UnknownSender,
    /// A channel message that does not mention the bot.
    NotDirected,
    /// An `app_mention` in a free-response channel, which admits the same post
    /// from its `message` event instead.
    DuplicateMention,
    /// A change that is not a user edit, such as a link unfurl.
    NotEdited,
    /// The event is larger than the resident notification contract allows.
    Oversize,
    /// An event type or subtype Dione does not handle.
    Unsupported,
    /// A required field was missing or malformed.
    Malformed,
}

const MAX_TEXT_BYTES: usize = 262_144;

/// Applies the default-deny policy to one Events API callback.
pub(crate) fn classify(
    installation: &SlackInstallation,
    policy: &SlackPolicy,
    callback: &EventCallback,
) -> Result<SlackMessage, Skip> {
    if callback.kind != "event_callback" {
        return Err(Skip::Unsupported);
    }
    let team_id = SlackTeamId::parse(&callback.team_id).map_err(|_| Skip::Malformed)?;
    if team_id != installation.team_id {
        return Err(Skip::OtherWorkspace);
    }
    if callback.is_ext_shared_channel == Some(true) {
        return Err(Skip::SharedChannel);
    }
    let event = &callback.event;
    let channel_id =
        SlackChannelId::parse(event.channel.as_deref().ok_or(Skip::Malformed)?.to_owned())
            .map_err(|_| Skip::Malformed)?;
    let direct = event.channel_type.as_deref() == Some("im");
    let free_response = !direct && policy.free_response_channels.contains(&channel_id);
    let mention = format!("<@{}>", installation.bot_user_id);
    let mentions_bot = |message: &WireMessage| {
        message
            .text
            .as_deref()
            .is_some_and(|text| text.contains(&mention))
    };
    let (message, message_ts, revision, text) =
        match (event.kind.as_str(), event.subtype.as_deref()) {
            ("app_mention", _) if free_response => return Err(Skip::DuplicateMention),
            ("app_mention", None | Some("thread_broadcast" | "file_share")) if !direct => {
                let ts = parse_ts(event.message.ts.as_deref())?;
                (
                    &event.message,
                    ts,
                    SlackRevision::Posted,
                    text_of(&event.message),
                )
            }
            ("message", None | Some("thread_broadcast" | "file_share"))
                if direct || free_response =>
            {
                let ts = parse_ts(event.message.ts.as_deref())?;
                (
                    &event.message,
                    ts,
                    SlackRevision::Posted,
                    text_of(&event.message),
                )
            }
            ("message", Some("message_changed")) => {
                let current = event.changed.as_deref().ok_or(Skip::Malformed)?;
                if !direct
                    && !free_response
                    && !mentions_bot(current)
                    && !event.previous.as_deref().is_some_and(mentions_bot)
                {
                    return Err(Skip::NotDirected);
                }
                let edited_ts = current
                    .edited
                    .as_ref()
                    .ok_or(Skip::NotEdited)
                    .and_then(|edited| parse_ts(edited.ts.as_deref()))?;
                let ts = parse_ts(current.ts.as_deref())?;
                (
                    current,
                    ts,
                    SlackRevision::Edited { edited_ts },
                    text_of(current),
                )
            }
            ("message", Some("message_deleted")) => {
                let previous = event.previous.as_deref().ok_or(Skip::Malformed)?;
                if !direct && !free_response && !mentions_bot(previous) {
                    return Err(Skip::NotDirected);
                }
                let ts = parse_ts(event.deleted_ts.as_deref())?;
                (previous, ts, SlackRevision::Deleted, String::new())
            }
            ("message", Some("bot_message")) => return Err(Skip::BotMessage),
            ("message", None) => return Err(Skip::NotDirected),
            _ => return Err(Skip::Unsupported),
        };
    if message.bot_id.is_some() {
        return Err(Skip::BotMessage);
    }
    let user_id = SlackUserId::parse(message.user.as_deref().ok_or(Skip::Malformed)?.to_owned())
        .map_err(|_| Skip::Malformed)?;
    if user_id == installation.bot_user_id {
        return Err(Skip::OwnMessage);
    }
    for team in [&message.user_team, &message.source_team]
        .into_iter()
        .flatten()
    {
        if team != installation.team_id.as_str() {
            return Err(Skip::ExternalSender);
        }
    }
    let surface = if direct {
        SlackSurface::DirectMessage
    } else {
        if !policy.allowed_channels.contains(&channel_id) {
            return Err(Skip::UnlistedChannel);
        }
        SlackSurface::Mention
    };
    if !policy.admits_sender(&user_id, surface) {
        return Err(Skip::UnknownSender);
    }
    if text.len() > MAX_TEXT_BYTES {
        return Err(Skip::Oversize);
    }
    let thread_ts = match message.thread_ts.as_deref() {
        Some(thread) => parse_ts(Some(thread))?,
        None => message_ts.clone(),
    };
    Ok(SlackMessage {
        is_admin: policy.admins.contains(&user_id),
        team_id,
        channel_id,
        user_id,
        surface,
        message_ts,
        thread_ts,
        revision,
        text,
    })
}

fn parse_ts(value: Option<&str>) -> Result<SlackTs, Skip> {
    SlackTs::parse(value.ok_or(Skip::Malformed)?.to_owned()).map_err(|_| Skip::Malformed)
}

fn text_of(message: &WireMessage) -> String {
    message.text.clone().unwrap_or_default()
}

#[cfg(test)]
#[path = "event_tests.rs"]
mod tests;
