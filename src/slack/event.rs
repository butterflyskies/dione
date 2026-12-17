//! Slack domain records and the default-deny admission policy.

use super::{
    SlackBotId, SlackChannelId, SlackTeamId, SlackTs, SlackUserId,
    wire::{EventCallback, WireMessage},
};
use crate::{
    config::DmPolicy,
    delivery::{MAX_CONTENT_BYTES, ProviderEventKey},
    timestamp::Timestamp,
};
use regex::RegexSet;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

/// The workspace and bot identity this process is installed as.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SlackInstallation {
    /// The installing workspace; events from any other workspace are denied.
    pub team_id: SlackTeamId,
    /// The bot user, whose own messages are never admitted.
    pub bot_user_id: SlackUserId,
}

/// Operator-configured access. Every set starts empty, which denies everything.
#[derive(Clone, Debug, Default)]
pub struct SlackPolicy {
    /// Channels where a mention of the bot is admitted.
    pub allowed_channels: BTreeSet<SlackChannelId>,
    /// Allowed channels where every message is admitted, mentioned or not.
    pub free_response_channels: BTreeSet<SlackChannelId>,
    /// Users and bots, by user ID, admitted beyond what a channel admits on
    /// its own: the possible DM users, and bots and external senders.
    pub allowed_users: BTreeSet<SlackUserId>,
    /// Users treated as allowed users and marked as admins to the host.
    pub admins: BTreeSet<SlackUserId>,
    /// The one allowed user or admin whose DMs are admitted. A DM is private,
    /// and this process has one host context, so it serves at most one DM user.
    pub direct_message_user: Option<SlackUserId>,
    /// What happens to a new DM from anyone else: queued for the admins,
    /// dropped, or, when DMs are off, dropped with every other DM.
    pub dm_policy: DmPolicy,
    /// Channels that admit only the listed senders, from `[[slack.channels]]`.
    /// An allowed channel without an entry admits every person from the
    /// installing workspace, as a Discord channel without `allow_from` does.
    pub channel_allow_from: BTreeMap<SlackChannelId, BTreeSet<SlackUserId>>,
    /// Senders never admitted, whatever the other lists say.
    pub ignore_from: BTreeSet<SlackUserId>,
    /// Whether Slack Connect channels and senders from other workspaces are admitted.
    pub external_users: SlackExternalUsers,
    /// Patterns from `[mentions] patterns` that direct a channel message at
    /// the bot without an `@` mention.
    pub mention_patterns: Option<RegexSet>,
}

/// Whether Dione admits Slack Connect traffic from other organizations.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SlackExternalUsers {
    /// Deny shared channels and every sender from another workspace.
    #[default]
    Deny,
    /// Admit a shared channel, and a sender from another workspace, when the
    /// ordinary channel and sender lists name them.
    AllowListed,
}

/// Who wrote a message, as admission sees them.
#[derive(Clone, Copy, Debug)]
struct Sender<'a> {
    user: &'a SlackUserId,
    /// A bot or integration wrote it.
    bot: bool,
    /// The sender belongs to another workspace.
    external: bool,
}

impl SlackPolicy {
    /// Applies Discord's sender rules, in order: the ignore list, the
    /// external-sender rule, the channel list, then the sender lists. A
    /// channel's `allow_from`, when set, decides on its own. Without one, the
    /// channel admits every person from the installing workspace, and a bot or
    /// an external sender only when `allowed_users` or `admins` lists it. A DM
    /// is admitted only from the DM user. `posted` says the message is a new
    /// post rather than an edit or delete, which decides whether a refused DM
    /// asks for access.
    fn admit(
        &self,
        sender: Sender<'_>,
        surface: SlackSurface,
        channel: &SlackChannelId,
        posted: bool,
    ) -> Result<(), Skip> {
        if self.ignore_from.contains(sender.user) {
            return Err(Skip::IgnoredSender);
        }
        if sender.external && self.external_users == SlackExternalUsers::Deny {
            return Err(Skip::ExternalSender);
        }
        let admitted = match surface {
            SlackSurface::Mention => {
                if !self.allowed_channels.contains(channel) {
                    return Err(Skip::UnlistedChannel);
                }
                match self.channel_allow_from.get(channel) {
                    Some(senders) => senders.contains(sender.user),
                    None => {
                        !(sender.bot || sender.external)
                            || self.allowed_users.contains(sender.user)
                            || self.admins.contains(sender.user)
                    }
                }
            }
            SlackSurface::DirectMessage => self.direct_message_user.as_ref() == Some(sender.user),
        };
        if admitted {
            Ok(())
        } else if sender.bot {
            Err(Skip::BotMessage)
        } else if surface == SlackSurface::DirectMessage
            && posted
            && self.dm_policy == DmPolicy::Queue
        {
            Err(Skip::AccessRequested)
        } else {
            Err(Skip::UnknownSender)
        }
    }

    /// Rechecks a destination before Dione sends or reads on a handle's behalf.
    pub(crate) fn admits_destination(&self, destination: &SlackDestination) -> bool {
        let sender = Sender {
            user: &destination.recipient,
            bot: destination.recipient_bot.is_some(),
            external: destination.recipient_external,
        };
        self.admit(sender, destination.surface, &destination.channel_id, false)
            .is_ok()
    }

    fn matches_pattern(&self, message: &WireMessage) -> bool {
        self.mention_patterns
            .as_ref()
            .zip(message.text.as_deref())
            .is_some_and(|(patterns, text)| patterns.is_match(text))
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
    /// The recipient's `bot_id` when a bot wrote the admitted message.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) recipient_bot: Option<SlackBotId>,
    /// Whether the recipient belongs to another workspace.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) recipient_external: bool,
    pub(crate) surface: SlackSurface,
}

/// One admitted message occurrence.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SlackMessage {
    pub(crate) team_id: SlackTeamId,
    pub(crate) channel_id: SlackChannelId,
    pub(crate) user_id: SlackUserId,
    /// Set when a bot wrote the message.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) bot_id: Option<SlackBotId>,
    /// Whether the sender belongs to another workspace.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) external: bool,
    pub(crate) surface: SlackSurface,
    pub(crate) message_ts: SlackTs,
    /// The thread root: the message itself when it did not start in a thread.
    pub(crate) thread_ts: SlackTs,
    pub(crate) revision: SlackRevision,
    /// When Slack says the post, edit, or deletion happened, if it said.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) event_ts: Option<SlackTs>,
    /// The message text, empty for a deletion.
    pub(crate) text: String,
    pub(crate) is_admin: bool,
    /// The sender's Slack display name, when Slack or a lookup gave one.
    /// It names the sender to the host and never grants authority.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) sender_name: Option<String>,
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

    /// When the event happened, in the configured `timezone`. A deletion
    /// Slack did not date is dated now.
    pub(crate) fn occurred_at(&self, config: &crate::config::LoadedConfig) -> Timestamp {
        let utc = self
            .event_ts
            .as_ref()
            .and_then(SlackTs::to_utc)
            .unwrap_or_else(chrono::Utc::now);
        config.localize_utc(&utc)
    }

    pub(crate) fn destination(&self) -> SlackDestination {
        SlackDestination {
            team_id: self.team_id.clone(),
            channel_id: self.channel_id.clone(),
            thread_ts: self.thread_ts.clone(),
            recipient: self.user_id.clone(),
            recipient_bot: self.bot_id.clone(),
            recipient_external: self.external,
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
    /// A bot or integration that is not admitted here wrote this message.
    BotMessage,
    /// The sender is on `ignore_from`.
    IgnoredSender,
    /// A mention arrived in a channel that is not allowed.
    UnlistedChannel,
    /// The sender is not admitted here: not on the channel's `allow_from`,
    /// an external sender no list names, or not the DM user.
    UnknownSender,
    /// A new DM from a person who is not the DM user, under
    /// `dm_policy = "queue"`: the bridge records an access request.
    AccessRequested,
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

/// Message subtypes that post a new message.
const POSTED_SUBTYPES: [Option<&str>; 4] = [
    None,
    Some("thread_broadcast"),
    Some("file_share"),
    Some("bot_message"),
];

/// Applies the default-deny policy to one Events API callback.
///
/// `posted_in` says whether Dione has posted in a thread of a channel. A
/// message in such a thread is directed at Dione, as a reply to the
/// construct's message is on Discord.
pub(crate) fn classify(
    installation: &SlackInstallation,
    policy: &SlackPolicy,
    posted_in: &dyn Fn(&SlackChannelId, &SlackTs) -> bool,
    callback: &EventCallback,
) -> Result<SlackMessage, Skip> {
    if callback.kind != "event_callback" {
        return Err(Skip::Unsupported);
    }
    let team_id = SlackTeamId::parse(&callback.team_id).map_err(|_| Skip::Malformed)?;
    if team_id != installation.team_id {
        return Err(Skip::OtherWorkspace);
    }
    if callback.is_ext_shared_channel == Some(true)
        && policy.external_users == SlackExternalUsers::Deny
    {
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
    let in_dione_thread = |message: &WireMessage| {
        message
            .thread_ts
            .as_deref()
            .and_then(|thread| SlackTs::parse(thread.to_owned()).ok())
            .is_some_and(|thread| posted_in(&channel_id, &thread))
    };
    let directed = |message: &WireMessage| {
        mentions_bot(message) || policy.matches_pattern(message) || in_dione_thread(message)
    };
    let subtype = event.subtype.as_deref();
    let (message, message_ts, revision, text) = match event.kind.as_str() {
        "app_mention" if free_response => return Err(Skip::DuplicateMention),
        "app_mention" if !direct && POSTED_SUBTYPES.contains(&subtype) => {
            let ts = parse_ts(event.message.ts.as_deref())?;
            (
                &event.message,
                ts,
                SlackRevision::Posted,
                text_of(&event.message),
            )
        }
        "message" if POSTED_SUBTYPES.contains(&subtype) => {
            // A posted `@` mention is admitted from its `app_mention`, so in a
            // mention-only channel only a configured pattern or a thread
            // Dione posted in directs the `message` copy.
            if !direct
                && !free_response
                && (mentions_bot(&event.message) || !directed(&event.message))
            {
                return Err(Skip::NotDirected);
            }
            let ts = parse_ts(event.message.ts.as_deref())?;
            (
                &event.message,
                ts,
                SlackRevision::Posted,
                text_of(&event.message),
            )
        }
        "message" if subtype == Some("message_changed") => {
            let current = event.changed.as_deref().ok_or(Skip::Malformed)?;
            if !direct
                && !free_response
                && !directed(current)
                && !event.previous.as_deref().is_some_and(directed)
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
        "message" if subtype == Some("message_deleted") => {
            let previous = event.previous.as_deref().ok_or(Skip::Malformed)?;
            if !direct && !free_response && !directed(previous) {
                return Err(Skip::NotDirected);
            }
            let ts = parse_ts(event.deleted_ts.as_deref())?;
            (previous, ts, SlackRevision::Deleted, String::new())
        }
        _ => return Err(Skip::Unsupported),
    };
    let bot_id = match message.bot_id.as_deref() {
        Some(bot) => Some(SlackBotId::parse(bot.to_owned()).map_err(|_| Skip::BotMessage)?),
        None => None,
    };
    let user_id = match message.user.as_deref() {
        Some(user) => SlackUserId::parse(user.to_owned()).map_err(|_| Skip::Malformed)?,
        None if bot_id.is_some() => return Err(Skip::BotMessage),
        None => return Err(Skip::Malformed),
    };
    if user_id == installation.bot_user_id {
        return Err(Skip::OwnMessage);
    }
    let sender_external = [&message.user_team, &message.source_team]
        .into_iter()
        .flatten()
        .any(|team| team != installation.team_id.as_str());
    let sender = Sender {
        user: &user_id,
        bot: bot_id.is_some(),
        external: sender_external,
    };
    let surface = if direct {
        SlackSurface::DirectMessage
    } else {
        SlackSurface::Mention
    };
    policy.admit(
        sender,
        surface,
        &channel_id,
        revision == SlackRevision::Posted,
    )?;
    if text.len() > MAX_CONTENT_BYTES {
        return Err(Skip::Oversize);
    }
    let thread_ts = match message.thread_ts.as_deref() {
        Some(thread) => parse_ts(Some(thread))?,
        None => message_ts.clone(),
    };
    let event_ts = match (event.event_ts.as_deref(), &revision) {
        (Some(ts), _) => Some(parse_ts(Some(ts))?),
        (None, SlackRevision::Posted) => Some(message_ts.clone()),
        (None, SlackRevision::Edited { edited_ts }) => Some(edited_ts.clone()),
        (None, SlackRevision::Deleted) => None,
    };
    Ok(SlackMessage {
        is_admin: bot_id.is_none() && policy.admins.contains(&user_id),
        team_id,
        channel_id,
        user_id,
        bot_id,
        external: sender_external,
        surface,
        message_ts,
        thread_ts,
        revision,
        event_ts,
        text,
        sender_name: message
            .user_profile
            .as_ref()
            .and_then(|profile| profile.shown_name()),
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
