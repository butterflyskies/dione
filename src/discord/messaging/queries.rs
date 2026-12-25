//! Authorized Discord reads, message observations, and attachment downloads.

use super::{
    super::{
        events::{forwarded_snapshot, is_reply_reference, judge_forward},
        ids::{actor_ref, conversation_ref, message_ref},
    },
    MessagingCtx, MessagingError, MessagingErrorKind, check_outbound, parse_reaction_type,
};
use crate::{
    config::LoadedConfig,
    core::{
        self, ModuleInstanceId,
        context::{
            Availability, ContextMetadata, ContextObservation, HistoryDirection, HistoryQuery,
            ObservationExtent, ObservationOrigin, PageMetadata, ReferenceConsistency,
            ReferenceObservation, ReferenceRelation, ResolvedReference, SenderObservation,
            UnavailableReason,
        },
        events::RichEmbeds,
    },
    evidence::{OfferedSentex, parse_offered_sentexes},
    http_bounds::{CappedReadError, read_capped},
    timestamp::Timestamp,
    vaelii::{GetMessageReceipt, VaeliiError},
};
use camino::{Utf8Path, Utf8PathBuf};
use chrono::Utc;
use serde::Serialize;
use serenity::{
    http::{LightMethod, MessagePagination, Request, Route},
    model::{
        channel::{
            Attachment, Message, MessageReference, MessageReferenceKind, MessageType, ReactionType,
        },
        id::{ApplicationId, ChannelId, GuildId, MessageId, UserId, WebhookId},
        user::User,
    },
};
use std::{collections::BTreeSet, io};
use thiserror::Error;
use tokio::io::AsyncWriteExt;

/// A provider observation that cannot satisfy a requested read.
#[derive(Debug, Error)]
#[error("invalid Discord observation for channel {channel_id}, message {message_id}: {kind}")]
pub struct ObservationError {
    /// Channel reported by the provider.
    pub channel_id: ChannelId,
    /// Message reported by the provider.
    pub message_id: MessageId,
    /// The failed observation constraint.
    #[source]
    pub kind: ObservationErrorKind,
}

/// Invalid identity or timestamp in a provider observation.
#[derive(Debug, Error)]
pub enum ObservationErrorKind {
    /// The exact read returned a different target.
    #[error("expected channel {channel_id}, message {message_id}")]
    ExactTarget {
        /// Requested channel.
        channel_id: ChannelId,
        /// Requested message.
        message_id: MessageId,
    },
    /// A page contains a message from another channel.
    #[error("expected page channel {0}")]
    PageChannel(ChannelId),
    /// A page of people who reacted brought nobody after the last one.
    #[error("the list of people who reacted doesn't continue after user {0}")]
    ReactionPage(UserId),
    /// The provider timestamp cannot be represented as RFC 3339.
    #[error("timestamp cannot be formatted as RFC 3339")]
    TimestampFormat,
    /// The formatted timestamp cannot be parsed.
    #[error("timestamp cannot be parsed: {0}")]
    TimestampParse(#[source] chrono::ParseError),
    /// An edited timestamp cannot be represented as RFC 3339.
    #[error("edited timestamp cannot be formatted as RFC 3339")]
    EditedTimestampFormat,
    /// A formatted edited timestamp cannot be parsed.
    #[error("edited timestamp cannot be parsed: {0}")]
    EditedTimestampParse(#[source] chrono::ParseError),
}

fn observation_error(message: &Message, kind: ObservationErrorKind) -> ObservationError {
    ObservationError {
        channel_id: message.channel_id,
        message_id: message.id,
        kind,
    }
}

fn check_exact_target(
    message: &Message,
    channel_id: ChannelId,
    message_id: MessageId,
) -> Result<(), ObservationError> {
    if message.channel_id != channel_id || message.id != message_id {
        return Err(observation_error(
            message,
            ObservationErrorKind::ExactTarget {
                channel_id,
                message_id,
            },
        ));
    }
    Ok(())
}

fn check_page_channel(messages: &[Message], channel_id: ChannelId) -> Result<(), ObservationError> {
    for message in messages {
        if message.channel_id != channel_id {
            return Err(observation_error(
                message,
                ObservationErrorKind::PageChannel(channel_id),
            ));
        }
    }
    Ok(())
}

/// Message content and metadata observed from Discord.
#[derive(Debug)]
pub struct MessageView {
    content: String,
    timestamp: Timestamp,
    embeds: RichEmbeds,
    offered_sentexes: Vec<OfferedSentex>,
    native: DiscordNativeObservation,
    origin: ObservationOrigin,
    forwarded: Option<ForwardedView>,
    reactions: Vec<ReactionCount>,
}

/// One emoji's reactions, as the message itself reports them.
#[derive(Debug, Serialize)]
pub struct ReactionCount {
    /// A Unicode emoji, or `<:name:id>` for a custom one, as `react` takes it.
    /// The name is `deleted` if the emoji no longer exists.
    pub emoji: String,
    /// How many reacted with it, super reactions included.
    pub count: u64,
    /// Whether this bot is one of them.
    pub me: bool,
}

/// The copy of another message that a forward carries.
#[derive(Debug)]
pub(crate) struct ForwardedView {
    text: String,
    attachments: Vec<Attachment>,
    withheld: bool,
}
impl ForwardedView {
    /// Returns the forwarded text and files, or `None` when the ignore list
    /// keeps them out.
    pub(crate) fn shown(&self) -> Option<(&str, &[Attachment])> {
        (!self.withheld).then_some((self.text.as_str(), self.attachments.as_slice()))
    }
}

/// Why a Discord timestamp has no exact instant.
#[derive(Debug)]
pub(crate) enum InstantError {
    /// The SDK could not format the timestamp as RFC 3339.
    Format,
    /// The formatted timestamp did not parse back.
    Parse(chrono::ParseError),
}

/// The exact instant of a Discord timestamp, keeping its offset and full precision.
pub(crate) fn source_instant(
    timestamp: serenity::model::Timestamp,
) -> Result<Timestamp, InstantError> {
    let text = timestamp.to_rfc3339().ok_or(InstantError::Format)?;
    Timestamp::parse(&text).map_err(InstantError::Parse)
}

impl MessageView {
    pub(crate) fn from_discord(
        config: &LoadedConfig,
        message: &Message,
        origin: ObservationOrigin,
    ) -> Result<Self, ObservationError> {
        let timestamp = source_instant(message.timestamp).map_err(|error| {
            observation_error(
                message,
                match error {
                    InstantError::Format => ObservationErrorKind::TimestampFormat,
                    InstantError::Parse(source) => ObservationErrorKind::TimestampParse(source),
                },
            )
        })?;
        let timestamp = if config.tz.is_some() {
            let utc = timestamp.as_datetime().with_timezone(&Utc);
            config.localize_utc(&utc)
        } else {
            timestamp
        };
        Ok(Self {
            native: DiscordNativeObservation::capture(message),
            origin,
            reactions: message
                .reactions
                .iter()
                .map(|reaction| ReactionCount {
                    emoji: match &reaction.reaction_type {
                        // Discord sends no name for a deleted emoji. The ID
                        // tells it apart, and `get_reactions` needs some name.
                        ReactionType::Custom {
                            animated,
                            id,
                            name: None,
                        } => format!("<{}:deleted:{id}>", if *animated { "a" } else { "" }),
                        named => named.to_string(),
                    },
                    count: reaction.count,
                    me: reaction.me || reaction.me_burst,
                })
                .collect(),
            // Withheld until `check_forwards` has looked up the original author.
            forwarded: forwarded_snapshot(message).map(|snapshot| ForwardedView {
                text: snapshot.content.clone(),
                attachments: snapshot.attachments.clone(),
                withheld: !config.ignored_ids.is_empty(),
            }),
            content: message.content.clone(),
            timestamp,
            embeds: RichEmbeds::from_discord(&message.embeds),
            offered_sentexes: if config.delivery.evidence_markers_enabled {
                parse_offered_sentexes(&message.content, message.author.id)
            } else {
                Vec::new()
            },
        })
    }
    /// Returns the reactions on the message when it was read.
    pub fn reactions(&self) -> &[ReactionCount] {
        &self.reactions
    }
    /// Returns the message identity.
    pub fn id(&self) -> MessageId {
        self.native.message_id
    }
    /// Returns the Discord author identity.
    pub fn author_id(&self) -> UserId {
        self.native.author_id
    }
    /// Returns the author's username.
    pub fn author_name(&self) -> &str {
        &self.native.author_name
    }
    /// Returns the message content.
    pub fn content(&self) -> &str {
        &self.content
    }
    /// Returns the timestamp in the configured timezone.
    pub fn timestamp(&self) -> &Timestamp {
        &self.timestamp
    }
    /// Returns attachments in Discord's order.
    pub fn attachments(&self) -> &[Attachment] {
        &self.native.attachments
    }
    /// Returns the shown rich embeds in Discord's order.
    pub(crate) fn embeds(&self) -> &RichEmbeds {
        &self.embeds
    }
    /// Whether the message's reference, if it has one, is a reply. A forward
    /// has one too, but answers nothing (#1186).
    fn may_be_reply(&self) -> bool {
        self.native
            .reference
            .as_ref()
            .is_none_or(is_reply_reference)
    }
    /// Returns the identity of the message this one replies to, preferring the
    /// explicit reference. A forward has none.
    pub fn reply_to_message_id(&self) -> Option<MessageId> {
        if !self.may_be_reply() {
            return None;
        }
        self.native
            .reference
            .as_ref()
            .and_then(|reference| reference.message_id)
            .or_else(|| {
                self.native
                    .resolved_reference
                    .as_ref()
                    .map(|reference| reference.message_id)
            })
    }
    /// Returns the author of the message this one replies to, when available.
    /// A forward has none.
    pub fn reply_to_user_id(&self) -> Option<UserId> {
        if !self.may_be_reply() {
            return None;
        }
        self.native
            .resolved_reference
            .as_ref()
            .map(|reference| reference.author_id)
    }
    /// Returns what the message forwards, when it is a forward.
    pub(crate) fn forwarded(&self) -> Option<&ForwardedView> {
        self.forwarded.as_ref()
    }
    pub(crate) fn offered_sentexes(&self) -> &[OfferedSentex] {
        &self.offered_sentexes
    }
}

/// Shows each forward whose original author can be found and isn't ignored.
/// The lookups run together, so a page waits for one timeout at most.
pub(super) async fn check_forwards(ctx: &MessagingCtx, messages: Vec<&mut MessageView>) {
    let mut checks = Vec::new();
    for message in messages {
        checks.push(check_forward(ctx, message));
    }
    futures_util::future::join_all(checks).await;
}

async fn check_forward(ctx: &MessagingCtx, message: &mut MessageView) {
    let Some(forwarded) = message.forwarded.as_mut().filter(|view| view.withheld) else {
        return;
    };
    forwarded.withheld = judge_forward(
        &ctx.config,
        &ctx.ingress_ledger,
        &ctx.http,
        message.native.reference.as_ref(),
    )
    .await
    .drops();
}

fn sorted_messages(
    config: &LoadedConfig,
    mut messages: Vec<Message>,
    origin: ObservationOrigin,
) -> Result<Vec<MessageView>, ObservationError> {
    messages.sort_unstable_by_key(|message| message.id);
    messages
        .iter()
        .map(|message| MessageView::from_discord(config, message, origin))
        .collect()
}

/// A channel read ordered from oldest to newest, optionally using a cursor.
#[derive(Debug)]
pub struct FetchedMessages {
    messages: Vec<MessageView>,
    limit: Option<u8>,
    query: DiscordHistoryQuery,
}
impl FetchedMessages {
    #[cfg(test)]
    fn new(
        config: &LoadedConfig,
        messages: Vec<Message>,
        limit: Option<u8>,
    ) -> Result<Self, ObservationError> {
        let channel_id = messages
            .first()
            .map_or(ChannelId::new(1), |message| message.channel_id);
        Ok(Self {
            messages: sorted_messages(config, messages, ObservationOrigin::History)?,
            limit,
            query: DiscordHistoryQuery {
                channel_id,
                direction: DiscordHistoryDirection::Recent,
                limit: limit.unwrap_or(50),
            },
        })
    }
    /// Returns the messages in ascending ID order.
    pub fn messages(&self) -> &[MessageView] {
        &self.messages
    }
    pub(crate) fn into_messages(self) -> Vec<MessageView> {
        self.messages
    }
    /// Returns a continuation hint only for cursor reads.
    pub fn has_more(&self) -> Option<bool> {
        self.limit
            .map(|limit| limit > 0 && self.messages.len() == usize::from(limit))
    }
}

/// An explicit message read with its optional provenance receipt outcome.
#[derive(Debug)]
pub struct RetrievedMessage {
    message: MessageView,
    receipt: Option<Result<GetMessageReceipt, VaeliiError>>,
}
impl RetrievedMessage {
    /// Returns the retrieved message.
    pub fn message(&self) -> &MessageView {
        &self.message
    }
    pub(crate) fn into_message(self) -> MessageView {
        self.message
    }
    /// Returns the receipt outcome without treating receipt failure as read failure.
    pub fn receipt(&self) -> Option<Result<&GetMessageReceipt, &VaeliiError>> {
        self.receipt.as_ref().map(Result::as_ref)
    }
}

/// Maps a page read's Discord failure, checks every message's channel, and sorts the page.
fn read_page(
    config: &LoadedConfig,
    channel_id: ChannelId,
    page: serenity::Result<Vec<Message>>,
    origin: ObservationOrigin,
) -> Result<Vec<MessageView>, MessagingError> {
    let messages = page.map_err(|error| MessagingErrorKind::Discord(error.into()))?;
    check_page_channel(&messages, channel_id)?;
    Ok(sorted_messages(config, messages, origin)?)
}

/// Fetch a permitted channel in ascending message ID order.
///
/// `fetch_new_since` is this read with an `after` cursor.
pub async fn fetch_messages(
    ctx: &MessagingCtx,
    channel_id: ChannelId,
    before: Option<MessageId>,
    after: Option<MessageId>,
    limit: u8,
) -> Result<FetchedMessages, MessagingError> {
    check_outbound(ctx, channel_id).await?;

    let direction = DiscordHistoryDirection::from_cursors(before, after)?;
    let page = ctx
        .http
        .get_messages(channel_id, direction.pagination(), Some(limit))
        .await;
    let mut messages = read_page(&ctx.config, channel_id, page, ObservationOrigin::History)?;
    check_forwards(ctx, messages.iter_mut().collect()).await;
    Ok(FetchedMessages {
        messages,
        limit: (!direction.is_recent()).then_some(limit),
        query: DiscordHistoryQuery {
            channel_id,
            direction,
            limit,
        },
    })
}

/// Fetch all visible pins in ascending message ID order.
pub async fn fetch_pins(
    ctx: &MessagingCtx,
    channel_id: ChannelId,
) -> Result<Vec<MessageView>, MessagingError> {
    check_outbound(ctx, channel_id).await?;

    let page = ctx.http.get_pins(channel_id).await;
    let mut messages = read_page(&ctx.config, channel_id, page, ObservationOrigin::Pins)?;
    check_forwards(ctx, messages.iter_mut().collect()).await;
    Ok(messages)
}

/// The IDs of everyone who reacted to a message with `emoji`, in ID order.
///
/// The list is whole or the call fails: callers treat a reaction as an
/// approval, so a missing name must not look like nobody reacted.
pub async fn get_reactions(
    ctx: &MessagingCtx,
    channel_id: ChannelId,
    message_id: MessageId,
    emoji: &str,
) -> Result<Vec<UserId>, MessagingError> {
    check_outbound(ctx, channel_id).await?;
    let reaction = parse_reaction_type(emoji)?.as_data();
    let mut users = BTreeSet::new();
    // Discord lists normal (0) and super (1) reactions separately.
    for kind in ["0", "1"] {
        let mut after: Option<UserId> = None;
        loop {
            let mut params = vec![
                ("limit", REACTION_PAGE.to_string()),
                ("type", kind.to_owned()),
            ];
            if let Some(after) = after {
                params.push(("after", after.to_string()));
            }
            let route = Route::ChannelMessageReactionEmoji {
                channel_id,
                message_id,
                reaction: &reaction,
            };
            let page: Vec<User> = ctx
                .http
                .fire(Request::new(route, LightMethod::Get).params(Some(params)))
                .await
                .map_err(|error| MessagingError::from(MessagingErrorKind::Discord(error.into())))?;
            users.extend(page.iter().map(|user| user.id));
            if page.len() < REACTION_PAGE {
                break;
            }
            let last = page.iter().map(|user| user.id).max();
            if let Some(after) = after
                && last <= Some(after)
            {
                // Asking again would go on forever, and stopping here would
                // hide that somebody may be missing.
                return Err(ObservationError {
                    channel_id,
                    message_id,
                    kind: ObservationErrorKind::ReactionPage(after),
                }
                .into());
            }
            after = last;
        }
    }
    Ok(users.into_iter().collect())
}

/// Discord's largest page of reacting users.
const REACTION_PAGE: usize = 100;

/// What a download saved, and what it could not.
#[derive(Debug)]
pub struct Downloaded {
    /// Inbox paths of the files that were saved.
    pub saved: Vec<Utf8PathBuf>,
    /// The attachments that were not saved.
    pub failed: Vec<FailedDownload>,
}

/// An attachment that was not saved. It carries no link to the file.
#[derive(Debug, Serialize)]
pub struct FailedDownload {
    /// The file name, sanitized.
    pub name: String,
    /// Why it was not saved, in Dione's words.
    pub reason: &'static str,
}

/// Download each available attachment into the inbox. One that fails is
/// reported beside the saved paths.
pub async fn download_attachment(
    ctx: &MessagingCtx,
    channel_id: ChannelId,
    message_id: MessageId,
) -> Result<Downloaded, MessagingError> {
    check_outbound(ctx, channel_id).await?;

    let msg = match ctx.http.get_message(channel_id, message_id).await {
        Ok(m) => m,
        Err(e) => return Err(MessagingErrorKind::FetchMessage(e.into()).into()),
    };

    check_exact_target(&msg, channel_id, message_id)?;

    let mut attachments: Vec<&Attachment> = msg.attachments.iter().collect();
    if let Some(snapshot) = forwarded_snapshot(&msg)
        && !judge_forward(
            &ctx.config,
            &ctx.ingress_ledger,
            &ctx.http,
            msg.message_reference.as_ref(),
        )
        .await
        .drops()
    {
        attachments.extend(&snapshot.attachments);
    }

    if attachments.is_empty() {
        return Err(MessagingErrorKind::NoAttachments.into());
    }

    let inbox_dir = ctx.state_dir.join("inbox");
    if let Err(e) = tokio::fs::create_dir_all(&inbox_dir).await {
        return Err(MessagingErrorKind::CreateInbox(e).into());
    }

    let mut saved = Vec::new();
    let mut failed = Vec::new();

    for attachment in attachments {
        let safe_name = crate::gate::sanitize_filename(&attachment.filename);
        match download_url(&attachment.url).await {
            Ok(bytes) => match save_attachment(&inbox_dir, &safe_name, &bytes).await {
                Ok(dest) => saved.push(dest),
                Err(e) => {
                    tracing::warn!(
                        name = %safe_name,
                        error = %e,
                        "failed to write attachment to inbox"
                    );
                    failed.push(FailedDownload {
                        name: safe_name,
                        reason: "could not be written to the inbox",
                    });
                }
            },
            Err(e) => {
                tracing::warn!(url = %attachment.url, error = %e, "failed to download attachment");
                failed.push(FailedDownload {
                    reason: e.reason(),
                    name: safe_name,
                });
            }
        }
    }

    Ok(Downloaded { saved, failed })
}

async fn save_attachment(
    inbox_dir: &Utf8Path,
    safe_name: &str,
    bytes: &[u8],
) -> io::Result<Utf8PathBuf> {
    let mut suffix = 0u64;
    loop {
        let dest = inbox_dir.join(if suffix == 0 {
            safe_name.to_owned()
        } else {
            let prefix = format!("{suffix}-");
            let budget = 255 - prefix.len();
            let extension = Utf8Path::new(safe_name)
                .extension()
                .filter(|extension| extension.len() + 1 < budget)
                .map_or("", |extension| {
                    &safe_name[safe_name.len() - extension.len() - 1..]
                });
            let stem = &safe_name[..safe_name.len() - extension.len()];
            let mut end = stem.len().min(budget - extension.len());
            while !stem.is_char_boundary(end) {
                end -= 1;
            }
            format!("{prefix}{}{extension}", &stem[..end])
        });
        let mut file = match tokio::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&dest)
            .await
        {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                suffix += 1;
                continue;
            }
            Err(error) => return Err(error),
        };
        let written = async {
            file.write_all(bytes).await?;
            file.flush().await
        }
        .await;
        if let Err(error) = written {
            drop(file);
            let _ = tokio::fs::remove_file(&dest).await;
            return Err(error);
        }
        return Ok(dest);
    }
}

const MAX_ATTACHMENT_BYTES: u64 = 25 * 1024 * 1024;

#[derive(Debug, Error)]
#[error("{kind}")]
struct DownloadError {
    #[source]
    kind: DownloadErrorKind,
}
#[derive(Debug, Error)]
enum DownloadErrorKind {
    #[error("{0}")]
    Request(#[from] reqwest::Error),
    #[error("attachment too large: {bytes} bytes (max {MAX_ATTACHMENT_BYTES})")]
    TooLarge { bytes: u64 },
}
impl DownloadError {
    /// What the caller is told. The error itself names the link to the file,
    /// so it goes only to the log.
    fn reason(&self) -> &'static str {
        match &self.kind {
            DownloadErrorKind::TooLarge { .. } => "too large",
            DownloadErrorKind::Request(error) => match error.status().map(|s| s.as_u16()) {
                Some(404 | 410) => "unavailable: deleted or expired",
                Some(401 | 403) => "forbidden: the link may have expired",
                _ => "download failed",
            },
        }
    }
}
impl From<reqwest::Error> for DownloadError {
    fn from(source: reqwest::Error) -> Self {
        Self {
            kind: DownloadErrorKind::Request(source),
        }
    }
}
async fn download_url(url: &str) -> Result<Vec<u8>, DownloadError> {
    let resp = reqwest::Client::builder()
        .use_rustls_tls()
        .build()?
        .get(url)
        .send()
        .await?
        .error_for_status()?;

    read_capped(resp, MAX_ATTACHMENT_BYTES)
        .await
        .map_err(|error| DownloadError {
            kind: match error {
                CappedReadError::TooLarge { observed } => {
                    DownloadErrorKind::TooLarge { bytes: observed }
                }
                CappedReadError::Transport(source) => DownloadErrorKind::Request(source),
            },
        })
}

/// Fetch a permitted message and attempt its configured provenance receipt.
pub async fn get_message(
    ctx: &MessagingCtx,
    channel_id: ChannelId,
    message_id: MessageId,
) -> Result<RetrievedMessage, MessagingError> {
    check_outbound(ctx, channel_id).await?;
    let message = ctx
        .http
        .get_message(channel_id, message_id)
        .await
        .map_err(|error| MessagingError::from(MessagingErrorKind::Discord(error.into())))?;
    check_exact_target(&message, channel_id, message_id)?;
    let mut message = MessageView::from_discord(&ctx.config, &message, ObservationOrigin::Exact)?;
    check_forwards(ctx, vec![&mut message]).await;
    let receipt = match ctx.config.vaelii.enabled_url() {
        Some(server_url) => {
            let receipt = crate::vaelii::write_get_message_receipt(
                &ctx.config.vaelii,
                server_url,
                message_id.get(),
                ctx.construct_id.as_str(),
            )
            .await;
            if let Err(error) = &receipt {
                tracing::warn!(%error, message_id = message_id.get(), "Vaelii receipt write failed");
            }
            Some(receipt)
        }
        None => None,
    };
    Ok(RetrievedMessage { message, receipt })
}

/// Native reference coordinates and sender, without recursively retained message bodies.
#[derive(Debug, Serialize)]
pub(crate) struct DiscordResolvedReference {
    channel_id: ChannelId,
    message_id: MessageId,
    guild_id: Option<GuildId>,
    author_id: UserId,
}
impl DiscordResolvedReference {
    fn capture(message: &Message) -> Self {
        Self {
            channel_id: message.channel_id,
            message_id: message.id,
            guild_id: message.guild_id,
            author_id: message.author.id,
        }
    }
    pub(crate) fn channel_id(&self) -> ChannelId {
        self.channel_id
    }
    pub(crate) fn message_id(&self) -> MessageId {
        self.message_id
    }
    pub(crate) fn guild_id(&self) -> Option<GuildId> {
        self.guild_id
    }
    pub(crate) fn author_id(&self) -> UserId {
        self.author_id
    }
}

/// Metadata captured from the SDK at the existing read boundary.
///
/// Its serialized form is the `discord.observation` v1 supplement; field order is part of it.
#[derive(Debug, Serialize)]
pub(crate) struct DiscordNativeObservation {
    channel_id: ChannelId,
    message_id: MessageId,
    guild_id: Option<GuildId>,
    thread_parent: Option<ChannelId>,
    message_type: MessageType,
    author_id: UserId,
    author_name: String,
    author_bot: bool,
    webhook_id: Option<WebhookId>,
    application_id: Option<ApplicationId>,
    reference: Option<MessageReference>,
    resolved_reference: Option<DiscordResolvedReference>,
    attachments: Vec<Attachment>,
    edited_at: Option<serenity::model::Timestamp>,
}
impl DiscordNativeObservation {
    fn capture(message: &Message) -> Self {
        Self {
            channel_id: message.channel_id,
            message_id: message.id,
            guild_id: message.guild_id,
            thread_parent: None,
            message_type: message.kind,
            author_id: message.author.id,
            author_name: message.author.name.clone(),
            author_bot: message.author.bot,
            webhook_id: message.webhook_id,
            application_id: message.application_id,
            reference: message.message_reference.clone(),
            resolved_reference: message
                .referenced_message
                .as_deref()
                .map(DiscordResolvedReference::capture),
            attachments: message.attachments.clone(),
            edited_at: message.edited_timestamp,
        }
    }
    /// Records the parent channel when the message was observed in a thread.
    pub(crate) fn with_thread_parent(mut self, thread_parent: Option<ChannelId>) -> Self {
        self.thread_parent = thread_parent;
        self
    }
    pub(crate) fn message_type(&self) -> MessageType {
        self.message_type
    }
    pub(crate) fn channel_id(&self) -> ChannelId {
        self.channel_id
    }
    pub(crate) fn message_id(&self) -> MessageId {
        self.message_id
    }
    pub(crate) fn guild_id(&self) -> Option<GuildId> {
        self.guild_id
    }
    pub(crate) fn author_id(&self) -> UserId {
        self.author_id
    }
    pub(crate) fn author_bot(&self) -> bool {
        self.author_bot
    }
    pub(crate) fn webhook_id(&self) -> Option<WebhookId> {
        self.webhook_id
    }
    pub(crate) fn application_id(&self) -> Option<ApplicationId> {
        self.application_id
    }
    pub(crate) fn author_name(&self) -> &str {
        &self.author_name
    }
    pub(crate) fn reference(&self) -> Option<&MessageReference> {
        self.reference.as_ref()
    }
    pub(crate) fn resolved_reference(&self) -> Option<&DiscordResolvedReference> {
        self.resolved_reference.as_ref()
    }
    pub(crate) fn attachments(&self) -> &[Attachment] {
        &self.attachments
    }
}

impl DiscordNativeObservation {
    fn relation(&self, source: &ModuleInstanceId) -> Availability<ReferenceObservation> {
        let explicit = self.reference.as_ref();
        let resolved = self.resolved_reference.as_ref();
        if explicit.is_none() && resolved.is_none() {
            return Availability::Unavailable(UnavailableReason::NotReported);
        }
        let kind = match explicit.map(|reference| reference.kind) {
            Some(MessageReferenceKind::Forward) => ReferenceRelation::Forward,
            Some(MessageReferenceKind::Default)
                if self.message_type == MessageType::InlineReply =>
            {
                ReferenceRelation::Reply
            }
            _ => ReferenceRelation::Unknown,
        };
        let target = explicit
            .and_then(|reference| {
                reference
                    .message_id
                    .map(|id| message_ref(source, reference.channel_id, id))
            })
            .map_or(
                Availability::Unavailable(UnavailableReason::NotReported),
                Availability::Known,
            );
        let resolution = resolved
            .map(|reference| {
                ResolvedReference::new(
                    message_ref(source, reference.channel_id, reference.message_id),
                    actor_ref(source, reference.author_id),
                )
            })
            .map_or(
                Availability::Unavailable(UnavailableReason::NotResolved),
                Availability::Known,
            );
        let consistency = match (explicit, resolved) {
            (_, None) => ReferenceConsistency::NoResolvedObservation,
            (None, Some(_)) => ReferenceConsistency::ResolvedOnly,
            (Some(explicit), Some(resolved)) => {
                let conflict = explicit.channel_id != resolved.channel_id
                    || explicit
                        .message_id
                        .is_some_and(|id| id != resolved.message_id)
                    || explicit
                        .guild_id
                        .zip(resolved.guild_id)
                        .is_some_and(|(a, b)| a != b);
                if conflict {
                    ReferenceConsistency::Conflicts
                } else if explicit.message_id.is_none() {
                    ReferenceConsistency::InsufficientEvidence
                } else {
                    ReferenceConsistency::Matches
                }
            }
        };
        Availability::Known(ReferenceObservation::new(
            kind,
            target,
            resolution,
            consistency,
        ))
    }
}

impl MessageView {
    pub(crate) fn into_native(self) -> DiscordNativeObservation {
        self.native
    }

    pub(crate) fn native(&self) -> &DiscordNativeObservation {
        &self.native
    }

    pub(crate) fn context(
        &self,
        source: &ModuleInstanceId,
    ) -> Result<ContextObservation, ObservationError> {
        let invalid = |kind| ObservationError {
            channel_id: self.native.channel_id,
            message_id: self.native.message_id,
            kind,
        };
        let edited_at = self
            .native
            .edited_at
            .map(|timestamp| {
                source_instant(timestamp)
                    .map(|parsed| parsed.as_datetime().with_timezone(&Utc))
                    .map_err(|error| {
                        invalid(match error {
                            InstantError::Format => ObservationErrorKind::EditedTimestampFormat,
                            InstantError::Parse(source) => {
                                ObservationErrorKind::EditedTimestampParse(source)
                            }
                        })
                    })
            })
            .transpose()?;
        let workspace = self
            .native
            .guild_id
            .map(|id| {
                core::WorkspaceRef::new(source.clone(), core::WorkspaceId::numeric(id.into()))
            })
            .map_or(
                Availability::Unavailable(UnavailableReason::NotReported),
                Availability::Known,
            );
        let attachments = self
            .native
            .attachments
            .iter()
            .map(super::super::events::attachment_summary)
            .collect();
        Ok(ContextObservation::new(
            message_ref(source, self.native.channel_id, self.native.message_id),
            SenderObservation::new(
                actor_ref(source, self.native.author_id),
                self.native.author_name.clone(),
                Availability::Known(self.native.author_bot),
                Availability::Unavailable(UnavailableReason::NotResolved),
            ),
            self.content.clone(),
            self.timestamp.as_datetime().with_timezone(&Utc),
            ContextMetadata::new(
                workspace,
                Availability::Known(edited_at),
                self.native.relation(source),
                Availability::Known(attachments),
                Availability::Known(self.embeds.clone()),
                ObservationExtent::new(self.origin),
            ),
        ))
    }
}

#[derive(Debug)]
enum DiscordHistoryDirection {
    Recent,
    Before(MessageId),
    After(MessageId),
}
impl DiscordHistoryDirection {
    fn from_cursors(
        before: Option<MessageId>,
        after: Option<MessageId>,
    ) -> Result<Self, MessagingError> {
        match (before, after) {
            (Some(_), Some(_)) => Err(MessagingErrorKind::ConflictingPagination.into()),
            (Some(id), None) => Ok(Self::Before(id)),
            (None, Some(id)) => Ok(Self::After(id)),
            (None, None) => Ok(Self::Recent),
        }
    }
    fn pagination(&self) -> Option<MessagePagination> {
        match *self {
            Self::Recent => None,
            Self::Before(id) => Some(MessagePagination::Before(id)),
            Self::After(id) => Some(MessagePagination::After(id)),
        }
    }
    fn is_recent(&self) -> bool {
        matches!(self, Self::Recent)
    }
}
#[derive(Debug)]
struct DiscordHistoryQuery {
    channel_id: ChannelId,
    direction: DiscordHistoryDirection,
    limit: u8,
}
impl FetchedMessages {
    pub(crate) fn context_page(&self, source: &ModuleInstanceId) -> PageMetadata {
        let query = &self.query;
        let direction = match query.direction {
            DiscordHistoryDirection::Recent => HistoryDirection::Recent,
            DiscordHistoryDirection::Before(id) => {
                HistoryDirection::Before(message_ref(source, query.channel_id, id))
            }
            DiscordHistoryDirection::After(id) => {
                HistoryDirection::After(message_ref(source, query.channel_id, id))
            }
        };
        let observed = self
            .messages
            .iter()
            .map(|message| message_ref(source, message.native.channel_id, message.id()))
            .collect::<Vec<_>>();
        PageMetadata::from_observed(
            HistoryQuery::new(
                conversation_ref(source, query.channel_id),
                direction,
                query.limit,
            ),
            &observed,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::{
        super::tests::{
            fake_discord_http, messaging_ctx, messaging_ctx_with_http, test_config, wire_message,
        },
        *,
    };
    use crate::{
        config::{ChannelConfig, Config},
        discord::{introspection_wire::tests::fixture, query_wire},
        gate::OutboundGate,
        no_rly::consent::ConsentGate,
    };
    use serde_json::{Value, json};
    use std::{collections::BTreeMap, fmt, sync::Arc};
    use tokio::{
        io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };
    use tracing::instrument::WithSubscriber;
    use tracing_subscriber::layer::SubscriberExt;
    async fn attachment_download_fixture(
        filenames: Vec<String>,
        concurrent_downloads: bool,
    ) -> (MessagingCtx, tempfile::TempDir, tokio::task::JoinHandle<()>) {
        let directory = tempfile::tempdir().expect("attachment inbox fixture");
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let barrier = concurrent_downloads.then(|| Arc::new(tokio::sync::Barrier::new(2)));
        let server = tokio::spawn(async move {
            let mut requests = tokio::task::JoinSet::new();
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                let filenames = filenames.clone();
                let barrier = barrier.clone();
                requests.spawn(async move {
                    let mut reader = tokio::io::BufReader::new(stream);
                    let mut request_line = String::new();
                    reader.read_line(&mut request_line).await.unwrap();
                    loop {
                        let mut header = String::new();
                        if reader.read_line(&mut header).await.unwrap() == 0 || header == "\r\n" {
                            break;
                        }
                    }
                    let path = request_line.split_whitespace().nth(1).unwrap();
                    let (status, body) = if path.contains("/messages/") {
                        let message_id = path.rsplit('/').next().unwrap().parse::<u64>().unwrap();
                        let attachments = filenames.iter().enumerate().map(|(index, filename)| {
                            let url = format!("http://{address}/bytes/{message_id}/{index}");
                            json!({
                                "id": (index + 1).to_string(),
                                "filename": filename,
                                "size": 3,
                                "url": url,
                                "proxy_url": url,
                            })
                        }).collect::<Vec<_>>();
                        let mut message = wire_message(
                            message_id,
                            "",
                            "2026-08-15T09:00:00.000000+00:00",
                            json!(attachments),
                        );
                        message["channel_id"] = json!("42");
                        ("200 OK", message.to_string())
                    } else {
                        if let Some(barrier) = barrier {
                            barrier.wait().await;
                        }
                        let index = path.rsplit('/').next().unwrap().parse::<usize>().unwrap();
                        if filenames[index] == "missing.png" {
                            ("404 Not Found", "missing".to_owned())
                        } else {
                            ("200 OK", path.to_owned())
                        }
                    };
                    let response = format!("HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
                    reader.get_mut().write_all(response.as_bytes()).await.unwrap();
                });
                while requests.try_join_next().is_some() {}
            }
        });
        let http = serenity::http::HttpBuilder::new("fake")
            .proxy(format!("http://{address}"))
            .ratelimiter_disabled(true)
            .build();
        let mut raw = Config::default();
        raw.channels.push(ChannelConfig {
            id: "42".into(),
            ..Default::default()
        });
        let mut ctx = messaging_ctx_with_http(LoadedConfig::from_raw(raw), Arc::new(http));
        ctx.state_dir = Utf8PathBuf::from_path_buf(directory.path().to_owned()).unwrap();
        (ctx, directory, server)
    }

    #[tokio::test]
    async fn attachment_download_repeated_names_preserve_returned_bytes() {
        let (ctx, _directory, server) =
            attachment_download_fixture(vec!["image.png".into()], false).await;
        let mut saved = Vec::new();
        for message_id in [1, 1, 2, 3] {
            let result = query_wire::downloaded(
                download_attachment(&ctx, ChannelId::new(42), MessageId::new(message_id)).await,
            );
            let paths = result["saved"].as_array().expect("saved array");
            assert_eq!(paths.len(), 1, "{result}");
            saved.push((
                paths[0].as_str().unwrap().to_owned(),
                format!("/bytes/{message_id}/0"),
            ));
        }
        for (path, expected) in &saved {
            assert!(OutboundGate::check_file_send(
                camino::Utf8Path::new(path),
                &ctx.state_dir
            ));
            assert_eq!(
                tokio::fs::read_to_string(path).await.unwrap(),
                *expected,
                "previously returned {path} was overwritten"
            );
        }
        let distinct = saved
            .iter()
            .map(|(path, _)| path)
            .collect::<std::collections::HashSet<_>>();
        assert_eq!(
            distinct.len(),
            saved.len(),
            "repeated downloads are independent copies"
        );
        server.abort();
    }

    #[tokio::test]
    async fn attachment_download_concurrent_names_preserve_returned_bytes() {
        let (ctx, _directory, server) =
            attachment_download_fixture(vec!["image.png".into()], true).await;
        let inbox = ctx.state_dir.join("inbox");
        tokio::fs::create_dir_all(&inbox).await.unwrap();
        tokio::fs::write(inbox.join("image.png"), b"existing")
            .await
            .unwrap();
        let (first, second) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            tokio::join!(
                download_attachment(&ctx, ChannelId::new(42), MessageId::new(1)),
                download_attachment(&ctx, ChannelId::new(42), MessageId::new(2)),
            )
        })
        .await
        .expect("concurrent fixture requests completed");
        let first = query_wire::downloaded(first);
        let second = query_wire::downloaded(second);
        for (result, message_id) in [(&first, 1), (&second, 2)] {
            let paths = result["saved"].as_array().expect("saved array");
            assert_eq!(paths.len(), 1, "{result}");
            let path = paths[0].as_str().unwrap();
            assert!(OutboundGate::check_file_send(
                camino::Utf8Path::new(path),
                &ctx.state_dir
            ));
            assert_eq!(
                tokio::fs::read_to_string(path).await.unwrap(),
                format!("/bytes/{message_id}/0"),
                "previously returned {path} was overwritten"
            );
        }
        assert_ne!(first["saved"][0], second["saved"][0]);
        assert_eq!(
            tokio::fs::read_to_string(inbox.join("image.png"))
                .await
                .unwrap(),
            "existing"
        );
        server.abort();
    }

    #[tokio::test]
    async fn attachment_download_long_names_preserve_returned_bytes() {
        for filename in [
            format!("{}.png", "a".repeat(250)),
            format!("{}.png", "a".repeat(251)),
            "a".repeat(255),
            format!("a{}.png", "猫".repeat(83)),
            format!("{}.rs", "猫".repeat(84)),
            format!("a.{}", "x".repeat(253)),
        ] {
            let (ctx, _directory, server) =
                attachment_download_fixture(vec![filename.clone()], false).await;
            let mut saved = Vec::new();
            for message_id in 1..=12 {
                let result = query_wire::downloaded(
                    download_attachment(&ctx, ChannelId::new(42), MessageId::new(message_id)).await,
                );
                let paths = result["saved"].as_array().expect("saved array");
                assert_eq!(
                    paths.len(),
                    1,
                    "download {message_id}, filename {filename}: {result}"
                );
                let path = Utf8PathBuf::from(paths[0].as_str().unwrap());
                let name = path.file_name().unwrap();
                assert!(name.len() <= 255, "{name}");
                if message_id == 1 {
                    assert_eq!(name, filename);
                } else {
                    assert!(name.starts_with(&format!("{}-", message_id - 1)), "{name}");
                }
                if filename.ends_with(".png") || filename.ends_with(".rs") {
                    assert_eq!(path.extension(), Utf8Path::new(&filename).extension());
                }
                assert!(OutboundGate::check_file_send(&path, &ctx.state_dir));
                saved.push((path, format!("/bytes/{message_id}/0")));
            }
            assert_eq!(
                saved
                    .iter()
                    .map(|(path, _)| path)
                    .collect::<std::collections::HashSet<_>>()
                    .len(),
                saved.len()
            );
            for (path, expected) in saved {
                assert_eq!(
                    tokio::fs::read_to_string(&path).await.unwrap(),
                    expected,
                    "{path}"
                );
            }
            server.abort();
        }
    }

    #[tokio::test]
    async fn attachment_download_long_names_preserve_concurrent_and_existing_bytes() {
        let filename = format!("{}.png", "a".repeat(251));
        let (ctx, _directory, server) =
            attachment_download_fixture(vec![filename.clone()], true).await;
        let inbox = ctx.state_dir.join("inbox");
        tokio::fs::create_dir_all(&inbox).await.unwrap();
        tokio::fs::write(inbox.join(&filename), b"existing")
            .await
            .unwrap();
        let (first, second) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            tokio::join!(
                download_attachment(&ctx, ChannelId::new(42), MessageId::new(1)),
                download_attachment(&ctx, ChannelId::new(42), MessageId::new(2)),
            )
        })
        .await
        .expect("concurrent fixture requests completed");
        let first = query_wire::downloaded(first);
        let second = query_wire::downloaded(second);
        for (result, message_id) in [(&first, 1), (&second, 2)] {
            let paths = result["saved"].as_array().expect("saved array");
            assert_eq!(paths.len(), 1, "{result}");
            let path = Utf8Path::new(paths[0].as_str().unwrap());
            assert!(path.file_name().unwrap().len() <= 255);
            assert_eq!(path.extension(), Some("png"));
            assert!(OutboundGate::check_file_send(path, &ctx.state_dir));
            assert_eq!(
                tokio::fs::read_to_string(path).await.unwrap(),
                format!("/bytes/{message_id}/0")
            );
        }
        assert_ne!(first["saved"][0], second["saved"][0]);
        assert_eq!(
            tokio::fs::read_to_string(inbox.join(filename))
                .await
                .unwrap(),
            "existing"
        );
        server.abort();
    }

    #[derive(Default)]
    struct AttachmentWarningFields(BTreeMap<String, String>);

    impl tracing::field::Visit for AttachmentWarningFields {
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn fmt::Debug) {
            self.0.insert(field.name().to_owned(), format!("{value:?}"));
        }

        fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
            self.0.insert(field.name().to_owned(), value.to_owned());
        }
    }

    struct AttachmentWarningCapture(tokio::sync::mpsc::UnboundedSender<BTreeMap<String, String>>);

    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for AttachmentWarningCapture {
        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            _ctx: tracing_subscriber::layer::Context<'_, S>,
        ) {
            if *event.metadata().level() == tracing::Level::WARN {
                let mut fields = AttachmentWarningFields::default();
                event.record(&mut fields);
                let _ = self.0.send(fields.0);
            }
        }
    }

    #[tokio::test]
    async fn attachment_download_sanitizes_names_and_keeps_partial_success() {
        let (ctx, _directory, server) = attachment_download_fixture(
            vec![
                "../[image];.png".into(),
                "missing.png".into(),
                "x".repeat(300),
                "image.png".into(),
            ],
            false,
        )
        .await;
        let (warnings_tx, mut warnings_rx) = tokio::sync::mpsc::unbounded_channel();
        crate::harness::test_support::ask_every_subscriber();
        let subscriber = tracing_subscriber::registry().with(AttachmentWarningCapture(warnings_tx));
        let result = download_attachment(&ctx, ChannelId::new(42), MessageId::new(1))
            .with_subscriber(subscriber)
            .await;
        let warnings: Vec<_> = std::iter::from_fn(|| warnings_rx.try_recv().ok()).collect();
        assert_eq!(warnings.len(), 2, "one warning per failed attachment");
        assert!(
            warnings.iter().any(|fields| fields
                .get("url")
                .is_some_and(|url| url.contains("/bytes/1/1"))
                && fields.contains_key("error")),
            "download warning identifies the failed URL: {warnings:?}"
        );
        assert!(
            warnings.iter().any(|fields| fields
                .get("name")
                .is_some_and(|name| name.contains(&"x".repeat(300)))
                && fields.contains_key("error")),
            "write warning identifies the failed filename: {warnings:?}"
        );
        let result = query_wire::downloaded(result);
        assert_eq!(result.as_object().unwrap().len(), 2, "{result}");
        let failed = result["failed"].as_array().expect("failed array");
        assert_eq!(failed.len(), 2, "{result}");
        assert_eq!(failed[0]["name"], "missing.png");
        assert_eq!(failed[0]["reason"], "unavailable: deleted or expired");
        assert_eq!(failed[1]["reason"], "could not be written to the inbox");
        assert!(!result.to_string().contains("/bytes/1/1"), "{result}");
        let paths = result["saved"].as_array().expect("saved array");
        assert_eq!(paths.len(), 2, "{result}");
        for (path, index) in paths.iter().zip([0, 3]) {
            let path = camino::Utf8Path::new(path.as_str().unwrap());
            assert_eq!(path.parent(), Some(ctx.state_dir.join("inbox").as_path()));
            assert!(path.file_name().unwrap().ends_with("image.png"));
            assert!(OutboundGate::check_file_send(path, &ctx.state_dir));
            assert_eq!(
                tokio::fs::read_to_string(path).await.unwrap(),
                format!("/bytes/1/{index}")
            );
        }
        server.abort();
    }

    /// A fake Discord with 101 normal reactors and one super reactor, so the
    /// whole list takes three requests.
    async fn reaction_fixture() -> (
        MessagingCtx,
        Arc<std::sync::Mutex<Vec<String>>>,
        tokio::task::JoinHandle<()>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
        let captured = Arc::clone(&requests);
        let server = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                let mut reader = tokio::io::BufReader::new(stream);
                let mut line = String::new();
                reader.read_line(&mut line).await.unwrap();
                loop {
                    let mut header = String::new();
                    reader.read_line(&mut header).await.unwrap();
                    if header.trim().is_empty() {
                        break;
                    }
                }
                let path = line
                    .split_whitespace()
                    .nth(1)
                    .unwrap_or_default()
                    .to_owned();
                let ids: Vec<u64> = if path.contains("type=1") {
                    vec![500]
                } else if path.contains("after=100") {
                    vec![101]
                } else {
                    (1..=100).collect()
                };
                captured.lock().unwrap().push(path);
                let body = serde_json::Value::Array(
                    ids.iter()
                        .map(|id| {
                            serde_json::json!({
                                "id": id.to_string(), "username": "reactor",
                                "discriminator": "0", "avatar": null,
                            })
                        })
                        .collect(),
                )
                .to_string();
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                reader
                    .get_mut()
                    .write_all(response.as_bytes())
                    .await
                    .unwrap();
            }
        });
        let http = serenity::http::HttpBuilder::new("fake")
            .proxy(format!("http://{address}"))
            .ratelimiter_disabled(true)
            .build();
        let mut raw = Config::default();
        raw.channels.push(ChannelConfig {
            id: "42".into(),
            ..Default::default()
        });
        let ctx = messaging_ctx_with_http(LoadedConfig::from_raw(raw), Arc::new(http));
        (ctx, requests, server)
    }

    #[tokio::test]
    async fn reactions_list_every_page_and_super_reactions() {
        let (ctx, requests, server) = reaction_fixture().await;

        let users = get_reactions(&ctx, ChannelId::new(42), MessageId::new(1), "✅")
            .await
            .unwrap();

        let ids: Vec<u64> = users.iter().map(|user| user.get()).collect();
        assert_eq!(ids, (1..=101).chain([500]).collect::<Vec<_>>());
        assert_eq!(requests.lock().unwrap().len(), 3);
        server.abort();
    }

    /// Asks a Discord that gives `responses` in turn who reacted.
    async fn reactions_from(
        responses: Vec<(&'static str, Value)>,
    ) -> Result<Vec<UserId>, MessagingError> {
        let (discord, server) = fixture(responses).await;
        let ctx = forward_read_ctx(discord.http, None);
        let users = get_reactions(&ctx, ChannelId::new(42), MessageId::new(1), "✅").await;
        server.await.unwrap();
        users
    }

    fn full_reaction_page() -> (&'static str, Value) {
        let users: Vec<Value> = (1..=100)
            .map(|id: u64| {
                json!({"id": id.to_string(), "username": "reactor",
                    "discriminator": "0", "avatar": null})
            })
            .collect();
        ("200 OK", json!(users))
    }

    #[tokio::test]
    async fn a_repeated_page_of_reactions_is_an_error_not_an_endless_loop() {
        let error = reactions_from(vec![full_reaction_page(), full_reaction_page()])
            .await
            .unwrap_err();
        assert!(
            matches!(
                &error.kind,
                MessagingErrorKind::Observation(ObservationError {
                    kind: ObservationErrorKind::ReactionPage(after),
                    ..
                }) if after.get() == 100
            ),
            "{error:?}"
        );
    }

    #[tokio::test]
    async fn reactions_fail_as_a_whole_when_a_later_page_fails() {
        let error = reactions_from(vec![
            full_reaction_page(),
            (
                "500 Internal Server Error",
                json!({"code": 0, "message": "fixture"}),
            ),
        ])
        .await
        .unwrap_err();
        assert!(
            matches!(error.kind, MessagingErrorKind::Discord(_)),
            "{error:?}"
        );
    }

    #[tokio::test]
    async fn reactions_in_an_unlisted_channel_are_refused_without_a_request() {
        let (ctx, requests, server) = reaction_fixture().await;

        let refused = get_reactions(&ctx, ChannelId::new(99), MessageId::new(1), "✅").await;

        assert!(refused.is_err());
        assert!(
            requests
                .lock()
                .unwrap()
                .iter()
                .all(|path| !path.contains("/reactions/"))
        );
        server.abort();
    }

    #[test]
    fn a_read_message_shows_its_reactions() {
        let mut raw = wire_message(
            1,
            "ship it?",
            "2026-08-15T09:00:00.000000+00:00",
            serde_json::json!([]),
        );
        raw["reactions"] = serde_json::json!([{
            "count": 2, "count_details": {"burst": 0, "normal": 2}, "me": true,
            "me_burst": false, "emoji": {"id": null, "name": "✅"}, "burst_colors": [],
        }, {
            "count": 1, "count_details": {"burst": 0, "normal": 1}, "me": false,
            "me_burst": false, "emoji": {"id": "123", "name": null}, "burst_colors": [],
        }]);
        let message: Message = serde_json::from_value(raw).unwrap();
        let config = LoadedConfig::from_raw(Config::default());
        let view = MessageView::from_discord(&config, &message, ObservationOrigin::Exact).unwrap();

        let shown = query_wire::pins(Ok(vec![view]));

        assert_eq!(
            shown["messages"][0]["reactions"],
            serde_json::json!([
                {"emoji": "✅", "count": 2, "me": true},
                {"emoji": "<:deleted:123>", "count": 1, "me": false},
            ])
        );
        for reaction in shown["messages"][0]["reactions"].as_array().unwrap() {
            let emoji = reaction["emoji"].as_str().unwrap();
            assert!(parse_reaction_type(emoji).is_ok(), "{emoji}");
        }
    }

    #[tokio::test]
    async fn attachment_download_that_saves_nothing_is_an_error() {
        let (ctx, _directory, server) =
            attachment_download_fixture(vec!["missing.png".into()], false).await;
        let result = query_wire::downloaded(
            download_attachment(&ctx, ChannelId::new(42), MessageId::new(1)).await,
        );
        assert_eq!(result["error"], "no attachment could be saved", "{result}");
        assert_eq!(result["failed"][0]["name"], "missing.png");
        assert!(result["saved"].as_array().unwrap().is_empty());
        server.abort();
    }

    #[tokio::test]
    async fn a_failed_download_says_why_without_the_link() {
        let too_large = MAX_ATTACHMENT_BYTES + 1;
        for (answer, reason) in [
            (
                Some("401 Unauthorized\r\nContent-Length: 0".to_owned()),
                "forbidden: the link may have expired",
            ),
            (
                Some("403 Forbidden\r\nContent-Length: 0".to_owned()),
                "forbidden: the link may have expired",
            ),
            (
                Some(format!("200 OK\r\nContent-Length: {too_large}")),
                "too large",
            ),
            // Nobody listens there, so there is no status.
            (None, "download failed"),
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}/secret-link", listener.local_addr().unwrap());
            let server = answer.map(|head| {
                tokio::spawn(async move {
                    let (mut stream, _) = listener.accept().await.unwrap();
                    let mut request = [0; 4096];
                    assert_ne!(stream.read(&mut request).await.unwrap(), 0);
                    let head = format!("HTTP/1.1 {head}\r\nConnection: close\r\n\r\n");
                    stream.write_all(head.as_bytes()).await.unwrap();
                })
            });
            let error = download_url(&url).await.unwrap_err();
            assert_eq!(error.reason(), reason, "{error}");
            if let Some(server) = server {
                server.await.unwrap();
            }
        }
    }

    #[tokio::test]
    async fn attachment_download_skips_existing_directories() {
        let (ctx, _directory, server) =
            attachment_download_fixture(vec!["image.png".into()], false).await;
        let inbox = ctx.state_dir.join("inbox");
        for name in ["image.png", "0-image.png", "1-image.png"] {
            let occupied = inbox.join(name);
            tokio::fs::create_dir_all(&occupied).await.unwrap();
            tokio::fs::write(occupied.join("keep"), b"existing")
                .await
                .unwrap();
        }
        let result = query_wire::downloaded(
            download_attachment(&ctx, ChannelId::new(42), MessageId::new(1)).await,
        );
        assert_eq!(result["saved"].as_array().unwrap().len(), 1, "{result}");
        let path = camino::Utf8Path::new(result["saved"][0].as_str().unwrap());
        assert!(OutboundGate::check_file_send(path, &ctx.state_dir));
        assert_eq!(tokio::fs::read_to_string(path).await.unwrap(), "/bytes/1/0");
        for name in ["image.png", "0-image.png", "1-image.png"] {
            assert_eq!(
                tokio::fs::read_to_string(inbox.join(name).join("keep"))
                    .await
                    .unwrap(),
                "existing"
            );
        }
        server.abort();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn attachment_download_does_not_follow_existing_symlinks() {
        let (ctx, _directory, server) =
            attachment_download_fixture(vec!["image.png".into()], false).await;
        let inbox = ctx.state_dir.join("inbox");
        tokio::fs::create_dir_all(&inbox).await.unwrap();
        let outside = ctx.state_dir.join("outside.png");
        std::os::unix::fs::symlink(&outside, inbox.join("image.png")).unwrap();
        std::os::unix::fs::symlink(&outside, inbox.join("1-image.png")).unwrap();
        let result = query_wire::downloaded(
            download_attachment(&ctx, ChannelId::new(42), MessageId::new(1)).await,
        );
        assert_eq!(result["saved"].as_array().unwrap().len(), 1, "{result}");
        assert!(
            !outside.exists(),
            "publication must not follow a dangling symlink"
        );
        assert!(OutboundGate::check_file_send(
            camino::Utf8Path::new(result["saved"][0].as_str().unwrap()),
            &ctx.state_dir
        ));
        assert_eq!(
            tokio::fs::read_to_string(result["saved"][0].as_str().unwrap())
                .await
                .unwrap(),
            "/bytes/1/0"
        );
        server.abort();
    }

    async fn fake_vaelii_http(
        status: &'static str,
    ) -> (
        String,
        Arc<std::sync::Mutex<Option<String>>>,
        tokio::task::JoinHandle<()>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind fake Vaelii API");
        let address = listener.local_addr().expect("fake Vaelii API address");
        let captured = Arc::new(std::sync::Mutex::new(None));
        let request_slot = Arc::clone(&captured);
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("accept Vaelii request");
            let mut request = Vec::new();
            let mut buffer = [0_u8; 4096];
            loop {
                let read = stream.read(&mut buffer).await.expect("read Vaelii request");
                if read == 0 {
                    break;
                }
                request.extend_from_slice(&buffer[..read]);
                let Some(header_end) = request.windows(4).position(|window| window == b"\r\n\r\n")
                else {
                    continue;
                };
                let headers = String::from_utf8_lossy(&request[..header_end]);
                let content_length = headers
                    .lines()
                    .find_map(|line| {
                        line.to_ascii_lowercase()
                            .strip_prefix("content-length:")
                            .and_then(|value| value.trim().parse::<usize>().ok())
                    })
                    .unwrap_or_default();
                if request.len() >= header_end + 4 + content_length {
                    break;
                }
            }
            *request_slot.lock().expect("request capture lock") =
                Some(String::from_utf8(request).expect("HTTP request is UTF-8"));
            let response = format!(
                "HTTP/1.1 {status}\r\nContent-Type: application/edn\r\nContent-Length: 10\r\nConnection: close\r\n\r\n{{:ok true}}"
            );
            stream
                .write_all(response.as_bytes())
                .await
                .expect("write Vaelii response");
        });
        (format!("http://{address}"), captured, server)
    }

    #[tokio::test]
    async fn explicit_get_message_writes_receipt_only_when_vaelii_url_is_configured() {
        let (discord_http, _discord_requests, discord_server) = fake_discord_http().await;
        let mut raw = Config::default();
        raw.channels.push(ChannelConfig {
            id: "42".into(),
            ..Default::default()
        });
        let ctx = messaging_ctx_with_http(LoadedConfig::from_raw(raw), discord_http);

        let retrieved = get_message(&ctx, ChannelId::new(42), MessageId::new(9001))
            .await
            .unwrap();
        assert_eq!(retrieved.message().id(), MessageId::new(9001));
        assert!(retrieved.receipt().is_none());
        let projected = query_wire::retrieved(Ok(retrieved));
        assert_eq!(projected["content"], "explicit read");
        assert!(projected.get("vaelii_receipt").is_none());
        discord_server.abort();

        let (discord_http, _discord_requests, discord_server) = fake_discord_http().await;
        let (server_url, vaelii_request, vaelii_server) = fake_vaelii_http("200 OK").await;
        let mut raw = Config::default();
        raw.channels.push(ChannelConfig {
            id: "42".into(),
            ..Default::default()
        });
        raw.vaelii.server_url = Some(server_url);
        raw.vaelii.actor_term = Some("Nyx".to_owned());
        let ctx = messaging_ctx_with_http(LoadedConfig::from_raw(raw), discord_http);

        let retrieved = get_message(&ctx, ChannelId::new(42), MessageId::new(9001))
            .await
            .unwrap();
        assert_eq!(
            retrieved.receipt().unwrap().unwrap().invocation,
            "Check9001"
        );
        let projected = query_wire::retrieved(Ok(retrieved));
        assert_eq!(projected["content"], "explicit read");
        assert_eq!(projected["vaelii_receipt"]["ok"], true);
        assert_eq!(projected["vaelii_receipt"]["invocation"], "Check9001");
        vaelii_server.await.unwrap();
        let request = vaelii_request
            .lock()
            .expect("Vaelii request capture lock")
            .clone()
            .expect("Vaelii request was sent");
        assert!(request.starts_with("POST /op HTTP/1.1\r\n"));
        discord_server.abort();
    }

    fn forward_read_ctx(http: Arc<serenity::http::Http>, ignored: Option<&str>) -> MessagingCtx {
        let mut raw = Config::default();
        raw.channels.push(ChannelConfig {
            id: "42".into(),
            ..Default::default()
        });
        raw.access.ignore_from = ignored.into_iter().map(str::to_owned).collect();
        messaging_ctx_with_http(LoadedConfig::from_raw(raw), http)
    }

    /// Reads show a forward's text and files (#337), unless the ignore list
    /// rules out its original author (#373).
    #[tokio::test]
    async fn reads_show_a_forward_unless_its_author_is_ignored_or_unknown() {
        let (http, _requests, server) = fake_discord_http().await;
        let shown = json!({
            "content": "forwarded <@999> words",
            "attachments": [{
                "name": "notes.bin", "url": "https://cdn.discordapp.com/notes.bin", "size": 2048,
                "content_type": null,
            }],
        });
        let withheld = json!({"withheld": true});
        // 9019 forwards a message by 210987654321098765, 9020 a deleted one.
        for (ignored, id, expected) in [
            (None, 9019, &shown),
            (None, 9020, &shown),
            (Some("600"), 9019, &shown),
            (Some("600"), 9020, &withheld),
            (Some("210987654321098765"), 9019, &withheld),
        ] {
            let ctx = forward_read_ctx(http.clone(), ignored);
            let read = || get_message(&ctx, ChannelId::new(42), MessageId::new(id));
            let v1 = query_wire::retrieved(read().await);
            assert_eq!(v1["content"], "", "{ignored:?} {id}");
            assert_eq!(v1["forwarded"], *expected, "{ignored:?} {id}");
            let module = crate::harness::test_support::module();
            let v2 = query_wire::retrieved_v2(read().await, &module);
            assert_eq!(v2["message"]["forwarded"], *expected, "{ignored:?} {id}");
        }

        let ctx = forward_read_ctx(http.clone(), Some("600"));
        let page =
            query_wire::fetched(fetch_messages(&ctx, ChannelId::new(42), None, None, 7).await);
        assert_eq!(
            page["messages"][0]["forwarded"]["content"],
            shown["content"]
        );
        assert_eq!(page["messages"][1]["forwarded"], withheld);

        let plain = get_message(&ctx, ChannelId::new(42), MessageId::new(9001)).await;
        assert!(query_wire::retrieved(plain).get("forwarded").is_none());
        server.abort();
    }

    #[tokio::test]
    async fn a_withheld_forward_has_no_attachments_to_download() {
        let (http, _requests, server) = fake_discord_http().await;
        let ctx = forward_read_ctx(http, Some("210987654321098765"));
        let error = download_attachment(&ctx, ChannelId::new(42), MessageId::new(9019))
            .await
            .unwrap_err();
        assert!(matches!(error.kind, MessagingErrorKind::NoAttachments));
        server.abort();
    }

    #[tokio::test]
    async fn configured_receipt_failure_preserves_the_retrieved_message() {
        let (discord_http, _discord_requests, discord_server) = fake_discord_http().await;
        let (server_url, _vaelii_request, vaelii_server) =
            fake_vaelii_http("500 Internal Server Error").await;
        let mut raw = Config::default();
        raw.channels.push(ChannelConfig {
            id: "42".into(),
            ..Default::default()
        });
        raw.vaelii.server_url = Some(server_url);
        raw.vaelii.actor_term = Some("Nyx".to_owned());
        let ctx = messaging_ctx_with_http(LoadedConfig::from_raw(raw), discord_http);

        let retrieved = get_message(&ctx, ChannelId::new(42), MessageId::new(9001))
            .await
            .unwrap();
        assert_eq!(retrieved.message().content(), "explicit read");
        assert!(
            matches!(retrieved.receipt(), Some(Err(VaeliiError::Http(status))) if *status == reqwest::StatusCode::INTERNAL_SERVER_ERROR)
        );
        let projected = query_wire::retrieved(Ok(retrieved));
        assert_eq!(projected["content"], "explicit read");
        assert_eq!(projected["vaelii_receipt"]["ok"], false);
        assert_eq!(
            projected["vaelii_receipt"]["error"],
            "Vaelii receipt write returned HTTP 500 Internal Server Error"
        );
        vaelii_server.await.unwrap();
        discord_server.abort();
    }

    #[tokio::test]
    async fn incidental_fetch_does_not_write_a_vaelii_receipt() {
        let (discord_http, _discord_requests, discord_server) = fake_discord_http().await;
        let vaelii_listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind receipt tripwire");
        let vaelii_address = vaelii_listener
            .local_addr()
            .expect("receipt tripwire address");
        let mut raw = Config::default();
        raw.channels.push(ChannelConfig {
            id: "42".into(),
            ..Default::default()
        });
        raw.vaelii.server_url = Some(format!("http://{vaelii_address}"));
        raw.vaelii.actor_term = Some("Nyx".to_owned());
        let ctx = messaging_ctx_with_http(LoadedConfig::from_raw(raw), discord_http);

        let projected =
            query_wire::fetched(fetch_messages(&ctx, ChannelId::new(42), None, None, 10).await);
        assert_eq!(projected["messages"][0]["content"], "incidental fetch");
        assert!(
            tokio::time::timeout(
                std::time::Duration::from_millis(50),
                vaelii_listener.accept()
            )
            .await
            .is_err(),
            "fetch_messages must not connect to Vaelii"
        );
        discord_server.abort();
    }

    #[test]
    fn get_message_and_fetch_share_role_separated_sentex_projection() {
        let content = "grounded [🔍=v2:claim:AAAAAAAAAAw] [🔍=v1:AAAAAAAAACI]";
        let messages = from_wire(json!([wire_message(
            3001,
            content,
            "2026-06-09T12:00:00.000000+00:00",
            json!([])
        )]));

        let fetched = query_wire::message(
            &MessageView::from_discord(&test_config(), &messages[0], ObservationOrigin::Exact)
                .unwrap(),
        );
        let single = query_wire::retrieved(Ok(RetrievedMessage {
            message: MessageView::from_discord(
                &test_config(),
                &messages[0],
                ObservationOrigin::Exact,
            )
            .unwrap(),
            receipt: None,
        }));
        let expected_claims = json!([{
            "locator": "v2:claim:AAAAAAAAAAw",
            "author_id": "210987654321098765",
        }]);
        let expected_citations = json!([{
            "locator": "v1:AAAAAAAAACI",
            "author_id": "210987654321098765",
        }]);
        assert_eq!(single["content"], fetched["content"]);
        assert_eq!(single["claim_locators"], expected_claims);
        assert_eq!(single["citation_locators"], expected_citations);
        assert_eq!(fetched["claim_locators"], expected_claims);
        assert_eq!(fetched["citation_locators"], expected_citations);
        assert_eq!(single["claim_locators"], fetched["claim_locators"]);
        assert_eq!(single["citation_locators"], fetched["citation_locators"]);
        assert_eq!(single["author_id"], fetched["author_id"]);
        assert!(single.get("evidence").is_none());
        assert!(fetched.get("evidence").is_none());
    }

    #[test]
    fn sentex_projection_is_absent_when_evidence_markers_are_disabled() {
        let content = "grounded [🔍=v2:claim:AAAAAAAAAAw]";
        let messages = from_wire(json!([wire_message(
            3001,
            content,
            "2026-06-09T12:00:00.000000+00:00",
            json!([])
        )]));
        let disabled = LoadedConfig::from_raw(Config::default());

        let projected = query_wire::message(
            &MessageView::from_discord(&disabled, &messages[0], ObservationOrigin::Exact).unwrap(),
        );
        assert_eq!(projected["content"], content);
        assert!(projected.get("claim_locators").is_none());
        assert!(projected.get("citation_locators").is_none());
    }

    fn from_wire(payload: Value) -> Vec<Message> {
        serde_json::from_value(payload).expect("captured payload must deserialize as Vec<Message>")
    }

    fn newest_first_batch() -> Vec<Message> {
        from_wire(json!([
            wire_message(3003, "third", "2026-06-09T12:02:00.000000+00:00", json!([])),
            wire_message(
                3002,
                "second",
                "2026-06-09T12:01:00.000000+00:00",
                json!([])
            ),
            wire_message(3001, "first", "2026-06-09T12:00:00.000000+00:00", json!([])),
        ]))
    }

    #[test]
    fn new_since_sorts_oldest_first() {
        let resp = query_wire::fetched(Ok(FetchedMessages::new(
            &test_config(),
            newest_first_batch(),
            Some(20),
        )
        .unwrap()));
        let ids: Vec<&str> = resp["messages"]
            .as_array()
            .expect("messages array")
            .iter()
            .map(|m| m["id"].as_str().expect("string id"))
            .collect();
        assert_eq!(
            ids,
            ["3001", "3002", "3003"],
            "messages must be sorted oldest-first regardless of wire order"
        );
    }

    #[test]
    fn new_since_count_matches_returned_messages() {
        let resp = query_wire::fetched(Ok(FetchedMessages::new(
            &test_config(),
            newest_first_batch(),
            Some(20),
        )
        .unwrap()));
        assert_eq!(resp["count"], 3);
        assert_eq!(
            resp["messages"].as_array().expect("messages array").len(),
            3
        );
    }

    #[test]
    fn new_since_has_more_set_at_exactly_limit() {
        let resp = query_wire::fetched(Ok(FetchedMessages::new(
            &test_config(),
            newest_first_batch(),
            Some(3),
        )
        .unwrap()));
        assert_eq!(
            resp["has_more"],
            json!(true),
            "a full page (count == limit) must signal that more may follow"
        );
    }

    #[test]
    fn new_since_has_more_unset_below_limit() {
        let resp = query_wire::fetched(Ok(FetchedMessages::new(
            &test_config(),
            newest_first_batch(),
            Some(4),
        )
        .unwrap()));
        assert_eq!(
            resp["has_more"],
            json!(false),
            "a partial page must signal that the caller is caught up"
        );
    }

    #[test]
    fn new_since_empty_when_caught_up() {
        let resp = query_wire::fetched(Ok(FetchedMessages::new(
            &test_config(),
            Vec::new(),
            Some(20),
        )
        .unwrap()));
        assert_eq!(resp["messages"], json!([]));
        assert_eq!(resp["count"], 0);
        assert_eq!(resp["has_more"], json!(false));
    }

    #[test]
    fn new_since_zero_limit_never_signals_more() {
        let resp = query_wire::fetched(Ok(FetchedMessages::new(
            &test_config(),
            Vec::new(),
            Some(0),
        )
        .unwrap()));
        assert_eq!(resp["count"], 0);
        assert_eq!(
            resp["has_more"],
            json!(false),
            "an empty page must never claim more data is available"
        );
    }

    #[test]
    fn new_since_message_shape_matches_fetch_messages() {
        let batch = from_wire(json!([wire_message(
            4001,
            "with attachment",
            "2026-06-09T12:00:00.000000+00:00",
            json!([{
                "id": "111",
                "filename": "photo.png",
                "size": 2048,
                "url": "https://cdn.discordapp.com/attachments/1/111/photo.png",
                "proxy_url": "https://media.discordapp.net/attachments/1/111/photo.png",
                "content_type": "image/png",
                "height": null,
                "width": null
            }])
        )]));
        let resp = query_wire::fetched(Ok(
            FetchedMessages::new(&test_config(), batch, Some(20)).unwrap()
        ));
        let msg = &resp["messages"][0];

        let mut keys: Vec<&str> = msg
            .as_object()
            .expect("message object")
            .keys()
            .map(String::as_str)
            .collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            [
                "attachments",
                "author",
                "author_id",
                "content",
                "id",
                "timestamp"
            ],
            "fetch_new_since message objects must keep wire-shape parity with fetch_messages"
        );

        let mut attachment_keys: Vec<&str> = msg["attachments"][0]
            .as_object()
            .expect("attachment object")
            .keys()
            .map(String::as_str)
            .collect();
        attachment_keys.sort_unstable();
        assert_eq!(attachment_keys, ["name", "size", "url"]);

        assert_eq!(msg["author"], "example-user");
        assert_eq!(msg["author_id"], "210987654321098765");
        assert_eq!(msg["attachments"][0]["name"], "photo.png");
        assert!(
            msg["timestamp"]
                .as_str()
                .expect("string timestamp")
                .starts_with("2026-06-09T12:00:00"),
            "timestamp must round-trip from the wire payload"
        );
    }

    #[test]
    fn get_message_v1_json_is_pinned_for_reply_forward_and_untyped_attachment() {
        let mut reply = wire_message(
            3002,
            "replying",
            "2026-06-09T12:01:00.000000+00:00",
            json!([{
                "id": "111", "filename": "notes.bin", "size": 7,
                "url": "https://cdn.discordapp.com/notes.bin",
                "proxy_url": "https://media.discordapp.net/notes.bin"
            }]),
        );
        reply["type"] = json!(19);
        reply["message_reference"] = json!({
            "message_id": "3001",
            "channel_id": "1080000000000000001"
        });
        let mut parent = wire_message(
            3001,
            "original",
            "2026-06-09T12:00:00.000000+00:00",
            json!([]),
        );
        parent["author"]["id"] = json!("333333333333333333");
        reply["referenced_message"] = parent.clone();
        let mut forward = wire_message(3003, "", "2026-06-09T12:02:00.000000+00:00", json!([]));
        forward["message_reference"] = json!({
            "type": 1,
            "message_id": "4001",
            "channel_id": "1080000000000000002"
        });
        // Even with its source resolved, a forward names no reply (#1186).
        parent["id"] = json!("4001");
        parent["channel_id"] = json!("1080000000000000002");
        forward["referenced_message"] = parent;
        let messages = from_wire(json!([reply, forward]));
        let projected = messages
            .iter()
            .map(|message| {
                query_wire::retrieved(Ok(RetrievedMessage {
                    message: MessageView::from_discord(
                        &test_config(),
                        message,
                        ObservationOrigin::Exact,
                    )
                    .unwrap(),
                    receipt: None,
                }))
            })
            .collect::<Vec<_>>();
        assert_eq!(
            Value::Array(projected),
            json!([
                {"id":"3002","author":"example-user","author_id":"210987654321098765",
                 "content":"replying","timestamp":"2026-06-09T12:01:00+00:00",
                 "attachments":[{"name":"notes.bin","url":"https://cdn.discordapp.com/notes.bin",
                                 "size":7,"content_type":null}],
                 "reply_to_message_id":"3001","reply_to_user_id":"333333333333333333"},
                {"id":"3003","author":"example-user","author_id":"210987654321098765",
                 "content":"","timestamp":"2026-06-09T12:02:00+00:00","attachments":[]}
            ])
        );
    }

    #[test]
    fn message_json_carries_reply_linkage_only_for_replies() {
        let mut reply = wire_message(
            3002,
            "replying",
            "2026-06-09T12:01:00.000000+00:00",
            json!([]),
        );
        reply["type"] = json!(19);
        reply["message_reference"] = json!({
            "message_id": "3001",
            "channel_id": "1080000000000000001"
        });
        let mut parent = wire_message(
            3001,
            "original",
            "2026-06-09T12:00:00.000000+00:00",
            json!([]),
        );
        parent["author"]["id"] = json!("333333333333333333");
        reply["referenced_message"] = parent;
        let plain = wire_message(3003, "plain", "2026-06-09T12:02:00.000000+00:00", json!([]));
        let messages = from_wire(json!([reply, plain]));

        let reply_json = query_wire::message(
            &MessageView::from_discord(&test_config(), &messages[0], ObservationOrigin::Exact)
                .unwrap(),
        );
        assert_eq!(reply_json["reply_to_message_id"], "3001");
        assert_eq!(reply_json["reply_to_user_id"], "333333333333333333");

        let plain_json = query_wire::message(
            &MessageView::from_discord(&test_config(), &messages[1], ObservationOrigin::Exact)
                .unwrap(),
        );
        assert!(
            plain_json.get("reply_to_message_id").is_none()
                && plain_json.get("reply_to_user_id").is_none(),
            "non-replies must not carry reply keys"
        );
    }

    #[test]
    fn query_contract_query_collection_payloads_preserve_complete_wire_contracts() {
        let messages = from_wire(json!([
            wire_message(12, "later", "2026-06-09T12:01:00Z", json!([])),
            wire_message(
                11,
                "earlier",
                "2026-06-09T12:00:00Z",
                json!([{
                    "id": "111", "filename": "photo.png", "size": 2048,
                    "url": "https://cdn.discordapp.com/photo.png",
                    "proxy_url": "https://media.discordapp.net/photo.png",
                    "content_type": "image/png"
                }])
            )
        ]));
        let expected = json!([
            {"id":"11","author":"example-user","author_id":"210987654321098765",
             "content":"earlier","timestamp":"2026-06-09T12:00:00+00:00",
             "attachments":[{"name":"photo.png","url":"https://cdn.discordapp.com/photo.png","size":2048}]},
            {"id":"12","author":"example-user","author_id":"210987654321098765",
             "content":"later","timestamp":"2026-06-09T12:01:00+00:00","attachments":[]}
        ]);
        let config = test_config();
        assert_eq!(
            query_wire::fetched(Ok(
                FetchedMessages::new(&config, messages.clone(), None).unwrap()
            )),
            json!({"messages":expected})
        );
        assert_eq!(
            query_wire::fetched(Ok(
                FetchedMessages::new(&config, messages.clone(), Some(2)).unwrap()
            )),
            json!({"messages":expected,"count":2,"has_more":true})
        );
        assert_eq!(
            query_wire::fetched(Ok(
                FetchedMessages::new(&config, messages.clone(), Some(3)).unwrap()
            )),
            json!({"messages":expected,"count":2,"has_more":false})
        );
        assert_eq!(
            query_wire::pins(Ok(sorted_messages(
                &config,
                messages,
                ObservationOrigin::Pins
            )
            .unwrap())),
            json!({"messages":expected,"count":2})
        );
        assert_eq!(
            query_wire::fetched(Ok(
                FetchedMessages::new(&config, Vec::new(), Some(0)).unwrap()
            )),
            json!({"messages":[],"count":0,"has_more":false})
        );
        assert_eq!(
            query_wire::fetched(Ok(
                FetchedMessages::new(&config, Vec::new(), Some(0)).unwrap()
            )),
            json!({"messages":[],"count":0,"has_more":false})
        );
        assert_eq!(
            query_wire::pins(Ok(sorted_messages(
                &config,
                Vec::new(),
                ObservationOrigin::Pins
            )
            .unwrap())),
            json!({"messages":[],"count":0})
        );
    }

    #[test]
    fn query_contract_retrieved_message_payload_preserves_present_and_null_content_types() {
        let message = serde_json::from_value(wire_message(11, "files", "2026-06-09T12:00:00Z", json!([
            {"id":"111","filename":"photo.png","size":2048,"url":"https://cdn.discordapp.com/photo.png","proxy_url":"https://media.discordapp.net/photo.png","content_type":"image/png"},
            {"id":"112","filename":"data","size":3,"url":"https://cdn.discordapp.com/data","proxy_url":"https://media.discordapp.net/data"}
        ]))).unwrap();
        assert_eq!(
            query_wire::retrieved(Ok(RetrievedMessage {
                message: MessageView::from_discord(
                    &test_config(),
                    &message,
                    ObservationOrigin::Exact
                )
                .unwrap(),
                receipt: None
            })),
            json!({
                "id":"11","author":"example-user","author_id":"210987654321098765",
                "content":"files","timestamp":"2026-06-09T12:00:00+00:00",
                "attachments":[
                    {"name":"photo.png","url":"https://cdn.discordapp.com/photo.png","size":2048,"content_type":"image/png"},
                    {"name":"data","url":"https://cdn.discordapp.com/data","size":3,"content_type":null}
                ]
            })
        );
    }

    #[test]
    fn query_contract_reply_projection_preserves_independent_reference_and_resolved_metadata() {
        let mut reply = wire_message(12, "reply", "2026-06-09T12:01:00Z", json!([]));
        reply["message_reference"] = json!({"message_id":"10","channel_id":"1080000000000000001"});
        reply["referenced_message"] =
            wire_message(11, "resolved", "2026-06-09T12:00:00Z", json!([]));
        reply["referenced_message"]["author"]["id"] = json!("99");
        let message = serde_json::from_value(reply.clone()).unwrap();
        assert_eq!(
            query_wire::message(
                &MessageView::from_discord(&test_config(), &message, ObservationOrigin::Exact)
                    .unwrap()
            ),
            json!({
                "id":"12","author":"example-user","author_id":"210987654321098765",
                "content":"reply","timestamp":"2026-06-09T12:01:00+00:00","attachments":[],
                "reply_to_message_id":"10","reply_to_user_id":"99"
            })
        );
        reply["message_reference"] = Value::Null;
        let message = serde_json::from_value(reply.clone()).unwrap();
        assert_eq!(
            query_wire::message(
                &MessageView::from_discord(&test_config(), &message, ObservationOrigin::Exact)
                    .unwrap()
            ),
            json!({
                "id":"12","author":"example-user","author_id":"210987654321098765",
                "content":"reply","timestamp":"2026-06-09T12:01:00+00:00","attachments":[],
                "reply_to_message_id":"11","reply_to_user_id":"99"
            })
        );
        reply["message_reference"] = json!({"message_id":"10","channel_id":"1080000000000000001"});
        reply["referenced_message"] = Value::Null;
        let message = serde_json::from_value(reply).unwrap();
        assert_eq!(
            query_wire::message(
                &MessageView::from_discord(&test_config(), &message, ObservationOrigin::Exact)
                    .unwrap()
            ),
            json!({
                "id":"12","author":"example-user","author_id":"210987654321098765",
                "content":"reply","timestamp":"2026-06-09T12:01:00+00:00","attachments":[],
                "reply_to_message_id":"10"
            })
        );
    }

    /// After a restart Dione remembers no threads. A read in an old one asks
    /// Discord for its parent once, then goes ahead.
    #[tokio::test]
    async fn a_read_in_an_unseen_thread_of_an_allowed_channel_looks_it_up_once() {
        let mut message = wire_message(
            9,
            "from before the restart",
            "2026-06-09T12:00:00.000000+00:00",
            json!([]),
        );
        message["channel_id"] = json!("700");
        let (discord, server) = crate::discord::introspection_wire::tests::fixture(vec![
            ("200 OK", json!({"id":"700","guild_id":"7","name":"old","type":11,"parent_id":"42","position":0,"permission_overwrites":[]})),
            ("200 OK", message.clone()),
            ("200 OK", message),
        ])
        .await;
        let mut raw = Config::default();
        raw.channels.push(ChannelConfig {
            id: "42".into(),
            ..Default::default()
        });
        let ctx = messaging_ctx_with_http(LoadedConfig::from_raw(raw), discord.http);
        for _ in 0..2 {
            let read = get_message(&ctx, ChannelId::new(700), MessageId::new(9))
                .await
                .unwrap();
            assert_eq!(read.into_message().content(), "from before the restart");
        }
        assert_eq!(
            server.await.unwrap(),
            [
                "GET /api/v10/channels/700 HTTP/1.1",
                "GET /api/v10/channels/700/messages/9 HTTP/1.1",
                "GET /api/v10/channels/700/messages/9 HTTP/1.1",
            ]
        );
    }

    #[tokio::test]
    async fn query_contract_fetch_authorizes_before_rejecting_conflicting_cursors() {
        let mut raw = Config::default();
        raw.channels.push(ChannelConfig {
            id: "42".into(),
            ..Default::default()
        });
        let ctx = messaging_ctx(LoadedConfig::from_raw(raw));
        ctx.state.write().await.record_thread_parent(99, None);
        let before = Some(MessageId::new(10));
        let after = Some(MessageId::new(11));
        assert_eq!(
            query_wire::fetched(fetch_messages(&ctx, ChannelId::new(99), before, after, 2).await),
            json!({"error":"channel 99 is not a permitted outbound target"})
        );
        assert_eq!(
            query_wire::fetched(fetch_messages(&ctx, ChannelId::new(42), before, after, 2).await),
            json!({"error":"cannot specify both 'before' and 'after'"})
        );
    }

    #[tokio::test]
    #[ignore = "live Discord smoke test; requires DISCORD_BOT_TOKEN, DIONE_TEST_CHANNEL_ID, DIONE_TEST_AFTER_MESSAGE_ID"]
    async fn live_fetch_new_since_smoke() {
        let token = std::env::var("DISCORD_BOT_TOKEN").expect("DISCORD_BOT_TOKEN must be set");
        let channel_id = ChannelId::new(
            std::env::var("DIONE_TEST_CHANNEL_ID")
                .expect("DIONE_TEST_CHANNEL_ID must be set")
                .parse::<u64>()
                .expect("DIONE_TEST_CHANNEL_ID must be a u64"),
        );
        let after_message_id = MessageId::new(
            std::env::var("DIONE_TEST_AFTER_MESSAGE_ID")
                .expect("DIONE_TEST_AFTER_MESSAGE_ID must be set")
                .parse::<u64>()
                .expect("DIONE_TEST_AFTER_MESSAGE_ID must be a u64"),
        );

        let mut raw = Config::default();
        raw.channels.push(ChannelConfig {
            id: channel_id.get().to_string(),
            require_mention: false,
            allow_from: vec![],
            ..Default::default()
        });

        let dir = tempfile::TempDir::new().expect("tempdir");
        let state_dir = Utf8PathBuf::from_path_buf(dir.path().to_path_buf()).expect("utf-8 path");
        let ctx = MessagingCtx::new(
            Arc::new(serenity::http::Http::new(&token)),
            crate::state::new_state(),
            Arc::new(LoadedConfig::from_raw(raw)),
            state_dir.clone(),
            Arc::new(ConsentGate::new(&state_dir)),
            Arc::new(crate::ingress_ledger::IngressLedger::new()),
        );

        let resp = query_wire::fetched(
            fetch_messages(&ctx, channel_id, None, Some(after_message_id), 20).await,
        );
        assert!(resp.get("error").is_none(), "live fetch failed: {resp}");

        let messages = resp["messages"].as_array().expect("messages array");
        assert_eq!(resp["count"], messages.len() as u64);
        let ids: Vec<u64> = messages
            .iter()
            .map(|m| {
                m["id"]
                    .as_str()
                    .expect("string id")
                    .parse()
                    .expect("u64 id")
            })
            .collect();
        assert!(
            ids.windows(2).all(|w| w[0] < w[1]),
            "ids must be strictly ascending: {ids:?}"
        );
        assert!(
            ids.iter().all(|&id| id > after_message_id.get()),
            "all returned ids must be after the cursor {}: {ids:?}",
            after_message_id.get()
        );
    }

    mod proptests {
        use super::*;
        use proptest::prelude::*;

        fn ids_strategy() -> impl Strategy<Value = Vec<u64>> {
            prop::collection::hash_set(1u64..=u64::MAX, 0..=8)
                .prop_map(|set| set.into_iter().collect::<Vec<_>>())
                .prop_shuffle()
        }

        fn batch_from_ids(ids: &[u64]) -> Vec<Message> {
            from_wire(json!(
                ids.iter()
                    .map(|&id| wire_message(id, "m", "2026-06-09T12:00:00.000000+00:00", json!([])))
                    .collect::<Vec<_>>()
            ))
        }

        proptest! {
            #[test]
            fn new_since_response_invariants(ids in ids_strategy(), limit in 0u8..=100) {
                let resp = query_wire::fetched(Ok(FetchedMessages::new(&test_config(), batch_from_ids(&ids), Some(limit)).unwrap()));

                let msgs = resp["messages"].as_array().expect("messages array");
                prop_assert_eq!(
                    resp["count"].as_u64().expect("count"),
                    msgs.len() as u64,
                    "count must equal messages.len()"
                );

                let expected_more = limit >= 1 && msgs.len() == usize::from(limit);
                prop_assert_eq!(
                    resp["has_more"].as_bool().expect("has_more"),
                    expected_more,
                    "has_more must be true iff a full page (>= 1) was returned"
                );

                let out_ids: Vec<u64> = msgs
                    .iter()
                    .map(|m| m["id"].as_str().expect("string id").parse().expect("u64 id"))
                    .collect();
                prop_assert!(
                    out_ids.windows(2).all(|w| w[0] < w[1]),
                    "ids must be strictly ascending (oldest first): {:?}",
                    out_ids
                );

                let mut sorted_input = ids.clone();
                sorted_input.sort_unstable();
                prop_assert_eq!(
                    out_ids,
                    sorted_input,
                    "response must be a permutation of the input batch"
                );
            }
        }
    }

    #[test]
    fn from_cursors_neither_yields_none() {
        let direction = DiscordHistoryDirection::from_cursors(None, None).unwrap();
        assert!(direction.pagination().is_none());
    }

    #[test]
    fn from_cursors_before_yields_before() {
        let id = MessageId::new(1234);
        let result = DiscordHistoryDirection::from_cursors(Some(id), None)
            .unwrap()
            .pagination();
        assert!(matches!(result, Some(MessagePagination::Before(m)) if m == id));
    }

    #[test]
    fn from_cursors_after_yields_after() {
        let id = MessageId::new(5678);
        let result = DiscordHistoryDirection::from_cursors(None, Some(id))
            .unwrap()
            .pagination();
        assert!(matches!(result, Some(MessagePagination::After(m)) if m == id));
    }

    #[test]
    fn from_cursors_both_is_error() {
        let a = MessageId::new(1);
        let b = MessageId::new(2);
        let result = DiscordHistoryDirection::from_cursors(Some(a), Some(b));
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(err.to_string().contains("cannot specify both"));
    }

    #[test]
    fn build_fetch_response_sorts_oldest_first() {
        let msgs = newest_first_batch();
        let resp =
            query_wire::fetched(Ok(FetchedMessages::new(&test_config(), msgs, None).unwrap()));
        let ids: Vec<&str> = resp["messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|m| m["id"].as_str().unwrap())
            .collect();
        assert_eq!(ids, ["3001", "3002", "3003"]);
    }

    #[test]
    fn build_pins_response_sorts_oldest_first_and_counts_messages() {
        let resp = query_wire::pins(Ok(sorted_messages(
            &test_config(),
            newest_first_batch(),
            ObservationOrigin::Pins,
        )
        .unwrap()));
        let ids = resp["messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|message| message["id"].as_str().unwrap())
            .collect::<Vec<_>>();

        assert_eq!(ids, ["3001", "3002", "3003"]);
        assert_eq!(resp["count"], 3);
    }

    #[test]
    fn build_pins_response_handles_empty_channels() {
        let resp = query_wire::pins(Ok(sorted_messages(
            &test_config(),
            Vec::new(),
            ObservationOrigin::Pins,
        )
        .unwrap()));

        assert_eq!(resp["messages"], json!([]));
        assert_eq!(resp["count"], 0);
    }

    #[test]
    fn build_fetch_response_no_metadata_without_pagination() {
        let msgs = newest_first_batch();
        let resp =
            query_wire::fetched(Ok(FetchedMessages::new(&test_config(), msgs, None).unwrap()));
        assert!(resp.get("count").is_none());
        assert!(resp.get("has_more").is_none());
    }

    #[test]
    fn build_fetch_response_includes_metadata_with_pagination() {
        let msgs = newest_first_batch();
        let resp = query_wire::fetched(Ok(
            FetchedMessages::new(&test_config(), msgs, Some(20)).unwrap()
        ));
        assert_eq!(resp["count"], 3);
        assert_eq!(resp["has_more"], false);
    }

    #[test]
    fn build_fetch_response_has_more_when_full_page() {
        let msgs = newest_first_batch();
        let resp = query_wire::fetched(Ok(
            FetchedMessages::new(&test_config(), msgs, Some(3)).unwrap()
        ));
        assert_eq!(resp["count"], 3);
        assert_eq!(resp["has_more"], true);
    }

    #[test]
    fn build_fetch_response_no_has_more_on_short_page() {
        let msgs = from_wire(json!([wire_message(
            1001,
            "only",
            "2026-06-09T12:00:00.000000+00:00",
            json!([])
        ),]));
        let resp = query_wire::fetched(Ok(
            FetchedMessages::new(&test_config(), msgs, Some(20)).unwrap()
        ));
        assert_eq!(resp["count"], 1);
        assert_eq!(resp["has_more"], false);
    }

    #[test]
    fn build_fetch_response_empty_page() {
        let resp = query_wire::fetched(Ok(
            FetchedMessages::new(&test_config(), vec![], Some(20)).unwrap()
        ));
        assert_eq!(resp["count"], 0);
        assert_eq!(resp["has_more"], false);
        assert!(resp["messages"].as_array().unwrap().is_empty());
    }
}

#[cfg(test)]
mod observation_tests {
    use super::{
        super::tests::{test_config, wire_message},
        *,
    };
    use serde_json::json;

    #[test]
    fn observation_timestamp_preserves_offset_instant_and_nanoseconds() {
        let message: Message = serde_json::from_value(wire_message(
            7,
            "",
            "2026-07-15T12:34:56.123456789+05:30",
            json!([]),
        ))
        .unwrap();
        let original =
            MessageView::from_discord(&test_config(), &message, ObservationOrigin::Exact).unwrap();
        assert_eq!(
            original.timestamp().to_rfc3339(),
            "2026-07-15T12:34:56.123456789+05:30"
        );
        let config = LoadedConfig::from_raw(crate::config::Config {
            timezone: Some("UTC".into()),
            ..Default::default()
        });
        let utc = MessageView::from_discord(&config, &message, ObservationOrigin::Exact).unwrap();
        assert_eq!(
            utc.timestamp().to_rfc3339(),
            "2026-07-15T07:04:56.123456789+00:00"
        );
        let config = LoadedConfig::from_raw(crate::config::Config {
            timezone: Some("America/Chicago".into()),
            ..Default::default()
        });
        let local = MessageView::from_discord(&config, &message, ObservationOrigin::Exact).unwrap();
        assert_eq!(
            local.timestamp().to_rfc3339(),
            "2026-07-15T02:04:56.123456789-05:00"
        );
    }

    #[test]
    fn v1_projection_marks_cut_embed_text_and_omits_the_key_without_embeds() {
        let mut wire = wire_message(7, "", "2026-07-15T12:00:00Z", json!([]));
        wire["embeds"] = json!([{"type": "rich", "title": "t".repeat(300)}]);
        let message: Message = serde_json::from_value(wire).unwrap();
        let view =
            MessageView::from_discord(&test_config(), &message, ObservationOrigin::Exact).unwrap();
        let projected = crate::discord::query_wire::message(&view);
        assert_eq!(projected["embeds"], json!([{"title": "t".repeat(256)}]));
        assert_eq!(projected["embeds_truncated"], json!(true));

        let mut wire = wire_message(8, "plain", "2026-07-15T12:00:00Z", json!([]));
        wire["embeds"] = json!([{"type": "link", "title": "unfurl"}]);
        let message: Message = serde_json::from_value(wire).unwrap();
        let view =
            MessageView::from_discord(&test_config(), &message, ObservationOrigin::Exact).unwrap();
        let projected = crate::discord::query_wire::message(&view);
        assert!(projected.get("embeds").is_none());
        assert!(projected.get("embeds_truncated").is_none());
    }

    #[test]
    fn observation_unformattable_timestamp_is_an_error_instead_of_now() {
        let mut message: Message = serde_json::from_value(wire_message(
            7,
            "private content",
            "2026-07-15T12:00:00Z",
            json!([]),
        ))
        .unwrap();
        message.timestamp =
            serenity::model::Timestamp::from_unix_timestamp(-62_167_219_201).unwrap();
        let error = MessageView::from_discord(&test_config(), &message, ObservationOrigin::Exact)
            .unwrap_err();
        assert!(matches!(error.kind, ObservationErrorKind::TimestampFormat));
        assert_eq!(
            error.to_string(),
            "invalid Discord observation for channel 1080000000000000001, message 7: timestamp cannot be formatted as RFC 3339"
        );
        assert!(FetchedMessages::new(&test_config(), vec![message.clone()], None).is_err());
        assert!(sorted_messages(&test_config(), vec![message], ObservationOrigin::Pins).is_err());
    }
}

#[cfg(test)]
mod context_tests {
    use super::{
        super::tests::{test_config, wire_message},
        *,
    };
    use crate::discord::query_wire;
    use serde_json::json;

    fn source() -> ModuleInstanceId {
        ModuleInstanceId::new(
            core::ProviderId::new("discord").unwrap(),
            core::ModuleSlotId::new("secondary").unwrap(),
        )
    }

    #[test]
    fn malformed_edit_is_rejected_only_by_context_projection() {
        let mut message: Message = serde_json::from_value(wire_message(
            7,
            "observed",
            "2026-07-15T12:00:00Z",
            json!([]),
        ))
        .unwrap();
        message.edited_timestamp =
            Some(serenity::model::Timestamp::from_unix_timestamp(-62_167_219_201).unwrap());
        let view =
            MessageView::from_discord(&test_config(), &message, ObservationOrigin::Exact).unwrap();
        assert_eq!(query_wire::message(&view)["content"], "observed");
        assert!(matches!(
            view.context(&source()).unwrap_err().kind,
            ObservationErrorKind::EditedTimestampFormat
        ));
        let exact = query_wire::retrieved_v2(
            Ok(RetrievedMessage {
                message: view,
                receipt: None,
            }),
            &source(),
        );
        assert_eq!(exact["error"]["code"], "invalid_observation");
        assert!(exact.get("message").is_none());
        let legacy_page =
            FetchedMessages::new(&test_config(), vec![message.clone()], None).unwrap();
        assert_eq!(
            query_wire::fetched(Ok(legacy_page))["messages"][0]["content"],
            "observed"
        );
        let page = FetchedMessages::new(&test_config(), vec![message], None).unwrap();
        assert_eq!(
            query_wire::fetched_v2(Ok(page), &source())["error"]["code"],
            "invalid_observation"
        );
    }

    #[test]
    fn context_normalizes_instants_without_losing_precision_or_source_scope() {
        let mut raw = wire_message(
            7,
            "unchanged",
            "2026-07-15T12:34:56.123456789+05:30",
            json!([]),
        );
        raw["edited_timestamp"] = json!("2026-07-15T12:35:57.987654321+05:30");
        let message: Message = serde_json::from_value(raw).unwrap();
        let context = MessageView::from_discord(&test_config(), &message, ObservationOrigin::Exact)
            .unwrap()
            .context(&source())
            .unwrap();
        assert_eq!(
            context
                .created_at()
                .to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true),
            "2026-07-15T07:04:56.123456789Z"
        );
        let Availability::Known(Some(edited)) = context.edited_at() else {
            panic!("expected observed edit")
        };
        assert_eq!(
            edited.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true),
            "2026-07-15T07:05:57.987654321Z"
        );
        assert_eq!(context.reference().conversation().module(), &source());
        assert_eq!(context.content(), "unchanged");
        assert_eq!(context.attachments(), &Availability::Known(vec![]));
        assert_eq!(
            context.relation(),
            &Availability::Unavailable(UnavailableReason::NotReported)
        );
    }

    #[test]
    fn conflicting_reference_does_not_reassign_resolved_sender() {
        let mut raw = wire_message(7, "reply", "2026-07-15T12:00:00Z", json!([]));
        raw["type"] = json!(19);
        raw["message_reference"] =
            json!({"type":0,"message_id":"3","channel_id":"100","guild_id":"500"});
        raw["referenced_message"] = wire_message(
            4,
            "private reference body",
            "2026-07-15T11:00:00Z",
            json!([]),
        );
        let message: Message = serde_json::from_value(raw).unwrap();
        let view =
            MessageView::from_discord(&test_config(), &message, ObservationOrigin::Exact).unwrap();
        let context = view.context(&source()).unwrap();
        let Availability::Known(relation) = context.relation() else {
            panic!("expected reference")
        };
        assert_eq!(relation.kind(), ReferenceRelation::Reply);
        assert_eq!(relation.consistency(), ReferenceConsistency::Conflicts);
        let Availability::Known(resolved) = relation.resolved() else {
            panic!("expected resolved reference")
        };
        assert_eq!(resolved.reference().local().as_numeric().unwrap().get(), 4);
        assert_eq!(
            resolved.sender().local().as_numeric().unwrap().get(),
            message.author.id.get()
        );
        let output = query_wire::retrieved_v2(
            Ok(RetrievedMessage {
                message: view,
                receipt: None,
            }),
            &source(),
        );
        assert!(!output.to_string().contains("private reference body"));
    }
}
