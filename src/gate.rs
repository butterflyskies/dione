use crate::{
    config::{ChannelPolicy, DmPolicy, LoadedConfig},
    discord::verified_action::{LifecycleProvenance, effective_user_id},
    opened_file::{OpenedFile, same_file},
    state::SharedState,
};
use camino::Utf8Path;
use regex::RegexSet;
use serenity::model::id::UserId;
use std::{
    ffi::OsStr,
    fs::{self, File, Metadata},
    io,
    path::{Path, PathBuf},
};

// ── Decision type ─────────────────────────────────────────────────────────────

/// The gate's verdict for an inbound message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GateDecision {
    /// Forward the message to Claude via MCP.
    Deliver,
    /// Add to the access request queue and notify admin.
    Queue,
    /// Silently discard.
    Drop,
}

// ── Identity-level ignore (#369) ──────────────────────────────────────────────

/// FLAGGED DECISION — owned by the maintainers, see `SCOPE-369.md`.
///
/// When a message IS a reply but the parent author cannot be determined — the
/// gateway did not inline `referenced_message` AND the bounded API fallback
/// also failed — identity-ignore must choose between protecting the victim and
/// delivering possibly-legitimate mail. The direction is a single constant so
/// it can be flipped without re-reading the flow.
///
/// * `false` = fail **OPEN**  — treat the parent as non-ignored and admit
///   (preserves the existing "admit unless a filter matches" default; a rare
///   reply whose unresolvable parent might have been the ignored person slips
///   through). This is the shipped provisional default.
/// * `true`  = fail **CLOSED** — drop the reply (favors victim protection; also
///   drops legitimate replies whose parent was merely deleted / un-fetchable).
///
/// TODO(#369): confirm the fail direction with the maintainers before this ships.
pub(crate) const IGNORE_REPLY_PARENT_FAIL_CLOSED: bool = false;

/// How a reply's referenced parent resolved for the identity-ignore gate.
///
/// Produced by the (impure, HTTP/ledger-touching) resolver in
/// `discord::events`; consumed by the pure [`classify_reply_parent_ignore`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReplyParentResolution {
    /// Not a reply, OR a reply whose parent author resolved and is NOT ignored.
    /// Nothing to do — deliver with the quoted preview intact.
    Clear,
    /// A reply whose parent author resolved to an id on the ignore list.
    ParentIgnored,
    /// A reply whose parent was written by a blocked bot: one that
    /// `access.allow_from` doesn't list, and not the construct itself (#1007).
    ParentBlockedBot,
    /// A reply whose parent author could not be determined (not inlined, not in
    /// the ledger, and the bounded live fetch failed or timed out).
    Unresolvable,
}

/// What the handler must do with a reply, given its parent resolution.
///
/// Key #369 v2 semantics: an ignored *parent* NEVER drops the message — only
/// an ignored *author* does (handled by [`InboundGate::check_dm`] /
/// [`InboundGate::check_guild`]). A reply to an ignored parent is admitted with
/// the quoted preview stripped, because that preview is the sole content-leak
/// vector a reply carries from the ignored person. A reply to a blocked bot is
/// treated the same way (#1007).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReplyParentAction {
    /// Deliver, keeping the quoted preview.
    Admit,
    /// Deliver, but force `reply_to_content_preview = None` (parent ignored or a
    /// blocked bot, or unresolvable under fail-open).
    AdmitRedactPreview,
    /// Drop the whole reply — only reachable when the parent is unresolvable
    /// AND the flagged fail policy is fail-closed.
    DropUnresolved,
    /// Drop a forward of a message an ignored person wrote (#373).
    DropForwardIgnored,
    /// Drop a forward whose original author can't be found (#373).
    DropForwardUnresolved,
}

impl ReplyParentAction {
    /// Whether the quoted parent preview must be blanked before delivery.
    pub(crate) fn redacts_preview(self) -> bool {
        matches!(self, Self::AdmitRedactPreview)
    }

    /// Whether the handler must suppress the message entirely.
    pub(crate) fn drops(self) -> bool {
        matches!(self, Self::DropUnresolved) || self.forward_drop_reason().is_some()
    }

    /// Why the message is dropped as a forward, as the log names it. `None` if
    /// it isn't.
    pub(crate) fn forward_drop_reason(self) -> Option<&'static str> {
        match self {
            Self::DropForwardIgnored => Some("ignored-author"),
            Self::DropForwardUnresolved => Some("unresolvable-source"),
            Self::Admit | Self::AdmitRedactPreview | Self::DropUnresolved => None,
        }
    }
}

/// Decide what happens to a forward while the ignore list has entries (#373).
///
/// The one place that holds this choice, for live messages, reads and
/// attention. A forward is its original author's own words, so an author that
/// can't be found is treated as ignored, whatever
/// [`IGNORE_REPLY_PARENT_FAIL_CLOSED`] says about replies.
pub(crate) fn classify_forward(author: ReplyParentResolution) -> ReplyParentAction {
    match author {
        ReplyParentResolution::Clear => ReplyParentAction::Admit,
        ReplyParentResolution::ParentIgnored => ReplyParentAction::DropForwardIgnored,
        ReplyParentResolution::ParentBlockedBot | ReplyParentResolution::Unresolvable => {
            ReplyParentAction::DropForwardUnresolved
        }
    }
}

/// Decide the delivery action for a reply from how its parent resolved.
///
/// Pure and stateless. The fail policy is a **parameter** (`fail_closed`) — NOT
/// a direct read of [`IGNORE_REPLY_PARENT_FAIL_CLOSED`] — so both directions are
/// exercised by the unit tests regardless of the shipped constant. Runtime
/// callers use [`classify_reply_parent_ignore_default`], which supplies the
/// constant.
pub(crate) fn classify_reply_parent_ignore(
    resolution: ReplyParentResolution,
    fail_closed: bool,
) -> ReplyParentAction {
    match resolution {
        ReplyParentResolution::Clear => ReplyParentAction::Admit,
        ReplyParentResolution::ParentIgnored | ReplyParentResolution::ParentBlockedBot => {
            ReplyParentAction::AdmitRedactPreview
        }
        ReplyParentResolution::Unresolvable => {
            if fail_closed {
                ReplyParentAction::DropUnresolved
            } else {
                // Fail-open still redacts: we cannot prove the parent is safe,
                // and stripping the preview closes the only content leak while
                // still delivering the (possibly legitimate) reply.
                ReplyParentAction::AdmitRedactPreview
            }
        }
    }
}

/// Runtime wrapper that applies the shipped flagged fail policy
/// ([`IGNORE_REPLY_PARENT_FAIL_CLOSED`]) to [`classify_reply_parent_ignore`].
pub(crate) fn classify_reply_parent_ignore_default(
    resolution: ReplyParentResolution,
) -> ReplyParentAction {
    classify_reply_parent_ignore(resolution, IGNORE_REPLY_PARENT_FAIL_CLOSED)
}

/// Identity-level (global) ignore predicate for a message **author**.
///
/// Reads only the current config snapshot — never the drop-event ledger — so it
/// is stateless, restart-proof, independent of message age, and reflects a
/// config reload immediately. It is a blocklist and intentionally overrides
/// `allow_from`.
///
/// #369 v2: only the author drops a message. A reply to an ignored *parent* is
/// handled separately via [`classify_reply_parent_ignore`] (preview redaction),
/// not here.
pub(crate) fn author_ignored(config: &LoadedConfig, author_id: u64) -> bool {
    config.is_ignored(author_id)
}

/// The ignore list for a message whose transport was verified. It covers the
/// sender and, for a generic webhook, whoever made the webhook: they control
/// what it posts (#484). An unknown sender, as when PluralKit doesn't answer or
/// Discord doesn't say who made the webhook, may be anyone, so any entry on the
/// list covers it (#639).
pub(crate) fn sender_ignored(
    config: &LoadedConfig,
    actor: UserId,
    provenance: Option<&LifecycleProvenance>,
) -> bool {
    match provenance {
        Some(unknown) if !unknown.sender_known() => !config.ignored_ids.is_empty(),
        Some(LifecycleProvenance::AppOnly { creator }) if config.is_ignored(creator.get()) => true,
        _ => config.is_ignored(effective_user_id(provenance, actor).get()),
    }
}

// ── Inbound gate ──────────────────────────────────────────────────────────────

/// Checks inbound messages against the access policy.
pub struct InboundGate;

impl InboundGate {
    /// Decides what to do with an inbound DM. O(1) allowlist check.
    ///
    /// #369 v2: the reply-parent is NOT consulted here — an ignored parent is
    /// handled by the caller via preview redaction, not a drop. Only an ignored
    /// *sender* drops the message.
    pub fn check_dm(config: &LoadedConfig, sender_id: u64) -> GateDecision {
        // #369: identity-level ignore is a stateless blocklist that overrides
        // `allow_from`. Drop when the sender is ignored.
        if author_ignored(config, sender_id) {
            tracing::debug!(sender_id, "DM dropped: sender on identity ignore list");
            return GateDecision::Drop;
        }
        if config.access.dm_policy == DmPolicy::Disabled {
            tracing::debug!(sender_id, "DM dropped: dm_policy=disabled");
            return GateDecision::Drop;
        }
        if config.is_allowed(sender_id) {
            return GateDecision::Deliver;
        }
        match config.access.dm_policy {
            DmPolicy::Queue => {
                tracing::debug!(sender_id, "DM queued: unknown sender");
                GateDecision::Queue
            }
            _ => {
                tracing::debug!(sender_id, "DM dropped: unknown sender, dm_policy=drop");
                GateDecision::Drop
            }
        }
    }

    /// Decides what to do with an inbound guild message. O(1) channel + sender lookup.
    ///
    /// When `guild_id` is `Some`, checks the guild mute store first — a muted
    /// guild drops all push delivery regardless of channel or sender policy.
    ///
    /// This is the direct-human gate. Verified app actions use the separate
    /// linear `VerifiedActionGate`; accepting an origin/proof surrogate here
    /// would recreate the bypass that boundary is designed to prevent.
    pub(crate) fn check_guild(
        config: &LoadedConfig,
        channel_id: u64,
        sender_id: u64,
        is_mentioned: bool,
        guild_id: Option<u64>,
    ) -> GateDecision {
        // #369: identity-level ignore is a stateless blocklist that overrides
        // channel policy. Drop when the sender is ignored — every channel, any
        // message age, restart-proof. (#369 v2: an ignored reply-parent redacts
        // the preview but does not drop; that is handled by the caller.)
        if author_ignored(config, sender_id) {
            tracing::debug!(
                channel_id,
                sender_id,
                "guild message dropped: sender on identity ignore list"
            );
            return GateDecision::Drop;
        }
        let muted = guild_id.is_some_and(|gid| {
            crate::mute_store::global().is_some_and(|store| store.is_guild_muted(gid))
        });
        let mention = MentionCheck::new(is_mentioned, sender_id, None);
        let policy = match channel_envelope(config, channel_id, muted, mention) {
            Ok(policy) => policy,
            Err(reason) => {
                tracing::debug!(channel_id, sender_id, ?reason, "guild message dropped");
                return GateDecision::Drop;
            }
        };

        // When any identity filter is active, a direct user must be explicitly
        // present in `allow_from`. Provider-specific selectors cannot authorize
        // a direct transport.
        if !channel_admits(policy, sender_id, None) {
            tracing::debug!(
                channel_id,
                sender_id,
                "guild message dropped: sender not in identity lists (direct transport)"
            );
            return GateDecision::Drop;
        }

        GateDecision::Deliver
    }

    /// Decides what to do with a reaction on one of the bot's own messages,
    /// under the rules a direct message from the same user would meet (#404).
    ///
    /// The bot's own message is the target, so the reaction counts as aimed at
    /// it and satisfies `require_mention`. The caller confirms the authorship
    /// before it delivers. `gate_channel` is the channel whose policy governs,
    /// as for [`check_guild`]. A DM reaction has no text to hold for approval,
    /// so an unknown user's drops where their message would queue.
    ///
    /// [`check_guild`]: Self::check_guild
    pub(crate) fn check_reaction(
        config: &LoadedConfig,
        gate_channel: u64,
        reactor_id: u64,
        guild_id: Option<u64>,
    ) -> GateDecision {
        if guild_id.is_some() {
            return Self::check_guild(config, gate_channel, reactor_id, true, guild_id);
        }
        match Self::check_dm(config, reactor_id) {
            GateDecision::Queue => GateDecision::Drop,
            decision => decision,
        }
    }
}

// ── Outbound gate ─────────────────────────────────────────────────────────────

/// Checks outbound tool-call targets against the access policy.
pub struct OutboundGate;

impl OutboundGate {
    /// Returns `true` if the bot may send to `channel_id`: a DM channel recorded
    /// since startup, a remembered one with a person whose DMs the current
    /// config still delivers, an opted-in channel, or a cached thread of an
    /// opted-in parent.
    ///
    /// Asks nothing of Discord, so a thread that isn't cached is `false`.
    /// Tool calls go through `discord::outbound::authorize`, which looks it up.
    pub fn allows(config: &LoadedConfig, state: &SharedState, channel_id: u64) -> bool {
        let parent = state.thread_parents.get(&channel_id).copied().flatten();
        state.dm_channel_ids.contains(&channel_id)
            || state
                .remembered_dm_person(channel_id)
                .is_some_and(|person| {
                    InboundGate::check_dm(config, person.get()) == GateDecision::Deliver
                })
            || config
                .channel_policy(gate_channel(config, channel_id, parent))
                .is_some()
    }

    /// Returns `true` if `path` may be sent as a file attachment.
    pub fn check_file_send(path: &Utf8Path, state_dir: &Utf8Path) -> bool {
        let config_path = crate::config::config_path(state_dir);
        Self::resolve_file_send_with(path, state_dir, &config_path).is_some()
    }

    /// Opens a file to send as an attachment, or returns `None` when it may not
    /// be sent. Send what this opened, and don't open `path` again.
    ///
    /// Refused are the system's own folders (see [`SYSTEM_FOLDERS`]), the config
    /// file in use with its copies, and everything in `state_dir` except
    /// `state_dir/inbox/`.
    pub(crate) fn open_file_send(
        path: &Utf8Path,
        state_dir: &Utf8Path,
    ) -> io::Result<Option<File>> {
        let config_path = crate::config::config_path(state_dir);
        // Checked before the open too, because opening a device can do something.
        match Self::resolve_file_send_with(path, state_dir, &config_path) {
            Some(resolved) => Self::open_resolved(&resolved, state_dir, &config_path),
            None => Ok(None),
        }
    }

    /// Opens `resolved` and checks the file that is open: a folder in the path
    /// can have been swapped since `resolved` was checked.
    fn open_resolved(
        resolved: &Path,
        state_dir: &Utf8Path,
        config_path: &Utf8Path,
    ) -> io::Result<Option<File>> {
        let opened = OpenedFile::open(resolved)?;
        let permitted =
            Self::permits_file_send(&opened.path, &opened.metadata, state_dir, config_path);
        Ok(permitted.then_some(opened.file))
    }

    fn resolve_file_send_with(
        path: &Utf8Path,
        state_dir: &Utf8Path,
        config_path: &Utf8Path,
    ) -> Option<PathBuf> {
        let real = fs::canonicalize(path.as_std_path())
            .and_then(|resolved| Ok((fs::metadata(&resolved)?, resolved)));
        let (metadata, resolved) = match real {
            Ok(real) => real,
            Err(e) => {
                tracing::warn!(path = %path, error = %e, "file send rejected: cannot canonicalize");
                return None;
            }
        };
        Self::permits_file_send(&resolved, &metadata, state_dir, config_path).then_some(resolved)
    }

    /// Decides about a file by its real path and by what the file itself is.
    fn permits_file_send(
        resolved: &Path,
        metadata: &Metadata,
        state_dir: &Utf8Path,
        config_path: &Utf8Path,
    ) -> bool {
        let path = resolved.display();
        if SYSTEM_FOLDERS
            .iter()
            .any(|folder| resolved.starts_with(folder))
        {
            tracing::warn!(%path, "file send rejected: path is in a system folder");
            return false;
        }
        if is_config_file(resolved, metadata, config_path) {
            tracing::warn!(%path, "file send rejected: path is Dione's config file");
            return false;
        }

        // A state dir that can't be resolved, such as one that doesn't exist
        // yet, holds nothing to protect.
        if let Ok(state_dir) = fs::canonicalize(state_dir.as_std_path())
            && resolved.starts_with(&state_dir)
            && !resolved.starts_with(state_dir.join("inbox"))
        {
            tracing::warn!(
                %path,
                state_dir = %state_dir.display(),
                "file send rejected: path is inside state dir"
            );
            return false;
        }
        true
    }
}

/// Folders where the system shows processes and devices as files. Nothing in
/// them is a file to share, and some of it is secret (#1155).
const SYSTEM_FOLDERS: [&str; 3] = ["/proc", "/sys", "/dev"];

/// Whether a file is the config file, or one of the copies Dione keeps beside it
/// under its name and a further ending. All of them can hold secrets. A hard
/// link is the same file under another path, so the files are compared too.
fn is_config_file(resolved: &Path, metadata: &Metadata, config_path: &Utf8Path) -> bool {
    let same = |path: &Path| fs::metadata(path).is_ok_and(|found| same_file(&found, metadata));
    if same(config_path.as_std_path())
        || fs::canonicalize(config_path.as_std_path()).is_ok_and(|config| config == resolved)
    {
        return true;
    }
    let Some(name) = config_path.file_name() else {
        return false;
    };
    let folder = match config_path.parent() {
        Some(folder) if !folder.as_str().is_empty() => folder,
        _ => Utf8Path::new("."),
    };
    let named_like_it = |file: &OsStr| {
        file.to_str()
            .and_then(|file| file.strip_prefix(name))
            .is_some_and(|ending| ending.is_empty() || ending.starts_with('.'))
    };
    let beside = resolved.file_name().is_some_and(named_like_it)
        && fs::canonicalize(folder.as_std_path())
            .is_ok_and(|folder| resolved.parent() == Some(folder.as_path()));
    beside
        || fs::read_dir(folder.as_std_path()).is_ok_and(|entries| {
            entries
                .flatten()
                .any(|entry| named_like_it(&entry.file_name()) && same(&entry.path()))
        })
}

/// Detects whether a message constitutes a mention of the bot.
pub struct MentionDetector;

/// Typed evidence that a guild message was directed to the construct.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MentionKind {
    /// Discord carried an explicit mention of the construct's bot user.
    DirectMention,
    /// The message replied to one authored by the construct's bot user.
    ReplyToConstruct,
    /// A configured mention pattern matched the message content.
    ConfiguredPattern,
}

impl MentionDetector {
    /// Returns `true` if the message counts as a bot mention.
    ///
    /// Conditions (any one is sufficient):
    /// 1. Discord `@mention` of the bot's user ID.
    /// 2. Reply to a message the bot sent (author ID matches bot).
    /// 3. Message content matches any compiled regex pattern.
    pub fn is_mentioned(
        bot_user_id: u64,
        message_mentions: &[u64],
        message_content: &str,
        referenced_author_id: Option<u64>,
        mention_patterns: Option<&RegexSet>,
    ) -> bool {
        Self::classify(
            bot_user_id,
            message_mentions,
            message_content,
            referenced_author_id,
            mention_patterns,
        )
        .is_some()
    }

    /// Returns the first typed reason that makes a message directed.
    pub fn classify(
        bot_user_id: u64,
        message_mentions: &[u64],
        message_content: &str,
        referenced_author_id: Option<u64>,
        mention_patterns: Option<&RegexSet>,
    ) -> Option<MentionKind> {
        // 1. Direct @mention.
        if message_mentions.contains(&bot_user_id) {
            return Some(MentionKind::DirectMention);
        }

        // 2. Reply to a message the bot sent.
        if let Some(author_id) = referenced_author_id
            && author_id == bot_user_id
        {
            return Some(MentionKind::ReplyToConstruct);
        }

        // 3. Regex pattern match (pre-compiled set).
        if let Some(set) = mention_patterns
            && set.is_match(message_content)
        {
            return Some(MentionKind::ConfiguredPattern);
        }

        None
    }
}

// ── Utility ───────────────────────────────────────────────────────────────────

/// Sanitizes an attachment filename, stripping dangerous characters and
/// extracting only the final filename component to prevent path traversal.
///
/// Returns `"attachment"` if the result would be empty.
pub fn sanitize_filename(name: &str) -> String {
    // Strip characters dangerous in filenames or shell contexts.
    let filtered: String = name
        .chars()
        .filter(|&c| !matches!(c, '[' | ']' | '\r' | '\n' | ';'))
        .collect();

    // Extract only the filename component to prevent path traversal via `..` or `/`.
    let filename = Utf8Path::new(&filtered)
        .file_name()
        .unwrap_or("attachment")
        .to_string();

    if filename.is_empty() {
        "attachment".to_string()
    } else {
        filename
    }
}

// ── Channel and sender rules ──────────────────────────────────────────────────

/// The channel whose policy governs `channel_id`: the channel itself when it
/// is configured, otherwise its thread parent, otherwise the channel.
pub(crate) fn gate_channel(config: &LoadedConfig, channel_id: u64, parent: Option<u64>) -> u64 {
    if config.channel_policy(channel_id).is_some() {
        channel_id
    } else {
        parent.unwrap_or(channel_id)
    }
}

/// Why a guild message did not proceed past the cheap preflight checks, or
/// confirmation that it did.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum GuildPreflight {
    /// Direct reply to a recorded dropped message: inherits the drop.
    InheritedDrop,
    /// The gate channel is not opted in to delivery.
    NotOptedIn,
    /// The guild is muted.
    GuildMuted,
    /// The channel requires a mention, the message carries none, and its sender
    /// isn't exempt.
    MentionRequired,
    /// No preflight drop applies; continue to the full gate.
    Proceed,
}

/// What `require_mention` judges: whether the message mentions the construct,
/// and who sent it.
#[derive(Clone, Copy)]
pub(crate) struct MentionCheck {
    mentioned: bool,
    /// The person known to have sent it. `None` for a webhook that isn't a
    /// verified proxy: anyone can type the name on such a message.
    person: Option<u64>,
}

impl MentionCheck {
    pub(crate) fn new(
        mentioned: bool,
        actor_id: u64,
        provenance: Option<&LifecycleProvenance>,
    ) -> Self {
        let person = match provenance {
            None => Some(actor_id),
            Some(LifecycleProvenance::Represented {
                discord_user_id, ..
            }) => Some(discord_user_id.get()),
            Some(
                LifecycleProvenance::AppOnly { .. }
                | LifecycleProvenance::Unavailable
                | LifecycleProvenance::Unverified,
            ) => None,
        };
        Self { mentioned, person }
    }

    /// Whether `require_mention` is met: by a mention, or because the channel's
    /// `mention_exempt` lists the sender (#190). An exempt sender's message
    /// still doesn't count as a mention anywhere else.
    fn passes(self, policy: &ChannelPolicy) -> bool {
        !policy.require_mention
            || self.mentioned
            || self
                .person
                .is_some_and(|person| policy.mention_exempt.contains(&person))
    }
}

/// The guild envelope, checked in order: the gate channel is opted in, the
/// guild is not muted, and a required mention is present or waived.
pub(crate) fn channel_envelope(
    config: &LoadedConfig,
    gate_channel: u64,
    muted: bool,
    mention: MentionCheck,
) -> Result<&ChannelPolicy, GuildPreflight> {
    let policy = config
        .channel_policy(gate_channel)
        .ok_or(GuildPreflight::NotOptedIn)?;
    if muted {
        return Err(GuildPreflight::GuildMuted);
    }
    if !mention.passes(policy) {
        return Err(GuildPreflight::MentionRequired);
    }
    Ok(policy)
}

/// The channel identity rule. A channel without an identity filter admits
/// everyone. A direct author (`provenance` is `None`) must be in
/// `allow_from`: provider-specific selectors cannot authorize a direct
/// transport. A represented sender needs a listed user, system or member.
/// App-only and unknown senders are refused.
pub(crate) fn channel_admits(
    policy: &ChannelPolicy,
    actor_id: u64,
    provenance: Option<&LifecycleProvenance>,
) -> bool {
    if !policy.has_identity_filter() {
        return true;
    }
    match provenance {
        None => policy.allow_from.contains(&actor_id),
        Some(LifecycleProvenance::Represented {
            discord_user_id,
            system_id,
            member_id,
        }) => {
            policy.allow_from.contains(&discord_user_id.get())
                || system_id.is_some_and(|id| policy.allow_pk_systems.contains(&id.to_string()))
                || member_id.is_some_and(|id| policy.allow_pk_members.contains(&id.to_string()))
        }
        Some(
            LifecycleProvenance::AppOnly { .. }
            | LifecycleProvenance::Unavailable
            | LifecycleProvenance::Unverified,
        ) => false,
    }
}

/// Returns `true` when a bot author is not on the global allow list. Human
/// authors always pass.
pub(crate) fn bot_author_dropped(config: &LoadedConfig, is_bot: bool, user_id: u64) -> bool {
    is_bot && !config.is_allowed(user_id)
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{AccessConfig, ChannelConfig, Config, DmPolicy, MentionConfig};
    use serenity::model::id::{ChannelId, UserId};

    fn base_config() -> Config {
        Config {
            access: AccessConfig {
                dm_policy: DmPolicy::Queue,
                allow_from: vec!["100".to_string()],
                ignore_from: vec![],
                admins: vec!["100".to_string()],
                admin_only_mutations: false,
                trusted_webhook_creators: AccessConfig::default().trusted_webhook_creators,
            },
            channels: vec![ChannelConfig {
                id: "500".to_string(),
                require_mention: true,
                allow_from: vec![],
                ..Default::default()
            }],
            ..Default::default()
        }
    }

    fn loaded(config: Config) -> LoadedConfig {
        LoadedConfig::from_raw(config)
    }

    // ── DM gate tests ─────────────────────────────────────────────────────────

    #[test]
    fn test_dm_allowed_user_delivers() {
        let config = loaded(base_config());
        assert_eq!(InboundGate::check_dm(&config, 100), GateDecision::Deliver);
    }

    #[test]
    fn test_dm_unknown_user_queues() {
        let config = loaded(base_config());
        assert_eq!(InboundGate::check_dm(&config, 999), GateDecision::Queue);
    }

    #[test]
    fn test_dm_policy_disabled_drops() {
        let mut raw = base_config();
        raw.access.dm_policy = DmPolicy::Disabled;
        let config = loaded(raw);
        // Even allowed users are dropped when disabled.
        assert_eq!(InboundGate::check_dm(&config, 100), GateDecision::Drop);
        assert_eq!(InboundGate::check_dm(&config, 999), GateDecision::Drop);
    }

    #[test]
    fn test_dm_policy_drop_drops_unknown() {
        let mut raw = base_config();
        raw.access.dm_policy = DmPolicy::Drop;
        let config = loaded(raw);
        assert_eq!(InboundGate::check_dm(&config, 999), GateDecision::Drop);
        // Allowed user still delivers.
        assert_eq!(InboundGate::check_dm(&config, 100), GateDecision::Deliver);
    }

    // ── Identity-level ignore tests (#369) ────────────────────────────────────

    /// A config where `ignored` are on the identity ignore list. The guild
    /// channel 500 is set to deliver non-ignored senders ambiently (no mention
    /// required, no per-channel identity filter) so an ignore drop is
    /// unambiguous rather than shadowed by another policy.
    fn ignore_config(ignored: &[&str]) -> LoadedConfig {
        let mut raw = base_config();
        raw.access.ignore_from = ignored.iter().map(|s| (*s).to_string()).collect();
        raw.channels[0].require_mention = false;
        loaded(raw)
    }

    #[test]
    fn ignored_author_dropped_in_dm() {
        let config = ignore_config(&["900"]);
        assert_eq!(
            InboundGate::check_dm(&config, 900),
            GateDecision::Drop,
            "a DM from an identity-ignored author must drop"
        );
    }

    #[test]
    fn ignored_author_dropped_in_guild() {
        let config = ignore_config(&["900"]);
        assert_eq!(
            InboundGate::check_guild(&config, 500, 900, false, None),
            GateDecision::Drop,
            "a guild message from an identity-ignored author must drop"
        );
    }

    // ── Reaction gate tests (#400, #404) ──────────────────────────────────────

    const GUILD: Option<u64> = Some(1);

    #[test]
    fn ignored_reactor_reaction_dropped() {
        let config = ignore_config(&["100", "900"]);
        for guild_id in [GUILD, None] {
            // 100 is on the DM allow list; the ignore list overrides it.
            assert_eq!(
                InboundGate::check_reaction(&config, 500, 100, guild_id),
                GateDecision::Drop
            );
            assert_eq!(
                InboundGate::check_reaction(&config, 500, 900, guild_id),
                GateDecision::Drop
            );
        }
    }

    #[test]
    fn reaction_in_an_unconfigured_channel_dropped() {
        let config = loaded(base_config());
        assert_eq!(
            InboundGate::check_reaction(&config, 501, 100, GUILD),
            GateDecision::Drop
        );
    }

    #[test]
    fn reaction_from_outside_the_channel_allow_from_dropped() {
        let mut raw = base_config();
        raw.channels[0].allow_from = vec!["300".to_string()];
        let config = loaded(raw);
        assert_eq!(
            InboundGate::check_reaction(&config, 500, 301, GUILD),
            GateDecision::Drop
        );
        assert_eq!(
            InboundGate::check_reaction(&config, 500, 300, GUILD),
            GateDecision::Deliver
        );
    }

    /// A reaction is on the bot's own message, so it counts as a mention.
    #[test]
    fn reaction_satisfies_require_mention() {
        let config = loaded(base_config());
        assert_eq!(
            InboundGate::check_guild(&config, 500, 123, false, GUILD),
            GateDecision::Drop,
            "channel 500 requires a mention"
        );
        assert_eq!(
            InboundGate::check_reaction(&config, 500, 123, GUILD),
            GateDecision::Deliver
        );
    }

    #[test]
    fn dm_reaction_follows_the_dm_policy() {
        for (policy, allowed) in [
            (DmPolicy::Queue, GateDecision::Deliver),
            (DmPolicy::Drop, GateDecision::Deliver),
            (DmPolicy::Disabled, GateDecision::Drop),
        ] {
            let mut raw = base_config();
            raw.access.dm_policy = policy;
            let config = loaded(raw);
            assert_eq!(
                InboundGate::check_reaction(&config, 700, 100, None),
                allowed
            );
            assert_eq!(
                InboundGate::check_reaction(&config, 700, 999, None),
                GateDecision::Drop,
                "an unknown user's reaction never queues"
            );
        }
    }

    /// #369 v2: a reply to an ignored PARENT is NOT dropped by the gate — only
    /// an ignored author is. The parent-ignore is expressed as preview
    /// redaction (see `classify_reply_parent_ignore`), so the gate itself
    /// admits the reply as it would any message from a non-ignored sender.
    #[test]
    fn reply_to_ignored_parent_is_not_dropped_by_the_gate() {
        let config = ignore_config(&["900"]);
        // Sender 123 is not ignored (not allowed → Queue in DM), and the gate
        // no longer takes the parent into account.
        assert_eq!(
            InboundGate::check_dm(&config, 123),
            GateDecision::Queue,
            "a DM from a non-ignored sender is not dropped for replying to an ignored parent"
        );
        // Sender 123 delivers ambiently in the guild (require_mention=false).
        assert_eq!(
            InboundGate::check_guild(&config, 500, 123, false, None),
            GateDecision::Deliver,
            "a guild reply from a non-ignored sender is not dropped for an ignored parent"
        );
    }

    #[test]
    fn non_ignored_author_admitted() {
        let config = ignore_config(&["900"]);
        // Allowed sender, no reply → deliver in both transports.
        assert_eq!(InboundGate::check_dm(&config, 100), GateDecision::Deliver);
        assert_eq!(
            InboundGate::check_guild(&config, 500, 100, false, None),
            GateDecision::Deliver
        );
    }

    #[test]
    fn ignore_overrides_allow_from() {
        // User 100 is on BOTH allow_from (from base_config) and ignore_from.
        // The blocklist must win.
        let config = ignore_config(&["100"]);
        assert_eq!(
            InboundGate::check_dm(&config, 100),
            GateDecision::Drop,
            "ignore_from overrides allow_from in DMs"
        );
        assert_eq!(
            InboundGate::check_guild(&config, 500, 100, false, None),
            GateDecision::Drop,
            "ignore_from overrides allow_from in guilds"
        );
    }

    #[test]
    fn ignore_check_is_stateless_across_reload() {
        // Before: 100 is allowed and not ignored → deliver.
        let before = ignore_config(&[]);
        assert_eq!(InboundGate::check_dm(&before, 100), GateDecision::Deliver);
        // A reload that adds 100 to ignore_from takes effect immediately — no
        // ledger, no history, restart-proof.
        let after = ignore_config(&["100"]);
        assert_eq!(
            InboundGate::check_dm(&after, 100),
            GateDecision::Drop,
            "newly-added ignore must apply on the very next check"
        );
    }

    // ── Reply-parent classification (flagged fail-open/closed) ────────────────

    #[test]
    fn classify_clear_parent_admits_with_preview() {
        let action = classify_reply_parent_ignore(ReplyParentResolution::Clear, false);
        assert_eq!(action, ReplyParentAction::Admit);
        assert!(!action.redacts_preview());
        assert!(!action.drops());
    }

    /// An ignored or blocked-bot parent ALWAYS redacts the preview and NEVER
    /// drops, regardless of the fail policy.
    #[test_case::test_case(ReplyParentResolution::ParentIgnored; "ignored parent")]
    #[test_case::test_case(ReplyParentResolution::ParentBlockedBot; "blocked bot parent")]
    fn classify_refused_parent_redacts_in_both_fail_directions(resolution: ReplyParentResolution) {
        for fail_closed in [false, true] {
            let action = classify_reply_parent_ignore(resolution, fail_closed);
            assert_eq!(action, ReplyParentAction::AdmitRedactPreview);
            assert!(action.redacts_preview());
            assert!(
                !action.drops(),
                "a refused parent must never drop the reply"
            );
        }
    }

    /// The unresolvable-parent residual is the ONLY branch the flagged policy
    /// governs. Both directions are asserted explicitly (fable P2 dead-code
    /// fix): fail-open → admit+redact, fail-closed → drop.
    #[test]
    fn classify_unresolvable_parent_obeys_the_fail_parameter() {
        assert_eq!(
            classify_reply_parent_ignore(ReplyParentResolution::Unresolvable, false),
            ReplyParentAction::AdmitRedactPreview,
            "fail-OPEN admits the reply but strips the preview"
        );
        assert_eq!(
            classify_reply_parent_ignore(ReplyParentResolution::Unresolvable, true),
            ReplyParentAction::DropUnresolved,
            "fail-CLOSED drops the reply"
        );
    }

    /// Tripwire documenting the shipped provisional default via the const
    /// wrapper: an unresolvable reply parent is admitted (preview redacted),
    /// not dropped. If the maintainers flip `IGNORE_REPLY_PARENT_FAIL_CLOSED`, this
    /// expectation is the intended place to update — see SCOPE-369.md.
    #[test]
    fn flagged_default_is_fail_open() {
        assert_eq!(
            classify_reply_parent_ignore_default(ReplyParentResolution::Unresolvable),
            ReplyParentAction::AdmitRedactPreview,
            "provisional default is fail-OPEN pending the maintainers' decision"
        );
        // And the const still matches the wrapper's behavior.
        assert_eq!(
            classify_reply_parent_ignore_default(ReplyParentResolution::Unresolvable),
            classify_reply_parent_ignore(
                ReplyParentResolution::Unresolvable,
                IGNORE_REPLY_PARENT_FAIL_CLOSED
            )
        );
    }

    // ── Guild gate tests ──────────────────────────────────────────────────────

    #[test]
    fn test_guild_opted_in_with_mention_delivers() {
        let config = loaded(base_config());
        assert_eq!(
            InboundGate::check_guild(&config, 500, 999, true, None),
            GateDecision::Deliver
        );
    }

    #[test]
    fn test_guild_not_opted_drops() {
        let config = loaded(base_config());
        assert_eq!(
            InboundGate::check_guild(&config, 9999, 100, true, None),
            GateDecision::Drop
        );
    }

    #[test]
    fn test_guild_no_mention_in_require_mention_drops() {
        let config = loaded(base_config());
        assert_eq!(
            InboundGate::check_guild(&config, 500, 100, false, None),
            GateDecision::Drop
        );
    }

    #[test]
    fn test_guild_per_channel_allow_from() {
        let mut raw = base_config();
        raw.channels[0].require_mention = false;
        raw.channels[0].allow_from = vec!["200".to_string()];
        let config = loaded(raw);

        // Allowed user delivers.
        assert_eq!(
            InboundGate::check_guild(&config, 500, 200, false, None),
            GateDecision::Deliver
        );
        // Non-allowed user drops.
        assert_eq!(
            InboundGate::check_guild(&config, 500, 999, false, None),
            GateDecision::Drop
        );
    }

    // Direct transport cannot satisfy provider-specific identity selectors.
    #[test]
    fn test_pk_only_filter_rejects_direct_user() {
        let mut raw = base_config();
        raw.channels[0].require_mention = false;
        raw.channels[0].allow_pk_systems = vec!["a0000001-0000-0000-0000-000000000001".to_string()];
        let config = loaded(raw);

        assert_eq!(
            InboundGate::check_guild(&config, 500, 999, false, None),
            GateDecision::Drop
        );
    }

    #[test]
    fn test_pk_filter_and_explicit_direct_user_admit() {
        let mut raw = base_config();
        raw.channels[0].require_mention = false;
        raw.channels[0].allow_from = vec!["999".to_string()];
        raw.channels[0].allow_pk_systems = vec!["a0000001-0000-0000-0000-000000000001".to_string()];
        let config = loaded(raw);

        assert_eq!(
            InboundGate::check_guild(&config, 500, 999, false, None),
            GateDecision::Deliver
        );
    }

    #[test]
    fn test_invalid_pk_only_filter_still_rejects_direct_user() {
        let mut raw = base_config();
        raw.channels[0].require_mention = false;
        raw.channels[0].allow_pk_systems = vec!["invalid".to_string()];
        let config = loaded(raw);

        assert_eq!(
            InboundGate::check_guild(&config, 500, 999, false, None),
            GateDecision::Drop
        );
    }

    // ── Outbound gate tests ───────────────────────────────────────────────────

    fn outbound_state(dms: &[u64], threads: &[(u64, Option<u64>)]) -> SharedState {
        let mut state = SharedState::new();
        state.dm_channel_ids.extend(dms);
        state.thread_parents.extend(threads.iter().copied());
        state
    }

    #[test]
    fn test_outbound_allowed_dm() {
        let config = loaded(base_config());
        assert!(OutboundGate::allows(
            &config,
            &outbound_state(&[600], &[]),
            600
        ));
    }

    #[test]
    fn test_outbound_rejected_channel() {
        let config = loaded(base_config());
        assert!(!OutboundGate::allows(
            &config,
            &outbound_state(&[], &[]),
            9999
        ));
    }

    /// A DM channel from before a restart follows today's access rules, not the
    /// ones it was recorded under (#47).
    #[test]
    fn a_remembered_dm_is_allowed_only_while_its_person_is() {
        let mut state = SharedState::new();
        state
            .remembered_dms
            .insert(ChannelId::new(600), UserId::new(42));
        let allows = |change: fn(&mut Config), channel| {
            let mut raw = base_config();
            raw.access.dm_policy = DmPolicy::Queue;
            raw.access.allow_from = vec!["42".to_owned()];
            raw.access.ignore_from = Vec::new();
            change(&mut raw);
            OutboundGate::allows(&loaded(raw), &state, channel)
        };

        assert!(allows(|_| {}, 600));
        assert!(allows(|raw| raw.access.dm_policy = DmPolicy::Drop, 600));
        assert!(!allows(|_| {}, 601));
        assert!(!allows(
            |raw| raw.access.allow_from = vec!["43".to_owned()],
            600
        ));
        assert!(!allows(
            |raw| raw.access.ignore_from = vec!["42".to_owned()],
            600
        ));
        assert!(!allows(
            |raw| raw.access.dm_policy = DmPolicy::Disabled,
            600
        ));
    }

    // ── File send tests ───────────────────────────────────────────────────────

    #[test]
    fn test_file_send_inbox_allowed() {
        let dir = tempfile::TempDir::new().unwrap();
        let state_dir = Utf8Path::from_path(dir.path()).unwrap();
        let inbox = dir.path().join("inbox");
        std::fs::create_dir_all(&inbox).unwrap();
        let file = inbox.join("attachment.png");
        std::fs::write(&file, b"fake image").unwrap();

        let file_path = Utf8Path::from_path(&file).unwrap();
        assert!(OutboundGate::check_file_send(file_path, state_dir));
    }

    #[test]
    fn test_file_send_state_dir_rejected() {
        let dir = tempfile::TempDir::new().unwrap();
        let state_dir = Utf8Path::from_path(dir.path()).unwrap();
        let config = dir.path().join("config.toml");
        std::fs::write(&config, b"[access]").unwrap();

        let file_path = Utf8Path::from_path(&config).unwrap();
        assert!(!OutboundGate::check_file_send(file_path, state_dir));
    }

    #[test]
    fn test_file_send_outside_allowed() {
        let state_dir_tmp = tempfile::TempDir::new().unwrap();
        let state_dir = Utf8Path::from_path(state_dir_tmp.path()).unwrap();

        let other_tmp = tempfile::TempDir::new().unwrap();
        let file = other_tmp.path().join("report.md");
        std::fs::write(&file, b"some content").unwrap();

        let file_path = Utf8Path::from_path(&file).unwrap();
        assert!(OutboundGate::check_file_send(file_path, state_dir));
    }

    // ── Mention detection tests ───────────────────────────────────────────────

    #[test]
    fn test_mention_at_mention() {
        assert_eq!(
            MentionDetector::classify(42, &[42], "hello", None, None),
            Some(MentionKind::DirectMention)
        );
        assert!(MentionDetector::is_mentioned(
            42,    // bot_user_id
            &[42], // message_mentions includes bot
            "hello",
            None,
            None,
        ));
    }

    #[test]
    fn test_mention_reply_to_bot() {
        assert_eq!(
            MentionDetector::classify(42, &[], "what did you say?", Some(42), None),
            Some(MentionKind::ReplyToConstruct)
        );
        assert!(MentionDetector::is_mentioned(
            42,
            &[],
            "what did you say?",
            Some(42),
            None,
        ));
    }

    #[test]
    fn test_mention_regex_pattern() {
        let mut raw = base_config();
        raw.mentions = MentionConfig {
            patterns: vec!["(?i)\\bdione\\b".to_string()],
        };
        let config = loaded(raw);
        assert_eq!(
            MentionDetector::classify(
                42,
                &[],
                "hey Dione, how are you?",
                None,
                config.mention_patterns.as_ref(),
            ),
            Some(MentionKind::ConfiguredPattern)
        );
        assert!(MentionDetector::is_mentioned(
            42,
            &[],
            "hey Dione, how are you?",
            None,
            config.mention_patterns.as_ref(),
        ));
        assert!(!MentionDetector::is_mentioned(
            42,
            &[],
            "hello there",
            None,
            config.mention_patterns.as_ref(),
        ));
    }

    #[test]
    fn test_mention_invalid_regex_no_crash() {
        let mut raw = base_config();
        raw.mentions = MentionConfig {
            patterns: vec!["[invalid".to_string()],
        };
        let config = loaded(raw);
        // Invalid patterns produce None — must not panic.
        let result =
            MentionDetector::is_mentioned(42, &[], "hello", None, config.mention_patterns.as_ref());
        assert!(!result);
    }

    // ── Outbound gate additional edge cases ──────────────────────────────────

    // TC-10: Outbound to a known DM channel (in dm_channel_ids) → allowed.
    #[test]
    fn test_outbound_allows_dm_channel_in_map() {
        let config = loaded(base_config());
        assert!(
            OutboundGate::allows(&config, &outbound_state(&[800], &[]), 800),
            "DM channel present in dm_channel_ids must be allowed"
        );
    }

    // TC-11: Outbound to a channel that is NOT in the DM set AND NOT in config → reject.
    #[test]
    fn test_outbound_rejects_channel_not_in_map_nor_config() {
        let config = loaded(base_config());
        assert!(
            !OutboundGate::allows(&config, &outbound_state(&[600], &[]), 9999),
            "channel absent from both dm_channel_ids and config must be rejected"
        );
    }

    // TC-11a: Opted-in guild channel appears in config → outbound allowed.
    #[test]
    fn test_outbound_allows_opted_in_guild_channel() {
        let config = loaded(base_config()); // channel 500 is in config
        assert!(
            OutboundGate::allows(&config, &outbound_state(&[], &[]), 500),
            "opted-in guild channel from config must be allowed for outbound"
        );
    }

    // TC-41: Symlink whose real path is inside state dir → rejected.
    #[cfg(unix)]
    #[test]
    fn test_file_send_symlink_into_state_dir_rejected() {
        use std::os::unix::fs::symlink;

        let dir = tempfile::TempDir::new().unwrap();
        let state_dir = Utf8Path::from_path(dir.path()).unwrap();

        // Create a real file inside the state dir.
        let real_file = dir.path().join("secret.key");
        std::fs::write(&real_file, b"private key data").unwrap();

        // Create a symlink outside the state dir that points INTO the state dir.
        let link_dir = tempfile::TempDir::new().unwrap();
        let symlink_path = link_dir.path().join("innocent_link.txt");
        symlink(&real_file, &symlink_path).expect("symlink creation must succeed");

        let file_path = Utf8Path::from_path(&symlink_path).unwrap();
        assert!(
            !OutboundGate::check_file_send(file_path, state_dir),
            "symlink whose canonical path is inside state_dir must be rejected"
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn test_file_send_system_folders_rejected() {
        let dir = tempfile::TempDir::new().unwrap();
        let state_dir = Utf8Path::from_path(dir.path()).unwrap();
        let inbox = state_dir.join("inbox");
        std::fs::create_dir(&inbox).unwrap();
        let link = inbox.join("notes.txt");
        std::os::unix::fs::symlink("/proc/self/environ", &link).unwrap();
        let by_id = camino::Utf8PathBuf::from(format!("/proc/{}/environ", std::process::id()));

        for path in [
            Utf8Path::new("/proc/self/environ"),
            &by_id,
            &link,
            Utf8Path::new("/dev/null"),
        ] {
            assert!(!OutboundGate::check_file_send(path, state_dir), "{path}");
            // A state dir that doesn't exist changes nothing.
            let missing = state_dir.join("missing");
            assert!(!OutboundGate::check_file_send(path, &missing), "{path}");
        }
    }

    // `--config` can put the file, and so its copies, outside the state dir.
    #[test]
    fn test_file_send_config_outside_state_dir_rejected() {
        let state = tempfile::TempDir::new().unwrap();
        let state_dir = Utf8Path::from_path(state.path()).unwrap();
        let elsewhere = tempfile::TempDir::new().unwrap();
        let folder = Utf8Path::from_path(elsewhere.path()).unwrap();
        let config = folder.join("seat.toml");
        for name in ["seat.toml", "seat.toml.lkg", "seat.tomlx", "report.md"] {
            std::fs::write(folder.join(name), b"text").unwrap();
        }
        let resolve = |name: &str| {
            OutboundGate::resolve_file_send_with(&folder.join(name), state_dir, &config)
        };

        assert_eq!(resolve("seat.toml"), None);
        assert_eq!(resolve("seat.toml.lkg"), None);
        for name in ["seat.tomlx", "report.md"] {
            let real = std::fs::canonicalize(folder.join(name)).unwrap();
            assert_eq!(resolve(name), Some(real));
        }
    }

    // A hard link is the config file under a name of its own.
    #[cfg(unix)]
    #[test]
    fn test_file_send_hard_link_to_config_rejected() {
        let dir = tempfile::TempDir::new().unwrap();
        let state_dir = Utf8Path::from_path(dir.path()).unwrap();
        let inbox = state_dir.join("inbox");
        std::fs::create_dir(&inbox).unwrap();
        for (name, linked) in [
            ("config.toml", "notes.txt"),
            ("config.toml.lkg", "copy.txt"),
        ] {
            std::fs::write(state_dir.join(name), b"text").unwrap();
            std::fs::hard_link(state_dir.join(name), inbox.join(linked)).unwrap();
        }
        std::fs::write(inbox.join("report.md"), b"text").unwrap();

        for (name, sent) in [
            ("notes.txt", false),
            ("copy.txt", false),
            ("report.md", true),
        ] {
            assert_eq!(
                OutboundGate::check_file_send(&inbox.join(name), state_dir),
                sent,
                "{name}"
            );
        }
    }

    // The path was checked, and then one of its folders became a link into the
    // state dir. `open_resolved` is what runs after that check, so this needs no
    // timing.
    #[cfg(unix)]
    #[test]
    fn test_file_send_folder_swapped_after_the_check_rejected() {
        let state = tempfile::TempDir::new().unwrap();
        let state_dir = Utf8Path::from_path(state.path()).unwrap();
        std::fs::write(state_dir.join("notes.txt"), b"secret").unwrap();
        let elsewhere = tempfile::TempDir::new().unwrap();
        let folder = Utf8Path::from_path(elsewhere.path()).unwrap();
        std::fs::write(folder.join("notes.txt"), b"harmless").unwrap();
        std::os::unix::fs::symlink(state_dir, folder.join("swapped")).unwrap();
        let config = state_dir.join("config.toml");
        let open = |path: &str| {
            OutboundGate::open_resolved(folder.join(path).as_std_path(), state_dir, &config)
                .unwrap()
        };

        assert!(open("swapped/notes.txt").is_none());
        assert!(open("notes.txt").is_some());
    }

    #[test]
    fn test_file_send_refuses_a_folder() {
        let state = tempfile::TempDir::new().unwrap();
        let state_dir = Utf8Path::from_path(state.path()).unwrap();
        let inbox = state_dir.join("inbox");
        std::fs::create_dir(&inbox).unwrap();
        assert!(OutboundGate::open_file_send(&inbox, state_dir).is_err());
    }

    // ── Thread-aware outbound gate tests ────────────────────────────────────

    // Thread whose parent is allowed → allowed.
    #[test]
    fn test_outbound_thread_parent_allowed() {
        let config = loaded(base_config()); // channel 500 is in config
        let state = outbound_state(&[], &[(700, Some(500))]);
        assert!(
            OutboundGate::allows(&config, &state, 700),
            "thread whose parent channel is opted in must be allowed"
        );
    }

    // Thread whose parent is not allowed → rejected.
    #[test]
    fn test_outbound_thread_parent_not_allowed() {
        let config = loaded(base_config());
        let state = outbound_state(&[], &[(700, Some(9999))]);
        assert!(
            !OutboundGate::allows(&config, &state, 700),
            "thread whose parent channel is not opted in must be rejected"
        );
    }

    // Thread not in map → rejected.
    #[test]
    fn test_outbound_thread_not_in_map() {
        let config = loaded(base_config());
        let state = outbound_state(&[], &[]);
        assert!(
            !OutboundGate::allows(&config, &state, 700),
            "thread not in cache must be rejected"
        );
    }

    // Negatively cached channel (None) → rejected.
    #[test]
    fn test_outbound_thread_negatively_cached() {
        let config = loaded(base_config());
        let state = outbound_state(&[], &[(700, None)]);
        assert!(
            !OutboundGate::allows(&config, &state, 700),
            "negatively cached channel (not a thread) must be rejected"
        );
    }

    // ── Direct channel policy precedence over thread map ───────────────────

    // Channel 500 is both directly configured AND in the thread map.
    // The direct channel_policy check short-circuits before consulting
    // the thread map — this test documents that intent.
    #[test]
    fn test_outbound_direct_channel_policy_takes_precedence_over_thread_map() {
        let config = loaded(base_config()); // channel 500 is in config
        let state = outbound_state(&[], &[(500, Some(9999))]); // thread map says parent is 9999 (not configured)
        assert!(
            OutboundGate::allows(&config, &state, 500),
            "directly configured channel must pass even when thread map maps it elsewhere"
        );
    }

    // ── Sanitize filename tests ───────────────────────────────────────────────

    #[test]
    fn test_sanitize_filename() {
        assert_eq!(sanitize_filename("normal.txt"), "normal.txt");
        assert_eq!(sanitize_filename("[evil].txt"), "evil.txt");
        assert_eq!(sanitize_filename("file\r\n.txt"), "file.txt");
        assert_eq!(sanitize_filename("file;rm -rf.txt"), "filerm -rf.txt");
        assert_eq!(sanitize_filename("a[b]c\rd;e\nf"), "abcdef");
        // Path traversal prevention.
        assert_eq!(sanitize_filename("../../etc/passwd"), "passwd");
        assert_eq!(sanitize_filename("/absolute/path/file.txt"), "file.txt");
        assert_eq!(sanitize_filename("sub/dir/file.txt"), "file.txt");
        // Empty result falls back to "attachment".
        assert_eq!(sanitize_filename(""), "attachment");
        assert_eq!(sanitize_filename("/"), "attachment");
    }

    // ── Channel identity rule ─────────────────────────────────────────────────

    const PK_SYSTEM: &str = "11111111-1111-4111-8111-111111111111";
    const PK_MEMBER: &str = "22222222-2222-4222-8222-222222222222";
    const OTHER_PK: &str = "33333333-3333-4333-8333-333333333333";

    fn channel_policy(identity_filter: bool) -> ChannelPolicy {
        let mut raw = base_config();
        if identity_filter {
            raw.channels[0].allow_from = vec!["100".to_string()];
            raw.channels[0].allow_pk_systems = vec![PK_SYSTEM.to_string()];
            raw.channels[0].allow_pk_members = vec![PK_MEMBER.to_string()];
        }
        loaded(raw).channel_policy(500).unwrap().clone()
    }

    fn represented(user: u64, system: Option<&str>, member: Option<&str>) -> LifecycleProvenance {
        LifecycleProvenance::Represented {
            discord_user_id: UserId::new(user),
            system_id: system.map(|id| id.parse().unwrap()),
            member_id: member.map(|id| id.parse().unwrap()),
        }
    }

    fn app_only(creator: u64) -> LifecycleProvenance {
        LifecycleProvenance::AppOnly {
            creator: UserId::new(creator),
        }
    }

    #[test_case::test_case(500, None, true; "direct author")]
    #[test_case::test_case(500, Some(app_only(300)), true; "webhook itself")]
    #[test_case::test_case(300, Some(app_only(500)), true; "webhook creator")]
    #[test_case::test_case(300, Some(app_only(400)), false; "webhook of someone else")]
    #[test_case::test_case(300, Some(represented(500, None, None)), true; "represented user")]
    #[test_case::test_case(500, Some(represented(300, None, None)), false; "webhook of a represented user")]
    #[test_case::test_case(300, Some(LifecycleProvenance::Unavailable), true; "sender that could not be resolved")]
    #[test_case::test_case(300, Some(LifecycleProvenance::Unverified), true; "webhook of an unknown creator")]
    fn ignore_list_covers_whoever_controls_the_message(
        actor: u64,
        provenance: Option<LifecycleProvenance>,
        ignored: bool,
    ) {
        let mut raw = base_config();
        raw.access.ignore_from = vec!["500".to_string()];
        assert_eq!(
            sender_ignored(&loaded(raw), UserId::new(actor), provenance.as_ref()),
            ignored
        );
    }

    #[test_case::test_case(500, None, true; "exempt direct author")]
    #[test_case::test_case(300, None, false; "another direct author")]
    #[test_case::test_case(300, Some(represented(500, None, None)), true; "exempt person behind a proxy")]
    #[test_case::test_case(500, Some(represented(300, None, None)), false; "another person behind a proxy")]
    #[test_case::test_case(500, Some(app_only(500)), false; "webhook")]
    #[test_case::test_case(500, Some(LifecycleProvenance::Unavailable), false; "sender that could not be resolved for a mention")]
    #[test_case::test_case(500, Some(LifecycleProvenance::Unverified), false; "webhook of an unknown maker")]
    fn only_a_confirmed_person_is_exempt_from_the_mention(
        actor: u64,
        provenance: Option<LifecycleProvenance>,
        exempt: bool,
    ) {
        let mut raw = base_config();
        raw.channels[0].mention_exempt = vec!["500".to_string()];
        let config = loaded(raw);
        let judge = |mentioned, muted| {
            let mention = MentionCheck::new(mentioned, actor, provenance.as_ref());
            channel_envelope(&config, 500, muted, mention).err()
        };
        let required = (!exempt).then_some(GuildPreflight::MentionRequired);
        assert_eq!(judge(false, false), required);
        assert_eq!(judge(true, false), None);
        assert_eq!(judge(false, true), Some(GuildPreflight::GuildMuted));
    }

    #[test_case::test_case(100, None, true; "listed direct author")]
    #[test_case::test_case(200, None, false; "unlisted direct author")]
    #[test_case::test_case(200, Some(represented(100, None, None)), true; "represented listed user")]
    #[test_case::test_case(200, Some(represented(300, Some(PK_SYSTEM), None)), true; "listed pk system")]
    #[test_case::test_case(200, Some(represented(300, None, Some(PK_MEMBER))), true; "listed pk member")]
    #[test_case::test_case(200, Some(represented(300, Some(OTHER_PK), Some(OTHER_PK))), false; "unlisted represented sender")]
    #[test_case::test_case(100, Some(represented(300, None, None)), false; "represented sender is judged without the webhook author")]
    #[test_case::test_case(100, Some(app_only(100)), false; "app only")]
    #[test_case::test_case(100, Some(LifecycleProvenance::Unavailable), false; "unavailable")]
    #[test_case::test_case(100, Some(LifecycleProvenance::Unverified), false; "unverified")]
    fn filtered_channel_admits_by_identity(
        actor: u64,
        provenance: Option<LifecycleProvenance>,
        admitted: bool,
    ) {
        assert_eq!(
            channel_admits(&channel_policy(true), actor, provenance.as_ref()),
            admitted
        );
    }

    #[test_case::test_case(None; "direct")]
    #[test_case::test_case(Some(app_only(100)); "app only")]
    #[test_case::test_case(Some(LifecycleProvenance::Unavailable); "unavailable")]
    #[test_case::test_case(Some(LifecycleProvenance::Unverified); "unverified")]
    fn unfiltered_channel_admits_everyone(provenance: Option<LifecycleProvenance>) {
        assert!(channel_admits(
            &channel_policy(false),
            200,
            provenance.as_ref()
        ));
    }
}
