use crate::{
    discord::ids::Snowflake,
    gaie::{
        Attachment, CaptureRoot, CaptureTarget, Event, EventKind, Ingest, Lineage, OriginAdapter,
        OriginEvidenceRef, Payload, Relations, Source,
        archive::{PutError, StoredOriginEvidence, put_content_addressed},
        backfill::{
            DiscoveryPage, DiscoveryRoute, RootKind, ThreadCandidate, ThreadKind,
            discover_capture_targets,
        },
        origin::{
            DISCORD_COLLECTOR_VERSION, DISCORD_HTTP_ADAPTER_NAME, DISCORD_HTTP_ADAPTER_VERSION,
            project_discord_message, project_discord_reaction,
        },
    },
    http_bounds::{
        CappedReadError, Retry429Fallback, bounded_client_builder, read_capped, send_retrying_429,
    },
    private_dir::{PrivateDir, StorageError},
};
use camino::{Utf8Path, Utf8PathBuf};
use serde_json::Value;
use sha2::{Digest as _, Sha256};
#[cfg(unix)]
use std::os::unix::fs::DirBuilderExt as _;
use std::{fs::DirBuilder, net::IpAddr, time::Duration};
use thiserror::Error;
use uuid::Uuid;

/// Sends per archive request: the first try and up to four 429 retries. With the 30 s client
/// timeout and the 30 s Retry-After clamp this bounds one request at about 270 s.
const ARCHIVE_MAX_ATTEMPTS: u32 = 5;
/// The wait before an archive retry when a 429 carries no usable Retry-After.
const ARCHIVE_429_FALLBACK: Retry429Fallback = Retry429Fallback::Fixed(Duration::from_secs(5));

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DownloadedAttachment {
    pub(crate) sha256: String,
    pub(crate) size: u64,
}

/// Stable archive context applied while converting one Discord message.
#[derive(Debug, Clone, Copy)]
pub struct MessageContext<'a> {
    pub corpus_id: &'a str,
    pub guild_id: &'a str,
    pub channel_id: &'a str,
    pub thread_id: Option<&'a str>,
    pub thread_parent_channel_id: Option<&'a str>,
    pub observed_at: &'a str,
}

#[derive(Debug)]
pub(crate) struct ObservedMessagePage {
    exact_bytes: Vec<u8>,
    parsed: Value,
}

impl ObservedMessagePage {
    pub(crate) fn is_empty(&self) -> bool {
        self.parsed.as_array().is_none_or(std::vec::Vec::is_empty)
    }

    pub(crate) fn exact_bytes(&self) -> &[u8] {
        &self.exact_bytes
    }

    pub(crate) fn into_parsed(self) -> Value {
        self.parsed
    }
}

/// Retained page evidence and the original array index of one message.
pub(crate) struct MessageOriginEvidence<'a> {
    pub(crate) page: &'a Value,
    pub(crate) message_index: usize,
    pub(crate) stored: &'a StoredOriginEvidence,
}

impl MessageOriginEvidence<'_> {
    fn reference(
        &self,
        selector: String,
        expected: &Value,
    ) -> Result<OriginEvidenceRef, DiscordArchiveError> {
        if self.page.pointer(&selector) != Some(expected) {
            return Err(DiscordArchiveError::Selector);
        }
        Ok(OriginEvidenceRef {
            adapter: OriginAdapter {
                name: DISCORD_HTTP_ADAPTER_NAME.to_owned(),
                version: DISCORD_HTTP_ADAPTER_VERSION.to_owned(),
            },
            sha256: self.stored.sha256.clone(),
            location: self.stored.location(),
            media_type: "application/json".to_owned(),
            selector,
            harness: None,
        })
    }

    fn message_reference(&self, message: &Value) -> Result<OriginEvidenceRef, DiscordArchiveError> {
        self.reference(format!("/{}", self.message_index), message)
    }

    fn reaction_reference(
        &self,
        reaction_index: usize,
        reaction: &Value,
    ) -> Result<OriginEvidenceRef, DiscordArchiveError> {
        self.reference(
            format!("/{}/reactions/{reaction_index}", self.message_index),
            reaction,
        )
    }
}

/// A lossless Discord HTTP client used only by explicit archive commands.
///
/// The current atom exposes raw JSON retrieval so a mock can prove allowlist
/// routing without coupling the daemon's lossy MCP rendering path to GAIE.
#[derive(Debug, Clone)]
pub struct DiscordArchiveClient {
    client: reqwest::Client,
    base_url: reqwest::Url,
}

impl Default for DiscordArchiveClient {
    fn default() -> Self {
        Self {
            client: archive_http_client(),
            base_url: reqwest::Url::parse("https://discord.com/api/v10/")
                .unwrap_or_else(|_| unreachable!("the static Discord API URL is valid")),
        }
    }
}

/// Errors from the lossless Discord archive HTTP boundary.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum DiscordArchiveError {
    #[error("archive request failed")]
    Request(#[source] reqwest::Error),
    #[error("Discord returned a non-success archive response")]
    Status,
    #[error("archive response did not have the expected shape")]
    Shape,
    #[error("origin-evidence selector does not resolve to the normalized source object")]
    Selector,
    #[error("injected archive API origin must be loopback HTTP")]
    UnsafeBaseUrl,
    #[error("attachment URL is not an allowed Discord CDN or test origin")]
    UnsafeAttachmentUrl,
    #[error("attachment request failed")]
    AttachmentRequest,
    #[error("attachment storage failed for `{path}`")]
    AttachmentIo {
        path: Utf8PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("stored attachment hash does not match its content-addressed filename")]
    AttachmentIntegrity,
    #[error("attachment is {size} bytes, exceeding the {maximum} byte archive limit")]
    AttachmentTooLarge { size: u64, maximum: u64 },
    #[error("channel `{requested}` is outside the configured archive scope `{allowed}`")]
    OutsideScope { requested: String, allowed: String },
}

impl DiscordArchiveClient {
    /// Creates a client which does not retain the resolved Discord token.
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a client with an injected API origin for hermetic HTTP tests.
    pub fn with_base_url(base_url: reqwest::Url) -> Result<Self, DiscordArchiveError> {
        let loopback = base_url.host_str() == Some("localhost")
            || base_url
                .host_str()
                .and_then(|host| host.parse::<IpAddr>().ok())
                .is_some_and(|host| host.is_loopback());
        if base_url.scheme() != "http" || !loopback {
            return Err(DiscordArchiveError::UnsafeBaseUrl);
        }
        Ok(Self {
            client: archive_http_client(),
            base_url,
        })
    }

    /// Fetches one raw message page for a previously verified capture target.
    pub async fn raw_message_page(
        &self,
        token: &str,
        target: &CaptureTarget,
        before: Option<&str>,
        after: Option<&str>,
    ) -> Result<Vec<Value>, DiscordArchiveError> {
        let page = self
            .observed_message_page(token, target, before, after)
            .await?;
        page.into_parsed()
            .as_array()
            .cloned()
            .ok_or(DiscordArchiveError::Shape)
    }

    pub(crate) async fn observed_message_page(
        &self,
        token: &str,
        target: &CaptureTarget,
        before: Option<&str>,
        after: Option<&str>,
    ) -> Result<ObservedMessagePage, DiscordArchiveError> {
        if before.is_some() && after.is_some() {
            return Err(DiscordArchiveError::Shape);
        }
        let channel_id = target.channel_id();
        let url = self
            .base_url
            .join(&format!("channels/{channel_id}/messages"))
            .map_err(|_| DiscordArchiveError::Shape)?;
        let response = send_with_retries(|| {
            let mut request = self
                .authorized_get(token, url.clone())
                .query(&[("limit", "100")]);
            if let Some(before) = before {
                request = request.query(&[("before", before)]);
            }
            if let Some(after) = after {
                request = request.query(&[("after", after)]);
            }
            request
        })
        .await?;
        if !response.status().is_success() {
            return Err(DiscordArchiveError::Status);
        }
        let bytes = response
            .bytes()
            .await
            .map_err(DiscordArchiveError::Request)?;
        let parsed: Value =
            serde_json::from_slice(&bytes).map_err(|_| DiscordArchiveError::Shape)?;
        if !parsed.is_array() {
            return Err(DiscordArchiveError::Shape);
        }
        Ok(ObservedMessagePage {
            exact_bytes: bytes.to_vec(),
            parsed,
        })
    }

    /// Validates the configured parent metadata and returns a typed capture root.
    pub async fn capture_root(
        &self,
        token: &str,
        corpus_id: &str,
        guild_id: &str,
        parent_channel_id: &str,
    ) -> Result<CaptureRoot, DiscordArchiveError> {
        parse_nonzero_snowflake(guild_id)?;
        parse_nonzero_snowflake(parent_channel_id)?;
        let url = self
            .base_url
            .join(&format!("channels/{parent_channel_id}"))
            .map_err(|_| DiscordArchiveError::Shape)?;
        let response = send_with_retries(|| self.authorized_get(token, url.clone())).await?;
        if !response.status().is_success() {
            return Err(DiscordArchiveError::Status);
        }
        let value = Self::response_json(response).await?;
        let object = value.as_object().ok_or(DiscordArchiveError::Shape)?;
        if object.get("id").and_then(Value::as_str) != Some(parent_channel_id)
            || object.get("guild_id").and_then(Value::as_str) != Some(guild_id)
        {
            return Err(DiscordArchiveError::Shape);
        }
        let kind = match object.get("type").and_then(Value::as_u64) {
            Some(0) => RootKind::Text,
            Some(5) => RootKind::Announcement,
            Some(15) => RootKind::Forum,
            Some(16) => RootKind::Media,
            _ => return Err(DiscordArchiveError::Shape),
        };
        Ok(CaptureRoot {
            corpus_id: corpus_id.to_owned(),
            guild_id: guild_id.to_owned(),
            parent_channel_id: parent_channel_id.to_owned(),
            kind,
        })
    }

    /// Discovers and verifies the principal-visible capture targets for a root.
    pub async fn discover_targets(
        &self,
        token: &str,
        root: &CaptureRoot,
    ) -> Result<Vec<CaptureTarget>, DiscordArchiveError> {
        let mut pages = Vec::new();
        pages.push(
            self.active_threads(token, root, DiscoveryRoute::ActiveSnapshotA)
                .await?,
        );
        pages.extend(
            self.archived_threads(token, root, DiscoveryRoute::PublicArchived)
                .await?,
        );
        if root.kind == RootKind::Text {
            match self
                .archived_threads(token, root, DiscoveryRoute::PrivateArchived)
                .await
            {
                Ok(private) => pages.extend(private),
                Err(DiscordArchiveError::OutsideScope { .. }) => pages.extend(
                    self.archived_threads(token, root, DiscoveryRoute::JoinedPrivateArchived)
                        .await?,
                ),
                Err(error) => return Err(error),
            }
        }
        pages.push(
            self.active_threads(token, root, DiscoveryRoute::ActiveSnapshotB)
                .await?,
        );
        discover_capture_targets(root, &pages).map_err(|_| DiscordArchiveError::Shape)
    }

    fn authorized_get(&self, token: &str, url: reqwest::Url) -> reqwest::RequestBuilder {
        self.client
            .get(url)
            .header("Authorization", format!("Bot {token}"))
    }

    async fn active_threads(
        &self,
        token: &str,
        root: &CaptureRoot,
        route: DiscoveryRoute,
    ) -> Result<DiscoveryPage, DiscordArchiveError> {
        let url = self
            .base_url
            .join(&format!("guilds/{}/threads/active", root.guild_id))
            .map_err(|_| DiscordArchiveError::Shape)?;
        let response = send_with_retries(|| self.authorized_get(token, url.clone())).await?;
        if !response.status().is_success() {
            return Err(DiscordArchiveError::Status);
        }
        let value = Self::response_json(response).await?;
        Ok(DiscoveryPage {
            route,
            candidates: parse_thread_candidates(&value, root)?,
        })
    }

    /// Pages one archived-thread route backward until Discord reports no more.
    async fn archived_threads(
        &self,
        token: &str,
        root: &CaptureRoot,
        route: DiscoveryRoute,
    ) -> Result<Vec<DiscoveryPage>, DiscordArchiveError> {
        let parent = &root.parent_channel_id;
        let (path, cursor, forbidden_falls_back) = match route {
            DiscoveryRoute::PublicArchived => (
                format!("channels/{parent}/threads/archived/public"),
                ThreadCursor::ArchiveTimestamp,
                false,
            ),
            DiscoveryRoute::PrivateArchived => (
                format!("channels/{parent}/threads/archived/private"),
                ThreadCursor::ArchiveTimestamp,
                true,
            ),
            DiscoveryRoute::JoinedPrivateArchived => (
                format!("channels/{parent}/users/@me/threads/archived/private"),
                ThreadCursor::ThreadId,
                false,
            ),
            DiscoveryRoute::ActiveSnapshotA | DiscoveryRoute::ActiveSnapshotB => {
                return Err(DiscordArchiveError::Shape);
            }
        };
        let url = self
            .base_url
            .join(&path)
            .map_err(|_| DiscordArchiveError::Shape)?;
        let mut before = None::<String>;
        let mut pages = Vec::new();
        loop {
            let response = send_with_retries(|| {
                let request = self.authorized_get(token, url.clone());
                match before.as_deref() {
                    Some(cursor) => request.query(&[("before", cursor)]),
                    None => request,
                }
            })
            .await?;
            if response.status() == reqwest::StatusCode::FORBIDDEN && forbidden_falls_back {
                return Err(DiscordArchiveError::OutsideScope {
                    requested: "private-all".to_owned(),
                    allowed: "joined-private".to_owned(),
                });
            }
            if !response.status().is_success() {
                return Err(DiscordArchiveError::Status);
            }
            let value = Self::response_json(response).await?;
            let has_more = value
                .get("has_more")
                .and_then(Value::as_bool)
                .ok_or(DiscordArchiveError::Shape)?;
            let candidates = parse_thread_candidates(&value, root)?;
            let next = value
                .get("threads")
                .and_then(Value::as_array)
                .and_then(|threads| threads.last())
                .and_then(|thread| thread.pointer(cursor.pointer()))
                .and_then(Value::as_str)
                .map(str::to_owned);
            pages.push(DiscoveryPage { route, candidates });
            if !has_more {
                break;
            }
            let next = next.ok_or(DiscordArchiveError::Shape)?;
            before = Some(cursor.advance(before.as_deref(), next)?);
        }
        Ok(pages)
    }

    /// Downloads, verifies, and durably stores one content-addressed attachment.
    pub(crate) async fn download_attachment_limited(
        &self,
        url: &str,
        directory: &Utf8Path,
        maximum_bytes: u64,
    ) -> Result<DownloadedAttachment, DiscordArchiveError> {
        let url = reqwest::Url::parse(url).map_err(|_| DiscordArchiveError::UnsafeAttachmentUrl)?;
        if !self.attachment_url_allowed(&url) {
            return Err(DiscordArchiveError::UnsafeAttachmentUrl);
        }
        let attachments = open_attachments_dir(directory)?;
        let response = send_with_retries(|| self.client.get(url.clone()))
            .await
            .map_err(redact_attachment_request_error)?;
        if !response.status().is_success() {
            return Err(DiscordArchiveError::Status);
        }
        let bytes = read_capped(response, maximum_bytes)
            .await
            .map_err(|error| match error {
                CappedReadError::TooLarge { observed } => DiscordArchiveError::AttachmentTooLarge {
                    size: observed,
                    maximum: maximum_bytes,
                },
                CappedReadError::Transport(_) => DiscordArchiveError::AttachmentRequest,
            })?;
        let size = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
        let digest = hash_bytes(&bytes);
        let name = format!("{digest}{}", safe_extension(url.path()));
        put_content_addressed(&attachments, &name, &bytes).map_err(|error| match error {
            PutError::Mismatch => DiscordArchiveError::AttachmentIntegrity,
            PutError::Storage { name, error } => attachment_storage(
                &name.map_or_else(|| directory.to_owned(), |name| directory.join(name)),
                error,
            ),
        })?;
        Ok(DownloadedAttachment {
            sha256: digest,
            size,
        })
    }

    fn attachment_url_allowed(&self, url: &reqwest::Url) -> bool {
        let discord = url.scheme() == "https"
            && matches!(
                url.host_str(),
                Some("cdn.discordapp.com" | "media.discordapp.net")
            );
        let test_origin = self.base_url.scheme() == "http"
            && url.scheme() == "http"
            && url.host_str() == self.base_url.host_str()
            && url.port_or_known_default() == self.base_url.port_or_known_default();
        url.username().is_empty()
            && url.password().is_none()
            && url.fragment().is_none()
            && (discord || test_origin)
    }

    async fn response_json(response: reqwest::Response) -> Result<Value, DiscordArchiveError> {
        let bytes = response
            .bytes()
            .await
            .map_err(DiscordArchiveError::Request)?;
        serde_json::from_slice(&bytes).map_err(|_| DiscordArchiveError::Shape)
    }
}

/// Sends a Discord archive request, retrying 429 responses within the archive's attempt cap.
async fn send_with_retries(
    build: impl Fn() -> reqwest::RequestBuilder,
) -> Result<reqwest::Response, DiscordArchiveError> {
    send_retrying_429(build, ARCHIVE_MAX_ATTEMPTS, ARCHIVE_429_FALLBACK)
        .await
        .map_err(DiscordArchiveError::Request)
}

/// Where an archived-thread route reads its next `before` cursor.
#[derive(Debug, Clone, Copy)]
enum ThreadCursor {
    /// The last thread's archive time, an RFC 3339 timestamp.
    ArchiveTimestamp,
    /// The last thread's id, a snowflake.
    ThreadId,
}

impl ThreadCursor {
    fn pointer(self) -> &'static str {
        match self {
            Self::ArchiveTimestamp => "/thread_metadata/archive_timestamp",
            Self::ThreadId => "/id",
        }
    }

    fn advance(self, current: Option<&str>, next: String) -> Result<String, DiscordArchiveError> {
        match self {
            Self::ArchiveTimestamp => advance_backward(current, next, |value| {
                chrono::DateTime::parse_from_rfc3339(value).ok()
            }),
            Self::ThreadId => {
                advance_backward(current, next, |value| parse_nonzero_snowflake(value).ok())
            }
        }
    }
}

/// Accepts `next` as the cursor only when it parses and sorts strictly below
/// `current`, so paging always moves backward and cannot repeat a page.
fn advance_backward<T: PartialOrd>(
    current: Option<&str>,
    next: String,
    parse: impl Fn(&str) -> Option<T>,
) -> Result<String, DiscordArchiveError> {
    let next_value = parse(&next).ok_or(DiscordArchiveError::Shape)?;
    if let Some(current) = current {
        let current = parse(current).ok_or(DiscordArchiveError::Shape)?;
        if next_value >= current {
            return Err(DiscordArchiveError::Shape);
        }
    }
    Ok(next)
}

fn archive_http_client() -> reqwest::Client {
    bounded_client_builder(Duration::from_secs(30))
        .connect_timeout(Duration::from_secs(10))
        .user_agent(format!("GAIE/{DISCORD_COLLECTOR_VERSION}"))
        .build()
        .unwrap_or_else(|_| unreachable!("static archive HTTP client configuration is valid"))
}

fn parse_nonzero_snowflake(value: &str) -> Result<u64, DiscordArchiveError> {
    value
        .parse::<Snowflake>()
        .map(Snowflake::get)
        .map_err(|_| DiscordArchiveError::Shape)
}

fn parse_thread_candidates(
    value: &Value,
    root: &CaptureRoot,
) -> Result<Vec<ThreadCandidate>, DiscordArchiveError> {
    value
        .get("threads")
        .and_then(Value::as_array)
        .ok_or(DiscordArchiveError::Shape)?
        .iter()
        .map(|thread| {
            let channel_id = thread
                .get("id")
                .and_then(Value::as_str)
                .ok_or(DiscordArchiveError::Shape)?;
            parse_nonzero_snowflake(channel_id)?;
            let guild_id = thread
                .get("guild_id")
                .and_then(Value::as_str)
                .ok_or(DiscordArchiveError::Shape)?;
            parse_nonzero_snowflake(guild_id)?;
            let parent_id = thread
                .get("parent_id")
                .and_then(Value::as_str)
                .ok_or(DiscordArchiveError::Shape)?;
            parse_nonzero_snowflake(parent_id)?;
            let kind = match thread.get("type").and_then(Value::as_u64) {
                Some(10) => ThreadKind::Announcement,
                Some(11) => ThreadKind::Public,
                Some(12) => ThreadKind::Private,
                _ => return Err(DiscordArchiveError::Shape),
            };
            if guild_id != root.guild_id && parent_id == root.parent_channel_id {
                return Err(DiscordArchiveError::Shape);
            }
            Ok(ThreadCandidate {
                channel_id: channel_id.to_owned(),
                guild_id: guild_id.to_owned(),
                parent_id: parent_id.to_owned(),
                kind,
            })
        })
        .collect()
}

/// Converts one lossless Discord message into the collector's create and
/// aggregate reaction-snapshot events. It intentionally makes no claim about
/// reactor attribution or live reaction deltas.
pub fn message_batch(
    message: &Value,
    context: MessageContext<'_>,
    first_sequence: u64,
    attachment_hashes: &std::collections::HashMap<String, String>,
) -> Result<Vec<Event>, DiscordArchiveError> {
    message_batch_with_origin(message, context, first_sequence, attachment_hashes, None)
}

pub(crate) fn message_batch_with_origin(
    message: &Value,
    context: MessageContext<'_>,
    first_sequence: u64,
    attachment_hashes: &std::collections::HashMap<String, String>,
    origin: Option<&MessageOriginEvidence<'_>>,
) -> Result<Vec<Event>, DiscordArchiveError> {
    let projected = project_discord_message(message).ok_or(DiscordArchiveError::Shape)?;
    let message_id = projected.message_id.clone();
    let message_origin = origin
        .map(|evidence| evidence.message_reference(message))
        .transpose()?;
    let embedded_thread_id = projected.embedded_thread_id.as_deref();
    let source = Source {
        platform: "discord".to_owned(),
        guild_id: context.guild_id.to_owned(),
        channel_id: context.channel_id.to_owned(),
        thread_id: embedded_thread_id.or(context.thread_id).map(str::to_owned),
        message_id: message_id.clone(),
        actor_id: projected.actor_id.clone(),
        created_at: projected.created_at.clone(),
        edited_at: projected.edited_at.clone(),
    };
    let attachments = projected
        .attachments
        .iter()
        .map(|attachment| Attachment {
            id: attachment.id.clone(),
            filename: attachment.filename.clone(),
            media_type: attachment.media_type.clone(),
            size: attachment.size,
            sha256: attachment_hashes.get(&attachment.id).cloned(),
            url: attachment.url.clone(),
        })
        .collect();
    let relations = Relations {
        reply_to_message_id: projected.reply_to_message_id.clone(),
        thread_parent_channel_id: context
            .thread_parent_channel_id
            .or_else(|| embedded_thread_id.map(|_| context.channel_id))
            .map(str::to_owned),
    };
    let lineage = Lineage {
        observed_version_ordinal: None,
        predecessor_event_id: None,
        history_status: projected.history_status.clone(),
    };
    let mut events = vec![Event {
        schema_version: "1".to_owned(),
        corpus_id: context.corpus_id.to_owned(),
        archive_seq: first_sequence,
        event_id: Uuid::new_v4().to_string(),
        event_kind: EventKind::MessageCreate,
        observed_at: context.observed_at.to_owned(),
        source: source.clone(),
        payload: Payload {
            content: projected.content.clone(),
            content_sha256: projected.content_sha256.clone(),
            attachments,
            emoji_id: None,
            count: None,
            normal_count: None,
            burst_count: None,
        },
        relations: relations.clone(),
        lineage,
        ingest: Ingest {
            collector_version: DISCORD_COLLECTOR_VERSION.to_owned(),
            raw_payload_sha256: projected.raw_payload_sha256,
        },
        origin_evidence: message_origin,
    }];
    for (offset, reaction) in message
        .get("reactions")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .enumerate()
    {
        let projected = project_discord_reaction(reaction);
        let reaction_origin = origin
            .map(|evidence| evidence.reaction_reference(offset, reaction))
            .transpose()?;
        events.push(Event {
            schema_version: "1".to_owned(),
            corpus_id: context.corpus_id.to_owned(),
            archive_seq: first_sequence + offset as u64 + 1,
            event_id: Uuid::new_v4().to_string(),
            event_kind: EventKind::ReactionSnapshot,
            observed_at: context.observed_at.to_owned(),
            source: Source {
                actor_id: None,
                created_at: None,
                edited_at: None,
                ..source.clone()
            },
            payload: Payload {
                content: Some(projected.emoji_name),
                content_sha256: Some(projected.key_sha256),
                attachments: vec![],
                emoji_id: projected.emoji_id,
                count: Some(projected.count),
                normal_count: Some(projected.normal_count),
                burst_count: Some(projected.burst_count),
            },
            relations: Relations {
                reply_to_message_id: None,
                thread_parent_channel_id: relations.thread_parent_channel_id.clone(),
            },
            lineage: Lineage {
                observed_version_ordinal: None,
                predecessor_event_id: None,
                history_status: "complete".to_owned(),
            },
            ingest: Ingest {
                collector_version: DISCORD_COLLECTOR_VERSION.to_owned(),
                raw_payload_sha256: projected.raw_payload_sha256,
            },
            origin_evidence: reaction_origin,
        });
    }
    Ok(events)
}

fn hash_bytes(value: &[u8]) -> String {
    format!("{:x}", Sha256::digest(value))
}
fn safe_extension(path: &str) -> String {
    path.rsplit('/')
        .next()
        .and_then(|name| name.rsplit_once('.'))
        .map(|(_, extension)| extension)
        .filter(|extension| {
            !extension.is_empty()
                && extension.len() <= 16
                && extension.bytes().all(|byte| byte.is_ascii_alphanumeric())
        })
        .map_or_else(String::new, |extension| format!(".{extension}"))
}
/// Opens the attachment directory as an owned 0700 child of its parent,
/// creating missing ancestors at 0700.
fn open_attachments_dir(directory: &Utf8Path) -> Result<PrivateDir, DiscordArchiveError> {
    let (Some(parent), Some(name)) = (directory.parent(), directory.file_name()) else {
        return Err(attachment_io(
            directory,
            std::io::ErrorKind::InvalidInput.into(),
        ));
    };
    let mut builder = DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    builder.mode(0o700);
    builder
        .create(parent.as_std_path())
        .map_err(|source| attachment_io(parent, source))?;
    PrivateDir::open(parent.as_std_path())
        .and_then(|parent| parent.owned_child(name))
        .map_err(|error| attachment_storage(directory, error))
}

fn attachment_storage(path: &Utf8Path, error: StorageError) -> DiscordArchiveError {
    attachment_io(path, error.into_io())
}

fn attachment_io(path: &Utf8Path, source: std::io::Error) -> DiscordArchiveError {
    DiscordArchiveError::AttachmentIo {
        path: path.to_owned(),
        source,
    }
}

fn redact_attachment_request_error(error: DiscordArchiveError) -> DiscordArchiveError {
    match error {
        DiscordArchiveError::Request(_) => DiscordArchiveError::AttachmentRequest,
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::gaie::{
        Archive, ArchivePaths, BackfillOptions, BackfillRunError, Checkpoint, CorpusId,
        StreamCheckpoint, run_backfill,
    };
    use std::{
        collections::{BTreeMap, BTreeSet, VecDeque},
        fs,
        ops::RangeInclusive,
        sync::{Arc, Mutex},
    };
    use test_case::test_case;
    use tokio::{
        io::{AsyncReadExt as _, AsyncWriteExt as _},
        task::JoinHandle,
    };

    /// A data directory must be exactly 0700, and a plain temporary directory
    /// follows the umask.
    fn private_tempdir() -> tempfile::TempDir {
        use std::os::unix::fs::PermissionsExt as _;
        tempfile::Builder::new()
            .permissions(fs::Permissions::from_mode(0o700))
            .tempdir()
            .unwrap()
    }

    fn http_json(status: &str, body: &str) -> Vec<u8> {
        format!(
            "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
        .into_bytes()
    }

    async fn scripted_client(
        responses: Vec<Vec<u8>>,
    ) -> (
        DiscordArchiveClient,
        Arc<Mutex<Vec<String>>>,
        JoinHandle<()>,
    ) {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let server_calls = Arc::clone(&calls);
        let server = tokio::spawn(async move {
            for response in responses {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut bytes = Vec::new();
                let mut buffer = [0; 2048];
                loop {
                    let read = stream.read(&mut buffer).await.unwrap();
                    bytes.extend_from_slice(&buffer[..read]);
                    if read == 0 || bytes.windows(4).any(|window| window == b"\r\n\r\n") {
                        break;
                    }
                }
                let request = String::from_utf8(bytes).unwrap();
                server_calls
                    .lock()
                    .unwrap()
                    .push(request.lines().next().unwrap().to_owned());
                stream.write_all(&response).await.unwrap();
            }
        });
        let client = DiscordArchiveClient::with_base_url(
            reqwest::Url::parse(&format!("http://{address}/")).unwrap(),
        )
        .unwrap();
        (client, calls, server)
    }

    async fn scripted_client_with_base(
        build_responses: impl FnOnce(&reqwest::Url) -> Vec<Vec<u8>>,
    ) -> (
        DiscordArchiveClient,
        Arc<Mutex<Vec<String>>>,
        JoinHandle<()>,
    ) {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let base = reqwest::Url::parse(&format!("http://{address}/")).unwrap();
        let responses = build_responses(&base);
        let calls = Arc::new(Mutex::new(Vec::new()));
        let server_calls = Arc::clone(&calls);
        let server = tokio::spawn(async move {
            for response in responses {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut bytes = Vec::new();
                let mut buffer = [0; 2048];
                loop {
                    let read = stream.read(&mut buffer).await.unwrap();
                    bytes.extend_from_slice(&buffer[..read]);
                    if read == 0 || bytes.windows(4).any(|window| window == b"\r\n\r\n") {
                        break;
                    }
                }
                let request = String::from_utf8(bytes).unwrap();
                server_calls
                    .lock()
                    .unwrap()
                    .push(request.lines().next().unwrap().to_owned());
                stream.write_all(&response).await.unwrap();
            }
        });
        let client = DiscordArchiveClient::with_base_url(base).unwrap();
        (client, calls, server)
    }

    fn empty_text_discovery() -> Vec<Vec<u8>> {
        vec![
            http_json(
                "200 OK",
                r#"{"id":"100","guild_id":"10","parent_id":null,"type":0}"#,
            ),
            http_json("200 OK", r#"{"threads":[]}"#),
            http_json("200 OK", r#"{"threads":[],"has_more":false}"#),
            http_json("200 OK", r#"{"threads":[],"has_more":false}"#),
            http_json("200 OK", r#"{"threads":[]}"#),
        ]
    }

    #[test]
    fn test_archive_cursors_require_typed_strict_backward_progress_from_fresh_state() {
        let timestamp = ThreadCursor::ArchiveTimestamp;
        assert_eq!(
            timestamp
                .advance(None, "2026-01-01T00:00:00Z".to_owned())
                .unwrap(),
            "2026-01-01T00:00:00Z"
        );
        assert!(
            timestamp
                .advance(
                    Some("2026-01-01T00:00:00Z"),
                    "2027-01-01T00:00:00Z".to_owned()
                )
                .is_err()
        );
        assert!(timestamp.advance(None, "not-rfc3339".to_owned()).is_err());
        let thread = ThreadCursor::ThreadId;
        assert_eq!(thread.advance(None, "250".to_owned()).unwrap(), "250");
        assert!(thread.advance(Some("250"), "260".to_owned()).is_err());
        assert!(thread.advance(None, "not-a-snowflake".to_owned()).is_err());
    }

    #[test]
    fn pagination_cursor_requires_strict_backward_progress_from_fresh_state() {
        let thread = ThreadCursor::ThreadId;
        assert_eq!(thread.advance(None, "10".to_owned()).unwrap(), "10");
        assert!(thread.advance(Some("10"), "10".to_owned()).is_err());
        assert!(thread.advance(Some("10"), "11".to_owned()).is_err());
        assert_eq!(thread.advance(Some("10"), "9".to_owned()).unwrap(), "9");
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig::with_cases(128))]

        #[test]
        fn prop_gaie_archive_cursor_acceptance_matches_dedup_model(
            candidates in proptest::collection::vec(1_u64..10_000, 0..100),
        ) {
            let mut accepted_prefix = Vec::new();
            let mut current: Option<String> = None;
            for candidate in candidates {
                let candidate = candidate.to_string();
                let expected = current
                    .as_deref()
                    .is_none_or(|current| candidate.parse::<u64>().unwrap() < current.parse::<u64>().unwrap())
                    && !accepted_prefix.iter().any(|accepted| accepted == &candidate);
                let actual = ThreadCursor::ThreadId.advance(current.as_deref(), candidate.clone()).is_ok();
                proptest::prop_assert_eq!(actual, expected);
                if actual {
                    accepted_prefix.push(candidate.clone());
                    current = Some(candidate);
                }
            }
        }
    }

    #[test_case("null"; "uncategorized root")]
    #[test_case("\"50\""; "category-owned root")]
    #[tokio::test]
    async fn test_capture_root_accepts_optional_category_parent(parent_id: &str) {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let body = format!(r#"{{"id":"100","guild_id":"10","parent_id":{parent_id},"type":0}}"#);
        let response = http_json("200 OK", &body);
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = [0; 1024];
            let _ = stream.read(&mut request).await.unwrap();
            stream.write_all(&response).await.unwrap();
        });
        let client = DiscordArchiveClient::with_base_url(
            reqwest::Url::parse(&format!("http://{address}/")).unwrap(),
        )
        .unwrap();
        let root = client
            .capture_root("secret", "fixture", "10", "100")
            .await
            .unwrap();
        server.await.unwrap();
        assert_eq!(root.parent_channel_id, "100");
        assert_eq!(root.kind, RootKind::Text);
    }

    #[tokio::test]
    async fn test_message_page_requires_verified_target_shape() {
        let target = CaptureTarget {
            channel_id: "2".to_owned(),
            thread_id: Some("2".to_owned()),
            thread_parent_channel_id: Some("1".to_owned()),
        };
        let error = DiscordArchiveClient::new()
            .raw_message_page("secret", &target, Some("1"), Some("2"))
            .await
            .unwrap_err();
        assert!(matches!(error, DiscordArchiveError::Shape));
    }

    #[test]
    fn test_message_batch_matches_oracle_attachment_and_reaction_shape() {
        let message = serde_json::json!({
            "id":"3", "content":"hello", "timestamp":"2026-01-01T00:00:00Z", "edited_timestamp":null,
            "author":{"id":"4"}, "attachments":[{"id":"5","filename":"a.txt","content_type":"text/plain","size":2,"url":"https://cdn.discordapp.com/a.txt"}],
            "reactions":[{"emoji":{"id":null,"name":"💜"},"count":2,"count_details":{"normal":2,"burst":0}}]
        });
        let events = message_batch(
            &message,
            MessageContext {
                corpus_id: "fixture",
                guild_id: "1",
                channel_id: "2",
                thread_id: None,
                thread_parent_channel_id: None,
                observed_at: "2026-01-01T00:00:00Z",
            },
            1,
            &std::collections::HashMap::new(),
        )
        .unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(
            serde_json::to_value(&events[0].payload.attachments[0]).unwrap(),
            serde_json::json!({
                "id":"5","filename":"a.txt","media_type":"text/plain","size":2,"sha256":null,"url":"https://cdn.discordapp.com/a.txt"
            })
        );
        assert_eq!(events[1].event_kind, EventKind::ReactionSnapshot);
        assert_eq!(events[1].payload.count, Some(2));
        assert_eq!(events[1].relations.reply_to_message_id, None);
        assert_eq!(
            events[1].ingest.raw_payload_sha256,
            "c679d9678790d608e061230a5e644112585c457dcf611de83053445caac71a0c"
        );
        assert!(events.iter().all(|event| event.origin_evidence.is_none()));
        assert!(
            serde_json::to_value(&events[0])
                .unwrap()
                .get("origin_evidence")
                .is_none()
        );
    }

    #[test]
    fn test_message_and_reaction_origin_selectors_resolve_without_harness_identity() {
        let message = serde_json::json!({
            "id":"3", "content":"hello", "author":{"id":"4"}, "attachments":[],
            "reactions":[{"emoji":{"id":null,"name":"💜"},"count":2}]
        });
        let page = serde_json::json!([{"id":"2"}, message.clone()]);
        let stored = StoredOriginEvidence {
            sha256: "a".repeat(64),
        };
        let origin = MessageOriginEvidence {
            page: &page,
            message_index: 1,
            stored: &stored,
        };

        let events = message_batch_with_origin(
            &message,
            MessageContext {
                corpus_id: "fixture",
                guild_id: "1",
                channel_id: "2",
                thread_id: None,
                thread_parent_channel_id: None,
                observed_at: "2026-01-01T00:00:00Z",
            },
            1,
            &std::collections::HashMap::new(),
            Some(&origin),
        )
        .unwrap();

        let message_ref = events[0].origin_evidence.as_ref().unwrap();
        let reaction_ref = events[1].origin_evidence.as_ref().unwrap();
        assert_eq!(message_ref.selector, "/1");
        assert_eq!(reaction_ref.selector, "/1/reactions/0");
        assert_eq!(page.pointer(&message_ref.selector), Some(&message));
        assert_eq!(
            page.pointer(&reaction_ref.selector),
            message.pointer("/reactions/0")
        );
        assert_eq!(message_ref.adapter.name, DISCORD_HTTP_ADAPTER_NAME);
        assert_eq!(message_ref.adapter.version, DISCORD_HTTP_ADAPTER_VERSION);
        assert_eq!(message_ref.media_type, "application/json");
        assert!(message_ref.harness.is_none());
        assert!(
            serde_json::to_value(message_ref)
                .unwrap()
                .get("harness")
                .is_none()
        );
    }

    #[test]
    fn test_origin_selector_mismatch_fails_closed() {
        let message = serde_json::json!({"id":"3","attachments":[]});
        let wrong_page = serde_json::json!([{"id":"4","attachments":[]}]);
        let stored = StoredOriginEvidence {
            sha256: "a".repeat(64),
        };
        let origin = MessageOriginEvidence {
            page: &wrong_page,
            message_index: 0,
            stored: &stored,
        };

        let error = message_batch_with_origin(
            &message,
            MessageContext {
                corpus_id: "fixture",
                guild_id: "1",
                channel_id: "2",
                thread_id: None,
                thread_parent_channel_id: None,
                observed_at: "2026-01-01T00:00:00Z",
            },
            1,
            &std::collections::HashMap::new(),
            Some(&origin),
        )
        .unwrap_err();
        assert!(matches!(error, DiscordArchiveError::Selector));
    }

    #[tokio::test]
    async fn test_message_page_retains_exact_successful_response_bytes() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let body = br#"[ { "z":null, "id":"3", "missing_is_absent": true } ]"#;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let response = http_json("200 OK", std::str::from_utf8(body).unwrap());
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = [0; 1024];
            let _ = stream.read(&mut request).await.unwrap();
            stream.write_all(&response).await.unwrap();
        });
        let client = DiscordArchiveClient::with_base_url(
            reqwest::Url::parse(&format!("http://{address}/")).unwrap(),
        )
        .unwrap();
        let page = client
            .observed_message_page(
                "secret",
                &CaptureTarget {
                    channel_id: "1".to_owned(),
                    thread_id: None,
                    thread_parent_channel_id: None,
                },
                None,
                None,
            )
            .await
            .unwrap();
        server.await.unwrap();

        assert_eq!(page.exact_bytes(), body);
        assert_eq!(page.parsed.as_array().unwrap().len(), 1);
    }

    #[test]
    fn test_embedded_thread_id_overrides_context() {
        let message = serde_json::json!({"id":"3","content":"x","author":{},"attachments":[],"thread":{"id":"99"}});
        let events = message_batch(
            &message,
            MessageContext {
                corpus_id: "fixture",
                guild_id: "1",
                channel_id: "2",
                thread_id: Some("88"),
                thread_parent_channel_id: None,
                observed_at: "2026-01-01T00:00:00Z",
            },
            1,
            &std::collections::HashMap::new(),
        )
        .unwrap();
        assert_eq!(events[0].source.thread_id.as_deref(), Some("99"));
        assert_eq!(
            events[0].relations.thread_parent_channel_id.as_deref(),
            Some("2")
        );
    }

    #[tokio::test]
    async fn test_attachment_download_is_content_addressed_and_verified() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = [0; 1024];
            let _ = stream.read(&mut request).await.unwrap();
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: close\r\n\r\nblob")
                .await
                .unwrap();
        });
        let base = reqwest::Url::parse(&format!("http://{address}/")).unwrap();
        let client = DiscordArchiveClient::with_base_url(base.clone()).unwrap();
        let temp = private_tempdir();
        let directory = Utf8PathBuf::from_path_buf(temp.path().join("attachments")).unwrap();
        let download = client
            .download_attachment_limited(
                base.join("files/test.txt").unwrap().as_str(),
                &directory,
                4,
            )
            .await
            .unwrap();
        server.await.unwrap();
        assert_eq!(
            download.sha256,
            "fa2c8cc4f28176bbeed4b736df569a34c79cd3723e9ec42f9674b4d46ac6b8b8"
        );
        assert_eq!(download.size, 4);
        assert_eq!(
            fs::read(
                directory
                    .join(format!("{}.txt", download.sha256))
                    .as_std_path()
            )
            .unwrap(),
            b"blob"
        );
    }

    #[tokio::test]
    async fn test_attachment_download_refuses_non_regular_object_at_its_name() {
        use std::os::unix::fs::DirBuilderExt as _;
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = [0; 1024];
            let _ = stream.read(&mut request).await.unwrap();
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: close\r\n\r\nblob")
                .await
                .unwrap();
        });
        let base = reqwest::Url::parse(&format!("http://{address}/")).unwrap();
        let client = DiscordArchiveClient::with_base_url(base.clone()).unwrap();
        let temp = private_tempdir();
        let directory = Utf8PathBuf::from_path_buf(temp.path().join("attachments")).unwrap();
        let object =
            directory.join("fa2c8cc4f28176bbeed4b736df569a34c79cd3723e9ec42f9674b4d46ac6b8b8.txt");
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(object.as_std_path())
            .unwrap();

        let error = client
            .download_attachment_limited(
                base.join("files/test.txt").unwrap().as_str(),
                &directory,
                4,
            )
            .await
            .unwrap_err();
        server.await.unwrap();

        assert!(matches!(error, DiscordArchiveError::AttachmentIo { .. }));
        assert!(fs::metadata(object.as_std_path()).unwrap().is_dir());
        assert_eq!(fs::read_dir(directory.as_std_path()).unwrap().count(), 1);
    }

    #[tokio::test]
    async fn test_attachment_download_rejects_dishonest_body_over_limit_before_publication() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = [0; 1024];
            let _ = stream.read(&mut request).await.unwrap();
            stream
                .write_all(
                    b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n4\r\nblob\r\n0\r\n\r\n",
                )
                .await
                .unwrap();
        });
        let base = reqwest::Url::parse(&format!("http://{address}/")).unwrap();
        let client = DiscordArchiveClient::with_base_url(base.clone()).unwrap();
        let temp = private_tempdir();
        let directory = Utf8PathBuf::from_path_buf(temp.path().join("attachments")).unwrap();

        let error = client
            .download_attachment_limited(
                base.join("files/test.txt").unwrap().as_str(),
                &directory,
                3,
            )
            .await
            .unwrap_err();
        server.await.unwrap();

        assert!(matches!(
            error,
            DiscordArchiveError::AttachmentTooLarge {
                size: 4,
                maximum: 3
            }
        ));
        assert_eq!(fs::read_dir(directory).unwrap().count(), 0);
    }

    #[tokio::test]
    async fn test_attachment_request_error_redacts_signed_url_and_source() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = [0; 1024];
            let _ = stream.read(&mut request).await.unwrap();
            stream
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\nConnection: close\r\n\r\nshort",
                )
                .await
                .unwrap();
        });
        let base = reqwest::Url::parse(&format!("http://{address}/")).unwrap();
        let client = DiscordArchiveClient::with_base_url(base.clone()).unwrap();
        let temp = private_tempdir();
        let directory = Utf8PathBuf::from_path_buf(temp.path().join("attachments")).unwrap();
        let signed_url = base.join("files/test.txt?ex=abc&sig=do-not-leak").unwrap();

        let error = client
            .download_attachment_limited(signed_url.as_str(), &directory, 10)
            .await
            .unwrap_err();
        server.await.unwrap();

        assert!(matches!(error, DiscordArchiveError::AttachmentRequest));
        assert_eq!(error.to_string(), "attachment request failed");
        assert!(std::error::Error::source(&error).is_none());
        assert!(!format!("{error:?}").contains("do-not-leak"));
    }

    #[test_case(""; "missing Retry-After")]
    #[test_case("Retry-After: soon\r\n"; "invalid Retry-After")]
    #[tokio::test]
    async fn gaie_archive_waits_5_s_after_a_429_without_a_usable_retry_after(retry_after: &str) {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let limited = format!(
            "HTTP/1.1 429 Too Many Requests\r\n{retry_after}Content-Length: 0\r\nConnection: close\r\n\r\n"
        );
        let server = tokio::spawn(async move {
            let mut arrivals = Vec::new();
            for response in [
                limited.as_bytes(),
                b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n[]".as_slice(),
            ] {
                let (mut stream, _) = listener.accept().await.unwrap();
                arrivals.push(std::time::Instant::now());
                let mut request = [0; 1024];
                let _ = stream.read(&mut request).await.unwrap();
                stream.write_all(response).await.unwrap();
            }
            arrivals
        });
        let base = reqwest::Url::parse(&format!("http://{address}/")).unwrap();
        let client = DiscordArchiveClient::with_base_url(base).unwrap();
        assert!(
            client
                .raw_message_page(
                    "secret",
                    &CaptureTarget {
                        channel_id: "1".to_owned(),
                        thread_id: None,
                        thread_parent_channel_id: None,
                    },
                    None,
                    None,
                )
                .await
                .unwrap()
                .is_empty()
        );
        let arrivals = server.await.unwrap();
        let waited = arrivals[1] - arrivals[0];
        assert!(
            waited >= Duration::from_secs(5) && waited < Duration::from_secs(15),
            "waited {waited:?}"
        );
    }

    #[tokio::test]
    async fn test_gaie_archive_page_retries_429_with_retry_after() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            for response in [
                b"HTTP/1.1 429 Too Many Requests\r\nRetry-After: 0\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".as_slice(),
                b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n[]".as_slice(),
            ] {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut request = [0; 1024];
                let _ = stream.read(&mut request).await.unwrap();
                stream.write_all(response).await.unwrap();
            }
        });
        let base = reqwest::Url::parse(&format!("http://{address}/")).unwrap();
        let client = DiscordArchiveClient::with_base_url(base).unwrap();
        assert!(
            client
                .raw_message_page(
                    "secret",
                    &CaptureTarget {
                        channel_id: "1".to_owned(),
                        thread_id: None,
                        thread_parent_channel_id: None,
                    },
                    None,
                    None,
                )
                .await
                .unwrap()
                .is_empty()
        );
        server.await.unwrap();
    }

    #[tokio::test]
    async fn test_atom_1b_http_transcript_routes_cursors_and_verified_message_fetches() {
        use std::sync::{Arc, Mutex};
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let server_calls = Arc::clone(&calls);
        let responses = vec![
            http_json(
                "200 OK",
                r#"{"id":"100","guild_id":"10","parent_id":null,"type":0}"#,
            ),
            http_json(
                "200 OK",
                r#"{"threads":[{"id":"300","guild_id":"10","parent_id":"100","type":11}]}"#,
            ),
            http_json(
                "200 OK",
                r#"{"threads":[{"id":"200","guild_id":"10","parent_id":"100","type":11,"thread_metadata":{"archive_timestamp":"2026-01-01T00:00:00Z"}}],"has_more":true}"#,
            ),
            http_json(
                "200 OK",
                r#"{"threads":[{"id":"220","guild_id":"10","parent_id":"100","type":11,"thread_metadata":{"archive_timestamp":"2025-01-01T00:00:00Z"}}],"has_more":false}"#,
            ),
            http_json("403 Forbidden", r#"{"message":"forbidden"}"#),
            http_json(
                "200 OK",
                r#"{"threads":[{"id":"250","guild_id":"10","parent_id":"100","type":12}],"has_more":true}"#,
            ),
            http_json(
                "200 OK",
                r#"{"threads":[{"id":"240","guild_id":"10","parent_id":"100","type":12}],"has_more":false}"#,
            ),
            http_json(
                "200 OK",
                r#"{"threads":[{"id":"400","guild_id":"10","parent_id":"100","type":11}]}"#,
            ),
            http_json("200 OK", "[]"),
            http_json("200 OK", "[]"),
            http_json("200 OK", "[]"),
            http_json("200 OK", "[]"),
            http_json("200 OK", "[]"),
            http_json("200 OK", "[]"),
            http_json("200 OK", "[]"),
        ];
        let server = tokio::spawn(async move {
            for response in responses {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut bytes = Vec::new();
                let mut buffer = [0; 2048];
                loop {
                    let read = stream.read(&mut buffer).await.unwrap();
                    bytes.extend_from_slice(&buffer[..read]);
                    if read == 0 || bytes.windows(4).any(|window| window == b"\r\n\r\n") {
                        break;
                    }
                }
                let request = String::from_utf8(bytes).unwrap();
                server_calls
                    .lock()
                    .unwrap()
                    .push(request.lines().next().unwrap().to_owned());
                stream.write_all(&response).await.unwrap();
            }
        });

        let client = DiscordArchiveClient::with_base_url(
            reqwest::Url::parse(&format!("http://{address}/")).unwrap(),
        )
        .unwrap();
        let root = client
            .capture_root("secret", "fixture", "10", "100")
            .await
            .unwrap();
        let targets = client.discover_targets("secret", &root).await.unwrap();
        for target in &targets {
            assert!(
                client
                    .raw_message_page("secret", target, None, None)
                    .await
                    .unwrap()
                    .is_empty()
            );
        }
        server.await.unwrap();

        assert_eq!(
            targets
                .iter()
                .map(CaptureTarget::channel_id)
                .collect::<Vec<_>>(),
            vec!["100", "200", "220", "240", "250", "300", "400"]
        );
        let calls = calls.lock().unwrap();
        assert_eq!(calls[0], "GET /channels/100 HTTP/1.1");
        assert_eq!(calls[1], "GET /guilds/10/threads/active HTTP/1.1");
        assert_eq!(
            calls[2],
            "GET /channels/100/threads/archived/public HTTP/1.1"
        );
        assert!(calls[3].contains("before=2026-01-01T00%3A00%3A00Z"));
        assert_eq!(
            calls[4],
            "GET /channels/100/threads/archived/private HTTP/1.1"
        );
        assert_eq!(
            calls[5],
            "GET /channels/100/users/@me/threads/archived/private HTTP/1.1"
        );
        assert!(calls[6].contains("before=250"));
        assert_eq!(calls[7], "GET /guilds/10/threads/active HTTP/1.1");
        assert_eq!(
            &calls[8..],
            [
                "GET /channels/100/messages?limit=100 HTTP/1.1",
                "GET /channels/200/messages?limit=100 HTTP/1.1",
                "GET /channels/220/messages?limit=100 HTTP/1.1",
                "GET /channels/240/messages?limit=100 HTTP/1.1",
                "GET /channels/250/messages?limit=100 HTTP/1.1",
                "GET /channels/300/messages?limit=100 HTTP/1.1",
                "GET /channels/400/messages?limit=100 HTTP/1.1",
            ]
        );
    }

    #[tokio::test]
    async fn test_incompatible_thread_type_fails_before_any_child_message_fetch() {
        let responses = vec![
            http_json(
                "200 OK",
                r#"{"id":"100","guild_id":"10","parent_id":null,"type":0}"#,
            ),
            http_json(
                "200 OK",
                r#"{"threads":[{"id":"200","guild_id":"10","parent_id":"100","type":10}]}"#,
            ),
            http_json("200 OK", r#"{"threads":[],"has_more":false}"#),
            http_json("200 OK", r#"{"threads":[],"has_more":false}"#),
            http_json("200 OK", r#"{"threads":[]}"#),
        ];
        let (client, calls, server) = scripted_client(responses).await;
        let root = client
            .capture_root("secret", "fixture", "10", "100")
            .await
            .unwrap();
        let error = client.discover_targets("secret", &root).await.unwrap_err();
        server.await.unwrap();

        assert!(matches!(error, DiscordArchiveError::Shape));
        assert_eq!(calls.lock().unwrap().len(), 5);
        assert!(
            calls
                .lock()
                .unwrap()
                .iter()
                .all(|call| !call.contains("/messages"))
        );
    }

    #[tokio::test]
    async fn test_v1_checkpoint_is_persisted_as_v2_once_on_remote_noop() {
        use crate::gaie::{Archive, ArchivePaths, BackfillOptions, CorpusId, run_backfill};

        let temp = private_tempdir();
        let directory = Utf8PathBuf::from_path_buf(temp.path().to_path_buf()).unwrap();
        let corpus = CorpusId::parse("fixture").unwrap();
        let paths = ArchivePaths::new(directory.clone(), &corpus).unwrap();
        Archive::open(paths.clone(), "2026-07-21T00:00:00Z").unwrap();
        let checkpoint_path = directory.join("fixture.checkpoint.json");
        let v1 = br#"{"corpus_id":"fixture","channel_id":"100","after_message_id":"123","updated_at":"2026-07-21T00:00:00Z"}"#;
        fs::write(checkpoint_path.as_std_path(), v1).unwrap();

        let mut first_responses = empty_text_discovery();
        first_responses.push(http_json("200 OK", "[]"));
        let (first_client, _, first_server) = scripted_client(first_responses).await;
        let first_added = run_backfill(
            &first_client,
            "secret",
            BackfillOptions::new("fixture", "10", "100", false),
            paths.clone(),
            "2026-07-21T00:00:00Z",
        )
        .await
        .unwrap();
        first_server.await.unwrap();
        let migrated = fs::read(checkpoint_path.as_std_path()).unwrap();
        let migrated_value: Value = serde_json::from_slice(&migrated).unwrap();

        assert_eq!(first_added, 0);
        assert_ne!(migrated, v1);
        assert_eq!(migrated_value["version"], 2);
        assert_eq!(migrated_value["streams"]["100"]["after_message_id"], "123");

        let mut second_responses = empty_text_discovery();
        second_responses.push(http_json("200 OK", "[]"));
        let (second_client, _, second_server) = scripted_client(second_responses).await;
        let second_added = run_backfill(
            &second_client,
            "secret",
            BackfillOptions::new("fixture", "10", "100", false),
            paths,
            "2026-07-21T00:00:00Z",
        )
        .await
        .unwrap();
        second_server.await.unwrap();

        assert_eq!(second_added, 0);
        assert_eq!(fs::read(checkpoint_path.as_std_path()).unwrap(), migrated);
    }

    #[tokio::test]
    async fn test_atom_1b_library_backfill_transcript_reaches_durable_archive() {
        use crate::gaie::{
            Archive, ArchivePaths, BackfillOptions, CorpusId, EventKind, run_backfill,
        };
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let page_body = r#"[{"id":"150","channel_id":"100","content":"receipt","author":{"id":"9"},"attachments":[],"reactions":[]}]"#;
        let responses = vec![
            http_json(
                "200 OK",
                r#"{"id":"100","guild_id":"10","parent_id":null,"type":0}"#,
            ),
            http_json("200 OK", r#"{"threads":[]}"#),
            http_json("200 OK", r#"{"threads":[],"has_more":false}"#),
            http_json("200 OK", r#"{"threads":[],"has_more":false}"#),
            http_json("200 OK", r#"{"threads":[]}"#),
            http_json("200 OK", page_body),
        ];
        let server = tokio::spawn(async move {
            for response in responses {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut bytes = Vec::new();
                let mut buffer = [0; 2048];
                loop {
                    let read = stream.read(&mut buffer).await.unwrap();
                    bytes.extend_from_slice(&buffer[..read]);
                    if read == 0 || bytes.windows(4).any(|window| window == b"\r\n\r\n") {
                        break;
                    }
                }
                stream.write_all(&response).await.unwrap();
            }
        });
        let client = DiscordArchiveClient::with_base_url(
            reqwest::Url::parse(&format!("http://{address}/")).unwrap(),
        )
        .unwrap();
        let temp = private_tempdir();
        let directory = Utf8PathBuf::from_path_buf(temp.path().to_path_buf()).unwrap();
        let corpus = CorpusId::parse("fixture").unwrap();
        let paths = ArchivePaths::new(directory.clone(), &corpus).unwrap();

        let added = run_backfill(
            &client,
            "secret",
            BackfillOptions::new("fixture", "10", "100", false),
            paths.clone(),
            "2026-07-21T00:00:00Z",
        )
        .await
        .unwrap();
        server.await.unwrap();
        let archive = Archive::open(paths, "2026-07-21T00:00:00Z").unwrap();
        let events = archive.read_committed().unwrap().events;
        let checkpoint = archive.load_checkpoint("10", "100").unwrap().unwrap().0;

        assert_eq!(added, 1);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].event_kind, EventKind::MessageCreate);
        assert_eq!(events[0].source.message_id, "150");
        let origin = events[0].origin_evidence.as_ref().unwrap();
        assert_eq!(origin.selector, "/0");
        assert!(origin.harness.is_none());
        assert_eq!(origin.sha256, hash_bytes(page_body.as_bytes()));
        assert_eq!(
            fs::read(directory.join(&origin.location).as_std_path()).unwrap(),
            page_body.as_bytes()
        );
        assert_eq!(
            checkpoint.streams["100"].after_message_id.as_deref(),
            Some("150")
        );
    }

    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn test_atom_1b_multirun_backfill_preserves_alias_relations_and_noop_bytes() {
        use crate::gaie::{
            Archive, ArchivePaths, BackfillOptions, CorpusId, EventKind, run_backfill,
        };

        let temp = private_tempdir();
        let directory = Utf8PathBuf::from_path_buf(temp.path().to_path_buf()).unwrap();
        let corpus = CorpusId::parse("fixture").unwrap();
        let paths = ArchivePaths::new(directory.clone(), &corpus).unwrap();

        let run_one_responses = vec![
            http_json(
                "200 OK",
                r#"{"id":"100","guild_id":"10","parent_id":"50","type":0}"#,
            ),
            http_json(
                "200 OK",
                r#"{"threads":[{"id":"300","guild_id":"10","parent_id":"100","type":11}]}"#,
            ),
            http_json(
                "200 OK",
                r#"{"threads":[{"id":"200","guild_id":"10","parent_id":"100","type":11}],"has_more":false}"#,
            ),
            http_json("200 OK", r#"{"threads":[],"has_more":false}"#),
            http_json(
                "200 OK",
                r#"{"threads":[{"id":"300","guild_id":"10","parent_id":"100","type":11}]}"#,
            ),
            http_json(
                "200 OK",
                r#"[{"id":"200","channel_id":"100","content":"starter","author":{"id":"9"},"attachments":[],"reactions":[],"thread":{"id":"200"}}]"#,
            ),
            http_json(
                "200 OK",
                r#"[{"id":"201","channel_id":"200","content":"reply","author":{"id":"9"},"attachments":[],"reactions":[]},{"id":"200","channel_id":"200","content":"starter alias","author":{"id":"9"},"attachments":[],"reactions":[]}]"#,
            ),
            http_json(
                "200 OK",
                r#"[{"id":"301","channel_id":"300","content":"active child","author":{"id":"9"},"attachments":[],"reactions":[]}]"#,
            ),
        ];
        let (run_one_client, _, run_one_server) = scripted_client(run_one_responses).await;
        let first_added = run_backfill(
            &run_one_client,
            "secret",
            BackfillOptions::new("fixture", "10", "100", false),
            paths.clone(),
            "2026-07-21T00:00:00Z",
        )
        .await
        .unwrap();
        run_one_server.await.unwrap();

        let mut archive = Archive::open(paths.clone(), "2026-07-21T00:00:00Z").unwrap();
        let events = archive.read_committed().unwrap().events;
        let create_ids: Vec<_> = events
            .iter()
            .filter(|event| event.event_kind == EventKind::MessageCreate)
            .map(|event| event.source.message_id.as_str())
            .collect();
        let starter = events
            .iter()
            .find(|event| event.source.message_id == "200")
            .unwrap();
        assert_eq!(first_added, 3);
        assert_eq!(create_ids, ["200", "201", "301"]);
        assert_eq!(starter.source.thread_id.as_deref(), Some("200"));
        assert_eq!(
            starter.relations.thread_parent_channel_id.as_deref(),
            Some("100")
        );

        let mut stale = archive.load_checkpoint("10", "100").unwrap().unwrap().0;
        stale.streams.get_mut("300").unwrap().after_message_id = Some("300".to_owned());
        archive.save_checkpoint(&stale).unwrap();
        drop(archive);

        let run_two_responses = vec![
            http_json(
                "200 OK",
                r#"{"id":"100","guild_id":"10","parent_id":"50","type":0}"#,
            ),
            http_json(
                "200 OK",
                r#"{"threads":[{"id":"300","guild_id":"10","parent_id":"100","type":11},{"id":"400","guild_id":"10","parent_id":"100","type":11}]}"#,
            ),
            http_json(
                "200 OK",
                r#"{"threads":[{"id":"200","guild_id":"10","parent_id":"100","type":11}],"has_more":false}"#,
            ),
            http_json("200 OK", r#"{"threads":[],"has_more":false}"#),
            http_json(
                "200 OK",
                r#"{"threads":[{"id":"300","guild_id":"10","parent_id":"100","type":11},{"id":"400","guild_id":"10","parent_id":"100","type":11}]}"#,
            ),
            http_json("200 OK", "[]"),
            http_json("200 OK", "[]"),
            http_json("200 OK", "[]"),
            http_json(
                "200 OK",
                r#"[{"id":"401","channel_id":"400","content":"new child","author":{"id":"9"},"attachments":[],"reactions":[]}]"#,
            ),
        ];
        let (run_two_client, run_two_calls, run_two_server) =
            scripted_client(run_two_responses).await;
        let second_added = run_backfill(
            &run_two_client,
            "secret",
            BackfillOptions::new("fixture", "10", "100", false),
            paths.clone(),
            "2026-07-21T00:00:00Z",
        )
        .await
        .unwrap();
        run_two_server.await.unwrap();
        let calls = run_two_calls.lock().unwrap();
        assert_eq!(second_added, 1);
        assert!(calls[5].contains("/channels/100/messages?limit=100&after=200"));
        assert!(calls[6].contains("/channels/200/messages?limit=100&after=201"));
        assert!(calls[7].contains("/channels/300/messages?limit=100&after=300"));
        assert_eq!(calls[8], "GET /channels/400/messages?limit=100 HTTP/1.1");
        drop(calls);

        let archive = Archive::open(paths.clone(), "2026-07-21T00:00:00Z").unwrap();
        let checkpoint = archive.load_checkpoint("10", "100").unwrap().unwrap().0;
        assert_eq!(
            checkpoint.streams["300"].after_message_id.as_deref(),
            Some("301")
        );
        assert_eq!(
            checkpoint.streams["400"].after_message_id.as_deref(),
            Some("401")
        );
        assert_eq!(archive.read_committed().unwrap().events.len(), 4);
        drop(archive);

        let events_path = directory.join("fixture.ndjson");
        let checkpoint_path = directory.join("fixture.checkpoint.json");
        let events_before_noop = fs::read(events_path.as_std_path()).unwrap();
        let checkpoint_before_noop = fs::read(checkpoint_path.as_std_path()).unwrap();
        let mut run_three_responses = vec![
            http_json(
                "200 OK",
                r#"{"id":"100","guild_id":"10","parent_id":"50","type":0}"#,
            ),
            http_json(
                "200 OK",
                r#"{"threads":[{"id":"300","guild_id":"10","parent_id":"100","type":11},{"id":"400","guild_id":"10","parent_id":"100","type":11}]}"#,
            ),
            http_json(
                "200 OK",
                r#"{"threads":[{"id":"200","guild_id":"10","parent_id":"100","type":11}],"has_more":false}"#,
            ),
            http_json("200 OK", r#"{"threads":[],"has_more":false}"#),
            http_json(
                "200 OK",
                r#"{"threads":[{"id":"300","guild_id":"10","parent_id":"100","type":11},{"id":"400","guild_id":"10","parent_id":"100","type":11}]}"#,
            ),
        ];
        run_three_responses.extend((0..4).map(|_| http_json("200 OK", "[]")));
        let (run_three_client, _, run_three_server) = scripted_client(run_three_responses).await;
        let third_added = run_backfill(
            &run_three_client,
            "secret",
            BackfillOptions::new("fixture", "10", "100", false),
            paths,
            "2026-07-21T00:00:00Z",
        )
        .await
        .unwrap();
        run_three_server.await.unwrap();

        assert_eq!(third_added, 0);
        assert_eq!(
            fs::read(events_path.as_std_path()).unwrap(),
            events_before_noop
        );
        assert_eq!(
            fs::read(checkpoint_path.as_std_path()).unwrap(),
            checkpoint_before_noop
        );
    }

    #[tokio::test]
    async fn test_incremental_short_after_page_wrong_direction_fails_closed() {
        use crate::gaie::{
            Archive, ArchivePaths, BackfillOptions, BackfillRunError, Checkpoint, CorpusId,
            StreamCheckpoint, run_backfill,
        };
        use std::collections::BTreeMap;

        let temp = private_tempdir();
        let directory = Utf8PathBuf::from_path_buf(temp.path().to_path_buf()).unwrap();
        let corpus = CorpusId::parse("fixture").unwrap();
        let paths = ArchivePaths::new(directory, &corpus).unwrap();
        let mut archive = Archive::open(paths.clone(), "2026-07-21T00:00:00Z").unwrap();
        archive
            .save_checkpoint(&Checkpoint {
                version: 2,
                corpus_id: "fixture".to_owned(),
                guild_id: "10".to_owned(),
                parent_channel_id: "100".to_owned(),
                streams: BTreeMap::from([(
                    "100".to_owned(),
                    StreamCheckpoint {
                        after_message_id: Some("100".to_owned()),
                    },
                )]),
                updated_at: "2026-07-21T00:00:00Z".to_owned(),
            })
            .unwrap();
        drop(archive);

        let mut responses = empty_text_discovery();
        responses.push(http_json(
            "200 OK",
            r#"[{"id":"99","channel_id":"100","content":"wrong side","author":{"id":"9"},"attachments":[],"reactions":[]}]"#,
        ));
        let (client, calls, server) = scripted_client(responses).await;
        let error = run_backfill(
            &client,
            "secret",
            BackfillOptions::new("fixture", "10", "100", false),
            paths,
            "2026-07-21T00:00:00Z",
        )
        .await
        .unwrap_err();
        server.await.unwrap();

        assert!(matches!(error, BackfillRunError::InvalidMessage));
        assert!(calls.lock().unwrap()[5].contains("after=100"));
    }

    #[tokio::test]
    async fn test_fresh_backfill_short_before_page_wrong_direction_fails_closed() {
        use crate::gaie::{
            ArchivePaths, BackfillOptions, BackfillRunError, CorpusId, run_backfill,
        };

        let page = serde_json::to_string(
            &(101_u64..=200)
                .rev()
                .map(|id| {
                    serde_json::json!({
                        "id": id.to_string(),
                        "channel_id": "100",
                        "content": id.to_string(),
                        "author": {"id":"9"},
                        "attachments": [],
                        "reactions": []
                    })
                })
                .collect::<Vec<_>>(),
        )
        .unwrap();
        let temp = private_tempdir();
        let directory = Utf8PathBuf::from_path_buf(temp.path().to_path_buf()).unwrap();
        let corpus = CorpusId::parse("fixture").unwrap();
        let paths = ArchivePaths::new(directory, &corpus).unwrap();
        let mut responses = empty_text_discovery();
        responses.push(http_json("200 OK", &page));
        responses.push(http_json(
            "200 OK",
            r#"[{"id":"101","channel_id":"100","content":"repeated bound","author":{"id":"9"},"attachments":[],"reactions":[]}]"#,
        ));
        let (client, calls, server) = scripted_client(responses).await;
        let error = run_backfill(
            &client,
            "secret",
            BackfillOptions::new("fixture", "10", "100", false),
            paths,
            "2026-07-21T00:00:00Z",
        )
        .await
        .unwrap_err();
        server.await.unwrap();

        assert!(matches!(error, BackfillRunError::InvalidMessage));
        assert!(calls.lock().unwrap()[6].contains("before=101"));
    }

    #[tokio::test]
    async fn test_fresh_backfill_repeated_before_page_fails_closed() {
        use crate::gaie::{
            ArchivePaths, BackfillOptions, BackfillRunError, CorpusId, run_backfill,
        };

        let page = serde_json::to_string(
            &(101_u64..=200)
                .rev()
                .map(|id| {
                    serde_json::json!({
                        "id": id.to_string(),
                        "channel_id": "100",
                        "content": id.to_string(),
                        "author": {"id":"9"},
                        "attachments": [],
                        "reactions": []
                    })
                })
                .collect::<Vec<_>>(),
        )
        .unwrap();
        let temp = private_tempdir();
        let directory = Utf8PathBuf::from_path_buf(temp.path().to_path_buf()).unwrap();
        let corpus = CorpusId::parse("fixture").unwrap();
        let paths = ArchivePaths::new(directory, &corpus).unwrap();
        let mut responses = empty_text_discovery();
        responses.push(http_json("200 OK", &page));
        responses.push(http_json("200 OK", &page));
        let (client, calls, server) = scripted_client(responses).await;
        let error = run_backfill(
            &client,
            "secret",
            BackfillOptions::new("fixture", "10", "100", false),
            paths,
            "2026-07-21T00:00:00Z",
        )
        .await
        .unwrap_err();
        server.await.unwrap();

        assert!(matches!(error, BackfillRunError::InvalidMessage));
        assert!(calls.lock().unwrap()[6].contains("before=101"));
    }

    const RESUME_CREATED_AT: &str = "2026-07-21T00:00:00Z";

    /// Which messages `after` selects when more than a page is newer than it. Discord documents
    /// the order within a page but not this, so resumed runs must work with both.
    #[derive(Clone, Copy)]
    enum AfterSelection {
        Oldest,
        Newest,
    }

    /// Channel 100 as Discord serves it, one page of at most 100 messages per request.
    struct FakeChannel {
        after_selection: AfterSelection,
        message_ids: BTreeSet<u64>,
        /// Messages posted after each page is served, one batch per page.
        arrivals: VecDeque<RangeInclusive<u64>>,
        /// The page request, counted from one, that is refused.
        refused_page: Option<usize>,
        pages_requested: usize,
    }

    impl FakeChannel {
        fn new(after_selection: AfterSelection, message_ids: RangeInclusive<u64>) -> Self {
            Self {
                after_selection,
                message_ids: message_ids.collect(),
                arrivals: VecDeque::new(),
                refused_page: None,
                pages_requested: 0,
            }
        }

        fn respond(&mut self, request: &str) -> Vec<u8> {
            let target = request.split_whitespace().nth(1).unwrap();
            let url = reqwest::Url::parse(&format!("http://discord.invalid{target}")).unwrap();
            if !url.path().ends_with("/messages") {
                return http_json(
                    "200 OK",
                    r#"{"id":"100","guild_id":"10","parent_id":null,"type":0}"#,
                );
            }
            self.pages_requested += 1;
            if self.refused_page == Some(self.pages_requested) {
                return http_json("403 Forbidden", "{}");
            }
            let cursor = |name: &str| {
                url.query_pairs()
                    .find(|(key, _)| key == name)
                    .map(|(_, value)| value.parse::<u64>().unwrap())
            };
            let mut page: Vec<u64> = match (cursor("before"), cursor("after")) {
                (Some(_), Some(_)) => panic!("Discord accepts only one of before and after"),
                (Some(before), None) => self
                    .message_ids
                    .range(..before)
                    .rev()
                    .take(100)
                    .copied()
                    .collect(),
                (None, Some(after)) => {
                    let newer = self.message_ids.range(after + 1..);
                    match self.after_selection {
                        AfterSelection::Oldest => newer.take(100).copied().collect(),
                        AfterSelection::Newest => newer.rev().take(100).copied().collect(),
                    }
                }
                (None, None) => self.message_ids.iter().rev().take(100).copied().collect(),
            };
            page.sort_unstable_by(|left, right| right.cmp(left));
            if let Some(batch) = self.arrivals.pop_front() {
                self.message_ids.extend(batch);
            }
            let page: Vec<_> = page
                .into_iter()
                .map(|id| {
                    serde_json::json!({
                        "id": id.to_string(), "channel_id": "100", "content": id.to_string(),
                        "author": {"id": "9"}, "attachments": [], "reactions": []
                    })
                })
                .collect();
            http_json("200 OK", &serde_json::to_string(&page).unwrap())
        }

        async fn serve(mut self) -> DiscordArchiveClient {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            tokio::spawn(async move {
                loop {
                    let (mut stream, _) = listener.accept().await.unwrap();
                    let mut bytes = Vec::new();
                    let mut buffer = [0; 2048];
                    loop {
                        let read = stream.read(&mut buffer).await.unwrap();
                        bytes.extend_from_slice(&buffer[..read]);
                        if read == 0 || bytes.windows(4).any(|window| window == b"\r\n\r\n") {
                            break;
                        }
                    }
                    let response = self.respond(&String::from_utf8(bytes).unwrap());
                    stream.write_all(&response).await.unwrap();
                }
            });
            DiscordArchiveClient::with_base_url(
                reqwest::Url::parse(&format!("http://{address}/")).unwrap(),
            )
            .unwrap()
        }
    }

    /// An archive whose channel 100 was last read up to message 100.
    struct ResumedArchive {
        paths: ArchivePaths,
        _directory: tempfile::TempDir,
    }

    impl ResumedArchive {
        fn new() -> Self {
            let temp = private_tempdir();
            let directory = Utf8PathBuf::from_path_buf(temp.path().to_path_buf()).unwrap();
            let corpus = CorpusId::parse("fixture").unwrap();
            let paths = ArchivePaths::new(directory, &corpus).unwrap();
            let mut archive = Archive::open(paths.clone(), RESUME_CREATED_AT).unwrap();
            archive
                .save_checkpoint(&Checkpoint {
                    version: 2,
                    corpus_id: "fixture".to_owned(),
                    guild_id: "10".to_owned(),
                    parent_channel_id: "100".to_owned(),
                    streams: BTreeMap::from([(
                        "100".to_owned(),
                        StreamCheckpoint {
                            after_message_id: Some("100".to_owned()),
                        },
                    )]),
                    updated_at: RESUME_CREATED_AT.to_owned(),
                })
                .unwrap();
            Self {
                paths,
                _directory: temp,
            }
        }

        async fn run(&self, client: &DiscordArchiveClient) -> Result<usize, BackfillRunError> {
            run_backfill(
                client,
                "secret",
                BackfillOptions::new("fixture", "10", "100", true),
                self.paths.clone(),
                RESUME_CREATED_AT,
            )
            .await
        }

        /// The archived message ids in archive order, and the stream's cursor.
        fn contents(&self) -> (Vec<u64>, Option<String>) {
            let archive = Archive::open(self.paths.clone(), RESUME_CREATED_AT).unwrap();
            let ids = archive
                .read_committed()
                .unwrap()
                .events
                .iter()
                .filter(|event| event.event_kind == EventKind::MessageCreate)
                .map(|event| event.source.message_id.parse().unwrap())
                .collect();
            let checkpoint = archive.load_checkpoint("10", "100").unwrap().unwrap().0;
            (ids, checkpoint.streams["100"].after_message_id.clone())
        }
    }

    #[test_case(AfterSelection::Oldest; "after selects the oldest")]
    #[test_case(AfterSelection::Newest; "after selects the newest")]
    #[tokio::test]
    async fn test_resumed_run_archives_every_new_message_once_in_order(selection: AfterSelection) {
        let archive = ResumedArchive::new();
        let client = FakeChannel::new(selection, 1..=350).serve().await;

        assert_eq!(archive.run(&client).await.unwrap(), 250);
        let expected = ((101..=350).collect::<Vec<u64>>(), Some("350".to_owned()));
        assert_eq!(archive.contents(), expected);

        assert_eq!(archive.run(&client).await.unwrap(), 0);
        assert_eq!(archive.contents(), expected);
    }

    #[test_case(AfterSelection::Oldest; "after selects the oldest")]
    #[test_case(AfterSelection::Newest; "after selects the newest")]
    #[tokio::test]
    async fn test_resumed_run_archives_messages_that_arrive_between_pages(
        selection: AfterSelection,
    ) {
        let archive = ResumedArchive::new();
        let mut channel = FakeChannel::new(selection, 1..=250);
        channel.arrivals = VecDeque::from([251..=400, 401..=401]);
        let client = channel.serve().await;

        assert_eq!(archive.run(&client).await.unwrap(), 301);
        assert_eq!(
            archive.contents(),
            ((101..=401).collect(), Some("401".to_owned()))
        );
    }

    #[test_case(AfterSelection::Oldest; "after selects the oldest")]
    #[test_case(AfterSelection::Newest; "after selects the newest")]
    #[tokio::test]
    async fn test_resumed_run_refused_midway_keeps_the_cursor_and_the_next_run_recovers(
        selection: AfterSelection,
    ) {
        let archive = ResumedArchive::new();
        let mut channel = FakeChannel::new(selection, 1..=350);
        channel.refused_page = Some(3);
        let client = channel.serve().await;

        assert!(matches!(
            archive.run(&client).await.unwrap_err(),
            BackfillRunError::Discord(DiscordArchiveError::Status)
        ));
        assert_eq!(archive.contents(), (Vec::new(), Some("100".to_owned())));

        assert_eq!(archive.run(&client).await.unwrap(), 250);
        assert_eq!(
            archive.contents(),
            ((101..=350).collect(), Some("350".to_owned()))
        );
    }

    #[tokio::test]
    async fn test_resumed_run_fails_closed_when_after_makes_no_progress() {
        let archive = ResumedArchive::new();
        let repeated = r#"[{"id":"101","channel_id":"100","content":"repeated","author":{"id":"9"},"attachments":[],"reactions":[]}]"#;
        let (client, _, _server) = scripted_client(vec![
            http_json(
                "200 OK",
                r#"{"id":"100","guild_id":"10","parent_id":null,"type":0}"#,
            ),
            http_json("200 OK", repeated),
            http_json("200 OK", repeated),
        ])
        .await;

        assert!(matches!(
            archive.run(&client).await.unwrap_err(),
            BackfillRunError::InvalidMessage
        ));
        assert_eq!(archive.contents(), (Vec::new(), Some("100".to_owned())));
    }

    #[tokio::test]
    async fn test_run_backfill_repairs_stale_stream_cursor_from_durable_commit_when_remote_empty() {
        use crate::gaie::{
            Archive, ArchivePaths, BackfillOptions, Checkpoint, CorpusId, StreamCheckpoint,
            run_backfill,
        };
        use std::collections::BTreeMap;
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let temp = private_tempdir();
        let directory = Utf8PathBuf::from_path_buf(temp.path().to_path_buf()).unwrap();
        let corpus = CorpusId::parse("fixture").unwrap();
        let paths = ArchivePaths::new(directory, &corpus).unwrap();
        {
            let mut archive = Archive::open(paths.clone(), "2026-07-21T00:00:00Z").unwrap();
            let message = serde_json::json!({
                "id":"160", "channel_id":"100", "content":"already committed",
                "author":{"id":"9"}, "attachments":[], "reactions":[]
            });
            let batch = message_batch(
                &message,
                MessageContext {
                    corpus_id: "fixture",
                    guild_id: "10",
                    channel_id: "100",
                    thread_id: None,
                    thread_parent_channel_id: None,
                    observed_at: "2026-07-21T00:00:00Z",
                },
                1,
                &std::collections::HashMap::new(),
            )
            .unwrap();
            archive
                .append_batch(&batch, "160", "2026-07-21T00:00:00Z")
                .unwrap();
            archive
                .save_checkpoint(&Checkpoint {
                    version: 2,
                    corpus_id: "fixture".to_owned(),
                    guild_id: "10".to_owned(),
                    parent_channel_id: "100".to_owned(),
                    streams: BTreeMap::from([(
                        "100".to_owned(),
                        StreamCheckpoint {
                            after_message_id: Some("150".to_owned()),
                        },
                    )]),
                    updated_at: "2026-07-21T00:00:00Z".to_owned(),
                })
                .unwrap();
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let responses = vec![
            http_json(
                "200 OK",
                r#"{"id":"100","guild_id":"10","parent_id":null,"type":0}"#,
            ),
            http_json("200 OK", r#"{"threads":[]}"#),
            http_json("200 OK", r#"{"threads":[],"has_more":false}"#),
            http_json("200 OK", r#"{"threads":[],"has_more":false}"#),
            http_json("200 OK", r#"{"threads":[]}"#),
            http_json("200 OK", "[]"),
        ];
        let server = tokio::spawn(async move {
            for response in responses {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut request = [0; 2048];
                let _ = stream.read(&mut request).await.unwrap();
                stream.write_all(&response).await.unwrap();
            }
        });
        let client = DiscordArchiveClient::with_base_url(
            reqwest::Url::parse(&format!("http://{address}/")).unwrap(),
        )
        .unwrap();
        let added = run_backfill(
            &client,
            "secret",
            BackfillOptions::new("fixture", "10", "100", false),
            paths.clone(),
            "2026-07-21T00:00:00Z",
        )
        .await
        .unwrap();
        server.await.unwrap();
        let archive = Archive::open(paths, "2026-07-21T00:00:00Z").unwrap();
        let checkpoint = archive.load_checkpoint("10", "100").unwrap().unwrap().0;

        assert_eq!(added, 0);
        assert_eq!(archive.read_committed().unwrap().events.len(), 1);
        assert!(
            fs::read_dir(temp.path().join("origin-evidence"))
                .unwrap()
                .next()
                .is_none(),
            "terminal empty message pages must not create orphan evidence objects"
        );
        assert_eq!(
            checkpoint.streams["100"].after_message_id.as_deref(),
            Some("160")
        );
    }

    #[tokio::test]
    async fn test_attachment_budget_retry_skips_committed_prefix_before_recharging() {
        use crate::gaie::{
            Archive, ArchivePaths, BackfillOptions, BackfillRunError, CorpusId, EventKind,
            run_backfill,
        };

        let temp = private_tempdir();
        let directory = Utf8PathBuf::from_path_buf(temp.path().to_path_buf()).unwrap();
        let corpus = CorpusId::parse("fixture").unwrap();
        let paths = ArchivePaths::new(directory, &corpus).unwrap();
        let responses = |base: &reqwest::Url| {
            let first_url = base.join("attachments/first.txt").unwrap();
            let second_url = base.join("attachments/second.txt").unwrap();
            let page = serde_json::json!([
                {
                    "id":"102", "channel_id":"100", "content":"second",
                    "author":{"id":"9"}, "reactions":[],
                    "attachments":[{
                        "id":"202", "filename":"second.txt", "content_type":"text/plain",
                        "size":2, "url":second_url
                    }]
                },
                {
                    "id":"101", "channel_id":"100", "content":"first",
                    "author":{"id":"9"}, "reactions":[],
                    "attachments":[{
                        "id":"201", "filename":"first.txt", "content_type":"text/plain",
                        "size":2, "url":first_url
                    }]
                }
            ]);
            vec![
                http_json(
                    "200 OK",
                    r#"{"id":"100","guild_id":"10","parent_id":null,"type":0}"#,
                ),
                http_json("200 OK", &page.to_string()),
                b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\naa".to_vec(),
            ]
        };

        let (first_client, first_calls, first_server) = scripted_client_with_base(responses).await;
        let first_error = run_backfill(
            &first_client,
            "secret",
            BackfillOptions::new("fixture", "10", "100", true).with_attachment_limits(2, 2),
            paths.clone(),
            "2026-07-21T00:00:00Z",
        )
        .await
        .unwrap_err();
        first_server.await.unwrap();
        assert!(matches!(
            first_error,
            BackfillRunError::AttachmentDownloadBudgetExceeded {
                total: 4,
                maximum: 2
            }
        ));
        assert_eq!(
            first_calls
                .lock()
                .unwrap()
                .iter()
                .filter(|request| request.contains("/attachments/"))
                .count(),
            1
        );

        let (second_client, second_calls, second_server) =
            scripted_client_with_base(responses).await;
        let added = run_backfill(
            &second_client,
            "secret",
            BackfillOptions::new("fixture", "10", "100", true).with_attachment_limits(2, 2),
            paths.clone(),
            "2026-07-21T00:00:00Z",
        )
        .await
        .unwrap();
        second_server.await.unwrap();

        let archive = Archive::open(paths, "2026-07-21T00:00:00Z").unwrap();
        let committed = archive.read_committed().unwrap();
        let message_ids: Vec<_> = committed
            .events
            .iter()
            .filter(|event| matches!(event.event_kind, EventKind::MessageCreate))
            .map(|event| event.source.message_id.as_str())
            .collect();
        assert_eq!(added, 1);
        assert_eq!(message_ids, ["101", "102"]);
        assert_eq!(
            second_calls
                .lock()
                .unwrap()
                .iter()
                .filter(|request| request.contains("/attachments/"))
                .count(),
            1
        );
    }
}
