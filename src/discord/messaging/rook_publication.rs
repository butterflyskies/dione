//! A single Discord message POST for the durable Rook publication owner.

use super::{
    MessagingCtx, MessagingErrorKind, OutboundDraft, OutboundSurface, PreSendOptions, TargetError,
    TargetOperation, TargetPolicy, channel_coordinator, check_outbound, prepare_outbound,
    verify_message_target,
};
use crate::{
    contradictionary::DiaryRecord,
    coordination::{ClaimOutcome, ClaimProgress, Coordinator},
    core::{ConversationId, ConversationRef, MessageRef},
    discord::rook_context::{DiscordSlot, SlotMiss, message_id},
    no_rly::judge::Verdict,
    rook::{
        CanonicalPublication, DispatchOutcome, MentionPolicy, PreparedPublication,
        PublicationCapabilities, PublicationDispatch, PublicationProvider, PublicationReceipt,
        PublicationRejection, PublicationTarget, PublicationUncertainty,
    },
};
use futures_util::future::BoxFuture;
use serde::{Deserialize, Serialize};
use serenity::{
    http::{LightMethod, Request, Route},
    model::id::{ChannelId, MessageId},
};
use std::{num::NonZeroU64, sync::Arc, time::Duration};
use thiserror::Error;

const CODEC: &str = "discord.rook.text";
/// Version 2 carries `DiaryRecord`s as the diary writes them. Version 1 payloads are
/// never decoded: reopen turns an interrupted dispatch into an unknown outcome.
const CODEC_VERSION: u16 = 2;
const HTTP_TIMEOUT: Duration = Duration::from_secs(10);

const RESPONSE_LIMIT: usize = 65_536;

/// Whether `text` posts as one Discord message: nonempty and at most 2000
/// UTF-16 units.
fn fits_one_message(text: &str) -> bool {
    !text.is_empty() && text.encode_utf16().count() <= 2000
}

/// What a claim's outcome means for the send. `Ok(true)` leaves a claim to report
/// once the send ends; `Err` refuses the send.
async fn settle_claim(
    coordinator: &Coordinator,
    reference: &str,
    outcome: ClaimOutcome,
) -> Result<bool, PublicationRejection> {
    match outcome {
        ClaimOutcome::Unavailable {
            progress: ClaimProgress::WriteUncertain,
            ..
        } => {
            // The server may hold the claim for its whole lease. The refusal stays
            // uncertain either way, and `release` logs its own failure.
            coordinator.release(reference).await;
            Err(PublicationRejection::CoordinationUncertain)
        }
        ClaimOutcome::Proceed { .. } => Ok(true),
        ClaimOutcome::Unavailable { progress, .. } if coordinator.config().fail_open => {
            Ok(progress == ClaimProgress::Written)
        }
        ClaimOutcome::Unavailable {
            progress: ClaimProgress::Written,
            ..
        } => Err(if coordinator.release_checked(reference).await.is_ok() {
            PublicationRejection::Coordination
        } else {
            PublicationRejection::CoordinationUncertain
        }),
        ClaimOutcome::Wait { .. }
        | ClaimOutcome::Unavailable {
            progress: ClaimProgress::NotSent,
            ..
        } => Err(PublicationRejection::Coordination),
    }
}

/// Failure constructing the private single-attempt HTTP transport.
#[derive(Debug, Error)]
pub enum DiscordPublicationInitError {
    /// The configured module slot is invalid.
    #[error("invalid discord module slot")]
    InvalidSlot,
    /// The HTTP client could not be constructed.
    #[error("failed to construct publication http client")]
    Client(#[source] reqwest::Error),
}

/// Text publication using current Discord policy and one non-retrying POST.
///
/// The caller supplies current configuration for each preparation and final check.
/// Attachments, automatic follow-up messages, and celebrate reactions are unsupported.
/// Only the durable Rook owner should call this trusted provider boundary.
pub struct DiscordPublicationProvider {
    slot: DiscordSlot,
    context: Arc<dyn Fn() -> MessagingCtx + Send + Sync>,
    client: reqwest::Client,
    #[cfg(test)]
    proxy: Option<String>,
}

impl DiscordPublicationProvider {
    /// Bind a module slot and current-configuration factory without contacting Discord.
    pub fn new(
        slot: &str,
        context: Arc<dyn Fn() -> MessagingCtx + Send + Sync>,
    ) -> Result<Self, DiscordPublicationInitError> {
        let slot = DiscordSlot::bind(slot).ok_or(DiscordPublicationInitError::InvalidSlot)?;
        let client = reqwest::Client::builder()
            .use_rustls_tls()
            .retry(reqwest::retry::never())
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .connect_timeout(Duration::from_secs(3))
            .timeout(HTTP_TIMEOUT)
            .build()
            .map_err(DiscordPublicationInitError::Client)?;
        Ok(Self {
            slot,
            context,
            client,
            #[cfg(test)]
            proxy: None,
        })
    }

    fn coordinates(
        &self,
        request: &CanonicalPublication,
    ) -> Result<(ChannelId, Option<MessageId>), PublicationRejection> {
        let channel = self
            .slot
            .channel(request.target().room())
            .map_err(|miss| match miss {
                SlotMiss::OtherSource => PublicationRejection::Unsupported,
                SlotMiss::NotNumeric => PublicationRejection::InvalidTarget,
            })?;
        let reply = match request.target() {
            PublicationTarget::Room(_) => None,
            PublicationTarget::Reply(message) => {
                Some(message_id(message).ok_or(PublicationRejection::InvalidTarget)?)
            }
        };
        Ok((channel, reply))
    }

    async fn check(
        &self,
        ctx: &MessagingCtx,
        channel: ChannelId,
        reply: Option<MessageId>,
    ) -> Result<(), PublicationRejection> {
        check_outbound(ctx, channel)
            .await
            .map_err(|error| match error.kind {
                MessagingErrorKind::OutboundDenied(_) => PublicationRejection::AccessDenied,
                MessagingErrorKind::OutboundLookup { .. }
                | MessagingErrorKind::Observation(_)
                | MessagingErrorKind::Target(_)
                | MessagingErrorKind::Pipeline(_)
                | MessagingErrorKind::PipelineTask(_)
                | MessagingErrorKind::HooksNotRegistered
                | MessagingErrorKind::HookHalted { .. }
                | MessagingErrorKind::RedirectUnsupported(_)
                | MessagingErrorKind::ForumLookup { .. }
                | MessagingErrorKind::NotForum(_)
                | MessagingErrorKind::UnknownForumTag { .. }
                | MessagingErrorKind::TooManyForumTags(_)
                | MessagingErrorKind::CaptionlessHookOverrides
                | MessagingErrorKind::RawSentexLocators
                | MessagingErrorKind::LiteralNewline
                | MessagingErrorKind::SentexInsideQuoteOrFence
                | MessagingErrorKind::SentexRequiresSingleMessage
                | MessagingErrorKind::SentexCannotBeHeld
                | MessagingErrorKind::DmDisabled
                | MessagingErrorKind::CreateDm(_)
                | MessagingErrorKind::CoordinationUnavailable(_)
                | MessagingErrorKind::CoordinationBusy { .. }
                | MessagingErrorKind::Delivery(_)
                | MessagingErrorKind::EmptyRephrase
                | MessagingErrorKind::Handle(_)
                | MessagingErrorKind::Discord(_)
                | MessagingErrorKind::SendAttachment(_)
                | MessagingErrorKind::ReadFile(_)
                | MessagingErrorKind::FetchMessage(_)
                | MessagingErrorKind::CreateInbox(_)
                | MessagingErrorKind::ConflictingPagination
                | MessagingErrorKind::NoAttachments
                | MessagingErrorKind::RelativeFilePath
                | MessagingErrorKind::FileNotPermitted
                | MessagingErrorKind::ZeroEmojiId(_)
                | MessagingErrorKind::InvalidEmoji(_) => PublicationRejection::AccessUnavailable,
            })?;
        if let Some(reply) = reply {
            let own = ctx.state.read().await.own_authorship(reply);
            let mut policy = ctx.config.as_ref().clone();
            // Canary messages would escape this operation's one-message ledger.
            policy.phantom_canary_channel = None;
            verify_message_target(
                &ctx.ingress_ledger,
                &ctx.http,
                &policy,
                reply,
                channel,
                TargetOperation::ReplyTo,
                TargetPolicy::CanonicalReplyOrReact(own),
            )
            .await
            .map_err(|error| match error {
                TargetError::MessageLookup(_) | TargetError::GuildLookup(_) => {
                    PublicationRejection::AccessUnavailable
                }
                TargetError::IngressRequired
                | TargetError::CanonicalRequiresIngress
                | TargetError::CanonicalMismatch
                | TargetError::NotFound { .. }
                | TargetError::Queued { .. }
                | TargetError::Deleted { .. }
                | TargetError::ChannelMismatch { .. } => PublicationRejection::InvalidTarget,
            })?;
        }
        Ok(())
    }

    async fn prepare_text(
        &self,
        request: &CanonicalPublication,
    ) -> Result<PreparedPublication, PublicationRejection> {
        let (channel, reply) = self.coordinates(request)?;
        let ctx = (self.context)();
        self.check(&ctx, channel, reply).await?;
        let prepared = prepare_outbound(
            &ctx,
            OutboundDraft::channel(
                channel,
                request.text(),
                reply,
                PreSendOptions {
                    surface: OutboundSurface::Reply,
                    bypasses: &[],
                },
            ),
        )
        .await
        .map_err(|_| PublicationRejection::Policy)?;
        if prepared.channel_id() != Some(channel) || prepared.reply_to != reply {
            return Err(PublicationRejection::InvalidTarget);
        }
        if !fits_one_message(&prepared.text) {
            return Err(PublicationRejection::TooLarge);
        }
        if let Some(judge) = &ctx.config.contradictionary
            && let Verdict::Bounce(reason) = judge.judge(&prepared.text)
        {
            ctx.consent()
                .record(vec![DiaryRecord::held_now(
                    &reason.to_string(),
                    &prepared.text,
                )])
                .await;
            return Err(PublicationRejection::Policy);
        }
        let consent = ctx.consent();
        let pending = match &prepared.auto {
            Some(auto) => consent.rewrite_records(&auto.rewrites, &auto.written, &prepared.text),
            None => Vec::new(),
        };
        let records = consent.owed(&pending, &prepared.text);
        let wire = WireMessage::new(channel, reply, prepared.text, request.mentions())?;
        let payload = serde_json::to_vec(&PreparedText {
            generation: ctx.config.generation(),
            wire,
            diary: records,
        })
        .map_err(|_| PublicationRejection::InvalidPreparation)?;
        PreparedPublication::new(request.clone(), CODEC.into(), CODEC_VERSION, payload)
            .map_err(|_| PublicationRejection::InvalidPreparation)
    }

    async fn dispatch_text(&self, prepared: &PreparedPublication) -> PublicationDispatch {
        let not_sent = |reason| PublicationDispatch::new(DispatchOutcome::NotSent(reason));
        let invalid = || not_sent(PublicationRejection::InvalidPreparation);
        if prepared.codec() != CODEC || prepared.version() != CODEC_VERSION {
            return invalid();
        }
        let mut decoder = serde_json::Deserializer::from_slice(prepared.payload());
        let Ok(payload) = serde_path_to_error::deserialize::<_, PreparedText>(&mut decoder) else {
            return invalid();
        };
        if decoder.end().is_err() {
            return invalid();
        }
        let Ok((channel, reply)) = self.coordinates(prepared.request()) else {
            return invalid();
        };
        let Ok(expected) = WireMessage::new(
            channel,
            reply,
            payload.wire.content.clone(),
            prepared.request().mentions(),
        ) else {
            return invalid();
        };
        if payload.wire != expected || !fits_one_message(&payload.wire.content) {
            return invalid();
        }
        let Ok(body) = serde_json::to_vec(&payload.wire) else {
            return invalid();
        };
        let ctx = (self.context)();
        if ctx.config.generation() != payload.generation {
            return not_sent(PublicationRejection::AuthorityChanged);
        }
        if let Err(reason) = self.check(&ctx, channel, reply).await {
            return not_sent(reason);
        }
        if let Some(judge) = &ctx.config.contradictionary
            && matches!(judge.judge(&payload.wire.content), Verdict::Bounce(_))
        {
            return not_sent(PublicationRejection::Policy);
        }
        let coordinator = match reply {
            Some(_) => channel_coordinator(&ctx, channel)
                .await
                .map(|(_, coordinator)| {
                    let mut config = coordinator.config().clone();
                    config.connect_timeout_ms = config.connect_timeout_ms.min(1000);
                    Coordinator::shared(config, coordinator.bot_id())
                }),
            None => None,
        };
        let reference = reply.map(|id| id.get().to_string());
        let mut claimed = false;
        if let (Some(coordinator), Some(reference)) = (&coordinator, reference.as_deref()) {
            let outcome = coordinator
                .claim_without_waiter(&channel.get().to_string(), reference)
                .await;
            claimed = match settle_claim(coordinator, reference, outcome).await {
                Ok(claimed) => claimed,
                Err(reason) => return not_sent(reason),
            };
        }
        let current = (self.context)();
        let mut final_check = if current.config.generation() != payload.generation {
            Err(PublicationRejection::AuthorityChanged)
        } else {
            self.check(&current, channel, reply).await
        };
        if (self.context)().config.generation() != payload.generation {
            final_check = Err(PublicationRejection::AuthorityChanged);
        }
        if let Err(reason) = final_check {
            if claimed
                && let (Some(coordinator), Some(reference)) = (&coordinator, reference.as_deref())
                && coordinator.release_checked(reference).await.is_err()
            {
                return not_sent(PublicationRejection::CoordinationUncertain);
            }
            return not_sent(reason);
        }
        tracing::debug!(channel = %channel, "dispatching single rook message");
        let outcome = post_once(
            &self.client,
            current.http.token(),
            self.test_proxy(),
            channel,
            body,
        )
        .await;
        match outcome {
            Ok(id) => {
                let room = ConversationRef::new(
                    self.slot.source().clone(),
                    ConversationId::numeric(channel.into()),
                );
                let receipt = PublicationReceipt {
                    message: MessageRef::new(room, crate::core::MessageId::numeric(id)),
                };
                PublicationDispatch::with_after_commit(
                    DispatchOutcome::Published(receipt),
                    Box::pin(async move {
                        current.state.write().await.note_sent(id.get());
                        if claimed
                            && let (Some(coordinator), Some(reference)) =
                                (&coordinator, reference.as_deref())
                        {
                            coordinator.done(reference, &id.get().to_string()).await;
                        }
                        current.consent().record(payload.diary).await;
                    }),
                )
            }
            Err(refused @ DispatchOutcome::Refused(_)) => PublicationDispatch::with_after_commit(
                refused,
                Box::pin(async move {
                    if claimed
                        && let (Some(coordinator), Some(reference)) =
                            (&coordinator, reference.as_deref())
                        && coordinator.release_checked(reference).await.is_err()
                    {
                        tracing::warn!(channel = %channel, reference, "rook refused message left coordinator cleanup unresolved");
                    }
                }),
            ),
            Err(DispatchOutcome::NotSent(reason)) => {
                if claimed
                    && let (Some(coordinator), Some(reference)) =
                        (&coordinator, reference.as_deref())
                    && coordinator.release_checked(reference).await.is_err()
                {
                    return not_sent(PublicationRejection::CoordinationUncertain);
                }
                not_sent(reason)
            }
            Err(unknown) => PublicationDispatch::new(unknown),
        }
    }

    fn test_proxy(&self) -> Option<&str> {
        #[cfg(test)]
        {
            self.proxy.as_deref()
        }
        #[cfg(not(test))]
        {
            None
        }
    }
}

impl PublicationProvider for DiscordPublicationProvider {
    fn capabilities(&self) -> PublicationCapabilities {
        PublicationCapabilities {
            text: true,
            max_text_bytes: 32_768,
            attachments: false,
        }
    }
    fn prepare<'a>(
        &'a self,
        request: &'a CanonicalPublication,
    ) -> BoxFuture<'a, Result<PreparedPublication, PublicationRejection>> {
        Box::pin(self.prepare_text(request))
    }
    fn dispatch<'a>(
        &'a self,
        prepared: &'a PreparedPublication,
    ) -> BoxFuture<'a, PublicationDispatch> {
        Box::pin(self.dispatch_text(prepared))
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PreparedText {
    generation: u64,
    wire: WireMessage,
    diary: Vec<DiaryRecord>,
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct WireMessage {
    content: String,
    allowed_mentions: AllowedMentions,
    #[serde(skip_serializing_if = "Option::is_none")]
    message_reference: Option<ReplyReference>,
}
#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct AllowedMentions {
    parse: Vec<String>,
    users: Vec<String>,
    roles: Vec<String>,
    replied_user: bool,
}
#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct ReplyReference {
    message_id: String,
    channel_id: String,
    fail_if_not_exists: bool,
}
impl WireMessage {
    fn new(
        channel: ChannelId,
        reply: Option<MessageId>,
        content: String,
        mentions: &MentionPolicy,
    ) -> Result<Self, PublicationRejection> {
        let (users, replied_user) = match mentions {
            MentionPolicy::SuppressAll => (Vec::new(), false),
            MentionPolicy::ExplicitUsers {
                users,
                reply_author,
            } => (
                users
                    .iter()
                    .map(|actor| {
                        actor
                            .local()
                            .as_numeric()
                            .map(|id| id.get().to_string())
                            .ok_or(PublicationRejection::Unsupported)
                    })
                    .collect::<Result<Vec<_>, _>>()?,
                *reply_author,
            ),
        };
        Ok(Self {
            content,
            allowed_mentions: AllowedMentions {
                parse: Vec::new(),
                users,
                roles: Vec::new(),
                replied_user,
            },
            message_reference: reply.map(|id| ReplyReference {
                message_id: id.get().to_string(),
                channel_id: channel.get().to_string(),
                fail_if_not_exists: true,
            }),
        })
    }
}

#[derive(Deserialize)]
struct NativeReceipt {
    id: String,
    channel_id: String,
}
/// Posts once. `Ok` is the created message id; `Err` is never `Published`.
async fn post_once(
    client: &reqwest::Client,
    token: &str,
    proxy: Option<&str>,
    channel: ChannelId,
    body: Vec<u8>,
) -> Result<NonZeroU64, DispatchOutcome> {
    use DispatchOutcome::{NotSent, Refused, Unknown};
    let request = Request::new(
        Route::ChannelMessages {
            channel_id: channel,
        },
        LightMethod::Post,
    )
    .body(Some(body));
    let request = match request.build(client, token, proxy) {
        Ok(builder) => builder,
        Err(_) => return Err(NotSent(PublicationRejection::InvalidPreparation)),
    };
    let request = match request.build() {
        Ok(request) => request,
        Err(_) => return Err(NotSent(PublicationRejection::InvalidPreparation)),
    };
    let mut response = match client.execute(request).await {
        Ok(response) => response,
        Err(_) => return Err(Unknown(PublicationUncertainty::Transport)),
    };
    if !response.status().is_success() {
        return if matches!(
            response.status().as_u16(),
            400 | 401 | 403 | 404 | 405 | 413 | 429
        ) {
            Err(Refused(PublicationRejection::ProviderRefused))
        } else {
            Err(Unknown(PublicationUncertainty::Transport))
        };
    }
    let mut bytes = Vec::new();
    loop {
        match response.chunk().await {
            Ok(Some(chunk)) if bytes.len().saturating_add(chunk.len()) <= RESPONSE_LIMIT => {
                bytes.extend_from_slice(&chunk)
            }
            Ok(Some(_)) => return Err(Unknown(PublicationUncertainty::InvalidReceipt)),
            Ok(None) => break,
            Err(_) => return Err(Unknown(PublicationUncertainty::Transport)),
        }
    }
    let mut decoder = serde_json::Deserializer::from_slice(&bytes);
    let Ok(receipt) = serde_path_to_error::deserialize::<_, NativeReceipt>(&mut decoder) else {
        return Err(Unknown(PublicationUncertainty::InvalidReceipt));
    };
    if decoder.end().is_err() || receipt.channel_id != channel.get().to_string() {
        return Err(Unknown(PublicationUncertainty::InvalidReceipt));
    }
    match receipt.id.parse::<NonZeroU64>() {
        Ok(id) if id.get().to_string() == receipt.id => Ok(id),
        _ => Err(Unknown(PublicationUncertainty::InvalidReceipt)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        config::{ChannelConfig, Config, LoadedConfig, ReplyToMode},
        ingress_ledger::IngressLedger,
        no_rly::consent::ConsentGate,
    };
    use serde_json::{Value, json};
    use serenity::http::Http;
    use std::sync::Mutex;
    use tokio::{
        io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
        net::TcpListener,
    };

    struct Fixture {
        provider: DiscordPublicationProvider,
        config: Arc<Mutex<LoadedConfig>>,
        requests: Arc<Mutex<Vec<Value>>>,
        state: crate::state::State,
        server: tokio::task::JoinHandle<()>,
        _directory: tempfile::TempDir,
    }
    impl Drop for Fixture {
        fn drop(&mut self) {
            self.server.abort();
        }
    }
    impl Fixture {
        async fn new(
            status: &'static str,
            headers: &'static str,
            response: impl Into<String>,
        ) -> Self {
            let response = response.into();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let requests = Arc::new(Mutex::new(Vec::new()));
            let seen = requests.clone();
            let server = tokio::spawn(async move {
                loop {
                    let (socket, _) = listener.accept().await.unwrap();
                    let mut reader = BufReader::new(socket);
                    let mut request = String::new();
                    reader.read_line(&mut request).await.unwrap();
                    let mut length = 0;
                    loop {
                        let mut header = String::new();
                        reader.read_line(&mut header).await.unwrap();
                        if header == "\r\n" {
                            break;
                        }
                        if let Some(value) =
                            header.to_ascii_lowercase().strip_prefix("content-length:")
                        {
                            length = value.trim().parse::<usize>().unwrap();
                        }
                    }
                    let mut body = vec![0; length];
                    reader.read_exact(&mut body).await.unwrap();
                    seen.lock().unwrap().push(json!({"request":request, "body":serde_json::from_slice::<Value>(&body).unwrap()}));
                    if status == "drop" {
                        continue;
                    }
                    let reply = format!(
                        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n{headers}\r\n{response}",
                        response.len()
                    );
                    let _ = reader.get_mut().write_all(reply.as_bytes()).await;
                }
            });
            let mut raw = Config::default();
            raw.channels.push(ChannelConfig {
                id: "10".into(),
                ..Default::default()
            });
            raw.delivery.reply_to_mode = ReplyToMode::Off;
            let config = Arc::new(Mutex::new(LoadedConfig::from_raw(raw)));
            let current = config.clone();
            let state = crate::state::new_state();
            let shared_state = state.clone();
            let directory = tempfile::TempDir::new().unwrap();
            let path = camino::Utf8PathBuf::from_path_buf(directory.path().to_path_buf()).unwrap();
            let ledger = Arc::new(IngressLedger::new());
            ledger.note_admitted(
                MessageId::new(30),
                ChannelId::new(10),
                serenity::model::id::UserId::new(20),
                "event",
            );
            let consent = Arc::new(ConsentGate::new(&path));
            let http = Arc::new(Http::new("fixture"));
            let mut provider = DiscordPublicationProvider::new(
                "primary",
                Arc::new(move || {
                    MessagingCtx::new(
                        http.clone(),
                        shared_state.clone(),
                        Arc::new(current.lock().unwrap().clone()),
                        path.clone(),
                        consent.clone(),
                        ledger.clone(),
                    )
                }),
            )
            .unwrap();
            provider.proxy = Some(format!("http://{address}"));
            Self {
                provider,
                config,
                requests,
                state,
                server,
                _directory: directory,
            }
        }
        fn request(&self, text: &str) -> CanonicalPublication {
            let message = MessageRef::new(
                ConversationRef::new(
                    self.provider.slot.source().clone(),
                    ConversationId::numeric(NonZeroU64::new(10).unwrap()),
                ),
                crate::core::MessageId::numeric(NonZeroU64::new(30).unwrap()),
            );
            serde_json::from_value(json!({"version":1, "event":{"message":message,"occurrence":{"kind":"created"}},"target":{"kind":"reply","target":message}, "text":text, "mentions":{"kind":"suppress_all"}})).unwrap()
        }
        async fn send(&self) -> DispatchOutcome {
            let prepared = self
                .provider
                .prepare(&self.request("hello <@20> @everyone <@&40>"))
                .await
                .unwrap();
            self.dispatch(&prepared).await
        }
        async fn dispatch(&self, prepared: &PreparedPublication) -> DispatchOutcome {
            let (outcome, completion) = self.provider.dispatch(prepared).await.into_parts();
            if let Some(completion) = completion {
                completion.await;
            }
            outcome
        }
    }

    #[tokio::test]
    async fn exact_reply_suppresses_mentions_even_when_legacy_reply_mode_is_off() {
        let fixture = Fixture::new("200 OK", "", r#"{"id":"31","channel_id":"10"}"#).await;
        let DispatchOutcome::Published(receipt) = fixture.send().await else {
            panic!("published receipt")
        };
        assert_eq!(receipt.message.local().as_numeric().unwrap().get(), 31);
        assert!(fixture.state.read().await.is_own_send(31));
        let requests = fixture.requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert!(
            requests[0]["request"]
                .as_str()
                .unwrap()
                .starts_with("POST ")
        );
        assert_eq!(
            requests[0]["body"]["message_reference"],
            json!({"channel_id":"10","message_id":"30","fail_if_not_exists":true})
        );
        assert_eq!(
            requests[0]["body"]["allowed_mentions"],
            json!({"parse":[],"users":[],"roles":[],"replied_user":false})
        );
    }

    #[tokio::test]
    async fn rate_headers_and_redirects_never_repeat_the_post() {
        for (status, headers, refused) in [
            (
                "429 Too Many Requests",
                "X-RateLimit-Remaining: invalid\r\nRetry-After: 0\r\n",
                true,
            ),
            ("403 Forbidden", "", true),
            (
                "302 Found",
                "Location: https://example.invalid/retry\r\n",
                false,
            ),
            ("503 Service Unavailable", "", false),
        ] {
            let fixture = Fixture::new(
                status,
                headers,
                r#"{"code":50001,"message":"fixture refusal"}"#,
            )
            .await;
            let outcome = fixture.send().await;
            assert_eq!(matches!(outcome, DispatchOutcome::Refused(_)), refused);
            if !refused {
                assert!(matches!(outcome, DispatchOutcome::Unknown(_)));
            }
            assert_eq!(fixture.requests.lock().unwrap().len(), 1);
        }
        let fixture = Fixture::new(
            "200 OK",
            "X-RateLimit-Remaining: invalid\r\n",
            r#"{"id":"31","channel_id":"10"}"#,
        )
        .await;
        assert!(matches!(
            fixture.send().await,
            DispatchOutcome::Published(_)
        ));
        assert_eq!(fixture.requests.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn lost_or_malformed_success_is_unknown_without_another_post() {
        for (status, body) in [
            ("drop", ""),
            ("200 OK", "not json"),
            ("200 OK", r#"{"id":"31","channel_id":"11"}"#),
            ("200 OK", r#"{"id":"0","channel_id":"10"}"#),
        ] {
            let fixture = Fixture::new(status, "", body).await;
            assert!(matches!(fixture.send().await, DispatchOutcome::Unknown(_)));
            assert_eq!(fixture.requests.lock().unwrap().len(), 1);
        }
    }

    #[tokio::test]
    async fn changed_native_policy_and_oversized_text_never_post() {
        let fixture = Fixture::new("200 OK", "", r#"{"id":"31","channel_id":"10"}"#).await;
        let prepared = fixture
            .provider
            .prepare(&fixture.request("hello"))
            .await
            .unwrap();
        *fixture.config.lock().unwrap() = LoadedConfig::from_raw(Config::default());
        assert!(matches!(
            fixture.dispatch(&prepared).await,
            DispatchOutcome::NotSent(PublicationRejection::AuthorityChanged)
        ));
        assert!(fixture.requests.lock().unwrap().is_empty());
        let fixture = Fixture::new("200 OK", "", r#"{"id":"31","channel_id":"10"}"#).await;
        assert_eq!(
            fixture
                .provider
                .prepare(&fixture.request(&"x".repeat(2001)))
                .await
                .unwrap_err(),
            PublicationRejection::TooLarge
        );
        assert!(fixture.requests.lock().unwrap().is_empty());
        assert!(matches!(
            fixture.send().await,
            DispatchOutcome::Published(_)
        ));
    }

    #[test]
    fn prepared_payload_round_trips_diary_records_with_and_without_auto_fields() {
        let rewrite = crate::contradictionary::AutoRewrite {
            pattern: "utilize".into(),
            matched: "utilize".into(),
            replacement: "use".into(),
        };
        let diary = vec![
            DiaryRecord::held_now("blocked", "a blocked draft"),
            DiaryRecord::auto_now(&rewrite, "we utilize it", "we use it"),
        ];
        let payload = PreparedText {
            generation: 7,
            wire: WireMessage::new(
                ChannelId::new(10),
                None,
                "we use it".into(),
                &MentionPolicy::SuppressAll,
            )
            .unwrap(),
            diary: diary.clone(),
        };
        let bytes = serde_json::to_vec(&payload).unwrap();
        let decoded: PreparedText = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(decoded.diary, diary);
        let mut value: Value = serde_json::from_slice(&bytes).unwrap();
        value["diary"][0]["unexpected"] = json!(true);
        assert!(serde_json::from_value::<PreparedText>(value).is_err());
    }

    mod policy_tests {
        use super::{Fixture, *};
        use crate::{
            contradictionary::{Action, Entry, MatchMode},
            pre_send::{
                AuditTrail, ConstructFeedback, HookContext, HookDecision, HookName, HookOutput,
                PipelineMode, PreSendHook, PreSendPipeline,
            },
        };
        use serde_json::json;

        struct DecisionHook(HookDecision);
        impl PreSendHook for DecisionHook {
            fn name(&self) -> HookName {
                HookName::parse("rook-fixture").unwrap()
            }
            fn execute(&self, _: &HookContext) -> HookOutput {
                HookOutput::new(
                    self.0.clone(),
                    ConstructFeedback::default(),
                    AuditTrail::default(),
                )
            }
        }

        #[tokio::test]
        async fn configured_hook_halt_and_redirect_never_escape_the_publication_slot() {
            for decision in [
                HookDecision::Halt {
                    reason: "fixture halt".into(),
                },
                HookDecision::Redirect {
                    channel_id: ChannelId::new(11),
                },
            ] {
                let mut fixture =
                    Fixture::new("200 OK", "", r#"{"id":"31","channel_id":"10"}"#).await;
                let original = fixture.provider.context.clone();
                let pipeline = Arc::new(
                    PreSendPipeline::new(vec![Box::new(DecisionHook(decision))])
                        .unwrap()
                        .with_mode(PipelineMode::Enforce),
                );
                fixture.provider.context =
                    Arc::new(move || original().with_pre_send_pipeline(pipeline.clone()));
                // The redirect target is known not to be a thread.
                fixture.state.write().await.record_thread_parent(11, None);
                assert!(
                    fixture
                        .provider
                        .prepare(&fixture.request("hello"))
                        .await
                        .is_err()
                );
                assert!(fixture.requests.lock().unwrap().is_empty());
            }
        }

        #[tokio::test]
        async fn rewrites_are_persisted_and_blocked_content_creates_no_held_handle() {
            let fixture = Fixture::new("200 OK", "", r#"{"id":"31","channel_id":"10"}"#).await;
            let mut raw = fixture.config.lock().unwrap().raw.clone();
            raw.contradictionary.enabled = true;
            raw.contradictionary.entries = vec![
                Entry {
                    pattern: "utilize".into(),
                    action: Action::Auto,
                    match_mode: MatchMode::Word,
                    replace: Some("use".into()),
                    reason: None,
                },
                Entry {
                    pattern: "blocked".into(),
                    action: Action::Block,
                    match_mode: MatchMode::Word,
                    replace: None,
                    reason: Some("fixture".into()),
                },
            ];
            *fixture.config.lock().unwrap() = crate::config::LoadedConfig::from_raw(raw);
            assert_eq!(
                fixture
                    .provider
                    .prepare(&fixture.request("blocked"))
                    .await
                    .unwrap_err(),
                PublicationRejection::Policy
            );
            assert_eq!((fixture.provider.context)().no_rly.pending().await, 0);
            assert!(fixture.requests.lock().unwrap().is_empty());
            let prepared = fixture
                .provider
                .prepare(&fixture.request("we utilize it"))
                .await
                .unwrap();
            assert_eq!(prepared.request().text(), "we utilize it");
            let payload: PreparedText = serde_json::from_slice(prepared.payload()).unwrap();
            assert_eq!(payload.wire.content, "we use it");
            assert!(!payload.diary.is_empty());
            assert!(matches!(
                fixture.dispatch(&prepared).await,
                DispatchOutcome::Published(_)
            ));
            assert_eq!(
                fixture.requests.lock().unwrap()[0]["body"]["content"],
                "we use it"
            );
        }

        #[tokio::test]
        async fn deliberate_mentions_and_room_publication_are_separate_controls() {
            let fixture = Fixture::new("200 OK", "", r#"{"id":"31","channel_id":"10"}"#).await;
            let request = fixture.request("hello <@20>");
            let mut value = serde_json::to_value(&request).unwrap();
            value["mentions"] = json!({"kind":"explicit_users", "users":[{"source":{"provider":"discord","slot":"primary"},"local":{"kind":"numeric","value":20}}],"reply_author":true});
            let request: CanonicalPublication = serde_json::from_value(value).unwrap();
            let prepared = fixture.provider.prepare(&request).await.unwrap();
            assert!(matches!(
                fixture.dispatch(&prepared).await,
                DispatchOutcome::Published(_)
            ));
            assert_eq!(
                fixture.requests.lock().unwrap()[0]["body"]["allowed_mentions"],
                json!({"parse":[],"users":["20"],"roles":[],"replied_user":true})
            );
            let mut value = serde_json::to_value(fixture.request("room message")).unwrap();
            value["target"] = json!({"kind":"room", "target":request.target().room()});
            let request = serde_json::from_value(value).unwrap();
            let prepared = fixture.provider.prepare(&request).await.unwrap();
            assert!(matches!(
                fixture.dispatch(&prepared).await,
                DispatchOutcome::Published(_)
            ));
            assert!(
                fixture.requests.lock().unwrap()[1]["body"]
                    .get("message_reference")
                    .is_none()
            );
        }
    }

    mod coordination_tests {
        use super::*;
        use crate::coordination::CoordinationConfig;
        use serenity::model::id::UserId;

        #[derive(Clone, Copy)]
        enum ClaimReply {
            Proceed,
            Malformed,
            Delayed,
        }
        struct CoordinatorFixture {
            address: String,
            messages: Arc<Mutex<Vec<String>>>,
            server: tokio::task::JoinHandle<()>,
        }
        impl Drop for CoordinatorFixture {
            fn drop(&mut self) {
                self.server.abort();
            }
        }
        impl CoordinatorFixture {
            async fn new(claim: ClaimReply, cleanup_ok: bool) -> Self {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let address = listener.local_addr().unwrap().to_string();
                let messages = Arc::new(Mutex::new(Vec::new()));
                let log = messages.clone();
                let server = tokio::spawn(async move {
                    loop {
                        let (socket, _) = listener.accept().await.unwrap();
                        let mut reader = BufReader::new(socket);
                        loop {
                            let mut line = String::new();
                            if reader.read_line(&mut line).await.unwrap_or(0) == 0 {
                                break;
                            }
                            let request: Value = serde_json::from_str(&line).unwrap();
                            let method = request["msg"].as_str().unwrap();
                            log.lock().unwrap().push(method.to_owned());
                            let response = match method {
                                "hello" => {
                                    if matches!(claim, ClaimReply::Delayed) {
                                        tokio::time::sleep(Duration::from_millis(1500)).await;
                                    }
                                    json!({"ok":true})
                                }
                                "claim" => match claim {
                                    ClaimReply::Malformed => json!({"malformed":true}),
                                    ClaimReply::Proceed => {
                                        json!({"status":"proceed","lease_ms":10_000})
                                    }
                                    ClaimReply::Delayed => {
                                        tokio::time::sleep(Duration::from_millis(1600)).await;
                                        json!({"status":"proceed","lease_ms":10_000})
                                    }
                                },
                                "done" | "release" => json!({"ok":cleanup_ok}),
                                _ => panic!("unexpected method"),
                            };
                            if reader
                                .get_mut()
                                .write_all(format!("{response}\n").as_bytes())
                                .await
                                .is_err()
                            {
                                break;
                            }
                        }
                    }
                });
                Self {
                    address,
                    messages,
                    server,
                }
            }
            fn configure(&self, fixture: &Fixture, fail_open: bool) {
                let mut raw = fixture.config.lock().unwrap().raw.clone();
                raw.channels[0].coordinate = Some("rook-coordinator".into());
                raw.pre_send.author_id = Some(UserId::new(50));
                raw.coordination.insert(
                    "rook-coordinator".into(),
                    CoordinationConfig {
                        addr: self.address.clone(),
                        lease_ms: 10_000,
                        connect_timeout_ms: 1000,
                        fail_open,
                    },
                );
                *fixture.config.lock().unwrap() = LoadedConfig::from_raw(raw);
            }
            fn count(&self, method: &str) -> usize {
                self.messages
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|name| name.as_str() == method)
                    .count()
            }
        }

        #[tokio::test]
        async fn fail_closed_completed_claim_write_requires_acknowledged_release() {
            for cleanup_ok in [true, false] {
                let coordinator = CoordinatorFixture::new(ClaimReply::Malformed, cleanup_ok).await;
                let fixture = Fixture::new("200 OK", "", r#"{"id":"31","channel_id":"10"}"#).await;
                coordinator.configure(&fixture, false);
                let expected = if cleanup_ok {
                    PublicationRejection::Coordination
                } else {
                    PublicationRejection::CoordinationUncertain
                };
                assert!(
                    matches!(fixture.send().await, DispatchOutcome::NotSent(reason) if reason == expected)
                );
                assert_eq!(coordinator.count("claim"), 1);
                assert_eq!(coordinator.count("release"), 1);
                assert_eq!(coordinator.count("done"), 0);
                assert!(fixture.requests.lock().unwrap().is_empty());
            }
        }

        /// The write may have reached the server, which would hold the claim for
        /// its whole lease. A real socket won't time out on a line this short, so
        /// the outcome is built here.
        #[tokio::test]
        async fn uncertain_claim_write_is_released_and_stays_uncertain() {
            for (cleanup_ok, fail_open) in [(true, false), (false, false), (true, true)] {
                let server = CoordinatorFixture::new(ClaimReply::Proceed, cleanup_ok).await;
                let coordinator = Coordinator::shared(
                    CoordinationConfig {
                        addr: server.address.clone(),
                        lease_ms: 10_000,
                        connect_timeout_ms: 1000,
                        fail_open,
                    },
                    Some("50".to_owned()),
                );
                let outcome = ClaimOutcome::Unavailable {
                    reason: "claim write timed out".to_owned(),
                    progress: ClaimProgress::WriteUncertain,
                };
                assert_eq!(
                    settle_claim(&coordinator, "30", outcome).await,
                    Err(PublicationRejection::CoordinationUncertain)
                );
                assert_eq!(server.count("release"), 1);
                assert_eq!(server.count("done"), 0);
            }
        }

        #[tokio::test]
        async fn fail_open_unanswered_claim_publishes_once_and_reports_done() {
            let coordinator = CoordinatorFixture::new(ClaimReply::Malformed, true).await;
            let fixture = Fixture::new("200 OK", "", r#"{"id":"31","channel_id":"10"}"#).await;
            coordinator.configure(&fixture, true);
            assert!(matches!(
                fixture.send().await,
                DispatchOutcome::Published(_)
            ));
            assert_eq!(coordinator.count("claim"), 1);
            assert_eq!(coordinator.count("done"), 1);
            assert_eq!(coordinator.count("release"), 0);
            assert_eq!(fixture.requests.lock().unwrap().len(), 1);
        }

        #[tokio::test]
        async fn delayed_hello_and_claim_preserve_acquisition_past_three_seconds() {
            let coordinator = CoordinatorFixture::new(ClaimReply::Delayed, true).await;
            let fixture = Fixture::new("200 OK", "", r#"{"id":"31","channel_id":"10"}"#).await;
            coordinator.configure(&fixture, false);
            assert!(matches!(
                fixture.send().await,
                DispatchOutcome::Published(_)
            ));
            assert_eq!(coordinator.count("claim"), 1);
            assert_eq!(coordinator.count("done"), 1);
            assert_eq!(fixture.requests.lock().unwrap().len(), 1);
        }

        #[tokio::test]
        async fn authoritative_receipt_precedes_blocked_or_failed_bookkeeping() {
            let coordinator = CoordinatorFixture::new(ClaimReply::Proceed, false).await;
            let fixture = Fixture::new("200 OK", "", r#"{"id":"31","channel_id":"10"}"#).await;
            coordinator.configure(&fixture, false);
            let prepared = fixture
                .provider
                .prepare(&fixture.request("hello"))
                .await
                .unwrap();
            let (outcome, completion) = fixture.provider.dispatch(&prepared).await.into_parts();
            assert!(
                matches!(&outcome, DispatchOutcome::Published(receipt) if receipt.message.local().as_numeric().unwrap().get() == 31)
            );
            assert_eq!(coordinator.count("done"), 0);
            assert!(!fixture.state.read().await.is_own_send(31));
            let lock = fixture.state.write().await;
            let mut completion = completion.unwrap();
            assert!(
                tokio::time::timeout(Duration::from_millis(20), &mut completion)
                    .await
                    .is_err()
            );
            assert!(matches!(&outcome, DispatchOutcome::Published(_)));
            drop(lock);
            completion.await;
            assert!(matches!(&outcome, DispatchOutcome::Published(_)));
            assert!(fixture.state.read().await.is_own_send(31));
            assert_eq!(coordinator.count("done"), 1);
            assert_eq!(fixture.requests.lock().unwrap().len(), 1);
        }

        #[tokio::test]
        async fn oversized_success_is_unknown_and_error_bodies_are_not_decoded() {
            for (status, refused) in [
                ("200 OK", false),
                ("403 Forbidden", true),
                ("503 Service Unavailable", false),
            ] {
                let fixture = Fixture::new(status, "", "x".repeat(RESPONSE_LIMIT * 16)).await;
                let outcome = fixture.send().await;
                if refused {
                    assert!(matches!(outcome, DispatchOutcome::Refused(_)));
                } else {
                    assert!(matches!(outcome, DispatchOutcome::Unknown(_)));
                }
                assert_eq!(fixture.requests.lock().unwrap().len(), 1);
            }
        }
    }
}
