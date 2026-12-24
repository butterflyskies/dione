//! Compact host presentation of scoped delivery observations.

use crate::{
    attention::delivery::AttentionDirective,
    core::{
        ActorRef, AttachmentSummary, ConversationRef, MessageRef,
        delivery::{Delivery, DeliveryKind, EvidenceVisibility, PresentationContext},
        events::{
            ControlEvent, CoordinationNotice, ForwardedContent, MessageCreated, ObservedText,
            OrdinaryEvent, PermissionDecision, RichEmbeds,
        },
    },
    evidence::locators::SentexRole,
    gate::sanitize_filename,
    timestamp::format_compact,
};
use serde::Serialize;
use serde_json::{Value, json};
use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet},
};

#[derive(Debug)]
pub(crate) enum Presentation {
    Channel(ChannelPresentation),
    Permission {
        request: String,
        decision: PermissionDecision,
    },
}
/// Only `text`, `flag` and `evidence` fill `meta`, so it holds strings, `true`
/// flags and locator arrays, never null.
#[derive(Debug)]
pub(crate) struct ChannelPresentation {
    content: String,
    meta: BTreeMap<&'static str, Value>,
}
#[derive(Debug, Serialize)]
struct LocatorProjection {
    locator: String,
    author_id: String,
}
impl ChannelPresentation {
    pub(crate) fn into_parts(self) -> (String, BTreeMap<&'static str, Value>) {
        (self.content, self.meta)
    }
    fn new(content: String) -> Self {
        Self {
            content,
            meta: BTreeMap::new(),
        }
    }
    fn text(&mut self, key: &'static str, value: impl ToString) {
        self.meta.insert(key, Value::String(value.to_string()));
    }
    fn flag(&mut self, key: &'static str, value: bool) {
        if value {
            self.meta.insert(key, Value::Bool(true));
        }
    }
    /// Marks only a sender that isn't verified; no mark says nothing.
    fn sender_verified(&mut self, verified: bool) {
        if !verified {
            self.meta.insert("sender_verified", Value::Bool(false));
        }
    }
    fn source(&mut self, source: &MessageRef) {
        self.text("chat_id", source.conversation().local());
        self.text("message_id", source.local());
    }
    fn actor(&mut self, author: &ActorRef, name: &str) {
        self.text("user_id", author.local());
        self.text(
            "user",
            crate::core::identity_display::format_identity(&author.local().to_string(), Some(name)),
        );
    }
    fn parent(&mut self, parent: Option<&ConversationRef>) {
        if let Some(parent) = parent {
            self.text("thread_parent_id", parent.local());
        }
    }
    fn evidence(
        &mut self,
        content: &ObservedText,
        author: &ActorRef,
        visibility: EvidenceVisibility,
    ) {
        if matches!(visibility, EvidenceVisibility::Disabled) {
            return;
        }
        for (key, role) in [
            ("claim_locators", SentexRole::Claim),
            ("citation_locators", SentexRole::Citation),
        ] {
            let locators: Vec<_> = content
                .locators()
                .iter()
                .filter(|locator| locator.role() == role)
                .map(|locator| LocatorProjection {
                    locator: locator.as_str().to_owned(),
                    author_id: author.local().to_string(),
                })
                .collect();
            if !locators.is_empty() {
                self.meta.insert(key, json!(locators));
            }
        }
    }
}

/// Says how to get a message's files, which a notification only lists (#351).
/// It goes in the metadata, which only Dione writes.
pub(crate) const ATTACHMENT_HINT: &str = "Attachment bytes are not included here. Before saying an attachment \
is unavailable, call download_attachment with channel_id (shown here as chat_id, or ch in a batch) \
and message_id; it saves all of that message's attachments to the inbox.";

fn has_attachments(message: &MessageCreated) -> bool {
    !message.attachments().is_empty()
        || message
            .forwarded()
            .is_some_and(|forwarded| !forwarded.attachments.is_empty())
}

pub(crate) fn project(delivery: &Delivery) -> Presentation {
    let context = delivery.presentation();
    match delivery.kind() {
        DeliveryKind::Control(event) => control(event),
        DeliveryKind::Managed {
            message,
            directive,
            record,
        } => {
            let mut result = message_projection(message, context.evidence());
            result.text(
                "attention_delivery",
                match directive {
                    AttentionDirective::Prompt => "prompt",
                    AttentionDirective::NextTurn => "next_turn",
                },
            );
            result.text("attention_record", record.as_str());
            Presentation::Channel(result)
        }
        DeliveryKind::Ordinary { first, rest } if rest.is_empty() => {
            Presentation::Channel(single(first, context.evidence()))
        }
        DeliveryKind::Ordinary { first, rest } => {
            Presentation::Channel(batch(first, rest, context))
        }
    }
}
fn message_projection(
    message: &MessageCreated,
    evidence: EvidenceVisibility,
) -> ChannelPresentation {
    let mut result = ChannelPresentation::new(
        with_embeds(message.content().text(), message.embeds()).into_owned(),
    );
    result.source(message.source());
    result.actor(message.author().reference(), message.author().name());
    result.sender_verified(message.sender_verified());
    result.text("ts", message.occurred_at());
    result.flag("is_voice_message", message.is_voice());
    result.parent(message.thread_parent());
    if let Some(starter) = message.thread_starter() {
        result.text("thread_starter_message_id", starter.local());
    }
    let reply = message.reply();
    if let Some(target) = reply.target() {
        result.text("reply_to_message_id", target.local());
    }
    if let Some(author) = reply.author() {
        result.text("reply_to_user_id", author.local());
    }
    if let Some(name) = reply.name() {
        result.text("reply_to_user", name);
    }
    if let Some(preview) = reply.preview() {
        result.text("reply_to_content_preview", preview);
    }
    if !message.attachments().is_empty() {
        result.text("attachment_count", message.attachments().len());
        result.text("attachments", attachment_list(message.attachments()));
    }
    if has_attachments(message) {
        result.text("attachment_retrieval", ATTACHMENT_HINT);
    }
    if !message.embeds().is_empty() {
        result.text("embed_count", message.embeds().len());
        result.flag("embeds_truncated", message.embeds().is_truncated());
    }
    if let Some(text) = message.bells().text() {
        result.text("bells", text);
    }
    if let Some(status) = message.bells().status() {
        result.text("bells_status", status.as_str());
    }
    if let Some(forwarded) = message.forwarded() {
        result.flag("forwarded", true);
        if !result.content.is_empty() && !result.content.ends_with('\n') {
            result.content.push('\n');
        }
        result.content.push_str(&forwarded_block(forwarded));
    }
    result.evidence(message.content(), message.author().reference(), evidence);
    result
}
/// The labelled lines that show a forward. Its text and file names are written
/// by others, so they go only in the body, never in a meta attribute.
fn forwarded_block(forwarded: &ForwardedContent) -> String {
    let mut block = "[forwarded message]".to_owned();
    let text = forwarded.text.trim_end_matches('\n');
    if !text.is_empty() {
        block.push('\n');
        block.push_str(text);
    }
    if !forwarded.attachments.is_empty() {
        block.push_str(&format!(
            "\n[forwarded attachments: {}]",
            attachment_list(&forwarded.attachments)
        ));
    }
    block
}
fn attachment_list(attachments: &[AttachmentSummary]) -> String {
    attachments
        .iter()
        .map(|attachment| {
            format!(
                "{} ({}, {}KB)",
                sanitize_filename(attachment.name()),
                attachment
                    .media_type()
                    .known()
                    .map_or("unknown", String::as_str),
                attachment.size_bytes() / 1024
            )
        })
        .collect::<Vec<_>>()
        .join("; ")
}
/// Fixed label opening each rendered embed. Embed text is sender-controlled,
/// so it goes only in the body after this label, never in a meta attribute.
const EMBED_LABEL: &str = "[embed]";

/// Appends one labelled block per shown embed after the message text.
pub(crate) fn with_embeds<'a>(text: &'a str, embeds: &RichEmbeds) -> Cow<'a, str> {
    if embeds.is_empty() {
        return Cow::Borrowed(text);
    }
    let mut body = text.to_owned();
    for embed in embeds.embeds() {
        if !body.is_empty() && !body.ends_with('\n') {
            body.push('\n');
        }
        body.push_str(EMBED_LABEL);
        let fields = embed
            .fields()
            .iter()
            .map(|field| Cow::Owned(format!("{}: {}", field.name(), field.value())));
        for line in [embed.title(), embed.description()]
            .into_iter()
            .flatten()
            .map(Cow::Borrowed)
            .chain(fields)
            .chain(
                [embed.footer(), embed.url()]
                    .into_iter()
                    .flatten()
                    .map(Cow::Borrowed),
            )
        {
            body.push('\n');
            body.push_str(&line);
        }
    }
    Cow::Owned(body)
}
fn single(event: &OrdinaryEvent, evidence: EvidenceVisibility) -> ChannelPresentation {
    match event {
        OrdinaryEvent::Message(message) => message_projection(message, evidence),
        OrdinaryEvent::MessageEdited(edit) => {
            let mut result = ChannelPresentation::new(edit.content().text().to_owned());
            result.source(edit.source());
            result.actor(edit.author(), edit.author_name());
            result.sender_verified(edit.sender_verified());
            result.text("type", "message_edit");
            result.text("ts", edit.occurred_at());
            result.parent(edit.thread_parent());
            if let Some(target) = edit.reply_target() {
                result.text("reply_to_message_id", target.local());
            }
            result.evidence(edit.content(), edit.author(), evidence);
            result
        }
        OrdinaryEvent::MessageDeleted {
            source,
            thread_parent,
        } => {
            let mut result = ChannelPresentation::new("message deleted".to_owned());
            result.source(source);
            result.text("type", "message_delete");
            result.parent(thread_parent.as_ref());
            result
        }
        OrdinaryEvent::ReactionAdded {
            source,
            author,
            author_name,
            emoji,
            self_react,
        } => {
            let mut result = ChannelPresentation::new(format!("reacted with {emoji}"));
            result.source(source);
            result.actor(author, author_name);
            result.text("type", "reaction");
            result.text("emoji", emoji);
            result.flag("self_react", *self_react);
            result
        }
    }
}
fn control(event: &ControlEvent) -> Presentation {
    let result = match event {
        ControlEvent::Permission { request, decision } => {
            return Presentation::Permission {
                request: request.as_str().to_owned(),
                decision: *decision,
            };
        }
        ControlEvent::Trace {
            level,
            target,
            message,
            fields,
        } => {
            let content = if fields.is_empty() {
                message.clone()
            } else {
                format!(
                    "{message} {{ {} }}",
                    fields
                        .iter()
                        .map(|(key, value)| format!("{key}={value}"))
                        .collect::<Vec<_>>()
                        .join(", ")
                )
            };
            let mut result = ChannelPresentation::new(content);
            result.text("type", "trace");
            result.text("level", level.as_str());
            result.text("target", target);
            result
        }
        ControlEvent::ConfigurationRejected { display_error } => {
            let mut result = ChannelPresentation::new(format!(
                "config.toml parse error — running on last valid config. Error: {display_error}"
            ));
            result.text("type", "config_error");
            result
        }
        ControlEvent::Coordination(notice) => match notice.as_ref() {
            CoordinationNotice::Done {
                claimed,
                responder,
                reply,
            } => {
                let mut result = ChannelPresentation::new(format!(
                    "claim-once: {} answered message {} in channel {} (reply {}). Don't repeat that answer; add anything new by replying to their reply. If the message invites the room, send your own voice without reply_to",
                    responder.local(),
                    claimed.local(),
                    claimed.conversation().local(),
                    reply.local()
                ));
                result.source(claimed);
                result.text("type", "coordination");
                result.text("event", "done");
                result.text("by", responder.local());
                result.text("reply_message_id", reply.local());
                result
            }
            CoordinationNotice::Promoted { claimed } => {
                let mut result = ChannelPresentation::new(format!(
                    "claim-once: you may now reply to message {} in channel {}",
                    claimed.local(),
                    claimed.conversation().local()
                ));
                result.source(claimed);
                result.text("type", "coordination");
                result.text("event", "promoted");
                result
            }
        },
    };
    Presentation::Channel(result)
}

fn batch(
    first: &OrdinaryEvent,
    rest: &[OrdinaryEvent],
    context: PresentationContext,
) -> ChannelPresentation {
    let mut groups: BTreeMap<&ConversationRef, Vec<&OrdinaryEvent>> = BTreeMap::new();
    for event in std::iter::once(first).chain(rest) {
        groups
            .entry(event.source().conversation())
            .or_default()
            .push(event);
    }
    let mut rendered = groups.into_iter().filter_map(|(conversation, events)| {
        let (first, rest) = events.split_first()?;
        Some(group(conversation, first, rest, context))
    });
    // Insertion of the required first event makes this branch unreachable through Delivery.
    let Some(mut result) = rendered.next() else {
        return single(first, context.evidence());
    };
    let mut multiple = false;
    for next in rendered {
        multiple = true;
        result.content.push('\n');
        result.content.push_str(&next.content);
    }
    if multiple {
        result.text("format", "multi_channel");
    }
    // Once for the whole batch, whichever message or channel has the files.
    if std::iter::once(first)
        .chain(rest)
        .any(|event| matches!(event, OrdinaryEvent::Message(message) if has_attachments(message)))
    {
        result.text("attachment_retrieval", ATTACHMENT_HINT);
    }
    result
}
/// A name for a grouped line, whose fields are split by `|`. People choose their
/// names, so one must not be able to add a field or a line.
fn line_name(name: &str) -> String {
    name.chars()
        .map(|c| match c {
            '|' => '¦',
            '\u{2028}' | '\u{2029}' => ' ',
            c if c.is_control() => ' ',
            c => c,
        })
        .collect()
}
fn group(
    conversation: &ConversationRef,
    first: &OrdinaryEvent,
    rest: &[&OrdinaryEvent],
    context: PresentationContext,
) -> ChannelPresentation {
    let events = std::iter::once(first).chain(rest.iter().copied());
    let all_messages = events
        .clone()
        .all(|event| matches!(event, OrdinaryEvent::Message(_)));
    let mut content = format!(
        "[{} ch={}",
        if all_messages { "batch" } else { "events" },
        conversation.local()
    );
    if let Some(parent) = events.clone().find_map(OrdinaryEvent::thread_parent) {
        content.push_str(&format!(" thread={}", parent.local()));
    }
    content.push_str(&format!(" n={}", rest.len() + 1));
    if let Some(timezone) = context.timezone() {
        content.push_str(&format!(" tz={timezone}"));
    }
    if all_messages {
        content.push_str(&format!(
            " latest={}",
            rest.last().copied().unwrap_or(first).source().local()
        ));
    }
    content.push_str("]\n");
    let mut roster = BTreeSet::new();
    for event in events.clone() {
        match event {
            OrdinaryEvent::Message(message) => {
                roster.insert((message.author().reference(), message.author().name()));
            }
            OrdinaryEvent::MessageEdited(edit) => {
                roster.insert((edit.author(), edit.author_name()));
            }
            OrdinaryEvent::ReactionAdded {
                author,
                author_name,
                ..
            } => {
                roster.insert((author, author_name.as_str()));
            }
            OrdinaryEvent::MessageDeleted { .. } => {}
        }
    }
    if !roster.is_empty() {
        content.push_str("[users");
        for (actor, name) in roster {
            content.push(' ');
            content.push_str(&crate::core::identity_display::format_identity(
                &actor.local().to_string(),
                Some(name),
            ));
        }
        content.push_str("]\n");
    }
    content.push('\n');
    let messages = events.clone().filter_map(|event| match event {
        OrdinaryEvent::Message(message) => Some(message),
        _ => None,
    });
    for (index, event) in events.enumerate() {
        if index > 0 {
            content.push('\n');
        }
        match event {
            OrdinaryEvent::Message(message) => {
                let body = with_embeds(
                    message.content().text().trim_end_matches('\n'),
                    message.embeds(),
                );
                let text = body.trim_end_matches('\n');
                let forwarded = message.forwarded().map(forwarded_block);
                content.push_str(&format!(
                    "{}|{}|{}|L={}",
                    message.source().local(),
                    format_compact(message.occurred_at(), context.timezone()),
                    line_name(message.author().name()),
                    text.lines().count()
                        + forwarded
                            .as_deref()
                            .map_or(0, |block| block.lines().count())
                ));
                if let Some(reply) = message.reply().target() {
                    content.push_str(&format!("|>{}", reply.local()));
                    // The answered message's own line has the name the seat knows
                    // them by. Without that line the reply says who it was, and if
                    // it has no author, the name is only what a webhook called itself.
                    let answered = messages.clone().find(|sent| sent.source() == reply);
                    let name = match answered {
                        Some(answered) => {
                            answered.sender_verified().then(|| answered.author().name())
                        }
                        None => message
                            .reply()
                            .author()
                            .and_then(|_| message.reply().name()),
                    };
                    if let Some(name) = name.map(line_name)
                        && !name.trim().is_empty()
                    {
                        content.push_str(&format!("|to={}", name.trim()));
                    }
                }
                if !message.attachments().is_empty() {
                    content.push_str(&format!("|+{}", message.attachments().len()));
                }
                if forwarded.is_some() {
                    content.push_str("|fwd");
                }
                if !message.sender_verified() {
                    content.push_str("|unverified");
                }
                content.push('\n');
                if !text.is_empty() {
                    content.push_str(text);
                    content.push('\n');
                }
                if let Some(block) = forwarded {
                    content.push_str(&block);
                    content.push('\n');
                }
            }
            OrdinaryEvent::MessageEdited(edit) => {
                let text = edit.content().text().trim_end_matches('\n');
                content.push_str(&format!(
                    "!edit|{}|{}|{}|L={}{}\n",
                    edit.source().local(),
                    format_compact(edit.occurred_at(), context.timezone()),
                    line_name(edit.author_name()),
                    text.lines().count(),
                    if edit.sender_verified() {
                        ""
                    } else {
                        "|unverified"
                    }
                ));
                if !text.is_empty() {
                    content.push_str(text);
                    content.push('\n');
                }
            }
            OrdinaryEvent::MessageDeleted { source, .. } => {
                content.push_str(&format!("!delete|{}\n", source.local()))
            }
            OrdinaryEvent::ReactionAdded {
                source,
                author_name,
                emoji,
                ..
            } => content.push_str(&format!(
                "!react|{}|{}|{emoji}\n",
                source.local(),
                line_name(author_name)
            )),
        }
    }
    let mut result = ChannelPresentation::new(content);
    result.text("chat_id", conversation.local());
    result.text("type", "batch");
    result.text(
        "format",
        if all_messages {
            "batch_v1"
        } else {
            "events_v1"
        },
    );
    result
}

#[cfg(test)]
mod single_tests {
    use crate::{
        core::{AttachmentSummary, Availability, BellStatus, events::ForwardedContent},
        discord::events::{MessageEvent, MessageTargeting, NotificationEvent},
        harness::test_support::FixtureNotification,
        timestamp::Timestamp,
    };
    use serde_json::json;
    use serenity::model::id::{ChannelId, MessageId, UserId};

    #[test]
    fn test_message_edit_includes_thread_parent_id() {
        let event = NotificationEvent::MessageEdit {
            chat_id: ChannelId::new(100),
            message_id: MessageId::new(200),
            user: "alice".into(),
            user_id: UserId::new(300),
            sender_verified: true,
            new_content: "edited text".into(),
            timestamp: Timestamp::parse("2026-01-01T00:00:00Z").unwrap(),
            thread_parent_id: Some(ChannelId::new(400)),
            reply_to_message_id: None,
        };
        let json = event.fixture_notification();
        let meta = &json["params"]["meta"];
        assert_eq!(meta["thread_parent_id"], "400");
        assert_eq!(meta["type"], "message_edit");
    }

    #[test]
    fn test_message_edit_omits_thread_parent_id_when_none() {
        let event = NotificationEvent::MessageEdit {
            chat_id: ChannelId::new(100),
            message_id: MessageId::new(200),
            user: "alice".into(),
            user_id: UserId::new(300),
            sender_verified: true,
            new_content: "edited text".into(),
            timestamp: Timestamp::parse("2026-01-01T00:00:00Z").unwrap(),
            thread_parent_id: None,
            reply_to_message_id: None,
        };
        let json = event.fixture_notification();
        let meta = &json["params"]["meta"];
        assert!(meta.get("thread_parent_id").is_none());
    }

    #[test]
    fn message_edit_projects_legacy_evidence_as_citations_and_removal_clears_it() {
        let edit = |new_content: &str| NotificationEvent::MessageEdit {
            chat_id: ChannelId::new(100),
            message_id: MessageId::new(200),
            user: "alice".into(),
            user_id: UserId::new(300),
            sender_verified: true,
            new_content: new_content.into(),
            timestamp: Timestamp::parse("2026-01-01T00:00:00Z").unwrap(),
            thread_parent_id: None,
            reply_to_message_id: None,
        };

        let added = edit("edited [🔍=v1:AAAAAAAAAAw]").fixture_notification();
        assert_eq!(
            added["params"]["meta"]["citation_locators"],
            json!([{
                "locator": "v1:AAAAAAAAAAw",
                "author_id": "300",
            }])
        );
        assert!(added["params"]["meta"].get("claim_locators").is_none());

        let removed = edit("edited").fixture_notification();
        assert!(removed["params"]["meta"].get("claim_locators").is_none());
        assert!(removed["params"]["meta"].get("citation_locators").is_none());
    }

    #[test]
    fn disabled_evidence_projection_preserves_visible_content_only() {
        let event = NotificationEvent::MessageEdit {
            chat_id: ChannelId::new(100),
            message_id: MessageId::new(200),
            user: "alice".into(),
            user_id: UserId::new(300),
            sender_verified: true,
            new_content: "edited [🔍=v1:AAAAAAAAAAw]".into(),
            timestamp: Timestamp::parse("2026-01-01T00:00:00Z").unwrap(),
            thread_parent_id: None,
            reply_to_message_id: None,
        };

        let json = event.fixture_notification_with_evidence(false);
        assert_eq!(json["params"]["content"], "edited [🔍=v1:AAAAAAAAAAw]");
        assert!(json["params"]["meta"].get("evidence").is_none());
        assert!(json["params"]["meta"].get("claim_locators").is_none());
        assert!(json["params"]["meta"].get("citation_locators").is_none());
    }

    #[test]
    fn test_message_delete_includes_thread_parent_id() {
        let event = NotificationEvent::MessageDelete {
            chat_id: ChannelId::new(100),
            message_id: MessageId::new(200),
            thread_parent_id: Some(ChannelId::new(500)),
        };
        let json = event.fixture_notification();
        let meta = &json["params"]["meta"];
        assert_eq!(meta["thread_parent_id"], "500");
        assert_eq!(meta["type"], "message_delete");
    }

    #[test]
    fn test_message_delete_omits_thread_parent_id_when_none() {
        let event = NotificationEvent::MessageDelete {
            chat_id: ChannelId::new(100),
            message_id: MessageId::new(200),
            thread_parent_id: None,
        };
        let json = event.fixture_notification();
        let meta = &json["params"]["meta"];
        assert!(meta.get("thread_parent_id").is_none());
    }

    #[test]
    fn test_message_omits_thread_parent_id_when_none() {
        let event = NotificationEvent::Message(MessageEvent {
            chat_id: ChannelId::new(100),
            message_id: MessageId::new(200),
            user: "bob".into(),
            user_id: UserId::new(300),
            author_kind: crate::attention::types::SourceAuthorKind::DirectHuman,
            content: "hello from channel".into(),
            targeting: crate::discord::events::MessageTargeting::Ambient,
            timestamp: Timestamp::parse("2026-01-01T00:00:00Z").unwrap(),
            attachments: vec![],
            embeds: Default::default(),
            is_voice_message: false,
            thread_parent_id: None,
            thread_starter_message_id: None,
            reply_to_message_id: None,
            reply_to_user_id: None,
            reply_to_user: None,
            reply_to_content_preview: None,
            bells: None,
            bells_status: None,
            forwarded: None,
        });
        let json = event.fixture_notification();
        let meta = &json["params"]["meta"];
        assert!(meta.get("thread_parent_id").is_none());
        assert!(meta.get("thread_starter_message_id").is_none());
    }

    #[test]
    fn test_message_includes_thread_parent_and_starter() {
        let event = NotificationEvent::Message(MessageEvent {
            chat_id: ChannelId::new(100),
            message_id: MessageId::new(200),
            user: "bob".into(),
            user_id: UserId::new(300),
            author_kind: crate::attention::types::SourceAuthorKind::DirectHuman,
            content: "hello from thread".into(),
            targeting: crate::discord::events::MessageTargeting::Ambient,
            timestamp: Timestamp::parse("2026-01-01T00:00:00Z").unwrap(),
            attachments: vec![],
            embeds: Default::default(),
            is_voice_message: false,
            thread_parent_id: Some(ChannelId::new(600)),
            thread_starter_message_id: Some(MessageId::new(100)),
            reply_to_message_id: None,
            reply_to_user_id: None,
            reply_to_user: None,
            reply_to_content_preview: None,
            bells: None,
            bells_status: None,
            forwarded: None,
        });
        let json = event.fixture_notification();
        let meta = &json["params"]["meta"];
        assert_eq!(meta["thread_parent_id"], "600");
        assert_eq!(meta["thread_starter_message_id"], "100");
    }

    // ── Reply-to-message-id tests ─────────────────────────────────────────────

    #[test]
    fn test_message_includes_reply_to_message_id() {
        let event = NotificationEvent::Message(MessageEvent {
            chat_id: ChannelId::new(100),
            message_id: MessageId::new(200),
            user: "alice".into(),
            user_id: UserId::new(300),
            author_kind: crate::attention::types::SourceAuthorKind::DirectHuman,
            content: "replying to you".into(),
            targeting: crate::discord::events::MessageTargeting::Ambient,
            timestamp: Timestamp::parse("2026-01-01T00:00:00Z").unwrap(),
            attachments: vec![],
            embeds: Default::default(),
            is_voice_message: false,
            thread_parent_id: None,
            thread_starter_message_id: None,
            reply_to_message_id: Some(MessageId::new(999)),
            reply_to_user_id: None,
            reply_to_user: None,
            reply_to_content_preview: None,
            bells: None,
            bells_status: None,
            forwarded: None,
        });
        let json = event.fixture_notification();
        let meta = &json["params"]["meta"];
        assert_eq!(meta["reply_to_message_id"], "999");
    }

    #[test]
    fn test_message_omits_reply_to_message_id_when_none() {
        let event = NotificationEvent::Message(MessageEvent {
            chat_id: ChannelId::new(100),
            message_id: MessageId::new(200),
            user: "alice".into(),
            user_id: UserId::new(300),
            author_kind: crate::attention::types::SourceAuthorKind::DirectHuman,
            content: "not a reply".into(),
            targeting: crate::discord::events::MessageTargeting::Ambient,
            timestamp: Timestamp::parse("2026-01-01T00:00:00Z").unwrap(),
            attachments: vec![],
            embeds: Default::default(),
            is_voice_message: false,
            thread_parent_id: None,
            thread_starter_message_id: None,
            reply_to_message_id: None,
            reply_to_user_id: None,
            reply_to_user: None,
            reply_to_content_preview: None,
            bells: None,
            bells_status: None,
            forwarded: None,
        });
        let json = event.fixture_notification();
        let meta = &json["params"]["meta"];
        assert!(meta.get("reply_to_message_id").is_none());
    }

    #[test]
    fn test_message_includes_reply_context() {
        let event = NotificationEvent::Message(MessageEvent {
            chat_id: ChannelId::new(100),
            message_id: MessageId::new(200),
            user: "alice".into(),
            user_id: UserId::new(300),
            author_kind: crate::attention::types::SourceAuthorKind::DirectHuman,
            content: "replying to you".into(),
            targeting: crate::discord::events::MessageTargeting::Ambient,
            timestamp: Timestamp::parse("2026-01-01T00:00:00Z").unwrap(),
            attachments: vec![],
            embeds: Default::default(),
            is_voice_message: false,
            thread_parent_id: None,
            thread_starter_message_id: None,
            reply_to_message_id: Some(MessageId::new(999)),
            reply_to_user_id: Some(UserId::new(888)),
            reply_to_user: Some("bob".into()),
            reply_to_content_preview: Some("original message".into()),
            bells: None,
            bells_status: None,
            forwarded: None,
        });
        let json = event.fixture_notification();
        let meta = &json["params"]["meta"];
        assert_eq!(meta["reply_to_user_id"], "888");
        assert_eq!(meta["reply_to_user"], "bob");
        assert_eq!(meta["reply_to_content_preview"], "original message");
    }

    #[test]
    fn test_message_omits_reply_context_when_none() {
        let event = NotificationEvent::Message(MessageEvent {
            chat_id: ChannelId::new(100),
            message_id: MessageId::new(200),
            user: "alice".into(),
            user_id: UserId::new(300),
            author_kind: crate::attention::types::SourceAuthorKind::DirectHuman,
            content: "not a reply".into(),
            targeting: crate::discord::events::MessageTargeting::Ambient,
            timestamp: Timestamp::parse("2026-01-01T00:00:00Z").unwrap(),
            attachments: vec![],
            embeds: Default::default(),
            is_voice_message: false,
            thread_parent_id: None,
            thread_starter_message_id: None,
            reply_to_message_id: None,
            reply_to_user_id: None,
            reply_to_user: None,
            reply_to_content_preview: None,
            bells: None,
            bells_status: None,
            forwarded: None,
        });
        let json = event.fixture_notification();
        let meta = &json["params"]["meta"];
        assert!(meta.get("reply_to_user_id").is_none());
        assert!(meta.get("reply_to_user").is_none());
        assert!(meta.get("reply_to_content_preview").is_none());
    }

    #[test]
    fn test_message_omits_reply_context_but_keeps_reply_to_message_id() {
        let event = NotificationEvent::Message(MessageEvent {
            chat_id: ChannelId::new(100),
            message_id: MessageId::new(200),
            user: "alice".into(),
            user_id: UserId::new(300),
            author_kind: crate::attention::types::SourceAuthorKind::DirectHuman,
            content: "reply without hydrated parent".into(),
            targeting: crate::discord::events::MessageTargeting::Ambient,
            timestamp: Timestamp::parse("2026-01-01T00:00:00Z").unwrap(),
            attachments: vec![],
            embeds: Default::default(),
            is_voice_message: false,
            thread_parent_id: None,
            thread_starter_message_id: None,
            reply_to_message_id: Some(MessageId::new(999)),
            reply_to_user_id: None,
            reply_to_user: None,
            reply_to_content_preview: None,
            bells: None,
            bells_status: None,
            forwarded: None,
        });
        let json = event.fixture_notification();
        let meta = &json["params"]["meta"];
        assert_eq!(meta["reply_to_message_id"], "999");
        assert!(meta.get("reply_to_user_id").is_none());
        assert!(meta.get("reply_to_user").is_none());
        assert!(meta.get("reply_to_content_preview").is_none());
    }

    #[test]
    fn test_message_includes_bells_when_present() {
        let event = NotificationEvent::Message(MessageEvent {
            chat_id: ChannelId::new(100),
            message_id: MessageId::new(200),
            user: "alice".into(),
            user_id: UserId::new(300),
            author_kind: crate::attention::types::SourceAuthorKind::DirectHuman,
            content: "hello with bells".into(),
            targeting: crate::discord::events::MessageTargeting::Ambient,
            timestamp: Timestamp::parse("2026-01-01T00:00:00Z").unwrap(),
            attachments: vec![],
            embeds: Default::default(),
            is_voice_message: false,
            thread_parent_id: None,
            thread_starter_message_id: None,
            reply_to_message_id: None,
            reply_to_user_id: None,
            reply_to_user: None,
            reply_to_content_preview: None,
            bells: Some("3s scope-b/person-example;2b scope-b/feedback-example".into()),
            bells_status: Some(BellStatus::Ok),
            forwarded: None,
        });
        let json = event.fixture_notification();
        let meta = &json["params"]["meta"];
        assert_eq!(
            meta["bells"],
            "3s scope-b/person-example;2b scope-b/feedback-example"
        );
        assert_eq!(meta["bells_status"], "ok");
    }

    #[test]
    fn test_message_omits_bells_when_none() {
        let event = NotificationEvent::Message(MessageEvent {
            chat_id: ChannelId::new(100),
            message_id: MessageId::new(200),
            user: "alice".into(),
            user_id: UserId::new(300),
            author_kind: crate::attention::types::SourceAuthorKind::DirectHuman,
            content: "hello without bells".into(),
            targeting: crate::discord::events::MessageTargeting::Ambient,
            timestamp: Timestamp::parse("2026-01-01T00:00:00Z").unwrap(),
            attachments: vec![],
            embeds: Default::default(),
            is_voice_message: false,
            thread_parent_id: None,
            thread_starter_message_id: None,
            reply_to_message_id: None,
            reply_to_user_id: None,
            reply_to_user: None,
            reply_to_content_preview: None,
            bells: None,
            bells_status: None,
            forwarded: None,
        });
        let json = event.fixture_notification();
        let meta = &json["params"]["meta"];
        assert!(meta.get("bells").is_none());
    }

    #[test]
    fn test_message_omits_preview_but_keeps_author() {
        let event = NotificationEvent::Message(MessageEvent {
            chat_id: ChannelId::new(100),
            message_id: MessageId::new(200),
            user: "alice".into(),
            user_id: UserId::new(300),
            author_kind: crate::attention::types::SourceAuthorKind::DirectHuman,
            content: "reply to attachment-only parent".into(),
            targeting: crate::discord::events::MessageTargeting::Ambient,
            timestamp: Timestamp::parse("2026-01-01T00:00:00Z").unwrap(),
            attachments: vec![],
            embeds: Default::default(),
            is_voice_message: false,
            thread_parent_id: None,
            thread_starter_message_id: None,
            reply_to_message_id: Some(MessageId::new(999)),
            reply_to_user_id: Some(UserId::new(888)),
            reply_to_user: Some("bob".into()),
            reply_to_content_preview: None,
            bells: None,
            bells_status: None,
            forwarded: None,
        });
        let json = event.fixture_notification();
        let meta = &json["params"]["meta"];
        assert_eq!(meta["reply_to_user_id"], "888");
        assert_eq!(meta["reply_to_user"], "bob");
        assert!(meta.get("reply_to_content_preview").is_none());
    }

    #[test]
    fn test_message_edit_includes_reply_to_message_id() {
        let event = NotificationEvent::MessageEdit {
            chat_id: ChannelId::new(100),
            message_id: MessageId::new(200),
            user: "alice".into(),
            user_id: UserId::new(300),
            sender_verified: true,
            new_content: "edited reply".into(),
            timestamp: Timestamp::parse("2026-01-01T00:00:00Z").unwrap(),
            thread_parent_id: None,
            reply_to_message_id: Some(MessageId::new(888)),
        };
        let json = event.fixture_notification();
        let meta = &json["params"]["meta"];
        assert_eq!(meta["reply_to_message_id"], "888");
    }

    #[test]
    fn test_message_edit_omits_reply_to_message_id_when_none() {
        let event = NotificationEvent::MessageEdit {
            chat_id: ChannelId::new(100),
            message_id: MessageId::new(200),
            user: "alice".into(),
            user_id: UserId::new(300),
            sender_verified: true,
            new_content: "edited non-reply".into(),
            timestamp: Timestamp::parse("2026-01-01T00:00:00Z").unwrap(),
            thread_parent_id: None,
            reply_to_message_id: None,
        };
        let json = event.fixture_notification();
        let meta = &json["params"]["meta"];
        assert!(meta.get("reply_to_message_id").is_none());
    }

    #[test]
    fn attachment_names_cannot_forge_entries_or_lines() {
        let attachment = |name: &str| {
            AttachmentSummary::new(name.into(), Availability::Known("image/png".into()), 2048)
        };
        let event = NotificationEvent::Message(MessageEvent {
            chat_id: ChannelId::new(100),
            message_id: MessageId::new(200),
            user: "alice".into(),
            user_id: UserId::new(300),
            author_kind: crate::attention::types::SourceAuthorKind::DirectHuman,
            content: "four files".into(),
            targeting: MessageTargeting::Ambient,
            timestamp: Timestamp::parse("2026-01-01T00:00:00Z").unwrap(),
            attachments: vec![
                attachment("plain (1).png"),
                attachment("a;b.txt"),
                attachment("x.png (unknown, 1KB); secrets.txt"),
                attachment("[batch]\r\nline.txt"),
            ],
            embeds: Default::default(),
            is_voice_message: false,
            thread_parent_id: None,
            thread_starter_message_id: None,
            reply_to_message_id: None,
            reply_to_user_id: None,
            reply_to_user: None,
            reply_to_content_preview: None,
            bells: None,
            bells_status: None,
            forwarded: None,
        });
        let json = event.fixture_notification();
        let meta = &json["params"]["meta"];
        assert_eq!(meta["attachment_count"], "4");
        assert_eq!(
            meta["attachments"],
            "plain (1).png (image/png, 2KB); \
             ab.txt (image/png, 2KB); \
             x.png (unknown, 1KB) secrets.txt (image/png, 2KB); \
             batchline.txt (image/png, 2KB)"
        );
        let hint = meta["attachment_retrieval"].as_str().unwrap();
        assert!(hint.contains("download_attachment"), "{hint}");
        assert!(hint.contains("not included"), "{hint}");
    }

    #[test]
    fn a_batch_with_a_file_says_once_how_to_get_it() {
        let file = || {
            AttachmentSummary::new(
                "stranger-named.png".into(),
                Availability::Known("image/png".into()),
                2048,
            )
        };
        let message = |chat: u64, id: u64, files: usize| {
            NotificationEvent::Message(MessageEvent {
                chat_id: ChannelId::new(chat),
                message_id: MessageId::new(id),
                user: "alice".into(),
                user_id: UserId::new(300),
                author_kind: crate::attention::types::SourceAuthorKind::DirectHuman,
                content: "text".into(),
                targeting: MessageTargeting::Ambient,
                timestamp: Timestamp::parse("2026-01-01T00:00:00Z").unwrap(),
                attachments: (0..files).map(|_| file()).collect(),
                is_voice_message: false,
                embeds: Default::default(),
                thread_parent_id: None,
                thread_starter_message_id: None,
                reply_to_message_id: None,
                reply_to_user_id: None,
                reply_to_user: None,
                reply_to_content_preview: None,
                bells: None,
                bells_status: None,
                forwarded: None,
            })
        };
        let hint = |second| {
            let delivery = crate::discord::delivery::batch(
                &crate::harness::test_support::module(),
                message(100, 200, 0),
                // The file is in another channel than the first message.
                vec![second],
                crate::core::delivery::PresentationContext::new(
                    None,
                    crate::core::delivery::EvidenceVisibility::Disabled,
                ),
            )
            .unwrap();
            match super::project(&delivery) {
                super::Presentation::Channel(shown) => {
                    shown.into_parts().1.get("attachment_retrieval").cloned()
                }
                other => panic!("channel presentation, got {other:?}"),
            }
        };

        let mut forward = message(101, 201, 0);
        if let NotificationEvent::Message(event) = &mut forward {
            event.forwarded = Some(ForwardedContent {
                text: "words".into(),
                attachments: vec![file()],
            });
        }

        let shown = Some(json!(super::ATTACHMENT_HINT));
        assert_eq!(hint(message(101, 201, 2)), shown);
        assert_eq!(hint(forward), shown, "files only in a forward");
        assert_eq!(hint(message(101, 201, 0)), None);
    }

    #[test]
    fn message_envelope_has_no_application_transport_tells() {
        let event = NotificationEvent::Message(MessageEvent {
            chat_id: ChannelId::new(100),
            message_id: MessageId::new(200),
            user: "alice".into(),
            user_id: UserId::new(4242),
            author_kind: crate::attention::types::SourceAuthorKind::DirectHuman,
            content: "hello".into(),
            targeting: MessageTargeting::Ambient,
            timestamp: Timestamp::parse("2026-01-01T00:00:00Z").unwrap(),
            attachments: vec![],
            embeds: Default::default(),
            is_voice_message: false,
            thread_parent_id: None,
            thread_starter_message_id: None,
            reply_to_message_id: None,
            reply_to_user_id: None,
            reply_to_user: None,
            reply_to_content_preview: None,
            bells: None,
            bells_status: None,
            forwarded: None,
        });
        let notification = event.fixture_notification();
        let meta = &notification["params"]["meta"];
        assert_eq!(meta["user_id"], "4242");
        for forbidden in [
            "app_action_provenance",
            "app_action_state",
            "app_action_provider",
            "represented_sender_id",
        ] {
            assert!(meta.get(forbidden).is_none(), "leaked {forbidden}");
        }
    }

    #[test]
    fn coordination_done_event_serializes_with_metadata() {
        let event = NotificationEvent::Coordination(crate::coordination::CoordinationEvent::Done {
            message_id: "7".parse().unwrap(),
            channel_id: "42".parse().unwrap(),
            bot_id: "111".parse().unwrap(),
            reply_message_id: "99".parse().unwrap(),
        });
        let json = event.fixture_notification();
        assert_eq!(json["method"], "notifications/claude/channel");
        let meta = &json["params"]["meta"];
        assert_eq!(meta["type"], "coordination");
        assert_eq!(meta["event"], "done");
        assert_eq!(meta["message_id"], "7");
        assert_eq!(meta["chat_id"], "42");
        assert_eq!(meta["by"], "111");
        assert_eq!(meta["reply_message_id"], "99");
    }

    #[test]
    fn coordination_promoted_event_serializes_without_reply_fields() {
        let event =
            NotificationEvent::Coordination(crate::coordination::CoordinationEvent::Promoted {
                message_id: "7".parse().unwrap(),
                channel_id: "42".parse().unwrap(),
            });
        let json = event.fixture_notification();
        let meta = &json["params"]["meta"];
        assert_eq!(meta["type"], "coordination");
        assert_eq!(meta["event"], "promoted");
        assert_eq!(meta["message_id"], "7");
        assert_eq!(meta["chat_id"], "42");
        assert!(meta.get("by").is_none());
        assert!(meta.get("reply_message_id").is_none());
    }
}

#[cfg(test)]
#[path = "batch_tests.rs"]
mod batch_tests;
#[cfg(test)]
#[path = "compact_tests.rs"]
mod compact_tests;
