//! Observed provider events before host presentation.

use super::{
    ActorRef, ConversationRef, MessageRef,
    context::{AttachmentSummary, SenderObservation},
};
use crate::{
    evidence::locators::{SentexLocator, parse_sentex_locators},
    timestamp::Timestamp,
};
use thiserror::Error;

/// Original text and the terminal locators parsed from that same observation.
#[derive(Clone, Debug)]
pub(crate) struct ObservedText {
    text: String,
    locators: Vec<SentexLocator>,
}
impl ObservedText {
    pub(crate) fn new(text: String) -> Self {
        Self {
            locators: parse_sentex_locators(&text),
            text,
        }
    }
    pub(crate) fn text(&self) -> &str {
        &self.text
    }
    pub(crate) fn locators(&self) -> &[SentexLocator] {
        &self.locators
    }
}

/// What a message carries of the message it forwards.
///
/// The words belong to the original author, not to the sender. They stay apart
/// from the sender's own text, so they never count as a mention, a bell query
/// or the sender's evidence.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ForwardedContent {
    pub text: String,
    pub attachments: Vec<AttachmentSummary>,
}

/// Retrieval status for one bell evaluation, independent of whether any bell rang.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BellStatus {
    Ok,
    PartialTimeout,
    PartialError,
    Timeout,
    Error,
}
impl BellStatus {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::PartialTimeout => "partial_timeout",
            Self::PartialError => "partial_error",
            Self::Timeout => "timeout",
            Self::Error => "error",
        }
    }
}

#[derive(Clone, Debug, Default)]
pub(crate) struct ReplyObservation {
    target: Option<MessageRef>,
    author: Option<ActorRef>,
    name: Option<String>,
    preview: Option<String>,
}
impl ReplyObservation {
    pub(crate) fn new(
        target: Option<MessageRef>,
        author: Option<ActorRef>,
        name: Option<String>,
        preview: Option<String>,
    ) -> Self {
        Self {
            target,
            author,
            name,
            preview,
        }
    }
    pub(crate) fn target(&self) -> Option<&MessageRef> {
        self.target.as_ref()
    }
    pub(crate) fn author(&self) -> Option<&ActorRef> {
        self.author.as_ref()
    }
    pub(crate) fn name(&self) -> Option<&str> {
        self.name.as_deref()
    }
    pub(crate) fn preview(&self) -> Option<&str> {
        self.preview.as_deref()
    }
}
#[derive(Clone, Debug, Default)]
pub(crate) struct BellObservation {
    text: Option<String>,
    status: Option<BellStatus>,
}
impl BellObservation {
    pub(crate) fn new(text: Option<String>, status: Option<BellStatus>) -> Self {
        Self { text, status }
    }
    pub(crate) fn text(&self) -> Option<&str> {
        self.text.as_deref()
    }
    pub(crate) fn status(&self) -> Option<BellStatus> {
        self.status
    }
}

#[derive(Clone, Debug)]
pub(crate) struct MessageCreated {
    source: MessageRef,
    author: SenderObservation,
    content: ObservedText,
    occurred_at: Timestamp,
    attachments: Vec<AttachmentSummary>,
    voice: bool,
    thread_parent: Option<ConversationRef>,
    thread_starter: Option<MessageRef>,
    reply: ReplyObservation,
    bells: BellObservation,
    forwarded: Option<ForwardedContent>,
    sender_verified: bool,
}
impl MessageCreated {
    pub(crate) fn new(
        source: MessageRef,
        author: SenderObservation,
        text: String,
        occurred_at: Timestamp,
    ) -> Self {
        Self {
            source,
            author,
            content: ObservedText::new(text),
            occurred_at,
            attachments: Vec::new(),
            voice: false,
            thread_parent: None,
            thread_starter: None,
            reply: ReplyObservation::default(),
            bells: BellObservation::default(),
            forwarded: None,
            sender_verified: true,
        }
    }
    pub(crate) fn with_attachments(
        mut self,
        attachments: Vec<AttachmentSummary>,
        voice: bool,
    ) -> Self {
        self.attachments = attachments;
        self.voice = voice;
        self
    }
    pub(crate) fn with_context(
        mut self,
        thread_parent: Option<ConversationRef>,
        reply: ReplyObservation,
    ) -> Self {
        self.thread_parent = thread_parent;
        self.reply = reply;
        self
    }
    pub(crate) fn with_thread_starter(mut self, starter: Option<MessageRef>) -> Self {
        self.thread_starter = starter;
        self
    }
    pub(crate) fn with_bells(mut self, bells: BellObservation) -> Self {
        self.bells = bells;
        self
    }
    pub(crate) fn with_forwarded(mut self, forwarded: Option<ForwardedContent>) -> Self {
        self.forwarded = forwarded;
        self
    }
    pub(crate) fn with_sender_verified(mut self, verified: bool) -> Self {
        self.sender_verified = verified;
        self
    }
    /// False when the message came through a webhook whose creator is unknown.
    pub(crate) fn sender_verified(&self) -> bool {
        self.sender_verified
    }
    pub(crate) fn forwarded(&self) -> Option<&ForwardedContent> {
        self.forwarded.as_ref()
    }
    pub(crate) fn source(&self) -> &MessageRef {
        &self.source
    }
    pub(crate) fn author(&self) -> &SenderObservation {
        &self.author
    }
    pub(crate) fn content(&self) -> &ObservedText {
        &self.content
    }
    pub(crate) fn occurred_at(&self) -> &Timestamp {
        &self.occurred_at
    }
    pub(crate) fn attachments(&self) -> &[AttachmentSummary] {
        &self.attachments
    }
    pub(crate) fn is_voice(&self) -> bool {
        self.voice
    }
    pub(crate) fn thread_parent(&self) -> Option<&ConversationRef> {
        self.thread_parent.as_ref()
    }
    /// The message in the parent channel that the thread was started from.
    pub(crate) fn thread_starter(&self) -> Option<&MessageRef> {
        self.thread_starter.as_ref()
    }
    pub(crate) fn reply(&self) -> &ReplyObservation {
        &self.reply
    }
    pub(crate) fn bells(&self) -> &BellObservation {
        &self.bells
    }
}

#[derive(Clone, Debug)]
pub(crate) struct MessageEdited {
    source: MessageRef,
    author: ActorRef,
    author_name: String,
    content: ObservedText,
    occurred_at: Timestamp,
    thread_parent: Option<ConversationRef>,
    reply_target: Option<MessageRef>,
    sender_verified: bool,
}
impl MessageEdited {
    pub(crate) fn new(
        source: MessageRef,
        author: ActorRef,
        author_name: String,
        text: String,
        occurred_at: Timestamp,
    ) -> Self {
        Self {
            source,
            author,
            author_name,
            content: ObservedText::new(text),
            occurred_at,
            thread_parent: None,
            reply_target: None,
            sender_verified: true,
        }
    }
    pub(crate) fn with_sender_verified(mut self, verified: bool) -> Self {
        self.sender_verified = verified;
        self
    }
    /// As for [`MessageCreated::sender_verified`].
    pub(crate) fn sender_verified(&self) -> bool {
        self.sender_verified
    }
    pub(crate) fn with_context(
        mut self,
        thread_parent: Option<ConversationRef>,
        reply_target: Option<MessageRef>,
    ) -> Self {
        self.thread_parent = thread_parent;
        self.reply_target = reply_target;
        self
    }
    pub(crate) fn source(&self) -> &MessageRef {
        &self.source
    }
    pub(crate) fn author(&self) -> &ActorRef {
        &self.author
    }
    pub(crate) fn author_name(&self) -> &str {
        &self.author_name
    }
    pub(crate) fn content(&self) -> &ObservedText {
        &self.content
    }
    pub(crate) fn occurred_at(&self) -> &Timestamp {
        &self.occurred_at
    }
    pub(crate) fn thread_parent(&self) -> Option<&ConversationRef> {
        self.thread_parent.as_ref()
    }
    pub(crate) fn reply_target(&self) -> Option<&MessageRef> {
        self.reply_target.as_ref()
    }
}

#[derive(Clone, Debug)]
pub(crate) enum OrdinaryEvent {
    Message(Box<MessageCreated>),
    MessageEdited(Box<MessageEdited>),
    MessageDeleted {
        source: MessageRef,
        thread_parent: Option<ConversationRef>,
    },
    ReactionAdded {
        source: MessageRef,
        author: ActorRef,
        author_name: String,
        emoji: String,
        self_react: bool,
    },
}
impl OrdinaryEvent {
    pub(crate) fn source(&self) -> &MessageRef {
        match self {
            Self::Message(message) => message.source(),
            Self::MessageEdited(edit) => edit.source(),
            Self::MessageDeleted { source, .. } | Self::ReactionAdded { source, .. } => source,
        }
    }
    pub(crate) fn thread_parent(&self) -> Option<&ConversationRef> {
        match self {
            Self::Message(message) => message.thread_parent(),
            Self::MessageEdited(edit) => edit.thread_parent(),
            Self::MessageDeleted { thread_parent, .. } => thread_parent.as_ref(),
            Self::ReactionAdded { .. } => None,
        }
    }
    /// Whether the author offered evidence: the text ends in an exact
    /// terminal locator marker.
    pub(crate) fn offers_evidence(&self) -> bool {
        match self {
            Self::Message(message) => !message.content().locators().is_empty(),
            Self::MessageEdited(edit) => !edit.content().locators().is_empty(),
            Self::MessageDeleted { .. } | Self::ReactionAdded { .. } => false,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct PermissionRequestId(String);
impl PermissionRequestId {
    pub(crate) fn new(value: String) -> Result<Self, ControlError> {
        if value.is_empty() {
            Err(ControlError {
                kind: ControlErrorKind::EmptyPermission,
            })
        } else {
            Ok(Self(value))
        }
    }
    pub(crate) fn as_str(&self) -> &str {
        &self.0
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum PermissionDecision {
    Granted,
    Denied,
}
pub(crate) use tracing::Level as TraceLevel;
#[derive(Clone, Debug)]
pub(crate) enum CoordinationNotice {
    Done {
        claimed: MessageRef,
        responder: ActorRef,
        reply: MessageRef,
    },
    Promoted {
        claimed: MessageRef,
    },
}
#[derive(Clone, Debug)]
pub(crate) enum ControlEvent {
    Permission {
        request: PermissionRequestId,
        decision: PermissionDecision,
    },
    Trace {
        level: TraceLevel,
        target: String,
        message: String,
        fields: Vec<(String, String)>,
    },
    ConfigurationRejected {
        display_error: String,
    },
    Coordination(Box<CoordinationNotice>),
}
#[derive(Debug, Error)]
#[error("invalid control event: {kind}")]
pub(crate) struct ControlError {
    #[source]
    pub(crate) kind: ControlErrorKind,
}
#[derive(Debug, Error)]
pub(crate) enum ControlErrorKind {
    #[error("permission request must not be empty")]
    EmptyPermission,
}
