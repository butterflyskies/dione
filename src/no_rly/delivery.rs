//! Typed publication failures and the private state required to resume a send.

use crate::{
    contradictionary::DiaryRecord,
    discord::{FenceContext, chunker::FenceChunkError},
    oneshot::classify_rest_error,
    slack::SlackRuntimeErrorKind,
};
use serde::{Serialize, Serializer};
use serenity::model::id::{ChannelId, MessageId};
use thiserror::Error;

/// The cause of a failed publication attempt.
#[derive(Debug, Error)]
pub enum DeliveryCause {
    /// Current policy denied the destination.
    #[error("channel {0} is not a permitted outbound target")]
    OutboundDenied(ChannelId),
    /// Discord could not say whether the destination is a permitted thread.
    #[error("could not look up channel {channel} at Discord, so it stays refused: {source}")]
    OutboundLookup {
        /// The channel looked up.
        channel: ChannelId,
        /// Original Discord error.
        #[source]
        source: Box<serenity::Error>,
    },
    /// A held reply could not claim its target: another seat is answering it,
    /// or the coordinator that refuses when unreachable could not be reached.
    #[error("{0}")]
    Claim(String),
    /// Fence-preserving chunking could not fit the message.
    #[error(transparent)]
    Chunking(#[from] FenceChunkError),
    /// Splitting the message would leave hand-written marker syntax at the end
    /// of a part, where a reader takes it for one Dione attached.
    #[error(
        "part {part} of this message would end in a raw sentex locator; put the locator inside quoted or fenced content, or move it"
    )]
    SentexEndsChunk {
        /// One-based position of the first such part.
        part: usize,
    },
    /// A forum post opens with one message, and this text doesn't make one.
    #[error(
        "a forum post opens with one Discord message, and this text makes {parts}, so nothing was posted: it needs some text, and what doesn't fit can go in replies in the post"
    )]
    ForumPostSize {
        /// How many messages the text makes.
        parts: usize,
    },
    /// Discord rejected a chunk.
    #[error("failed to send chunk {index}: {source}")]
    ChunkSend {
        /// Zero-based chunk index.
        index: usize,
        /// Original Discord error.
        #[source]
        source: Box<serenity::Error>,
    },
    /// A Slack message was held, and this process has no Slack bridge to send it.
    #[error("Slack is not connected")]
    SlackUnavailable,
    /// The Slack bridge refused or failed the reply.
    #[error("Slack reply failed: {}", .0.kind)]
    Slack(#[source] Box<crate::slack::SlackRuntimeError>),
    /// A Slack reply posted some chunks, and a later one failed.
    #[error(transparent)]
    SlackPartial(crate::slack::SlackPartialFailure),
}

impl DeliveryCause {
    /// Whether the send stopped without reporting what it posted. The Slack
    /// bridge posts from its own task, so a panic there arrives as an error.
    pub(crate) fn is_interrupted(&self) -> bool {
        matches!(self, Self::Slack(error) if matches!(error.kind, SlackRuntimeErrorKind::ReplyTask(_)))
    }

    /// True when a failed Discord send cannot prove that no message was
    /// created, so the sender has to look before sending again.
    pub(crate) fn may_have_posted(&self) -> bool {
        match self {
            // A body that will not decode follows a 2xx: the message exists.
            // The empty token is safe here, as the detail is dropped.
            Self::ChunkSend { source, .. } => {
                matches!(**source, serenity::Error::Json(_))
                    || classify_rest_error(source, "").class.post_is_ambiguous()
            }
            Self::OutboundDenied(_)
            | Self::OutboundLookup { .. }
            | Self::Claim(_)
            | Self::Chunking(_)
            | Self::SentexEndsChunk { .. }
            | Self::ForumPostSize { .. }
            | Self::SlackUnavailable
            | Self::Slack(_)
            | Self::SlackPartial(_) => false,
        }
    }
}

/// At least one message published by an attempt, in delivery order:
/// Discord message IDs by default, or Slack chunk timestamps.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PostedMessages<Id = MessageId> {
    first: Id,
    rest: Vec<Id>,
}

impl<Id: Clone> PostedMessages<Id> {
    /// Construct nonempty progress from its first message and remaining messages.
    pub fn new(first: Id, rest: Vec<Id>) -> Self {
        Self { first, rest }
    }

    /// The first published message.
    pub fn first(&self) -> Id {
        self.first.clone()
    }

    /// All published messages in delivery order.
    pub fn iter(&self) -> impl Iterator<Item = Id> + '_ {
        std::iter::once(&self.first)
            .chain(self.rest.iter())
            .cloned()
    }

    /// The number of published messages, at least one.
    pub(crate) fn len(&self) -> usize {
        1 + self.rest.len()
    }

    /// Records a message published after the others.
    pub(crate) fn push(&mut self, id: Id) {
        self.rest.push(id);
    }
}

/// Serialized as the list of messages, in delivery order.
impl<Id: Serialize> Serialize for PostedMessages<Id> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(std::iter::once(&self.first).chain(self.rest.iter()))
    }
}

/// Progress made by this attempt, excluding earlier retries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeliveryProgress {
    /// No message was published.
    None,
    /// One or more messages were published.
    Partial(PostedMessages),
    /// One or more Slack chunks were posted, by their `ts`, earlier
    /// attempts included. Boxed to keep failures that carry it small.
    Slack(Box<PostedMessages<crate::slack::SlackTs>>),
}

/// An attempt that published nothing.
#[derive(Debug, Error)]
#[error("{cause}")]
pub struct TotalFailure {
    #[source]
    pub(crate) cause: DeliveryCause,
    pub(crate) diary: Vec<DiaryRecord>,
}

/// An attempt that must resume from a private remainder.
#[derive(Debug, Error)]
#[error("{cause}")]
pub struct PartialFailure {
    #[source]
    pub(crate) cause: DeliveryCause,
    pub(crate) sent: PostedMessages,
    pub(crate) remainder: String,
    pub(crate) diary: Vec<DiaryRecord>,
    /// Fence state active before `remainder`, so a retry renders it the same
    /// way. Boxed to keep failures small.
    pub(crate) fence: Option<Box<FenceContext>>,
}

/// A failed attempt with structurally valid retry state.
#[derive(Debug, Error)]
pub enum DeliverError {
    /// Nothing was published.
    #[error(transparent)]
    Total(TotalFailure),
    /// Some chunks were published; retry state is retained privately.
    #[error(transparent)]
    Partial(PartialFailure),
}

impl DeliverError {
    /// Construct a failure before publication.
    pub fn total(cause: DeliveryCause) -> Self {
        Self::total_with_diary(cause, Vec::new())
    }

    pub(crate) fn total_with_diary(cause: DeliveryCause, diary: Vec<DiaryRecord>) -> Self {
        Self::Total(TotalFailure { cause, diary })
    }

    /// Construct a partial failure with required nonempty progress and retry content.
    pub(crate) fn partial(
        cause: DeliveryCause,
        sent: PostedMessages,
        remainder: String,
        diary: Vec<DiaryRecord>,
        fence: Option<FenceContext>,
    ) -> Self {
        Self::Partial(PartialFailure {
            cause,
            sent,
            remainder,
            diary,
            fence: fence.map(Box::new),
        })
    }

    /// The original failure cause.
    pub fn cause(&self) -> &DeliveryCause {
        match self {
            Self::Total(failure) => &failure.cause,
            Self::Partial(failure) => &failure.cause,
        }
    }

    /// The cause alone, once the retry state is no longer wanted.
    pub(crate) fn into_cause(self) -> DeliveryCause {
        match self {
            Self::Total(failure) => failure.cause,
            Self::Partial(failure) => failure.cause,
        }
    }

    /// Progress made by this attempt.
    pub fn progress(&self) -> DeliveryProgress {
        match self {
            Self::Total(_) => DeliveryProgress::None,
            Self::Partial(failure) => DeliveryProgress::Partial(failure.sent.clone()),
        }
    }
}
