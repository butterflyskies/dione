//! Provider-independent scheduling with per-conversation FIFO and burst limits.

use crate::core::{ConversationRef, events::OrdinaryEvent};
use std::{
    collections::{BTreeMap, VecDeque, btree_map::Entry},
    time::Duration,
};
use thiserror::Error;
use tokio::time::Instant;

pub(crate) const IMMEDIATE_BURST_LIMIT: u8 = 4;
const IMMEDIATE_BURST_WINDOW: tokio::time::Duration = tokio::time::Duration::from_secs(1);

/// Per-conversation scheduling buffer, keyed by each event's source conversation.
#[derive(Default)]
pub(crate) struct DeliveryBuffer {
    conversations: BTreeMap<ConversationRef, ConversationBuffer>,
    immediate_budget: BTreeMap<ConversationRef, ImmediateBudget>,
}

struct ConversationBuffer {
    events: VecDeque<OrdinaryEvent>,
    flush_at: Instant,
}

struct ImmediateBudget {
    window_started: Instant,
    used: u8,
}

/// Result of offering an event to the buffer.
#[must_use]
pub(crate) enum BufferResult {
    /// Event should be forwarded now, after its older same-conversation
    /// events in `preceding`, which may be empty.
    Immediate {
        preceding: Vec<OrdinaryEvent>,
        event: Box<OrdinaryEvent>,
    },
    /// Event was buffered; will be flushed at the conversation's deadline.
    Buffered,
    /// The required deadline was unrepresentable; the offered event is returned.
    Rejected {
        /// The event that remains owned by the caller.
        event: Box<OrdinaryEvent>,
        /// The delay that could not produce a deadline.
        error: DeadlineError,
    },
}

/// A delay that cannot produce a scheduling deadline.
#[derive(Debug, Error)]
#[error("invalid scheduling delay {delay:?}")]
pub(crate) struct DeadlineError {
    /// The offered delay.
    pub delay: Duration,
    /// The deadline construction failure.
    #[source]
    pub kind: DeadlineErrorKind,
}

/// Deadline construction failures.
#[derive(Debug, Error, Eq, PartialEq)]
pub(crate) enum DeadlineErrorKind {
    /// The deadline is outside the clock's representable range.
    #[error("delay exceeds the clock range")]
    OutOfRange,
}

impl DeliveryBuffer {
    /// Creates an empty scheduler.
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Offers an event under its source conversation. A zero delay, or an
    /// `immediate_eligible` event within the conversation's burst budget,
    /// returns at once with the conversation's queue as its predecessors.
    /// Returns the event if a required new deadline exceeds the clock's range.
    /// Existing queues retain their deadline.
    pub(crate) fn buffer_event(
        &mut self,
        event: OrdinaryEvent,
        delay: Duration,
        immediate_eligible: bool,
    ) -> BufferResult {
        let conversation = event.source().conversation().clone();
        if delay.is_zero()
            || (immediate_eligible
                && self.claim_immediate_budget(conversation.clone(), Instant::now()))
        {
            return BufferResult::Immediate {
                preceding: self.take(&conversation),
                event: Box::new(event),
            };
        }
        let buf = match self.conversations.entry(conversation) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                let Some(flush_at) = Instant::now().checked_add(delay) else {
                    return BufferResult::Rejected {
                        event: Box::new(event),
                        error: DeadlineError {
                            delay,
                            kind: DeadlineErrorKind::OutOfRange,
                        },
                    };
                };
                entry.insert(ConversationBuffer {
                    events: VecDeque::new(),
                    flush_at,
                })
            }
        };
        buf.events.push_back(event);
        BufferResult::Buffered
    }

    fn claim_immediate_budget(&mut self, conversation: ConversationRef, now: Instant) -> bool {
        self.immediate_budget.retain(|_, budget| {
            now.saturating_duration_since(budget.window_started) < IMMEDIATE_BURST_WINDOW
        });
        let budget = self
            .immediate_budget
            .entry(conversation)
            .or_insert(ImmediateBudget {
                window_started: now,
                used: 0,
            });
        if budget.used >= IMMEDIATE_BURST_LIMIT {
            return false;
        }
        budget.used += 1;
        true
    }

    /// Removes a conversation's queued events in FIFO order, so an event
    /// that must go out now can follow them.
    pub(crate) fn take(&mut self, conversation: &ConversationRef) -> Vec<OrdinaryEvent> {
        self.conversations
            .remove(conversation)
            .map_or_else(Vec::new, |buffer| buffer.events.into_iter().collect())
    }

    /// Re-insert events that could not be delivered. Events are prepended
    /// to their conversation's buffer in original order so `flush_all` will
    /// include them. New queues are due immediately; existing queues retain
    /// their deadline.
    ///
    /// Requeued events bypass the delay and immediate-delivery policy.
    pub(crate) fn requeue(&mut self, events: Vec<OrdinaryEvent>) {
        for event in events.into_iter().rev() {
            let buf = self
                .conversations
                .entry(event.source().conversation().clone())
                .or_insert_with(|| ConversationBuffer {
                    events: VecDeque::new(),
                    flush_at: Instant::now(),
                });
            buf.events.push_front(event);
        }
    }

    /// Returns the earliest flush deadline across all non-empty conversation
    /// buffers, or `None` if no events are buffered.
    pub(crate) fn next_flush_deadline(&self) -> Option<Instant> {
        self.conversations
            .values()
            .filter(|b| !b.events.is_empty())
            .map(|b| b.flush_at)
            .min()
    }

    /// Drain all buffered events regardless of deadline (used on shutdown).
    ///
    /// Events are sorted by provider, module slot, and local conversation identity,
    /// with FIFO preserved within each conversation. Numeric local identities sort
    /// numerically before opaque identities, which sort lexicographically.
    pub(crate) fn flush_all(&mut self) -> Vec<OrdinaryEvent> {
        let mut flushed = Vec::new();
        let conversations = std::mem::take(&mut self.conversations);
        for (_, buf) in conversations {
            flushed.extend(buf.events);
        }
        flushed
    }

    /// Drains due conversations in the same complete-key order as `flush_all`.
    pub(crate) fn flush_ready(&mut self, now: Instant) -> Vec<OrdinaryEvent> {
        let mut flushed = Vec::new();

        let ready_conversations: Vec<ConversationRef> = self
            .conversations
            .iter()
            .filter(|(_, b)| !b.events.is_empty() && now >= b.flush_at)
            .map(|(k, _)| k.clone())
            .collect();

        for conversation in ready_conversations {
            if let Some(buf) = self.conversations.get_mut(&conversation) {
                flushed.extend(buf.events.drain(..));
            }
        }

        self.conversations.retain(|_, b| !b.events.is_empty());

        flushed
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::{
        ActorId, ActorRef, ConversationId, MessageId, MessageRef, ModuleInstanceId, ModuleSlotId,
        ProviderId,
    };
    use std::num::NonZeroU64;

    fn room(instance: &str, local: ConversationId) -> ConversationRef {
        ConversationRef::new(
            ModuleInstanceId::new(
                ProviderId::new("fake").unwrap(),
                ModuleSlotId::new(instance).unwrap(),
            ),
            local,
        )
    }

    fn numeric(value: u64) -> ConversationId {
        ConversationId::numeric(NonZeroU64::new(value).unwrap())
    }

    /// An ordinary event in `room` whose emoji names it in assertions.
    fn event(room: &ConversationRef, text: &str) -> OrdinaryEvent {
        OrdinaryEvent::ReactionAdded {
            source: MessageRef::new(room.clone(), MessageId::numeric(NonZeroU64::MIN)),
            author: ActorRef::new(room.module().clone(), ActorId::numeric(NonZeroU64::MIN)),
            author_name: "author".to_owned(),
            emoji: text.to_owned(),
            self_react: false,
        }
    }

    fn text(event: &OrdinaryEvent) -> &str {
        match event {
            OrdinaryEvent::ReactionAdded { emoji, .. } => emoji,
            OrdinaryEvent::Message(_)
            | OrdinaryEvent::MessageEdited(_)
            | OrdinaryEvent::MessageDeleted { .. } => panic!("reaction fixture"),
        }
    }

    fn texts(events: Vec<OrdinaryEvent>) -> Vec<String> {
        events.iter().map(|event| text(event).to_owned()).collect()
    }

    #[tokio::test(start_paused = true)]
    async fn unrepresentable_deadline_returns_payload_without_changing_queues() {
        let existing = room("one", numeric(42));
        let rejected = room("two", numeric(42));
        let mut buffer = DeliveryBuffer::new();
        assert!(matches!(
            buffer.buffer_event(event(&existing, "first"), Duration::from_secs(5), false),
            BufferResult::Buffered
        ));
        let deadline = buffer.next_flush_deadline();
        let BufferResult::Rejected {
            event: returned,
            error,
        } = buffer.buffer_event(event(&rejected, "rejected"), Duration::MAX, false)
        else {
            panic!("an unrepresentable deadline must return the offered payload");
        };
        assert_eq!(error.kind, DeadlineErrorKind::OutOfRange);
        assert_eq!(error.delay, Duration::MAX);
        assert_eq!(text(&returned), "rejected");
        assert_eq!(returned.source().conversation(), &rejected);
        assert_eq!(buffer.next_flush_deadline(), deadline);
        assert!(buffer.flush_ready(Instant::now()).is_empty());
        assert!(matches!(
            buffer.buffer_event(*returned, Duration::from_secs(2), false),
            BufferResult::Buffered
        ));
        tokio::time::advance(Duration::from_secs(2)).await;
        assert_eq!(texts(buffer.flush_ready(Instant::now())), ["rejected"]);
        assert_eq!(buffer.next_flush_deadline(), deadline);
        tokio::time::advance(Duration::from_secs(3)).await;
        assert_eq!(texts(buffer.flush_ready(Instant::now())), ["first"]);
        assert!(buffer.next_flush_deadline().is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn queued_events_keep_the_original_deadline_when_later_delay_is_unrepresentable() {
        let conversation = room("one", numeric(42));
        let mut buffer = DeliveryBuffer::new();
        assert!(matches!(
            buffer.buffer_event(event(&conversation, "first"), Duration::from_secs(5), false),
            BufferResult::Buffered
        ));
        let deadline = buffer.next_flush_deadline();
        assert!(matches!(
            buffer.buffer_event(event(&conversation, "second"), Duration::MAX, false),
            BufferResult::Buffered
        ));
        assert_eq!(buffer.next_flush_deadline(), deadline);
        tokio::time::advance(Duration::from_secs(5)).await;
        assert_eq!(
            texts(buffer.flush_ready(Instant::now())),
            ["first", "second"]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn immediate_events_ignore_delays_that_do_not_need_deadlines() {
        let conversation = room("one", numeric(42));
        let mut buffer = DeliveryBuffer::new();
        for _ in 0..IMMEDIATE_BURST_LIMIT {
            let BufferResult::Immediate { preceding, event } =
                buffer.buffer_event(event(&conversation, "immediate"), Duration::MAX, true)
            else {
                panic!("admitted immediate events do not need deadlines");
            };
            assert!(preceding.is_empty());
            assert_eq!(text(&event), "immediate");
        }
        let BufferResult::Rejected {
            event: returned, ..
        } = buffer.buffer_event(event(&conversation, "overflow"), Duration::MAX, true)
        else {
            panic!("burst overflow needs a representable deadline");
        };
        assert_eq!(text(&returned), "overflow");
        assert!(buffer.next_flush_deadline().is_none());
        assert!(buffer.flush_all().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn same_local_id_in_separate_instances_has_independent_deadlines() {
        let first = room("one", numeric(42));
        let second = room("two", numeric(42));
        let mut buffer = DeliveryBuffer::new();
        assert!(matches!(
            buffer.buffer_event(event(&first, "first"), Duration::from_secs(1), false),
            BufferResult::Buffered
        ));
        assert!(matches!(
            buffer.buffer_event(event(&second, "second"), Duration::from_secs(2), false),
            BufferResult::Buffered
        ));
        tokio::time::advance(Duration::from_secs(1)).await;
        assert_eq!(texts(buffer.flush_ready(Instant::now())), ["first"]);
        assert_eq!(texts(buffer.flush_all()), ["second"]);
    }

    #[tokio::test(start_paused = true)]
    async fn immediate_budgets_are_scoped_per_conversation() {
        let first = room("one", numeric(42));
        let second = room("two", numeric(42));
        let mut buffer = DeliveryBuffer::new();
        for _ in 0..4 {
            assert!(matches!(
                buffer.buffer_event(event(&first, "burst"), Duration::from_secs(5), true),
                BufferResult::Immediate { .. }
            ));
        }
        assert!(matches!(
            buffer.buffer_event(event(&first, "overflow"), Duration::from_secs(5), true),
            BufferResult::Buffered
        ));
        assert!(matches!(
            buffer.buffer_event(event(&second, "independent"), Duration::from_secs(5), true),
            BufferResult::Immediate { .. }
        ));
        assert_eq!(texts(buffer.flush_all()), ["overflow"]);
        assert!(buffer.next_flush_deadline().is_none());
    }

    #[test]
    fn numeric_order_and_opaque_identity_survive_shutdown_drain() {
        let mut buffer = DeliveryBuffer::new();
        for (local, text) in [
            (numeric(10), "ten"),
            (ConversationId::opaque("2").unwrap(), "opaque two"),
            (numeric(2), "two"),
            (numeric(2), "two again"),
        ] {
            assert!(matches!(
                buffer.buffer_event(
                    event(&room("one", local), text),
                    Duration::from_secs(5),
                    false
                ),
                BufferResult::Buffered
            ));
        }
        assert_eq!(
            texts(buffer.flush_all()),
            ["two", "two again", "ten", "opaque two"]
        );
        assert!(buffer.flush_all().is_empty());
        assert!(buffer.next_flush_deadline().is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn requeue_preserves_failed_tail_fifo_and_existing_deadline() {
        let conversation = room("one", numeric(42));
        let mut buffer = DeliveryBuffer::new();
        assert!(matches!(
            buffer.buffer_event(event(&conversation, "later"), Duration::from_secs(5), false),
            BufferResult::Buffered
        ));
        let deadline = buffer.next_flush_deadline();
        buffer.requeue(vec![
            event(&conversation, "failed"),
            event(&conversation, "unattempted"),
        ]);
        assert_eq!(buffer.next_flush_deadline(), deadline);
        assert!(buffer.flush_ready(Instant::now()).is_empty());
        assert_eq!(
            texts(buffer.flush_all()),
            ["failed", "unattempted", "later"]
        );
        buffer.requeue(vec![event(&conversation, "retry")]);
        assert_eq!(texts(buffer.flush_ready(Instant::now())), ["retry"]);
    }

    #[test]
    fn immediate_event_drains_only_its_own_predecessors() {
        let first = room("one", numeric(42));
        let second = room("two", numeric(42));
        let mut buffer = DeliveryBuffer::new();
        for (conversation, text) in [(&first, "first"), (&first, "second"), (&second, "other")] {
            assert!(matches!(
                buffer.buffer_event(event(conversation, text), Duration::from_secs(5), false),
                BufferResult::Buffered
            ));
        }
        let BufferResult::Immediate { preceding, event } =
            buffer.buffer_event(event(&first, "immediate"), Duration::from_secs(5), true)
        else {
            panic!("predecessors must flush first");
        };
        assert_eq!(texts(preceding), ["first", "second"]);
        assert_eq!(text(&event), "immediate");
        assert_eq!(texts(buffer.flush_all()), ["other"]);
    }

    #[test]
    fn take_drains_only_the_named_conversation_in_fifo_order() {
        let first = room("one", numeric(42));
        let second = room("two", numeric(42));
        let mut buffer = DeliveryBuffer::new();
        for (conversation, text) in [(&first, "first"), (&second, "other"), (&first, "second")] {
            assert!(matches!(
                buffer.buffer_event(event(conversation, text), Duration::from_secs(5), false),
                BufferResult::Buffered
            ));
        }
        assert_eq!(texts(buffer.take(&first)), ["first", "second"]);
        assert!(buffer.take(&first).is_empty());
        assert_eq!(texts(buffer.flush_all()), ["other"]);
    }
}
