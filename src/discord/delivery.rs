//! Discord ingress conversion into scoped, typed live deliveries.

use super::{
    events::{MessageEvent, NotificationEvent},
    ids::{actor_ref, conversation_ref, message_ref},
};
#[cfg(test)]
use crate::core::delivery::{Delivery, PresentationContext};
use crate::{
    attention::types::SourceAuthorKind,
    coordination::CoordinationEvent,
    core::{
        Availability, ModuleInstanceId, UnavailableReason,
        context::SenderObservation,
        events::{
            BellObservation, ControlError, ControlEvent, CoordinationNotice, MessageCreated,
            MessageEdited, OrdinaryEvent, PermissionDecision, PermissionRequestId,
            ReplyObservation,
        },
    },
};
use thiserror::Error;

pub(crate) enum ConvertedEvent {
    Ordinary(OrdinaryEvent),
    Control(ControlEvent),
}

pub(crate) fn message(module: &ModuleInstanceId, event: MessageEvent) -> MessageCreated {
    let sender_verified = event.author_kind != SourceAuthorKind::Unknown;
    let thread_starter = event
        .thread_parent_id
        .zip(event.thread_starter_message_id)
        .map(|(parent, id)| message_ref(module, parent, id));
    let reply = ReplyObservation::new(
        event
            .reply_to_message_id
            .map(|id| message_ref(module, event.chat_id, id)),
        event.reply_to_user_id.map(|id| actor_ref(module, id)),
        event.reply_to_user,
        event.reply_to_content_preview,
    );
    MessageCreated::new(
        message_ref(module, event.chat_id, event.message_id),
        SenderObservation::new(
            actor_ref(module, event.user_id),
            event.user,
            Availability::Unavailable(UnavailableReason::NotReported),
            Availability::Unavailable(UnavailableReason::NotResolved),
        ),
        event.content,
        event.timestamp,
    )
    .with_attachments(event.attachments, event.is_voice_message)
    .with_embeds(event.embeds)
    .with_context(
        event
            .thread_parent_id
            .map(|id| conversation_ref(module, id)),
        reply,
    )
    .with_thread_starter(thread_starter)
    .with_bells(BellObservation::new(event.bells, event.bells_status))
    .with_forwarded(event.forwarded)
    .with_sender_verified(sender_verified)
}

pub(crate) fn convert(
    module: &ModuleInstanceId,
    event: NotificationEvent,
) -> Result<ConvertedEvent, DeliveryConversionError> {
    Ok(match event {
        NotificationEvent::Message(event) => {
            ConvertedEvent::Ordinary(OrdinaryEvent::Message(Box::new(message(module, event))))
        }
        NotificationEvent::MessageEdit {
            chat_id,
            message_id,
            user,
            user_id,
            sender_verified,
            new_content,
            timestamp,
            thread_parent_id,
            reply_to_message_id,
        } => ConvertedEvent::Ordinary(OrdinaryEvent::MessageEdited(Box::new(
            MessageEdited::new(
                message_ref(module, chat_id, message_id),
                actor_ref(module, user_id),
                user,
                new_content,
                timestamp,
            )
            .with_context(
                thread_parent_id.map(|id| conversation_ref(module, id)),
                reply_to_message_id.map(|id| message_ref(module, chat_id, id)),
            )
            .with_sender_verified(sender_verified),
        ))),
        NotificationEvent::MessageDelete {
            chat_id,
            message_id,
            thread_parent_id,
        } => ConvertedEvent::Ordinary(OrdinaryEvent::MessageDeleted {
            source: message_ref(module, chat_id, message_id),
            thread_parent: thread_parent_id.map(|id| conversation_ref(module, id)),
        }),
        NotificationEvent::Reaction {
            chat_id,
            message_id,
            user,
            user_id,
            emoji,
            self_react,
        } => ConvertedEvent::Ordinary(OrdinaryEvent::ReactionAdded {
            source: message_ref(module, chat_id, message_id),
            author: actor_ref(module, user_id),
            author_name: user,
            emoji,
            self_react,
        }),
        NotificationEvent::PermissionResponse {
            request_id,
            granted,
        } => ConvertedEvent::Control(ControlEvent::Permission {
            request: PermissionRequestId::new(request_id).map_err(control_error)?,
            decision: if granted {
                PermissionDecision::Granted
            } else {
                PermissionDecision::Denied
            },
        }),
        NotificationEvent::Trace {
            level,
            target,
            message,
            fields,
        } => ConvertedEvent::Control(ControlEvent::Trace {
            level,
            target,
            message,
            fields,
        }),
        NotificationEvent::ConfigError { error } => {
            ConvertedEvent::Control(ControlEvent::ConfigurationRejected {
                display_error: error,
            })
        }
        NotificationEvent::Coordination(event) => {
            let claimed = message_ref(module, event.channel_id(), event.message_id());
            let notice = match event {
                CoordinationEvent::Done {
                    channel_id,
                    bot_id,
                    reply_message_id,
                    ..
                } => CoordinationNotice::Done {
                    claimed,
                    responder: actor_ref(module, bot_id),
                    reply: message_ref(module, channel_id, reply_message_id),
                },
                CoordinationEvent::Promoted { .. } => CoordinationNotice::Promoted { claimed },
            };
            ConvertedEvent::Control(ControlEvent::Coordination(Box::new(notice)))
        }
    })
}

/// Test fixture: one Discord event as the live path delivers it alone.
#[cfg(test)]
pub(crate) fn single(
    module: &ModuleInstanceId,
    event: NotificationEvent,
    presentation: PresentationContext,
) -> Result<Delivery, DeliveryConversionError> {
    Ok(match convert(module, event)? {
        ConvertedEvent::Ordinary(event) => Delivery::single(event, presentation),
        ConvertedEvent::Control(event) => Delivery::control(event, presentation),
    })
}

/// Test fixture: Discord events coalesced as the live path flushes them.
/// A control never reaches a batch, so offering one is a fixture bug.
#[cfg(test)]
pub(crate) fn batch(
    module: &ModuleInstanceId,
    first: NotificationEvent,
    rest: Vec<NotificationEvent>,
    presentation: PresentationContext,
) -> Result<Delivery, DeliveryConversionError> {
    if rest.is_empty() {
        return single(module, first, presentation);
    }
    let ordinary = |event| match convert(module, event)? {
        ConvertedEvent::Ordinary(event) => Ok(event),
        ConvertedEvent::Control(_) => panic!("a control event cannot join an ordinary batch"),
    };
    let first = ordinary(first)?;
    let rest = rest
        .into_iter()
        .map(ordinary)
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Delivery::batch(first, rest, presentation))
}

fn control_error(source: ControlError) -> DeliveryConversionError {
    DeliveryConversionError {
        kind: DeliveryConversionErrorKind::Control(source),
    }
}
#[derive(Debug, Error)]
#[error("cannot convert Discord delivery: {kind}")]
pub(crate) struct DeliveryConversionError {
    #[source]
    kind: DeliveryConversionErrorKind,
}
#[derive(Debug, Error)]
enum DeliveryConversionErrorKind {
    #[error(transparent)]
    Control(#[from] ControlError),
}
#[cfg(test)]
#[path = "delivery_tests.rs"]
mod tests;
