//! Discord ingress conversion into scoped, typed live deliveries.

use super::{
    events::{MessageEvent, NotificationEvent},
    ids::{actor_ref, conversation_ref, message_ref},
};
use crate::{
    bell_rings,
    coordination::CoordinationEvent,
    core::{
        ActorId, ActorRef, Availability, ConversationId, ConversationRef, MessageId, MessageRef,
        ModuleInstanceId, UnavailableReason,
        context::SenderObservation,
        delivery::{Delivery, PresentationContext},
        events::{
            BellObservation, BellStatus, ControlError, ControlEvent, CoordinationNotice,
            MessageCreated, MessageEdited, OrdinaryEvent, PermissionDecision, PermissionRequestId,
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
    let status = event.bells_status.map(|status| match status {
        bell_rings::BellStatus::Ok => BellStatus::Ok,
        bell_rings::BellStatus::PartialTimeout => BellStatus::PartialTimeout,
        bell_rings::BellStatus::PartialError => BellStatus::PartialError,
        bell_rings::BellStatus::Timeout => BellStatus::Timeout,
        bell_rings::BellStatus::Error => BellStatus::Error,
    });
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
    .with_context(
        event
            .thread_parent_id
            .map(|id| conversation_ref(module, id)),
        reply,
    )
    .with_bells(BellObservation::new(event.bells, status))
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
            ),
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
            let channel = ConversationRef::new(
                module.clone(),
                ConversationId::numeric(event.channel_id().into()),
            );
            let claimed = MessageRef::new(
                channel.clone(),
                MessageId::numeric(event.message_id().into()),
            );
            let notice = match event {
                CoordinationEvent::Done {
                    bot_id,
                    reply_message_id,
                    ..
                } => CoordinationNotice::Done {
                    claimed,
                    responder: ActorRef::new(module.clone(), ActorId::numeric(bot_id.into())),
                    reply: MessageRef::new(channel, MessageId::numeric(reply_message_id.into())),
                },
                CoordinationEvent::Promoted { .. } => CoordinationNotice::Promoted { claimed },
            };
            ConvertedEvent::Control(ControlEvent::Coordination(Box::new(notice)))
        }
    })
}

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
        ConvertedEvent::Control(_) => Err(DeliveryConversionError {
            kind: DeliveryConversionErrorKind::MixedControl,
        }),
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
    #[error("a control event cannot be included in an ordinary batch")]
    MixedControl,
}
#[cfg(test)]
#[path = "delivery_tests.rs"]
mod tests;
