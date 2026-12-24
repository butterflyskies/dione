//! The version 1 `omp-inbox.json` reader, kept while version 1 files can
//! still hold pending entries. Version 1 stored platform payloads, so this is
//! the one host-side path that names a platform. Nothing writes version 1.
use crate::{
    delivery::{BoxError, InboxEvent, ProviderEventKey},
    durable::{CodecError, ConsumerId, EventId, QueueSnapshot},
    harness::inbox_codec::{self, Entry, FormatError, InboxCodec, Lease, Snapshot, invalid},
    slack::{SlackMessage, SlackReplyHandle},
    teams::{
        ActivityId, ActorId, BotId, ConversationId, ReplyHandle, TenantId,
        reply_store::TeamsEventKey, runtime::inbox_event,
    },
    timestamp::Timestamp,
};
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct V1Entry {
    id: EventId,
    payload: OmpPayload,
    replay_key: ProviderEventKey,
    consumer_id: ConsumerId,
    endpoint: String,
    lease: Option<Lease>,
}

#[derive(Deserialize)]
#[serde(tag = "provider", rename_all = "snake_case", deny_unknown_fields)]
enum OmpPayload {
    Teams {
        content: String,
        message_id: ActivityId,
        conversation_id: ConversationId,
        channel_id: String,
        user_id: ActorId,
        bot_id: BotId,
        tenant_id: TenantId,
        reply_handle: ReplyHandle,
        timestamp: Timestamp,
    },
    Slack {
        message: SlackMessage,
        reply_handle: SlackReplyHandle,
        timestamp: Timestamp,
    },
}

impl OmpPayload {
    fn key(&self) -> ProviderEventKey {
        match self {
            Self::Teams {
                tenant_id,
                bot_id,
                conversation_id,
                message_id,
                ..
            } => ProviderEventKey::teams(
                tenant_id.clone(),
                bot_id.clone(),
                conversation_id.clone(),
                message_id.clone(),
            ),
            Self::Slack { message, .. } => message.key(),
        }
    }

    /// The same event the platform builds today, so replay renders the same
    /// frame and refuses what the platform refuses.
    fn into_event(self) -> Result<InboxEvent, CodecError> {
        match self {
            Self::Slack {
                message,
                reply_handle,
                timestamp,
            } => message
                .inbox_event(&reply_handle, &timestamp)
                .map_err(payload),
            Self::Teams {
                content,
                message_id,
                conversation_id,
                channel_id,
                user_id,
                bot_id,
                tenant_id,
                reply_handle,
                timestamp,
            } => {
                let key = TeamsEventKey {
                    tenant_id,
                    bot_id,
                    conversation_id,
                    activity_id: message_id,
                };
                inbox_event(
                    &key,
                    &channel_id,
                    &user_id,
                    content,
                    &reply_handle,
                    &timestamp,
                )
                .map_err(payload)
            }
        }
    }
}

fn payload(error: impl Into<BoxError>) -> CodecError {
    invalid(FormatError::Payload(error.into()))
}

pub(super) fn decode(
    codec: &InboxCodec,
    bytes: &[u8],
) -> Result<QueueSnapshot<InboxEvent, ProviderEventKey>, CodecError> {
    let snapshot: Snapshot<V1Entry> = inbox_codec::parse(bytes)?;
    codec.restore(snapshot, |entry| {
        if entry.payload.key() != entry.replay_key {
            return Err(invalid(FormatError::Replay));
        }
        Ok(Entry {
            id: entry.id,
            event: entry.payload.into_event()?,
            consumer_id: entry.consumer_id,
            endpoint: entry.endpoint,
            lease: entry.lease,
            deferred_until: None,
        })
    })
}
