//! Version 2 resident inbox file. Each entry stores one shared event, which
//! carries its own replay key. Hosts choose how to validate endpoints.
use crate::{
    delivery::{BoxError, InboxEvent, ProviderEventKey},
    durable::{
        CodecError, CodecErrorKind, ConsumerId, DeliveryToken, EndpointId, EntryVisibility,
        EventId, ParseError, QueueCodec, QueueOptions, QueueSnapshot, ReplayClass, parse_document,
        state,
    },
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{collections::VecDeque, time::Duration};
use thiserror::Error;

pub(crate) const VERSION: u32 = 2;

/// How long a resident host holds one event before the queue offers it again.
pub(crate) const RESIDENT_LEASE: Duration = Duration::from_secs(120);

/// The store names a host picks, under the replay policy every resident host
/// shares: each key is timed, at most 8192 are kept, for seven days. Beyond
/// that, the oldest key of a taken event goes first.
pub(crate) fn resident_options(
    file_name: &'static str,
    lock_name: &'static str,
    consumer_prefix: &'static str,
    resident_label: &'static str,
) -> QueueOptions<ProviderEventKey> {
    QueueOptions {
        file_name,
        lock_name,
        consumer_prefix,
        resident_label,
        replay_class: |_| ReplayClass::Timed,
        rolling_limit: 0,
        timed_limit: 8192,
        timed_retention: chrono::Duration::days(7),
    }
}

/// Accepts one endpoint spelling. The host defines which spellings exist.
pub(crate) type EndpointCheck = fn(&str) -> bool;

/// The shared codec, generic over the host's endpoint check.
pub(crate) struct InboxCodec {
    endpoint: EndpointCheck,
}

#[derive(Debug, Error)]
pub(crate) enum FormatError {
    #[error("invalid resident inbox JSON")]
    Decode(#[source] serde_path_to_error::Error<serde_json::Error>),
    #[error("trailing resident inbox JSON")]
    Trailing(#[source] serde_json::Error),
    #[error("invalid resident ownership")]
    Ownership,
    #[error("invalid resident event replay identity")]
    Replay,
    #[error("invalid resident event payload")]
    Payload(#[source] BoxError),
    #[error("invalid resident endpoint")]
    Endpoint,
}
pub(crate) fn invalid(error: FormatError) -> CodecError {
    CodecError {
        kind: CodecErrorKind::Decode(Box::new(error)),
    }
}

/// The file layout. Version 1 differs only in its entry type.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Snapshot<E> {
    pub(crate) version: u32,
    next_id: u64,
    next_lease_generation: u64,
    next_consumer_generation: u64,
    primary_consumer: Option<ConsumerId>,
    endpoint: Option<String>,
    consumers: Vec<Registration>,
    acknowledged: VecDeque<Receipt>,
    pub(crate) entries: VecDeque<E>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Registration {
    id: ConsumerId,
    label: String,
    expires_at: DateTime<Utc>,
    ttl_seconds: u64,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    key: ProviderEventKey,
    acknowledged_at: DateTime<Utc>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Lease {
    token: DeliveryToken,
    consumer_id: ConsumerId,
    expires_at: DateTime<Utc>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Entry {
    pub(crate) id: EventId,
    pub(crate) event: InboxEvent,
    pub(crate) consumer_id: ConsumerId,
    pub(crate) endpoint: String,
    pub(crate) lease: Option<Lease>,
    /// When a platform delayed delivery, the earliest time the host may
    /// receive the event. Absent for every event delivered at once.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) deferred_until: Option<DateTime<Utc>>,
}

/// Parses one complete JSON document and rejects trailing bytes.
pub(crate) fn parse<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, CodecError> {
    parse_document(bytes).map_err(|error| {
        invalid(match error {
            ParseError::Decode(error) => FormatError::Decode(error),
            ParseError::Trailing(error) => FormatError::Trailing(error),
        })
    })
}

/// A lease belongs to the consumer that owns its entry.
fn check_owner(entry: &ConsumerId, lease: Option<&ConsumerId>) -> Result<(), CodecError> {
    if lease == Some(entry) {
        Ok(())
    } else {
        Err(invalid(FormatError::Ownership))
    }
}

/// Reads only the version field, so a host can pick the reader.
pub(crate) fn version(bytes: &[u8]) -> Option<u32> {
    #[derive(Deserialize)]
    struct Version {
        version: u32,
    }
    serde_json::from_slice::<Version>(bytes)
        .ok()
        .map(|value| value.version)
}

impl InboxCodec {
    pub(crate) fn new(endpoint: EndpointCheck) -> Self {
        Self { endpoint }
    }

    fn endpoint(&self, value: &str) -> Result<EndpointId, CodecError> {
        if !(self.endpoint)(value) {
            return Err(invalid(FormatError::Endpoint));
        }
        EndpointId::new(value).map_err(|_| invalid(FormatError::Endpoint))
    }

    /// Validates a parsed snapshot whose entries are already version 2 entries.
    pub(crate) fn restore<E>(
        &self,
        snapshot: Snapshot<E>,
        mut entry: impl FnMut(E) -> Result<Entry, CodecError>,
    ) -> Result<QueueSnapshot<InboxEvent, ProviderEventKey>, CodecError> {
        let mut entries = VecDeque::new();
        for raw in snapshot.entries {
            let raw = entry(raw)?;
            if let Some(lease) = &raw.lease {
                check_owner(&raw.consumer_id, Some(&lease.consumer_id))?;
            }
            entries.push_back(state::Entry {
                id: raw.id,
                replay_keys: vec![raw.event.key().clone()],
                payload: raw.event,
                consumer_id: Some(raw.consumer_id),
                endpoint: Some(self.endpoint(&raw.endpoint)?),
                visibility: EntryVisibility::ResidentOnly,
                deferrable: false,
                deferred_until: raw.deferred_until,
                lease: raw.lease.map(|lease| state::Lease {
                    token: lease.token,
                    consumer_id: Some(lease.consumer_id),
                    expires_at: lease.expires_at,
                }),
            });
        }
        if snapshot
            .primary_consumer
            .as_ref()
            .is_some_and(|id| !snapshot.consumers.iter().any(|consumer| &consumer.id == id))
        {
            return Err(invalid(FormatError::Ownership));
        }
        Ok(QueueSnapshot {
            next_id: snapshot.next_id,
            next_lease_generation: snapshot.next_lease_generation,
            next_consumer_generation: snapshot.next_consumer_generation,
            primary_consumer: snapshot.primary_consumer,
            endpoint: snapshot
                .endpoint
                .as_deref()
                .map(|value| self.endpoint(value))
                .transpose()?,
            consumers: snapshot
                .consumers
                .into_iter()
                .map(|consumer| state::ConsumerRegistration {
                    id: consumer.id,
                    label: consumer.label,
                    kind: state::ConsumerKind::Resident,
                    expires_at: consumer.expires_at,
                    ttl_seconds: consumer.ttl_seconds,
                })
                .collect(),
            acknowledged: snapshot
                .acknowledged
                .into_iter()
                .map(|receipt| state::ReplayReceipt {
                    key: receipt.key,
                    acknowledged_at: receipt.acknowledged_at,
                })
                .collect(),
            entries,
        })
    }
}

impl QueueCodec for InboxCodec {
    type Payload = InboxEvent;
    type Key = ProviderEventKey;

    fn decode(
        &self,
        bytes: &[u8],
    ) -> Result<QueueSnapshot<InboxEvent, ProviderEventKey>, CodecError> {
        let snapshot: Snapshot<Entry> = parse(bytes)?;
        if snapshot.version != VERSION {
            return Err(CodecError {
                kind: CodecErrorKind::UnsupportedVersion,
            });
        }
        self.restore(snapshot, Ok)
    }

    fn encode(
        &self,
        snapshot: &QueueSnapshot<InboxEvent, ProviderEventKey>,
    ) -> Result<Vec<u8>, CodecError> {
        let consumers = snapshot
            .consumers
            .iter()
            .map(|consumer| {
                if consumer.kind != state::ConsumerKind::Resident {
                    return Err(invalid(FormatError::Ownership));
                }
                Ok(Registration {
                    id: consumer.id.clone(),
                    label: consumer.label.clone(),
                    expires_at: consumer.expires_at,
                    ttl_seconds: consumer.ttl_seconds,
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let entries = snapshot
            .entries
            .iter()
            .map(|entry| {
                if entry.visibility != EntryVisibility::ResidentOnly || entry.deferrable {
                    return Err(invalid(FormatError::Ownership));
                }
                let [key] = entry.replay_keys.as_slice() else {
                    return Err(invalid(FormatError::Replay));
                };
                if key != entry.payload.key() {
                    return Err(invalid(FormatError::Replay));
                }
                let consumer_id = entry
                    .consumer_id
                    .clone()
                    .ok_or_else(|| invalid(FormatError::Ownership))?;
                let endpoint = entry
                    .endpoint
                    .as_ref()
                    .ok_or_else(|| invalid(FormatError::Ownership))?;
                self.endpoint(endpoint.as_str())?;
                let lease = entry
                    .lease
                    .as_ref()
                    .map(|lease| {
                        check_owner(&consumer_id, lease.consumer_id.as_ref())?;
                        Ok(Lease {
                            token: lease.token.clone(),
                            consumer_id: consumer_id.clone(),
                            expires_at: lease.expires_at,
                        })
                    })
                    .transpose()?;
                Ok(Entry {
                    id: entry.id,
                    event: entry.payload.clone(),
                    consumer_id,
                    endpoint: endpoint.as_str().to_owned(),
                    lease,
                    deferred_until: entry.deferred_until,
                })
            })
            .collect::<Result<VecDeque<_>, CodecError>>()?;
        let endpoint = snapshot
            .endpoint
            .as_ref()
            .map(|value| {
                self.endpoint(value.as_str())?;
                Ok(value.as_str().to_owned())
            })
            .transpose()?;
        serde_json::to_vec(&Snapshot {
            version: VERSION,
            next_id: snapshot.next_id,
            next_lease_generation: snapshot.next_lease_generation,
            next_consumer_generation: snapshot.next_consumer_generation,
            primary_consumer: snapshot.primary_consumer.clone(),
            endpoint,
            consumers,
            entries,
            acknowledged: snapshot
                .acknowledged
                .iter()
                .map(|receipt| Receipt {
                    key: receipt.key.clone(),
                    acknowledged_at: receipt.acknowledged_at,
                })
                .collect(),
        })
        .map_err(|error| CodecError {
            kind: CodecErrorKind::Encode(Box::new(error)),
        })
    }
}
