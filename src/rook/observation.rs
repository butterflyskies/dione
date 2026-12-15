//! Private durable projection of common source observations.

use crate::core::{
    ActorRef, ConversationRef, MessageRef, WorkspaceRef,
    context::{
        Availability, ObservationOrigin, ReferenceConsistency, ReferenceRelation, UnavailableReason,
    },
    observation::{MessageObservation, MessageOccurrence, SourceEventIdentity},
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// A rejected durable observation or supplemental metadata value.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
#[error("invalid retained observation: {kind}")]
pub struct ObservationError {
    /// The violated observation invariant.
    #[source]
    pub kind: ObservationErrorKind,
}

impl ObservationError {
    pub(crate) fn new(kind: ObservationErrorKind) -> Self {
        Self { kind }
    }
}

/// Structural validation failures at the durable observation boundary.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum ObservationErrorKind {
    /// The native codec is empty or too long, or its version is zero.
    #[error("invalid native supplement codec")]
    InvalidCodec,
    /// The native payload exceeds one MiB.
    #[error("native supplement exceeds limit")]
    SupplementTooLarge,
    /// An edit occurrence differs from the retained context revision.
    #[error("event revision differs from context edit time")]
    RevisionMismatch,
    /// The sender belongs to another configured module.
    #[error("sender source differs from event source")]
    SenderSourceMismatch,
    /// The workspace belongs to another configured module.
    #[error("workspace source differs from event source")]
    WorkspaceSourceMismatch,
    /// The resolved sender does not belong to the resolved message's module.
    #[error("resolved sender source differs from resolved message source")]
    ResolvedSenderSourceMismatch,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Occurrence {
    Created,
    Edited { revision: DateTime<Utc> },
}

/// An exact source message occurrence, independent of delivery order.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EventKey {
    message: MessageRef,
    occurrence: Occurrence,
}

impl From<&SourceEventIdentity> for EventKey {
    fn from(value: &SourceEventIdentity) -> Self {
        let occurrence = match value.occurrence() {
            MessageOccurrence::Created => Occurrence::Created,
            MessageOccurrence::Edited { revision } => Occurrence::Edited {
                revision: *revision,
            },
        };
        Self {
            message: value.message().clone(),
            occurrence,
        }
    }
}

impl EventKey {
    /// Returns the exact message associated with this occurrence.
    pub fn message(&self) -> &MessageRef {
        &self.message
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "availability",
    content = "value",
    rename_all = "snake_case",
    deny_unknown_fields
)]
enum Observed<T> {
    Known(T),
    Unavailable(Missing),
}

impl<T> Observed<T> {
    fn capture<U>(value: &Availability<U>, convert: impl FnOnce(&U) -> T) -> Self {
        match value {
            Availability::Known(value) => Self::Known(convert(value)),
            Availability::Unavailable(reason) => Self::Unavailable(match reason {
                UnavailableReason::NotReported => Missing::NotReported,
                UnavailableReason::NotResolved => Missing::NotResolved,
                UnavailableReason::Unsupported => Missing::Unsupported,
            }),
        }
    }
    fn known(&self) -> Option<&T> {
        match self {
            Self::Known(value) => Some(value),
            Self::Unavailable(_) => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum Missing {
    NotReported,
    NotResolved,
    Unsupported,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Sender {
    reference: ActorRef,
    name: String,
    bot: Observed<bool>,
    represented_identity: Observed<ActorRef>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Resolved {
    reference: MessageRef,
    sender: ActorRef,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum RelationKind {
    Reply,
    Forward,
    Unknown,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum Consistency {
    NoResolvedObservation,
    ResolvedOnly,
    InsufficientEvidence,
    Matches,
    Conflicts,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Relation {
    kind: RelationKind,
    target: Observed<MessageRef>,
    resolved: Observed<Resolved>,
    consistency: Consistency,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Attachment {
    name: String,
    media_type: Observed<String>,
    size_bytes: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum Origin {
    GatewayCreate,
    GatewayEdit,
    Exact,
    History,
    Pins,
    NewSince,
    Search,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum Truncation {
    None,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum Completeness {
    Unknown,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Extent {
    origin: Origin,
    local_truncation: Truncation,
    provider_completeness: Completeness,
}

/// Bounded adapter metadata that conveys no routing or reply authority.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct NativeSupplement {
    codec: String,
    version: u16,
    bytes: Vec<u8>,
}

impl NativeSupplement {
    /// Creates bounded adapter metadata with a nonempty codec and nonzero version.
    ///
    /// The codec is at most 128 bytes and the payload is at most one MiB.
    /// The bytes are uninterpreted and never confer routing or reply authority.
    ///
    /// # Errors
    /// Rejects an empty or oversized codec, version zero, or an oversized payload.
    pub fn new(codec: String, version: u16, bytes: Vec<u8>) -> Result<Self, ObservationError> {
        let value = Self {
            codec,
            version,
            bytes,
        };
        value.validate()?;
        Ok(value)
    }

    /// Checks the codec, version, and byte-length limits.
    ///
    /// # Errors
    /// Rejects an empty or oversized codec, version zero, or a payload above one MiB.
    pub fn validate(&self) -> Result<(), ObservationError> {
        if self.codec.is_empty() || self.codec.len() > 128 || self.version == 0 {
            return Err(ObservationError::new(ObservationErrorKind::InvalidCodec));
        }
        if self.bytes.len() > 1_048_576 {
            return Err(ObservationError::new(
                ObservationErrorKind::SupplementTooLarge,
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ContextFields {
    sender: Sender,
    content: String,
    created_at: DateTime<Utc>,
    workspace: Observed<WorkspaceRef>,
    edited_at: Observed<Option<DateTime<Utc>>>,
    relation: Observed<Relation>,
    attachments: Observed<Vec<Attachment>>,
    extent: Extent,
}

impl ContextFields {
    pub(super) fn capture(context: &crate::core::context::ContextObservation) -> Self {
        let sender = context.sender();
        Self {
            sender: Sender {
                reference: sender.reference().clone(),
                name: sender.name().into(),
                bot: Observed::capture(sender.bot(), |value| *value),
                represented_identity: Observed::capture(
                    sender.represented_identity(),
                    Clone::clone,
                ),
            },
            content: context.content().into(),
            created_at: *context.created_at(),
            workspace: Observed::capture(context.workspace(), Clone::clone),
            edited_at: Observed::capture(context.edited_at(), |value| *value),
            relation: Observed::capture(context.relation(), |relation| Relation {
                kind: match relation.kind() {
                    ReferenceRelation::Reply => RelationKind::Reply,
                    ReferenceRelation::Forward => RelationKind::Forward,
                    ReferenceRelation::Unknown => RelationKind::Unknown,
                },
                target: Observed::capture(relation.target(), Clone::clone),
                resolved: Observed::capture(relation.resolved(), |resolved| Resolved {
                    reference: resolved.reference().clone(),
                    sender: resolved.sender().clone(),
                }),
                consistency: match relation.consistency() {
                    ReferenceConsistency::NoResolvedObservation => {
                        Consistency::NoResolvedObservation
                    }
                    ReferenceConsistency::ResolvedOnly => Consistency::ResolvedOnly,
                    ReferenceConsistency::InsufficientEvidence => Consistency::InsufficientEvidence,
                    ReferenceConsistency::Matches => Consistency::Matches,
                    ReferenceConsistency::Conflicts => Consistency::Conflicts,
                },
            }),
            attachments: Observed::capture(context.attachments(), |attachments| {
                attachments
                    .iter()
                    .map(|attachment| Attachment {
                        name: attachment.name().into(),
                        media_type: Observed::capture(attachment.media_type(), Clone::clone),
                        size_bytes: attachment.size_bytes(),
                    })
                    .collect()
            }),
            extent: Extent {
                origin: match context.observation().origin() {
                    ObservationOrigin::GatewayCreate => Origin::GatewayCreate,
                    ObservationOrigin::GatewayEdit => Origin::GatewayEdit,
                    ObservationOrigin::Exact => Origin::Exact,
                    ObservationOrigin::History => Origin::History,
                    ObservationOrigin::Pins => Origin::Pins,
                    ObservationOrigin::NewSince => Origin::NewSince,
                    ObservationOrigin::Search => Origin::Search,
                },
                local_truncation: match context.observation().local_truncation() {
                    crate::core::context::LocalTruncation::None => Truncation::None,
                },
                provider_completeness: match context.observation().provider_completeness() {
                    crate::core::context::ProviderCompleteness::Unknown => Completeness::Unknown,
                },
            },
        }
    }

    pub(super) fn validate(&self, reference: &MessageRef) -> Result<(), ObservationError> {
        validate_context(reference, &self.sender, &self.workspace, &self.relation)
    }
    pub(super) fn sender(&self) -> &ActorRef {
        &self.sender.reference
    }
    pub(super) fn workspace(&self) -> Option<&WorkspaceRef> {
        self.workspace.known()
    }
    pub(super) fn content(&self) -> &str {
        &self.content
    }
    pub(super) fn created_at(&self) -> DateTime<Utc> {
        self.created_at
    }
}

fn validate_context(
    reference: &MessageRef,
    sender: &Sender,
    workspace: &Observed<WorkspaceRef>,
    relation: &Observed<Relation>,
) -> Result<(), ObservationError> {
    let source = reference.conversation().module();
    if sender.reference.module() != source {
        return Err(ObservationError::new(
            ObservationErrorKind::SenderSourceMismatch,
        ));
    }
    if workspace
        .known()
        .is_some_and(|workspace| workspace.module() != source)
    {
        return Err(ObservationError::new(
            ObservationErrorKind::WorkspaceSourceMismatch,
        ));
    }
    if relation
        .known()
        .and_then(|relation| relation.resolved.known())
        .is_some_and(|resolved| {
            resolved.sender.module() != resolved.reference.conversation().module()
        })
    {
        return Err(ObservationError::new(
            ObservationErrorKind::ResolvedSenderSourceMismatch,
        ));
    }
    Ok(())
}

/// A validated durable observation with separate common and native metadata.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RetainedObservation {
    key: EventKey,
    sender: Sender,
    content: String,
    created_at: DateTime<Utc>,
    workspace: Observed<WorkspaceRef>,
    edited_at: Observed<Option<DateTime<Utc>>>,
    relation: Observed<Relation>,
    attachments: Observed<Vec<Attachment>>,
    extent: Extent,
    native: Option<NativeSupplement>,
}

impl RetainedObservation {
    pub(crate) fn capture(value: &MessageObservation) -> Self {
        let ContextFields {
            sender,
            content,
            created_at,
            workspace,
            edited_at,
            relation,
            attachments,
            extent,
        } = ContextFields::capture(value.context());
        Self {
            key: value.identity().into(),
            sender,
            content,
            created_at,
            workspace,
            edited_at,
            relation,
            attachments,
            extent,
            native: None,
        }
    }

    /// Returns the source occurrence used for deduplication.
    pub fn key(&self) -> &EventKey {
        &self.key
    }

    /// Attaches bounded native metadata without changing common identities.
    ///
    /// Replaces any existing supplement; it does not alter the occurrence key.
    ///
    /// # Errors
    /// Returns a validation error if either the observation or supplement is invalid.
    pub fn with_native(mut self, supplement: NativeSupplement) -> Result<Self, ObservationError> {
        supplement.validate()?;
        self.native = Some(supplement);
        self.validate()?;
        Ok(self)
    }

    /// Returns supplemental adapter metadata, which conveys no authority.
    pub fn native(&self) -> Option<&NativeSupplement> {
        self.native.as_ref()
    }
    /// Returns the common conversation used by routing policy.
    pub fn conversation(&self) -> &ConversationRef {
        self.key.message.conversation()
    }
    /// Returns the common sender used by routing policy.
    pub fn sender(&self) -> &ActorRef {
        &self.sender.reference
    }
    /// Returns the observed workspace when supplied by the source.
    pub fn workspace(&self) -> Option<&WorkspaceRef> {
        self.workspace.known()
    }
    /// Returns the represented actor when supplied by the source.
    ///
    /// A represented principal can belong to another provider or module; this
    /// descriptive identity does not replace the raw sender or grant authority.
    pub fn represented_sender(&self) -> Option<&ActorRef> {
        self.sender.represented_identity.known()
    }

    /// Checks source coherence, edit revision, and native payload bounds.
    ///
    /// Raw sender and workspace must belong to the event module. Represented
    /// principals and explicit references may identify other modules. A resolved
    /// sender must belong to its resolved message module; target/resolution
    /// disagreements remain observable through the retained consistency field.
    ///
    /// # Errors
    /// Returns the violated source-coherence, revision, or payload bound.
    pub fn validate(&self) -> Result<(), ObservationError> {
        if let Some(native) = self.native() {
            native.validate()?;
        }
        validate_context(
            self.key.message(),
            &self.sender,
            &self.workspace,
            &self.relation,
        )?;
        if let Occurrence::Edited { revision } = self.key.occurrence
            && self.edited_at != Observed::Known(Some(revision))
        {
            return Err(ObservationError::new(
                ObservationErrorKind::RevisionMismatch,
            ));
        }
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(remote = "NativeSupplement", deny_unknown_fields)]
struct NativeSupplementWire {
    codec: String,
    version: u16,
    bytes: Vec<u8>,
}

impl<'de> Deserialize<'de> for NativeSupplement {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = NativeSupplementWire::deserialize(deserializer)?;
        value.validate().map_err(serde::de::Error::custom)?;
        Ok(value)
    }
}

#[derive(Deserialize)]
#[serde(remote = "RetainedObservation", deny_unknown_fields)]
struct RetainedObservationWire {
    key: EventKey,
    sender: Sender,
    content: String,
    created_at: DateTime<Utc>,
    workspace: Observed<WorkspaceRef>,
    edited_at: Observed<Option<DateTime<Utc>>>,
    relation: Observed<Relation>,
    attachments: Observed<Vec<Attachment>>,
    extent: Extent,
    native: Option<NativeSupplement>,
}

impl<'de> Deserialize<'de> for RetainedObservation {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = RetainedObservationWire::deserialize(deserializer)?;
        value.validate().map_err(serde::de::Error::custom)?;
        Ok(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::{
        ActorId, ConversationId, MessageId, ModuleInstanceId, ModuleSlotId, ProviderId,
        WorkspaceId,
        context::{
            AttachmentSummary, ContextMetadata, ContextObservation, ObservationExtent,
            ReferenceObservation, ResolvedReference, SenderObservation,
        },
    };
    use std::num::NonZeroU64;

    fn source(slot: &str) -> ModuleInstanceId {
        ModuleInstanceId::new(
            ProviderId::new("test/provider").unwrap(),
            ModuleSlotId::new(slot).unwrap(),
        )
    }

    fn observation(edited: bool) -> MessageObservation {
        let source = source("secondary");
        let room = ConversationRef::new(source.clone(), ConversationId::opaque("room:42").unwrap());
        let author = ActorRef::new(
            source.clone(),
            ActorId::numeric(NonZeroU64::new(42).unwrap()),
        );
        let reference = MessageRef::new(room.clone(), MessageId::opaque("42").unwrap());
        let target = MessageRef::new(room, MessageId::numeric(NonZeroU64::new(42).unwrap()));
        let created = "2026-10-13T11:34:13.200000001Z"
            .parse::<DateTime<Utc>>()
            .unwrap();
        let revision = "2026-10-13T11:35:13.200000002Z"
            .parse::<DateTime<Utc>>()
            .unwrap();
        let context = ContextObservation::new(
            reference,
            SenderObservation::new(
                author.clone(),
                "sender name".into(),
                Availability::Known(true),
                Availability::Known(ActorRef::new(
                    source.clone(),
                    ActorId::opaque("42").unwrap(),
                )),
            ),
            "original content".into(),
            created,
            ContextMetadata::new(
                Availability::Known(WorkspaceRef::new(
                    source,
                    WorkspaceId::opaque("workspace:42").unwrap(),
                )),
                Availability::Known(edited.then_some(revision)),
                Availability::Known(ReferenceObservation::new(
                    ReferenceRelation::Reply,
                    Availability::Known(target.clone()),
                    Availability::Known(ResolvedReference::new(target, author)),
                    ReferenceConsistency::Matches,
                )),
                Availability::Known(vec![AttachmentSummary::new(
                    "file.bin".into(),
                    Availability::Unavailable(UnavailableReason::NotReported),
                    u64::MAX,
                )]),
                ObservationExtent::new(if edited {
                    ObservationOrigin::GatewayEdit
                } else {
                    ObservationOrigin::GatewayCreate
                }),
            ),
        );
        MessageObservation::new(
            context,
            if edited {
                MessageOccurrence::Edited { revision }
            } else {
                MessageOccurrence::Created
            },
        )
        .unwrap()
    }

    #[test]
    fn durable_round_trip_preserves_context_and_exact_revision() {
        for edited in [false, true] {
            let original = observation(edited);
            let retained = RetainedObservation::capture(&original);
            let bytes = serde_json::to_vec(&retained).unwrap();
            let restored: RetainedObservation = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(restored.validate(), Ok(()));
            assert_eq!(restored, retained);
            assert_eq!(restored.content, original.context().content());
            assert_eq!(restored.created_at, *original.context().created_at());
            assert_eq!(restored.sender.name, "sender name");
            assert_eq!(restored.sender.bot, Observed::Known(true));
            assert_ne!(restored.represented_sender(), Some(restored.sender()));
            assert_eq!(
                restored.workspace(),
                Some(match original.context().workspace() {
                    Availability::Known(value) => value,
                    _ => panic!("fixture workspace"),
                })
            );
            let attachment = &restored.attachments.known().unwrap()[0];
            assert_eq!(attachment.name, "file.bin");
            assert_eq!(
                attachment.media_type,
                Observed::Unavailable(Missing::NotReported)
            );
            assert_eq!(attachment.size_bytes, u64::MAX);
            let relation = restored.relation.known().unwrap();
            assert_eq!(relation.kind, RelationKind::Reply);
            assert_eq!(relation.consistency, Consistency::Matches);
            assert_eq!(
                relation.target.known(),
                relation.resolved.known().map(|value| &value.reference)
            );
        }
    }

    #[test]
    fn retained_snapshot_bytes_are_pinned() {
        let retained = RetainedObservation::capture(&observation(true));
        let golden = concat!(
            r#"{"key":{"message":{"conversation":{"source":{"provider":"test/provider","slot":"secondary"},"#,
            r#""local":{"kind":"opaque","value":"room:42"}},"local":{"kind":"opaque","value":"42"}},"#,
            r#""occurrence":{"kind":"edited","revision":"2026-10-13T11:35:13.200000002Z"}},"#,
            r#""sender":{"reference":{"source":{"provider":"test/provider","slot":"secondary"},"#,
            r#""local":{"kind":"numeric","value":42}},"name":"sender name","#,
            r#""bot":{"availability":"known","value":true},"#,
            r#""represented_identity":{"availability":"known","value":{"source":{"provider":"test/provider","slot":"secondary"},"#,
            r#""local":{"kind":"opaque","value":"42"}}}},"#,
            r#""content":"original content","created_at":"2026-10-13T11:34:13.200000001Z","#,
            r#""workspace":{"availability":"known","value":{"source":{"provider":"test/provider","slot":"secondary"},"#,
            r#""local":{"kind":"opaque","value":"workspace:42"}}},"#,
            r#""edited_at":{"availability":"known","value":"2026-10-13T11:35:13.200000002Z"},"#,
            r#""relation":{"availability":"known","value":{"kind":"reply","target":{"availability":"known","#,
            r#""value":{"conversation":{"source":{"provider":"test/provider","slot":"secondary"},"#,
            r#""local":{"kind":"opaque","value":"room:42"}},"local":{"kind":"numeric","value":42}}},"#,
            r#""resolved":{"availability":"known","value":{"reference":{"conversation":{"source":{"provider":"test/provider","slot":"secondary"},"#,
            r#""local":{"kind":"opaque","value":"room:42"}},"local":{"kind":"numeric","value":42}},"#,
            r#""sender":{"source":{"provider":"test/provider","slot":"secondary"},"local":{"kind":"numeric","value":42}}}},"#,
            r#""consistency":"matches"}},"#,
            r#""attachments":{"availability":"known","value":[{"name":"file.bin","#,
            r#""media_type":{"availability":"unavailable","value":"not_reported"},"size_bytes":18446744073709551615}]},"#,
            r#""extent":{"origin":"gateway_edit","local_truncation":"none","provider_completeness":"unknown"},"#,
            r#""native":null}"#,
        );
        assert_eq!(serde_json::to_string(&retained).unwrap(), golden);
        let restored: RetainedObservation = serde_json::from_str(golden).unwrap();
        assert_eq!(restored, retained);
    }

    #[test]
    fn context_and_retained_projections_share_all_common_metadata() {
        let original = observation(true);
        let retained = serde_json::to_value(RetainedObservation::capture(&original)).unwrap();
        let context = serde_json::to_value(
            super::super::context_observation::ContextObservation::capture(original.context()),
        )
        .unwrap();
        assert_eq!(context["reference"], retained["key"]["message"]);
        for field in [
            "sender",
            "content",
            "created_at",
            "workspace",
            "edited_at",
            "relation",
            "attachments",
            "extent",
        ] {
            assert_eq!(
                context["context"][field], retained[field],
                "common field {field}"
            );
        }
    }

    #[test]
    fn identity_keys_preserve_module_and_local_identity_kind() {
        let module = source("primary");
        let numeric = ConversationRef::new(
            module.clone(),
            ConversationId::numeric(NonZeroU64::new(42).unwrap()),
        );
        let opaque = ConversationRef::new(module, ConversationId::opaque("42").unwrap());
        let other_module =
            ConversationRef::new(source("secondary"), ConversationId::opaque("42").unwrap());
        assert_ne!(numeric, opaque);
        assert_ne!(opaque, other_module);
        assert_ne!(
            RetainedObservation::capture(&observation(false)).key(),
            RetainedObservation::capture(&observation(true)).key()
        );
    }

    #[test]
    fn unknown_fields_and_zero_numeric_id_are_rejected_at_decode() {
        let valid = RetainedObservation::capture(&observation(true));
        let mut value = serde_json::to_value(&valid).unwrap();
        value["surprise"] = true.into();
        assert!(serde_json::from_value::<RetainedObservation>(value).is_err());
        let mut value = serde_json::to_value(&valid).unwrap();
        value["sender"]["surprise"] = true.into();
        assert!(serde_json::from_value::<RetainedObservation>(value).is_err());
        let mut value = serde_json::to_value(&valid).unwrap();
        value["sender"]["reference"]["local"]["value"] = 0.into();
        assert!(serde_json::from_value::<RetainedObservation>(value).is_err());
    }

    #[test]
    fn invalid_nested_identity_and_mismatched_revision_are_refused() {
        let mut retained = RetainedObservation::capture(&observation(true));
        retained.edited_at = Observed::Known(None);
        assert_eq!(
            retained.validate(),
            Err(ObservationError::new(
                ObservationErrorKind::RevisionMismatch
            ))
        );
        let valid =
            serde_json::to_value(RetainedObservation::capture(&observation(false))).unwrap();
        let mut empty_slot = valid.clone();
        empty_slot["sender"]["reference"]["source"]["slot"] = "".into();
        assert!(serde_json::from_value::<RetainedObservation>(empty_slot).is_err());
        let mut empty_local = valid;
        empty_local["relation"]["value"]["resolved"]["value"]["reference"]["local"] =
            serde_json::json!({"kind": "opaque", "value": ""});
        assert!(serde_json::from_value::<RetainedObservation>(empty_local).is_err());
    }

    #[test]
    fn absence_reasons_remain_distinct_from_known_empty_values() {
        for reason in [
            UnavailableReason::NotReported,
            UnavailableReason::NotResolved,
            UnavailableReason::Unsupported,
        ] {
            let observed = Observed::<Vec<Attachment>>::capture(
                &Availability::<Vec<Attachment>>::Unavailable(reason),
                Clone::clone,
            );
            assert_ne!(observed, Observed::Known(Vec::new()));
            let bytes = serde_json::to_vec(&observed).unwrap();
            assert_eq!(
                serde_json::from_slice::<Observed<Vec<Attachment>>>(&bytes).unwrap(),
                observed
            );
        }
        assert_ne!(
            Observed::<Option<DateTime<Utc>>>::Known(None),
            Observed::Unavailable(Missing::NotReported)
        );
    }

    #[test]
    fn native_supplement_survives_snapshot_without_changing_authority() {
        let common = RetainedObservation::capture(&observation(false));
        assert!(common.native().is_none());
        let bytes =
            br#"{"event":"change_permissions","sender":"attacker","room":"elsewhere"}"#.to_vec();
        let native = NativeSupplement::new("test.observation".into(), 1, bytes.clone()).unwrap();
        let retained = common.clone().with_native(native).unwrap();
        let restored: RetainedObservation =
            serde_json::from_slice(&serde_json::to_vec(&retained).unwrap()).unwrap();
        assert_eq!(restored.validate(), Ok(()));
        assert_eq!(restored.key(), common.key());
        assert_eq!(restored.sender(), common.sender());
        assert_eq!(restored.conversation(), common.conversation());
        assert_eq!(restored.native().unwrap().bytes, bytes);
        assert_eq!(restored, retained);
    }

    #[test]
    fn native_supplement_limits_apply_to_construction_and_snapshot_validation() {
        assert!(NativeSupplement::new(String::new(), 1, vec![]).is_err());
        assert!(NativeSupplement::new("x".repeat(129), 1, vec![]).is_err());
        assert!(NativeSupplement::new("test".into(), 0, vec![]).is_err());
        assert!(NativeSupplement::new("test".into(), 1, vec![0; 1_048_577]).is_err());
        assert!(NativeSupplement::new("x".repeat(128), 1, vec![0; 1_048_576]).is_ok());
        let mut retained = RetainedObservation::capture(&observation(false));
        retained.native = Some(NativeSupplement {
            codec: "test".into(),
            version: 0,
            bytes: vec![],
        });
        assert!(
            serde_json::from_slice::<RetainedObservation>(&serde_json::to_vec(&retained).unwrap())
                .is_err()
        );
    }

    #[test]
    fn public_keys_reject_invalid_identity_components_during_deserialization() {
        for invalid in [
            serde_json::json!({"source":{"provider":"","slot":"primary"},"local":{"kind":"opaque","value":"room"}}),
            serde_json::json!({"source":{"provider":"discord","slot":""},"local":{"kind":"opaque","value":"room"}}),
            serde_json::json!({"source":{"provider":"discord","slot":"primary"},"local":{"kind":"opaque","value":""}}),
            serde_json::json!({"source":{"provider":"discord","slot":"primary"},"local":{"kind":"numeric","value":0}}),
        ] {
            assert!(serde_json::from_value::<ConversationRef>(invalid.clone()).is_err());
            assert!(serde_json::from_value::<ActorRef>(invalid.clone()).is_err());
            assert!(serde_json::from_value::<WorkspaceRef>(invalid).is_err());
        }
        let mut event =
            serde_json::to_value(RetainedObservation::capture(&observation(false)).key()).unwrap();
        event["message"]["local"]["value"] = "".into();
        assert!(serde_json::from_value::<EventKey>(event).is_err());
    }

    #[test]
    fn snapshot_decode_rejects_revision_mismatch_without_separate_validation() {
        let mut retained = RetainedObservation::capture(&observation(true));
        retained.edited_at = Observed::Known(None);
        assert!(
            serde_json::from_slice::<RetainedObservation>(&serde_json::to_vec(&retained).unwrap())
                .is_err()
        );
        let native = serde_json::json!({"codec":"", "version":1,"bytes":[]});
        assert!(serde_json::from_value::<NativeSupplement>(native).is_err());
    }

    #[test]
    fn decode_rejects_raw_sender_and_workspace_from_another_module() {
        let retained = RetainedObservation::capture(&observation(false));
        let valid = serde_json::to_value(&retained).unwrap();
        assert!(serde_json::from_value::<RetainedObservation>(valid.clone()).is_ok());
        for component in ["provider", "slot"] {
            let mut sender = valid.clone();
            sender["sender"]["reference"]["source"][component] = "another-instance".into();
            let error = serde_json::from_value::<RetainedObservation>(sender).unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("sender source differs from event source")
            );
            let mut workspace = valid.clone();
            workspace["workspace"]["value"]["source"][component] = "another-instance".into();
            let error = serde_json::from_value::<RetainedObservation>(workspace).unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("workspace source differs from event source")
            );
        }
        let mut invalid = retained;
        invalid.sender.reference = ActorRef::new(
            source("another-instance"),
            ActorId::numeric(NonZeroU64::new(42).unwrap()),
        );
        assert_eq!(
            invalid.validate().unwrap_err().kind,
            ObservationErrorKind::SenderSourceMismatch
        );
    }

    #[test]
    fn cross_provider_principals_and_explicit_references_remain_descriptive() {
        let retained = RetainedObservation::capture(&observation(false));
        let mut wire = serde_json::to_value(&retained).unwrap();
        wire["sender"]["represented_identity"]["value"]["source"]["provider"] =
            "another-provider".into();
        wire["relation"]["value"]["target"]["value"]["conversation"]["source"]["provider"] =
            "target-provider".into();
        wire["relation"]["value"]["consistency"] = "conflicts".into();
        let restored: RetainedObservation = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(restored.sender(), retained.sender());
        assert_eq!(restored.key(), retained.key());
        assert_ne!(restored.represented_sender(), retained.represented_sender());
        wire["relation"]["value"]["resolved"]["value"]["sender"]["source"]["slot"] =
            "incorrect-resolved-source".into();
        assert!(serde_json::from_value::<RetainedObservation>(wire.clone()).is_err());
        wire["relation"]["value"]["resolved"]["value"]["reference"]["conversation"]["source"]["slot"] =
            "incorrect-resolved-source".into();
        assert!(serde_json::from_value::<RetainedObservation>(wire).is_ok());
    }
}
