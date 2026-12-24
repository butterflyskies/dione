//! Atomic, source-bound persistence for attention metadata.
//!
//! The store deliberately has no field capable of retaining Discord message text.  It owns
//! judgments, hashes/handles, attributed feedback, evaluation receipts, and learned-policy
//! membership only.  Every successful mutation replaces the complete JSON document after the
//! replacement has been written and synced.

use super::{
    config::AttentionConfig,
    learning::{ArtifactAvailability, EvaluationReceipt, LearnedArtifact, OpenedEvaluation},
    source::SourceFailure,
    types::{
        Admission, ArtifactDigest, DecisionRecord, DeliveryState, EvaluationId, Feedback,
        FeedbackLabel, Probability, RecipientId, RecordId, SourceKey, SourceVersion,
    },
};
use crate::private_dir::{Legacy, OwnerLock, PrivateDir, StorageError, StorageErrorKind};
use camino::{Utf8Path, Utf8PathBuf};
use serde::{Deserialize, Serialize};
#[cfg(unix)]
use std::os::unix::fs::DirBuilderExt as _;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, DirBuilder},
    time::{SystemTime, UNIX_EPOCH},
};
use thiserror::Error;

const STORE_SCHEMA_VERSION: u32 = 1;
const DEFAULT_MAX_RECORDS: usize = 16_384;
const DEFAULT_MAX_FEEDBACK: usize = 32_768;
const DEFAULT_MAX_ARTIFACTS: usize = 256;
const DEFAULT_MAX_EVALUATIONS: usize = 256;
const DEFAULT_MAX_OPENED_EVALUATIONS: usize = 64;
const DEFAULT_MAX_REVIEW_BATCHES: usize = 64;
const DEFAULT_MAX_MEMBERS_PER_ARTIFACT: usize = 4_096;
const DEFAULT_MAX_REVIEW_BATCH: usize = 128;
const DEFAULT_MAX_RECORD_TTL_MS: u64 = 7 * 24 * 60 * 60 * 1_000;
const DEFAULT_REVALIDATION_INTERVAL_MS: u64 = 24 * 60 * 60 * 1_000;

/// Hard bounds for one recipient-local metadata store.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoreLimits {
    pub max_records: usize,
    pub max_feedback: usize,
    pub max_artifacts: usize,
    pub max_evaluations: usize,
    pub max_opened_evaluations: usize,
    pub max_members_per_artifact: usize,
    pub max_review_batch: usize,
    pub max_record_ttl_ms: u64,
    pub revalidation_interval_ms: u64,
}

impl Default for StoreLimits {
    fn default() -> Self {
        Self {
            max_records: DEFAULT_MAX_RECORDS,
            max_feedback: DEFAULT_MAX_FEEDBACK,
            max_artifacts: DEFAULT_MAX_ARTIFACTS,
            max_evaluations: DEFAULT_MAX_EVALUATIONS,
            max_opened_evaluations: DEFAULT_MAX_OPENED_EVALUATIONS,
            max_members_per_artifact: DEFAULT_MAX_MEMBERS_PER_ARTIFACT,
            max_review_batch: DEFAULT_MAX_REVIEW_BATCH,
            max_record_ttl_ms: DEFAULT_MAX_RECORD_TTL_MS,
            revalidation_interval_ms: DEFAULT_REVALIDATION_INTERVAL_MS,
        }
    }
}

impl StoreLimits {
    /// The seat's configured record count, retention and revalidation window over the defaults.
    pub fn for_config(attention: &AttentionConfig) -> Self {
        Self {
            max_records: attention.max_records,
            max_record_ttl_ms: attention.retention_ms,
            revalidation_interval_ms: attention.revalidate_ms,
            ..Self::default()
        }
    }
}

/// Current source evidence: unavailable lookup is unknown; confirmed denial or mismatch is invalid.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ValidationStatus {
    Known,
    Unknown,
    Invalid,
}

impl From<SourceFailure> for ValidationStatus {
    /// Unavailable evidence stays unknown; a confirmed denial or change is invalid.
    fn from(failure: SourceFailure) -> Self {
        match failure {
            SourceFailure::Unknown => Self::Unknown,
            SourceFailure::Access | SourceFailure::Invalidated => Self::Invalid,
        }
    }
}

/// Resolver-observed validation of one exact source version at a recorded time.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ValidationFact {
    pub source: SourceVersion,
    pub status: ValidationStatus,
    pub checked_at_ms: u64,
}

/// Durable consequences of withdrawing a source version and dependent calibration evidence.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct InvalidationReport {
    pub affected_records: usize,
    pub removed_feedback: usize,
    pub withdrawn_artifacts: Vec<ArtifactDigest>,
    pub active_withdrawn: bool,
}

/// Durable consequences of retention expiry, including dependent artifact withdrawal.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PruneReport {
    pub expired_records: usize,
    pub removed_feedback: usize,
    pub withdrawn_artifacts: Vec<ArtifactDigest>,
    pub active_withdrawn: bool,
}

/// Artifact availability changes caused by one current-source observation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RevalidationReport {
    pub status: ValidationStatus,
    pub affected_artifacts: Vec<ArtifactDigest>,
    pub active_withdrawn: bool,
}

/// A sampled review candidate with its true inclusion probability for unbiased estimates.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ReviewItem {
    pub record_id: RecordId,
    pub wanted_score: f64,
    pub would_be_deferred: bool,
    pub inclusion_probability: f64,
}

impl ReviewItem {
    fn agrees_with_judgment(&self, record: &DecisionRecord) -> bool {
        record
            .judgment
            .as_ref()
            .is_some_and(|judgment| judgment.scores.wanted.get() == self.wanted_score)
            && matches!(record.hypothetical, Admission::RetrievalOnly) == self.would_be_deferred
    }
}

/// Private source-bound provenance for one recipient-local review selection.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(super) struct ReviewBatch {
    pub recipient: RecipientId,
    pub requested: usize,
    pub seed: u64,
    pub items: Vec<ReviewItem>,
    pub source_versions: BTreeMap<RecordId, Vec<SourceVersion>>,
    #[serde(default)]
    pub covers_occupied_strata: bool,
}

impl ReviewBatch {
    fn names_any(&self, record_ids: &BTreeSet<RecordId>) -> bool {
        self.items
            .iter()
            .any(|item| record_ids.contains(&item.record_id))
    }
}

/// Explicit recipient labels converted to wantedness and timeliness training targets.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct RecipientTarget {
    pub wanted: bool,
    pub timely: bool,
}

/// Persistence, integrity, ownership or bounded-state failure; never an empty successful store.
#[derive(Debug, Error)]
pub enum StoreError {
    /// Durable input failed validation at the reported field path.
    #[error("attention store `{path}` is invalid")]
    Decode {
        path: Utf8PathBuf,
        #[source]
        source: serde_path_to_error::Error<serde_json::Error>,
    },
    #[error("failed to access attention store `{path}`")]
    Io {
        path: Utf8PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("another process owns attention store at {path}")]
    Locked { path: Utf8PathBuf },
    #[error("attention store `{path}` is corrupt")]
    Corrupt {
        path: Utf8PathBuf,
        #[source]
        source: serde_json::Error,
    },
    #[error("unsupported attention store schema {0}")]
    UnsupportedSchema(u32),
    #[error("attention record `{0}` already exists")]
    DuplicateRecord(RecordId),
    #[error("attention record `{0}` was not found")]
    RecordNotFound(RecordId),
    #[error("attention record {0} was already finalized")]
    RecordAlreadyFinalized(RecordId),
    #[error("attention record {0} finalization changed immutable identity")]
    FinalizationMismatch(RecordId),
    #[error("attention record {0} expired before finalization")]
    RecordExpired(RecordId),
    #[error("feedback source versions do not match attention record `{0}`")]
    FeedbackSourceMismatch(RecordId),
    #[error("attention store capacity exceeded for {0}")]
    Capacity(&'static str),
    #[error("invalid attention metadata: {0}")]
    Invalid(&'static str),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct ValidationEntry {
    pub source: SourceVersion,
    pub status: ValidationStatus,
    pub checked_at_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct StoreState {
    schema_version: u32,
    pub records: BTreeMap<RecordId, DecisionRecord>,
    pub feedback: Vec<Feedback>,
    pub validations: Vec<ValidationEntry>,
    pub artifacts: BTreeMap<ArtifactDigest, LearnedArtifact>,
    pub evaluations: BTreeMap<EvaluationId, EvaluationReceipt>,
    pub opened_evaluations: BTreeMap<EvaluationId, OpenedEvaluation>,
    #[serde(default)]
    pub evaluation_samples: BTreeMap<EvaluationId, ReviewBatch>,
    #[serde(default)]
    pub review_batches: Vec<ReviewBatch>,
    pub active: BTreeMap<RecipientId, ArtifactDigest>,
    pub rollback: BTreeMap<RecipientId, Vec<ArtifactDigest>>,
}

impl Default for StoreState {
    fn default() -> Self {
        Self {
            schema_version: STORE_SCHEMA_VERSION,
            records: BTreeMap::new(),
            feedback: Vec::new(),
            validations: Vec::new(),
            artifacts: BTreeMap::new(),
            evaluations: BTreeMap::new(),
            opened_evaluations: BTreeMap::new(),
            evaluation_samples: BTreeMap::new(),
            review_batches: Vec::new(),
            active: BTreeMap::new(),
            rollback: BTreeMap::new(),
        }
    }
}

impl StoreState {
    /// Reviewed records in the exact state that losing a source leaves them in.
    fn withdrawn_reviewed_records(&self) -> BTreeSet<RecordId> {
        self.records
            .iter()
            .filter(|(_, record)| {
                record.delivery == DeliveryState::Invalidated
                    && record.judgment.is_none()
                    && record.policy_digest.is_none()
                    && record.hypothetical == Admission::Unknown
                    && record.actual == Admission::Unknown
                    && record.selection_probability.is_some()
            })
            .map(|(id, _)| id.clone())
            .collect()
    }

    /// Drops the review provenance that names any of these records and returns how many entries
    /// went. Whatever withdraws or removes a record must call this, or the store fails its own
    /// load check.
    fn drop_reviews_naming(&mut self, record_ids: &BTreeSet<RecordId>) -> usize {
        let before = self.review_batches.len() + self.evaluation_samples.len();
        self.review_batches
            .retain(|batch| !batch.names_any(record_ids));
        self.evaluation_samples
            .retain(|_, batch| !batch.names_any(record_ids));
        before - self.review_batches.len() - self.evaluation_samples.len()
    }
}

/// Single-owner persisted attention metadata.
///
/// Callers must serialize access to this value.  Mutations clone the bounded state, persist the
/// replacement, and only then publish it in memory.
pub struct AttentionStore {
    path: Utf8PathBuf,
    directory: PrivateDir,
    _lock_file: OwnerLock,
    pub(super) limits: StoreLimits,
    pub(super) state: StoreState,
}

impl AttentionStore {
    /// Opens a single-owner store at the UTF-8 application data path.
    pub fn open(path: Utf8PathBuf) -> Result<Self, StoreError> {
        Self::open_with_limits(path, StoreLimits::default())
    }

    /// Opens a single-owner store with explicit retention and capacity bounds.
    pub fn open_with_limits(path: Utf8PathBuf, limits: StoreLimits) -> Result<Self, StoreError> {
        let (path, mut directory) = open_store_directory(&path)?;
        let lock_file = lock_store(&directory, &path)?;
        validate_limits(limits)?;
        let mut state = read_state(&mut directory, &path)?;
        if state.schema_version != STORE_SCHEMA_VERSION {
            return Err(StoreError::UnsupportedSchema(state.schema_version));
        }
        // Builds before #1025 kept the reviews of a record that revalidation withdrew. Everything
        // else about those reviews must still check out before they are dropped.
        let withdrawn = state.withdrawn_reviewed_records();
        validate_loaded_bounds(&state, limits, &withdrawn)?;
        let orphaned_reviews = state.drop_reviews_naming(&withdrawn);
        if orphaned_reviews > 0 {
            tracing::warn!(
                %path,
                orphaned_reviews,
                "dropped reviews of withdrawn attention records"
            );
        }

        // Restart invalidates proof of current source existence/access. Keep the recipient's
        // explicit selection, but make it unenforceable until every membership source is known.
        let had_known = state
            .validations
            .iter()
            .any(|entry| entry.status == ValidationStatus::Known);
        let had_available = state
            .artifacts
            .values()
            .any(|artifact| artifact.availability == ArtifactAvailability::Available);
        if had_known || had_available || orphaned_reviews > 0 {
            for entry in &mut state.validations {
                if entry.status == ValidationStatus::Known {
                    entry.status = ValidationStatus::Unknown;
                }
            }
            for artifact in state.artifacts.values_mut() {
                if artifact.availability == ArtifactAvailability::Available {
                    artifact.availability = ArtifactAvailability::AwaitingRevalidation;
                }
            }
            persist_state(&mut directory, &path, &state)?
                .map_err(|error| replace_error(&path, error))?;
        }
        Ok(Self {
            path,
            directory,
            _lock_file: lock_file,
            limits,
            state,
        })
    }

    /// Returns the canonical UTF-8 path backing this store.
    pub fn path(&self) -> &Utf8Path {
        &self.path
    }
    /// Returns the currently enforced storage and retention bounds.
    pub fn limits(&self) -> StoreLimits {
        self.limits
    }

    /// Apply live configuration bounds after checking the retained document against them.
    pub fn update_limits(&mut self, limits: StoreLimits) -> Result<(), StoreError> {
        validate_limits(limits)?;
        validate_loaded_bounds(&self.state, limits, &BTreeSet::new())?;
        self.limits = limits;
        Ok(())
    }

    /// Looks up metadata only; callers must revalidate sources before exposing derived content.
    pub fn record(&self, id: &RecordId) -> Option<&DecisionRecord> {
        self.state.records.get(id)
    }

    /// Lists recipient-owned metadata without granting current source access.
    pub fn list_records(&self, recipient: &RecipientId) -> Vec<&DecisionRecord> {
        self.state
            .records
            .values()
            .filter(|record| &record.recipient == recipient)
            .collect()
    }

    /// Persists a bounded decision whose source versions the caller has actually observed.
    /// This method records those observations; it does not fetch Discord or grant access.
    pub fn insert_record(&mut self, record: DecisionRecord) -> Result<(), StoreError> {
        self.update(|state, limits| {
            if state.records.contains_key(&record.id) {
                return Err(StoreError::DuplicateRecord(record.id.clone()));
            }
            if state.records.len() >= limits.max_records {
                return Err(StoreError::Capacity("records"));
            }
            if !record_policy_is_coherent(&record) {
                return Err(StoreError::Invalid(
                    "judgment and policy provenance must be recorded together",
                ));
            }
            if record.sources.is_empty() {
                return Err(StoreError::Invalid(
                    "a record must have at least one source",
                ));
            }
            if record.sources.len() > limits.max_members_per_artifact {
                return Err(StoreError::Capacity("record source membership"));
            }
            if record
                .selection_probability
                .is_some_and(|probability| probability.get() == 0.0)
            {
                return Err(StoreError::Invalid(
                    "sampling probability must be greater than zero",
                ));
            }
            if record.expires_at_ms <= record.created_at_ms
                || record.expires_at_ms - record.created_at_ms > limits.max_record_ttl_ms
            {
                return Err(StoreError::Invalid(
                    "record TTL is outside the configured bound",
                ));
            }
            for source in &record.sources {
                upsert_validation(
                    &mut state.validations,
                    ValidationFact {
                        source: source.clone(),
                        status: ValidationStatus::Known,
                        checked_at_ms: record.created_at_ms,
                    },
                );
            }
            state.records.insert(record.id.clone(), record);
            Ok(())
        })
    }
    /// Atomically attach the one immutable provider judgment and chosen outcome to a persisted
    /// pre-await record. Existing trigger identity is immutable; callers may append authorized
    /// antecedent source versions resolved for the judgment.
    pub fn finalize_record(&mut self, finalized: DecisionRecord) -> Result<(), StoreError> {
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| StoreError::Invalid("system clock predates Unix epoch"))?
            .as_millis()
            .try_into()
            .map_err(|_| StoreError::Invalid("system clock does not fit milliseconds"))?;
        self.update(|state, limits| {
            let existing = state
                .records
                .get(&finalized.id)
                .ok_or_else(|| StoreError::RecordNotFound(finalized.id.clone()))?;
            if existing.judgment.is_some() {
                return Err(StoreError::RecordAlreadyFinalized(finalized.id.clone()));
            }
            if existing.delivery == DeliveryState::Invalidated
                || finalized.delivery == DeliveryState::Invalidated
            {
                return Err(StoreError::FinalizationMismatch(finalized.id.clone()));
            }
            if existing.expires_at_ms <= now_ms {
                return Err(StoreError::RecordExpired(finalized.id.clone()));
            }
            let identity_matches = existing.recipient == finalized.recipient
                && existing.compatibility == finalized.compatibility
                && existing.config_generation == finalized.config_generation
                && existing.incarnation == finalized.incarnation
                && existing.created_at_ms == finalized.created_at_ms
                && existing.expires_at_ms == finalized.expires_at_ms
                && existing.selection_probability == finalized.selection_probability
                && finalized.sources.len() >= existing.sources.len()
                && finalized
                    .sources
                    .iter()
                    .zip(&existing.sources)
                    .all(|(new, original)| new == original);
            if !identity_matches
                || existing.policy_digest.is_some()
                || finalized.judgment.is_none()
                || finalized
                    .policy_digest
                    .as_ref()
                    .is_some_and(|digest| digest.as_str().trim().is_empty())
                || (matches!(
                    finalized.actual,
                    Admission::Prompt | Admission::NextTurn | Admission::RetrievalOnly
                ) && finalized.policy_digest.is_none())
            {
                return Err(StoreError::FinalizationMismatch(finalized.id.clone()));
            }
            if finalized.sources.len() > limits.max_members_per_artifact {
                return Err(StoreError::Capacity("record source membership"));
            }
            if finalized.sources.iter().enumerate().any(|(index, source)| {
                finalized.sources[..index]
                    .iter()
                    .any(|prior| same_source(prior, source))
            }) {
                return Err(StoreError::Invalid(
                    "record source membership contains duplicates",
                ));
            }
            if finalized.judgment.as_ref().is_some_and(|judgment| {
                judgment.model.as_str() != finalized.compatibility.model.as_str()
            }) {
                return Err(StoreError::FinalizationMismatch(finalized.id.clone()));
            }
            for source in finalized.sources.iter().skip(existing.sources.len()) {
                upsert_validation(
                    &mut state.validations,
                    ValidationFact {
                        source: source.clone(),
                        status: ValidationStatus::Known,
                        checked_at_ms: now_ms,
                    },
                );
            }
            state.records.insert(finalized.id.clone(), finalized);
            Ok(())
        })
    }

    /// Persists delivery state without allowing an invalidated record to be revived.
    pub fn update_delivery(
        &mut self,
        record_id: &RecordId,
        delivery: DeliveryState,
    ) -> Result<(), StoreError> {
        self.update(|state, _| {
            let record = state
                .records
                .get_mut(record_id)
                .ok_or_else(|| StoreError::RecordNotFound(record_id.to_owned()))?;
            if record.delivery == DeliveryState::Invalidated
                && delivery != DeliveryState::Invalidated
            {
                return Err(StoreError::Invalid(
                    "an invalidated record cannot be revived",
                ));
            }
            record.delivery = delivery;
            Ok(())
        })
    }

    /// Persist attributed feedback.  The control surface derives the annotator from the seat's
    /// own recipient, so no caller can name a different one.
    pub fn label(&mut self, feedback: Feedback) -> Result<(), StoreError> {
        self.update(|state, limits| {
            if state.feedback.len() >= limits.max_feedback {
                return Err(StoreError::Capacity("feedback"));
            }
            let record = state
                .records
                .get(&feedback.record_id)
                .ok_or_else(|| StoreError::RecordNotFound(feedback.record_id.clone()))?;
            if record.delivery == DeliveryState::Invalidated {
                return Err(StoreError::Invalid(
                    "feedback cannot target an invalidated record",
                ));
            }
            if feedback.source_versions != record.sources {
                return Err(StoreError::FeedbackSourceMismatch(
                    feedback.record_id.clone(),
                ));
            }
            state.feedback.push(feedback);
            Ok(())
        })
    }

    /// Returns attributed assessments, including non-recipient feedback retained for audit.
    pub fn feedback(&self, record_id: &RecordId) -> Vec<&Feedback> {
        self.state
            .feedback
            .iter()
            .filter(|feedback| &feedback.record_id == record_id)
            .collect()
    }

    /// Return the recipient's latest assessment.  Other annotators never override it, and an
    /// explicit `Unsure` (like silence) yields no fitting target.
    pub fn recipient_target(&self, record_id: &RecordId) -> Option<RecipientTarget> {
        let record = self.state.records.get(record_id)?;
        latest_recipient_feedback(&self.state.feedback, record).and_then(feedback_target)
    }

    /// Deterministically stratify review candidates across the complete wanted-score range.
    /// Selected records retain their true per-stratum inclusion probability for later estimates.
    pub fn sample_review(
        &mut self,
        recipient: &RecipientId,
        requested: usize,
        seed: u64,
    ) -> Result<Vec<ReviewItem>, StoreError> {
        Ok(self.sample_review_batch(recipient, requested, seed)?.items)
    }

    /// Samples and durably records recipient-local representative review provenance.
    pub(super) fn sample_review_batch(
        &mut self,
        recipient: &RecipientId,
        requested: usize,
        seed: u64,
    ) -> Result<ReviewBatch, StoreError> {
        if requested == 0 {
            return Ok(ReviewBatch {
                recipient: recipient.to_owned(),
                requested,
                seed,
                items: Vec::new(),
                source_versions: BTreeMap::new(),
                covers_occupied_strata: false,
            });
        }
        self.update(|state, limits| {
            if requested > limits.max_review_batch {
                return Err(StoreError::Capacity("review batch"));
            }
            let mut strata: [Vec<RecordId>; 4] = std::array::from_fn(|_| Vec::new());
            for record in state.records.values() {
                if &record.recipient != recipient
                    || record.delivery == DeliveryState::Invalidated
                    || latest_recipient_feedback(&state.feedback, record)
                        .is_some_and(|feedback| feedback.label != FeedbackLabel::Unsure)
                {
                    continue;
                }
                let Some(judgment) = &record.judgment else {
                    continue;
                };
                let score = judgment.scores.wanted.get();
                let index = ((score * 4.0).floor() as usize).min(3);
                strata[index].push(record.id.clone());
            }
            for stratum in &mut strata {
                stratum.sort_by_key(|id| deterministic_rank(seed, id.as_str()));
            }

            let target = requested.min(strata.iter().map(Vec::len).sum());
            let mut allocations = [0usize; 4];
            let mut remaining = target;
            while remaining > 0 {
                let mut advanced = false;
                // Low-to-high order guarantees low-score examples enter any batch large enough
                // to cover the occupied strata; deterministic ranking prevents cherry-picking.
                for index in 0..4 {
                    if remaining == 0 {
                        break;
                    }
                    if allocations[index] < strata[index].len() {
                        allocations[index] += 1;
                        remaining -= 1;
                        advanced = true;
                    }
                }
                if !advanced {
                    break;
                }
            }
            let covers_occupied_strata = strata
                .iter()
                .zip(allocations)
                .all(|(stratum, allocation)| stratum.is_empty() || allocation > 0);

            let mut sampled = Vec::with_capacity(target);
            let mut source_versions = BTreeMap::new();
            for (index, stratum) in strata.iter().enumerate() {
                if allocations[index] == 0 {
                    continue;
                }
                let probability = allocations[index] as f64 / stratum.len() as f64;
                let selection_probability = probability.try_into().map_err(|_| {
                    StoreError::Invalid("sampling probability is not finite and bounded")
                })?;
                for id in stratum.iter().take(allocations[index]) {
                    let record = state
                        .records
                        .get_mut(id)
                        .ok_or_else(|| StoreError::RecordNotFound(id.clone()))?;
                    record.selection_probability = Some(selection_probability);
                    let score = record
                        .judgment
                        .as_ref()
                        .ok_or(StoreError::Invalid("review candidate has no judgment"))?
                        .scores
                        .wanted
                        .get();
                    source_versions.insert(id.clone(), record.sources.clone());
                    sampled.push(ReviewItem {
                        record_id: id.clone(),
                        wanted_score: score,
                        would_be_deferred: matches!(
                            record.hypothetical,
                            super::types::Admission::RetrievalOnly
                        ),
                        inclusion_probability: probability,
                    });
                }
            }
            sampled.sort_by_key(|item| deterministic_rank(seed, item.record_id.as_str()));
            let batch = ReviewBatch {
                recipient: recipient.to_owned(),
                requested,
                seed,
                items: sampled,
                source_versions,
                covers_occupied_strata,
            };
            state.review_batches.retain(|existing| {
                existing.recipient != batch.recipient
                    || existing.requested != batch.requested
                    || existing.seed != batch.seed
            });
            if state.review_batches.len() >= DEFAULT_MAX_REVIEW_BATCHES {
                state.review_batches.remove(0);
            }
            state.review_batches.push(batch.clone());
            Ok(batch)
        })
    }

    /// Invalidate a source key, optionally only one content version.  Scores and labels disappear;
    /// every artifact containing that source is removed and an active match is withdrawn.
    pub fn invalidate_source(
        &mut self,
        key: SourceKey,
        content_hash: Option<&str>,
    ) -> Result<InvalidationReport, StoreError> {
        self.update(|state, _| {
            let matches = |source: &SourceVersion| {
                source.key == key
                    && content_hash.is_none_or(|hash| source.content_hash.as_str() == hash)
            };
            let affected_ids: BTreeSet<RecordId> = state
                .records
                .values_mut()
                .filter(|record| record.sources.iter().any(&matches))
                .map(|record| {
                    record.judgment = None;
                    record.policy_digest = None;
                    record.hypothetical = super::types::Admission::Unknown;
                    record.actual = super::types::Admission::Unknown;
                    record.delivery = DeliveryState::Invalidated;
                    record.id.clone()
                })
                .collect();
            let feedback_before = state.feedback.len();
            state
                .feedback
                .retain(|feedback| !affected_ids.contains(&feedback.record_id));
            state.drop_reviews_naming(&affected_ids);
            for entry in &mut state.validations {
                if matches(&entry.source) {
                    entry.status = ValidationStatus::Invalid;
                }
            }
            let (withdrawn_artifacts, active_withdrawn) =
                remove_affected_artifacts(state, &matches);
            Ok(InvalidationReport {
                affected_records: affected_ids.len(),
                removed_feedback: feedback_before - state.feedback.len(),
                withdrawn_artifacts,
                active_withdrawn,
            })
        })
    }

    /// Remove expired decision evidence.  Artifacts with expired members cannot survive expiry,
    /// including an active artifact.
    pub fn prune(&mut self, now_ms: u64) -> Result<PruneReport, StoreError> {
        self.update(|state, _| {
            let expired_sources: Vec<SourceVersion> = state
                .records
                .values()
                .filter(|record| record.expires_at_ms <= now_ms)
                .flat_map(|record| record.sources.iter().cloned())
                .collect();
            let expired_ids: BTreeSet<RecordId> = state
                .records
                .iter()
                .filter(|(_, record)| record.expires_at_ms <= now_ms)
                .map(|(id, _)| id.clone())
                .collect();
            let matches = |source: &SourceVersion| {
                expired_sources
                    .iter()
                    .any(|expired| same_source(expired, source))
            };
            // Mark opened holdouts while their record-to-source membership is still present.
            // Removing records first would leave an apparently usable opened evaluation whose
            // source evidence had expired.
            let (mut withdrawn_artifacts, mut active_withdrawn) =
                remove_affected_artifacts(state, &matches);
            for id in &expired_ids {
                state.records.remove(id);
            }
            let feedback_before = state.feedback.len();
            state
                .feedback
                .retain(|feedback| !expired_ids.contains(&feedback.record_id));
            state.drop_reviews_naming(&expired_ids);
            state.validations.retain(|entry| {
                !expired_sources
                    .iter()
                    .any(|source| same_source(source, &entry.source))
            });

            let expired_candidates: BTreeSet<ArtifactDigest> = state
                .artifacts
                .iter()
                .filter(|(_, artifact)| artifact.candidate_expired(now_ms))
                .map(|(digest, _)| digest.clone())
                .collect();
            if !expired_candidates.is_empty() {
                for digest in &expired_candidates {
                    state.artifacts.remove(digest);
                    withdrawn_artifacts.push(digest.clone());
                }
                let active_before = state.active.len();
                state
                    .active
                    .retain(|_, digest| !expired_candidates.contains(digest));
                active_withdrawn |= active_before != state.active.len();
                remove_artifact_references(state, &expired_candidates);
            }
            withdrawn_artifacts.sort();
            withdrawn_artifacts.dedup();
            Ok(PruneReport {
                expired_records: expired_ids.len(),
                removed_feedback: feedback_before - state.feedback.len(),
                withdrawn_artifacts,
                active_withdrawn,
            })
        })
    }

    /// Apply exactly the fact supplied by the resolver.  Unknown current state makes dependent
    /// artifacts unavailable and withdraws enforcement; it is never upgraded to valid.
    pub fn revalidate(&mut self, fact: ValidationFact) -> Result<RevalidationReport, StoreError> {
        let mut reports = self.revalidate_batch(vec![fact])?;
        reports
            .pop()
            .ok_or(StoreError::Invalid("revalidation produced no report"))
    }

    /// Apply a coherent, bounded resolver snapshot in one atomic store replacement.
    pub fn revalidate_batch(
        &mut self,
        facts: Vec<ValidationFact>,
    ) -> Result<Vec<RevalidationReport>, StoreError> {
        if facts.is_empty() {
            return Ok(Vec::new());
        }
        if facts.len() > self.limits.max_members_per_artifact.saturating_mul(2) {
            return Err(StoreError::Capacity("revalidation batch"));
        }
        let mut seen = BTreeSet::new();
        if facts
            .iter()
            .any(|fact| !seen.insert(fact.source.version_key()))
        {
            return Err(StoreError::Invalid(
                "revalidation batch contains duplicate sources",
            ));
        }
        let checked_at_ms = facts
            .iter()
            .map(|fact| fact.checked_at_ms)
            .max()
            .ok_or(StoreError::Invalid("validation batch has no timestamp"))?;
        self.update(|state, limits| {
            facts
                .into_iter()
                .map(|fact| apply_revalidation(state, limits, fact, checked_at_ms))
                .collect()
        })
    }

    /// Checks that every exact source has known evidence within the configured freshness window.
    pub fn sources_current(
        &self,
        sources: &[SourceVersion],
        now_ms: u64,
        maximum_age_ms: u64,
    ) -> bool {
        artifact_availability(sources, &self.state.validations, now_ms, maximum_age_ms)
            == ArtifactAvailability::Available
    }

    /// The explicitly selected artifact, only while all source evidence is currently available.
    pub fn active_artifact(&self, recipient: &RecipientId) -> Option<&LearnedArtifact> {
        self.selected_artifact(recipient)
            .filter(|artifact| artifact.availability == ArtifactAvailability::Available)
    }

    /// The recipient's explicit selection, including a policy awaiting bounded revalidation.
    pub fn selected_artifact(&self, recipient: &RecipientId) -> Option<&LearnedArtifact> {
        self.state
            .active
            .get(recipient)
            .and_then(|digest| self.state.artifacts.get(digest))
    }
    /// Looks up artifact metadata without asserting source freshness or promotion eligibility.
    pub fn artifact(&self, digest: &ArtifactDigest) -> Option<&LearnedArtifact> {
        self.state.artifacts.get(digest)
    }

    /// Returns the stored result of a held-out evaluation, not an authorization to promote.
    pub fn evaluation(&self, evaluation_id: &EvaluationId) -> Option<&EvaluationReceipt> {
        self.state.evaluations.get(evaluation_id)
    }

    /// Returns the predeclared holdout, including any recorded source or tuning invalidation.
    pub fn opened_evaluation(&self, evaluation_id: &EvaluationId) -> Option<&OpenedEvaluation> {
        self.state.opened_evaluations.get(evaluation_id)
    }

    pub(super) fn update<R, E>(
        &mut self,
        mutation: impl FnOnce(&mut StoreState, StoreLimits) -> Result<R, E>,
    ) -> Result<R, E>
    where
        E: From<StoreError>,
    {
        let mut next = self.state.clone();
        let result = mutation(&mut next, self.limits)?;
        match persist_state(&mut self.directory, &self.path, &next)? {
            Ok(()) => {
                self.state = next;
                Ok(result)
            }
            Err(error) => {
                if error.kind == StorageErrorKind::VisibleDurabilityUncertain {
                    // The rename already made this exact state authoritative. Keep memory
                    // coherent while surfacing the unresolved directory durability failure.
                    self.state = next;
                }
                Err(E::from(replace_error(&self.path, error)))
            }
        }
    }

    pub(super) fn sources_are_known(&self, sources: &[SourceVersion], now_ms: u64) -> bool {
        artifact_availability(
            sources,
            &self.state.validations,
            now_ms,
            self.limits.revalidation_interval_ms,
        ) == ArtifactAvailability::Available
    }
}

fn apply_revalidation(
    state: &mut StoreState,
    limits: StoreLimits,
    fact: ValidationFact,
    evaluated_at_ms: u64,
) -> Result<RevalidationReport, StoreError> {
    if !state.records.values().any(|record| {
        record
            .sources
            .iter()
            .any(|source| same_source(source, &fact.source))
    }) {
        return Err(StoreError::Invalid(
            "validation fact has no retained source",
        ));
    }
    upsert_validation(&mut state.validations, fact.clone());
    if fact.status == ValidationStatus::Invalid {
        let affected_ids: BTreeSet<RecordId> = state
            .records
            .values_mut()
            .filter(|record| {
                record
                    .sources
                    .iter()
                    .any(|source| same_source(source, &fact.source))
            })
            .map(|record| {
                record.judgment = None;
                record.policy_digest = None;
                record.hypothetical = super::types::Admission::Unknown;
                record.actual = super::types::Admission::Unknown;
                record.delivery = DeliveryState::Invalidated;
                record.id.clone()
            })
            .collect();
        state
            .feedback
            .retain(|feedback| !affected_ids.contains(&feedback.record_id));
        state.drop_reviews_naming(&affected_ids);
        let (affected_artifacts, active_withdrawn) =
            remove_affected_artifacts(state, &|source| same_source(source, &fact.source));
        return Ok(RevalidationReport {
            status: fact.status,
            affected_artifacts,
            active_withdrawn,
        });
    }

    let mut affected_artifacts = Vec::new();
    let active_available_before = state
        .active
        .values()
        .filter(|digest| {
            state
                .artifacts
                .get(*digest)
                .is_some_and(|artifact| artifact.availability == ArtifactAvailability::Available)
        })
        .count();
    for artifact in state.artifacts.values_mut() {
        if artifact
            .evidence()
            .any(|source| same_source(source, &fact.source))
        {
            affected_artifacts.push(artifact.digest.clone());
            artifact.availability = artifact.evidence_availability(
                &state.validations,
                evaluated_at_ms,
                limits.revalidation_interval_ms,
            );
        }
    }
    let active_available_after = state
        .active
        .values()
        .filter(|digest| {
            state
                .artifacts
                .get(*digest)
                .is_some_and(|artifact| artifact.availability == ArtifactAvailability::Available)
        })
        .count();
    Ok(RevalidationReport {
        status: fact.status,
        affected_artifacts,
        active_withdrawn: active_available_after < active_available_before,
    })
}

fn validate_limits(limits: StoreLimits) -> Result<(), StoreError> {
    if limits.max_records == 0
        || limits.max_feedback == 0
        || limits.max_artifacts == 0
        || limits.max_evaluations == 0
        || limits.max_opened_evaluations == 0
        || limits.max_members_per_artifact == 0
        || limits.max_review_batch == 0
        || limits.max_record_ttl_ms == 0
        || limits.revalidation_interval_ms == 0
    {
        return Err(StoreError::Invalid("store limits must be nonzero"));
    }
    Ok(())
}

/// Reviews may name a `withdrawn` record without its judgment; the caller must drop those reviews.
fn validate_loaded_bounds(
    state: &StoreState,
    limits: StoreLimits,
    withdrawn: &BTreeSet<RecordId>,
) -> Result<(), StoreError> {
    if state.records.len() > limits.max_records {
        return Err(StoreError::Capacity("records"));
    }
    if state.records.values().any(|record| {
        record.expires_at_ms <= record.created_at_ms
            || record.expires_at_ms - record.created_at_ms > limits.max_record_ttl_ms
    }) {
        return Err(StoreError::Invalid(
            "retained record TTL exceeds the configured bound",
        ));
    }
    if state.records.values().any(|record| {
        record
            .selection_probability
            .is_some_and(|probability| probability.get() == 0.0)
    }) {
        return Err(StoreError::Invalid("retained sampling probability is zero"));
    }
    if state.feedback.len() > limits.max_feedback {
        return Err(StoreError::Capacity("feedback"));
    }
    if state.feedback.iter().any(|feedback| {
        !state
            .records
            .get(&feedback.record_id)
            .is_some_and(|record| feedback.source_versions == record.sources)
    }) {
        return Err(StoreError::Invalid(
            "retained feedback does not match a valid record",
        ));
    }
    if state.artifacts.len() > limits.max_artifacts {
        return Err(StoreError::Capacity("artifacts"));
    }
    if state.evaluations.len() > limits.max_evaluations {
        return Err(StoreError::Capacity("evaluations"));
    }
    if state.opened_evaluations.len() > limits.max_opened_evaluations {
        return Err(StoreError::Capacity("opened evaluations"));
    }
    if state.review_batches.len() > DEFAULT_MAX_REVIEW_BATCHES {
        return Err(StoreError::Capacity("review batches"));
    }
    if state.evaluation_samples.len() > limits.max_opened_evaluations {
        return Err(StoreError::Capacity("evaluation samples"));
    }
    if state
        .review_batches
        .iter()
        .chain(state.evaluation_samples.values())
        .any(|batch| !review_batch_is_valid(batch, state, limits, withdrawn))
        || state
            .evaluation_samples
            .iter()
            .any(|(evaluation_id, batch)| {
                !batch.covers_occupied_strata
                    || !state
                        .opened_evaluations
                        .get(evaluation_id)
                        .is_some_and(|opened| {
                            opened.recipient == batch.recipient
                                && (opened.invalidated_source || !batch.names_any(withdrawn))
                                && opened.record_ids.len() == batch.items.len()
                                && opened.record_ids.iter().all(|record_id| {
                                    batch.items.iter().any(|item| &item.record_id == record_id)
                                })
                        })
            })
    {
        return Err(StoreError::Invalid("retained review provenance is invalid"));
    }
    if state.artifacts.values().any(|artifact| {
        artifact.members.len() > limits.max_members_per_artifact
            || artifact.promotion_sources.len() > limits.max_members_per_artifact
    }) {
        return Err(StoreError::Capacity("artifact membership"));
    }
    if state.records.iter().any(|(id, record)| {
        id != &record.id
            || record.sources.is_empty()
            || record.sources.len() > limits.max_members_per_artifact
    }) {
        return Err(StoreError::Invalid(
            "retained record identity or membership is invalid",
        ));
    }
    if state
        .records
        .values()
        .any(|record| !record_policy_is_coherent(record))
    {
        return Err(StoreError::Invalid(
            "retained judgment and policy provenance disagree",
        ));
    }
    if state
        .opened_evaluations
        .values()
        .any(|opened| opened.record_ids.len() > limits.max_members_per_artifact)
        || state
            .evaluations
            .values()
            .any(|receipt| receipt.evaluation_sources.len() > limits.max_members_per_artifact)
    {
        return Err(StoreError::Capacity("evaluation membership"));
    }
    if state.active.iter().any(|(recipient, digest)| {
        !state.artifacts.get(digest).is_some_and(|artifact| {
            &artifact.recipient == recipient
                && artifact.ever_promoted
                && artifact.availability != ArtifactAvailability::Invalid
        })
    }) {
        return Err(StoreError::Invalid("active artifact reference is invalid"));
    }
    Ok(())
}

fn review_batch_is_valid(
    batch: &ReviewBatch,
    state: &StoreState,
    limits: StoreLimits,
    withdrawn: &BTreeSet<RecordId>,
) -> bool {
    if batch.requested == 0
        || batch.requested > limits.max_review_batch
        || batch.items.len() > batch.requested
        || batch.source_versions.len() != batch.items.len()
    {
        return false;
    }
    let mut ids = BTreeSet::new();
    !batch.items.iter().any(|item| {
        let Some(source_versions) = batch.source_versions.get(&item.record_id) else {
            return true;
        };
        !ids.insert(&item.record_id)
            || source_versions.is_empty()
            || source_versions.len() > limits.max_members_per_artifact
            || Probability::try_from(item.wanted_score).is_err()
            || !item.inclusion_probability.is_finite()
            || !(0.0 < item.inclusion_probability && item.inclusion_probability <= 1.0)
            || !state.records.get(&item.record_id).is_some_and(|record| {
                record.recipient == batch.recipient
                    && &record.sources == source_versions
                    && (withdrawn.contains(&item.record_id) || item.agrees_with_judgment(record))
            })
    })
}
fn record_policy_is_coherent(record: &DecisionRecord) -> bool {
    match (&record.judgment, &record.policy_digest) {
        (None, None) => true,
        (Some(_), Some(digest)) => !digest.as_str().trim().is_empty(),
        (Some(_), None) => !matches!(
            record.actual,
            Admission::Prompt | Admission::NextTurn | Admission::RetrievalOnly
        ),
        (None, Some(_)) => false,
    }
}

/// Opens the store's own directory as an owned 0700 child of its parent, and
/// returns the canonical store path with the pinned directory.
fn open_store_directory(path: &Utf8Path) -> Result<(Utf8PathBuf, PrivateDir), StoreError> {
    let file_name = path
        .file_name()
        .ok_or(StoreError::Invalid("attention store path must name a file"))?;
    let parent = path
        .parent()
        .filter(|parent| !parent.as_str().is_empty())
        .unwrap_or_else(|| Utf8Path::new("."));
    let absolute = if parent.is_absolute() {
        parent.to_path_buf()
    } else {
        let current = std::env::current_dir().map_err(|source| StoreError::Io {
            path: parent.to_path_buf(),
            source,
        })?;
        Utf8PathBuf::from_path_buf(current)
            .map_err(|_| StoreError::Invalid("attention store path must resolve to UTF-8"))?
            .join(parent)
    };
    let (Some(owner), Some(name)) = (absolute.parent(), absolute.file_name()) else {
        return Err(StoreError::Invalid(
            "attention store directory must have a parent",
        ));
    };
    let mut builder = DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    builder.mode(0o700);
    builder.create(owner).map_err(|source| StoreError::Io {
        path: owner.to_path_buf(),
        source,
    })?;
    let directory = PrivateDir::open(owner.as_std_path())
        .and_then(|owner| owner.owned_child(name))
        .map_err(|error| store_error(parent, error))?;
    let canonical_parent =
        Utf8PathBuf::from_path_buf(fs::canonicalize(parent).map_err(|source| StoreError::Io {
            path: parent.to_path_buf(),
            source,
        })?)
        .map_err(|_| StoreError::Invalid("attention store path must resolve to UTF-8"))?;
    Ok((canonical_parent.join(file_name), directory))
}

fn store_error(path: &Utf8Path, error: StorageError) -> StoreError {
    StoreError::Io {
        path: path.to_path_buf(),
        source: error.into_io(),
    }
}

fn file_name(path: &Utf8Path) -> &str {
    path.file_name().unwrap_or("attention.json")
}

fn read_state(directory: &mut PrivateDir, path: &Utf8Path) -> Result<StoreState, StoreError> {
    let Some(bytes) = directory
        .read(file_name(path), Legacy::Tighten, usize::MAX)
        .map_err(|error| store_error(path, error))?
    else {
        return Ok(StoreState::default());
    };
    directory.mark_sync_pending();
    directory
        .sync_pending()
        .map_err(|error| store_error(path, error))?;
    let mut deserializer = serde_json::Deserializer::from_slice(&bytes);
    let state = serde_path_to_error::deserialize(&mut deserializer).map_err(|source| {
        StoreError::Decode {
            path: path.to_path_buf(),
            source,
        }
    })?;
    deserializer.end().map_err(|source| StoreError::Corrupt {
        path: path.to_path_buf(),
        source,
    })?;
    Ok(state)
}

fn lock_store(directory: &PrivateDir, path: &Utf8Path) -> Result<OwnerLock, StoreError> {
    let lock_path = path.with_file_name(format!(".{}.lock", file_name(path)));
    directory
        .lock(lock_path.file_name().unwrap_or(".lock"), Legacy::Tighten)
        .map_err(|error| match error.kind {
            StorageErrorKind::Locked => StoreError::Locked { path: lock_path },
            _ => store_error(&lock_path, error),
        })
}

/// Replaces the store file through its pinned directory. A failed directory
/// sync from an earlier replacement refuses this one until that sync succeeds.
/// The outer error is a refusal before the replace began. The inner result is
/// the shared replace's own, whose kind says whether the rename became visible.
fn persist_state(
    directory: &mut PrivateDir,
    path: &Utf8Path,
    state: &StoreState,
) -> Result<Result<(), StorageError>, StoreError> {
    let bytes = serde_json::to_vec_pretty(state).map_err(|source| StoreError::Corrupt {
        path: path.to_path_buf(),
        source,
    })?;
    let temporary = path.with_file_name(format!(".{}.tmp", file_name(path)));
    let temporary_name = temporary.file_name().unwrap_or(".tmp");
    let before_commit = |error| store_error(&temporary, error);
    directory.sync_pending().map_err(before_commit)?;
    directory
        .remove_stale(temporary_name, Legacy::Tighten)
        .map_err(before_commit)?;
    let file = directory
        .create_new(temporary_name)
        .map_err(before_commit)?;
    Ok(directory.commit(file, temporary_name, file_name(path), &bytes))
}

/// A visible rename reports the directory whose sync failed; an earlier
/// failure reports the store file.
fn replace_error(path: &Utf8Path, error: StorageError) -> StoreError {
    match error.kind {
        StorageErrorKind::VisibleDurabilityUncertain => {
            store_error(path.parent().unwrap_or(path), error)
        }
        _ => store_error(path, error),
    }
}

fn upsert_validation(entries: &mut Vec<ValidationEntry>, fact: ValidationFact) {
    if let Some(entry) = entries
        .iter_mut()
        .find(|entry| same_source(&entry.source, &fact.source))
    {
        entry.status = fact.status;
        entry.checked_at_ms = fact.checked_at_ms;
    } else {
        entries.push(ValidationEntry {
            source: fact.source,
            status: fact.status,
            checked_at_ms: fact.checked_at_ms,
        });
    }
}

pub(super) fn same_source(left: &SourceVersion, right: &SourceVersion) -> bool {
    left.version_key() == right.version_key()
}

pub(super) fn artifact_availability(
    members: &[SourceVersion],
    validations: &[ValidationEntry],
    now_ms: u64,
    revalidation_interval_ms: u64,
) -> ArtifactAvailability {
    let mut unknown = false;
    for member in members {
        let Some(entry) = validations
            .iter()
            .find(|entry| same_source(&entry.source, member))
        else {
            unknown = true;
            continue;
        };
        match entry.status {
            ValidationStatus::Invalid => return ArtifactAvailability::Invalid,
            ValidationStatus::Unknown => unknown = true,
            ValidationStatus::Known => {
                if now_ms.saturating_sub(entry.checked_at_ms) > revalidation_interval_ms {
                    unknown = true;
                }
            }
        }
    }
    if unknown {
        ArtifactAvailability::AwaitingRevalidation
    } else {
        ArtifactAvailability::Available
    }
}

pub(super) fn latest_recipient_feedback<'a>(
    feedback: &'a [Feedback],
    record: &DecisionRecord,
) -> Option<&'a Feedback> {
    feedback
        .iter()
        .filter(|feedback| {
            feedback.record_id == record.id && feedback.annotator == record.recipient
        })
        .max_by_key(|feedback| feedback.assessed_at_ms)
}

fn feedback_target(feedback: &Feedback) -> Option<RecipientTarget> {
    match feedback.label {
        FeedbackLabel::WantedPromptly => Some(RecipientTarget {
            wanted: true,
            timely: true,
        }),
        FeedbackLabel::WantedLater => Some(RecipientTarget {
            wanted: true,
            timely: false,
        }),
        FeedbackLabel::NotNeeded => Some(RecipientTarget {
            wanted: false,
            timely: false,
        }),
        FeedbackLabel::Unsure => None,
    }
}

fn deterministic_rank(seed: u64, value: &str) -> u64 {
    // Stable FNV-1a, seeded explicitly.  `DefaultHasher` is intentionally avoided because its
    // reproducibility is not part of the standard-library contract.
    let mut hash = 0xcbf29ce484222325u64 ^ seed;
    for byte in value.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

fn remove_affected_artifacts(
    state: &mut StoreState,
    matches: &impl Fn(&SourceVersion) -> bool,
) -> (Vec<ArtifactDigest>, bool) {
    let affected_record_ids: BTreeSet<&str> = state
        .records
        .values()
        .filter(|record| record.sources.iter().any(matches))
        .map(|record| record.id.as_str())
        .collect();
    for opened in state.opened_evaluations.values_mut() {
        if opened
            .record_ids
            .iter()
            .any(|record_id| affected_record_ids.contains(record_id.as_str()))
        {
            opened.invalidated_source = true;
        }
    }
    state
        .evaluations
        .retain(|_, receipt| !receipt.evaluation_sources.iter().any(matches));
    let affected: BTreeSet<ArtifactDigest> = state
        .artifacts
        .iter()
        .filter(|(_, artifact)| artifact.evidence().any(matches))
        .map(|(digest, _)| digest.clone())
        .collect();
    for digest in &affected {
        state.artifacts.remove(digest);
    }
    let active_before = state.active.len();
    state.active.retain(|_, digest| !affected.contains(digest));
    remove_artifact_references(state, &affected);
    (
        affected.into_iter().collect(),
        active_before != state.active.len(),
    )
}

fn remove_artifact_references(state: &mut StoreState, affected: &BTreeSet<ArtifactDigest>) {
    state
        .evaluations
        .retain(|_, receipt| !affected.contains(&receipt.artifact_digest));
    for history in state.rollback.values_mut() {
        history.retain(|digest| !affected.contains(digest));
    }
    state.rollback.retain(|_, history| !history.is_empty());
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        attention::types::{
            Admission, Compatibility, Probability, RawJudgment, Scores, content_hash,
        },
        private_dir::PersistFailure,
    };
    use serenity::model::id::{ChannelId, MessageId, UserId};
    #[cfg(unix)]
    use std::os::unix::fs::{PermissionsExt as _, symlink};

    fn store_path(directory: &tempfile::TempDir) -> Utf8PathBuf {
        #[cfg(unix)]
        fs::set_permissions(directory.path(), fs::Permissions::from_mode(0o700))
            .expect("fixture store directory is owner-private regardless of runner umask");
        Utf8PathBuf::from_path_buf(directory.path().join("attention.json"))
            .expect("temporary paths are UTF-8")
    }

    fn source(id: u64, conversation: &str) -> SourceVersion {
        SourceVersion {
            key: SourceKey {
                channel_id: ChannelId::new(7),
                message_id: MessageId::new(id),
            },
            author_id: UserId::new(8),
            author_kind: crate::attention::types::SourceAuthorKind::DirectHuman,
            conversation: conversation.to_owned(),
            content_hash: content_hash(&format!("message-{id}")),
            observed_at_ms: id,
        }
    }

    fn probability(value: f64) -> Probability {
        value.try_into().unwrap()
    }

    fn record(id: u64, wanted: f64) -> DecisionRecord {
        DecisionRecord {
            id: RecordId::new(format!("r{id}")).unwrap(),
            recipient: "recipient".into(),
            sources: vec![source(id, &format!("c{id}"))],
            compatibility: Compatibility {
                model: "jev-1.13.0".into(),
                rubric: "r".into(),
                features: "f".into(),
                brief_version: "b".into(),
            },
            config_generation: 1,
            incarnation: "i".into(),
            created_at_ms: 100,
            expires_at_ms: 1_000,
            judgment: Some(RawJudgment {
                model: "jev-1.13.0".into(),
                scores: Scores {
                    wanted: probability(wanted),
                    prompt: probability(0.5),
                    participation: probability(0.5),
                    change: probability(0.5),
                },
                context_sufficient: probability(1.0),
                telemetry: None,
            }),
            hypothetical: if wanted >= 0.5 {
                Admission::Prompt
            } else {
                Admission::RetrievalOnly
            },
            policy_digest: Some("fixture-fixed-v1".into()),
            actual: Admission::Ordinary,
            delivery: DeliveryState::Observed,
            selection_probability: None,
        }
    }

    #[cfg(unix)]
    #[test]
    fn persisted_store_artifacts_are_owner_private() {
        let directory = tempfile::tempdir().unwrap();
        let parent = Utf8PathBuf::from_path_buf(directory.path().join("attention")).unwrap();
        let path = parent.join("records.json");
        let mut store = AttentionStore::open(path.clone()).unwrap();
        store.insert_record(record(1, 0.5)).unwrap();
        let lock = parent.join(".records.json.lock");

        assert_eq!(
            fs::metadata(&parent).unwrap().permissions().mode() & 0o777,
            0o700
        );
        assert_eq!(
            fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        assert_eq!(
            fs::metadata(&lock).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }

    #[cfg(unix)]
    #[test]
    fn store_refuses_directory_metadata_lock_and_temporary_symlinks() {
        let directory = tempfile::tempdir().unwrap();
        let target_directory = directory.path().join("unrelated");
        fs::create_dir(&target_directory).unwrap();
        fs::set_permissions(&target_directory, fs::Permissions::from_mode(0o755)).unwrap();
        let alias = directory.path().join("alias");
        symlink(&target_directory, &alias).unwrap();
        let aliased_path = Utf8PathBuf::from_path_buf(alias.join("records.json")).unwrap();
        assert!(matches!(
            AttentionStore::open(aliased_path),
            Err(StoreError::Io { .. })
        ));
        assert_eq!(
            fs::metadata(&target_directory)
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o755,
            "rejecting an alias must not chmod an unrelated target"
        );
        assert!(!target_directory.join(".records.json.lock").exists());

        let private = directory.path().join("attention");
        fs::create_dir(&private).unwrap();
        fs::set_permissions(&private, fs::Permissions::from_mode(0o700)).unwrap();
        let path = Utf8PathBuf::from_path_buf(private.join("records.json")).unwrap();
        let victim = directory.path().join("victim");
        fs::write(&victim, b"unchanged").unwrap();

        symlink(&victim, path.as_std_path()).unwrap();
        assert!(matches!(
            AttentionStore::open(path.clone()),
            Err(StoreError::Io { .. })
        ));
        assert_eq!(fs::read(&victim).unwrap(), b"unchanged");
        fs::remove_file(&path).unwrap();

        let lock = private.join(".records.json.lock");
        // The refused open above created the lock before reading the store file.
        fs::remove_file(&lock).unwrap();
        symlink(&victim, &lock).unwrap();
        assert!(matches!(
            AttentionStore::open(path.clone()),
            Err(StoreError::Io { .. })
        ));
        assert_eq!(fs::read(&victim).unwrap(), b"unchanged");
        fs::remove_file(&lock).unwrap();

        let mut store = AttentionStore::open(path).unwrap();
        let temporary = private.join(".records.json.tmp");
        symlink(&victim, &temporary).unwrap();
        assert!(matches!(
            store.insert_record(record(1, 0.5)),
            Err(StoreError::Io { .. })
        ));
        assert!(store.record(&RecordId::new("r1").unwrap()).is_none());
        assert_eq!(fs::read(&victim).unwrap(), b"unchanged");
    }

    #[test]
    fn post_rename_sync_failure_keeps_memory_at_committed_state() {
        let directory = tempfile::tempdir().unwrap();
        let path = store_path(&directory);
        let mut store = AttentionStore::open(path.clone()).unwrap();
        let first = record(1, 0.5);
        let first_for_mutation = first.clone();
        store.directory.failure = Some(PersistFailure::AfterRename);
        let result: Result<(), StoreError> = store.update(move |state, _| {
            for source in &first_for_mutation.sources {
                upsert_validation(
                    &mut state.validations,
                    ValidationFact {
                        source: source.clone(),
                        status: ValidationStatus::Known,
                        checked_at_ms: first_for_mutation.created_at_ms,
                    },
                );
            }
            state
                .records
                .insert(first_for_mutation.id.clone(), first_for_mutation);
            Ok(())
        });
        assert!(matches!(result, Err(StoreError::Io { .. })));
        assert_eq!(store.record(&first.id), Some(&first));
        let persisted: StoreState = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        assert!(persisted.records.contains_key(&first.id));

        // The failed directory sync blocks the next mutation until it succeeds.
        assert!(matches!(
            store.insert_record(record(2, 0.7)),
            Err(StoreError::Io { .. })
        ));
        assert!(store.record(&RecordId::new("r2").unwrap()).is_none());
        store.directory.failure = None;
        store.insert_record(record(2, 0.7)).unwrap();
        drop(store);
        let reopened = AttentionStore::open(path).unwrap();
        assert!(reopened.record(&RecordId::new("r1").unwrap()).is_some());
        assert!(reopened.record(&RecordId::new("r2").unwrap()).is_some());
    }

    #[cfg(unix)]
    #[test]
    fn hard_linked_store_file_is_refused_without_touching_either_link() {
        let directory = tempfile::tempdir().unwrap();
        let path = store_path(&directory);
        let mut store = AttentionStore::open(path.clone()).unwrap();
        store.insert_record(record(1, 0.5)).unwrap();
        drop(store);
        let alias = directory.path().join("alias.json");
        fs::hard_link(&path, &alias).unwrap();
        let before = fs::read(&path).unwrap();

        assert!(matches!(
            AttentionStore::open(path.clone()),
            Err(StoreError::Io { .. })
        ));
        assert_eq!(fs::read(&alias).unwrap(), before);
        assert_eq!(
            fs::metadata(&alias).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }

    #[test]
    fn malformed_record_values_and_keys_fail_without_rewriting_durable_bytes() {
        for invalid in ["".to_owned(), " \n".to_owned(), "x".repeat(513)] {
            for malformed_key in [false, true] {
                let directory = tempfile::tempdir().unwrap();
                let path = store_path(&directory);
                let mut store = AttentionStore::open(path.clone()).unwrap();
                store.insert_record(record(1, 0.5)).unwrap();
                drop(store);
                let mut value: serde_json::Value =
                    serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
                if malformed_key {
                    let records = value["records"].as_object_mut().unwrap();
                    let entry = records.remove("r1").unwrap();
                    records.insert(invalid.clone(), entry);
                } else {
                    value["records"]["r1"]["id"] = serde_json::json!(invalid);
                }
                let bytes = serde_json::to_vec(&value).unwrap();
                fs::write(&path, &bytes).unwrap();
                assert!(matches!(
                    AttentionStore::open(path.clone()),
                    Err(StoreError::Decode { .. })
                ));
                assert_eq!(fs::read(&path).unwrap(), bytes);
            }
        }
        let directory = tempfile::tempdir().unwrap();
        let path = store_path(&directory);
        let mut store = AttentionStore::open(path.clone()).unwrap();
        let mut accepted = record(1, 0.5);
        accepted.id = RecordId::new(" record with whitespace ").unwrap();
        store.insert_record(accepted.clone()).unwrap();
        drop(store);
        let reopened = AttentionStore::open(path).unwrap();
        assert_eq!(reopened.record(&accepted.id), Some(&accepted));
    }

    #[test]
    fn durable_store_rejects_trailing_input_without_rewriting_bytes() {
        let directory = tempfile::tempdir().unwrap();
        let path = store_path(&directory);
        let mut store = AttentionStore::open(path.clone()).unwrap();
        let original = record(1, 0.5);
        store.insert_record(original.clone()).unwrap();
        drop(store);
        let valid = fs::read(&path).unwrap();
        let mut invalid = valid.clone();
        invalid.extend_from_slice(b" {} ");
        fs::write(&path, &invalid).unwrap();
        assert!(matches!(
            AttentionStore::open(path.clone()),
            Err(StoreError::Corrupt { .. })
        ));
        assert_eq!(fs::read(&path).unwrap(), invalid);
        fs::write(&path, valid).unwrap();
        let reopened = AttentionStore::open(path).unwrap();
        assert_eq!(reopened.record(&original.id), Some(&original));
    }

    #[test]
    fn corrupt_store_is_an_explicit_error() {
        let directory = tempfile::tempdir().unwrap();
        let path = store_path(&directory);
        fs::write(&path, b"{broken").unwrap();
        assert!(matches!(
            AttentionStore::open(path),
            Err(StoreError::Decode { .. })
        ));
    }
    #[test]
    fn logically_inconsistent_feedback_is_an_explicit_error() {
        let directory = tempfile::tempdir().unwrap();
        let path = store_path(&directory);
        let mut store = AttentionStore::open(path.clone()).unwrap();
        let item = record(1, 0.5);
        let sources = item.sources.clone();
        store.insert_record(item).unwrap();
        store
            .label(Feedback {
                record_id: RecordId::new("r1").unwrap(),
                annotator: "recipient".into(),
                label: FeedbackLabel::WantedLater,
                assessed_at_ms: 101,
                source_versions: sources,
            })
            .unwrap();
        drop(store);

        let mut state: StoreState = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        state.feedback[0].record_id = RecordId::new("missing").unwrap();
        fs::write(&path, serde_json::to_vec_pretty(&state).unwrap()).unwrap();
        assert!(matches!(
            AttentionStore::open(path),
            Err(StoreError::Invalid(
                "retained feedback does not match a valid record"
            ))
        ));
    }
    #[test]
    fn concurrent_owner_is_rejected_without_touching_state() {
        let directory = tempfile::tempdir().unwrap();
        let path = store_path(&directory);
        let mut first = AttentionStore::open(path.clone()).unwrap();
        first.insert_record(record(1, 0.5)).unwrap();
        let before = fs::read(&path).unwrap();

        assert!(matches!(
            AttentionStore::open(path.clone()),
            Err(StoreError::Locked { .. })
        ));
        assert_eq!(fs::read(&path).unwrap(), before);

        drop(first);
        AttentionStore::open(path).unwrap();
    }

    #[test]
    fn failed_persistence_does_not_publish_mutation() {
        let directory = tempfile::tempdir().unwrap();
        let parent = Utf8PathBuf::from_path_buf(directory.path().join("metadata"))
            .expect("temporary paths are UTF-8");
        let path = parent.join("attention.json");
        let mut store = AttentionStore::open(path).unwrap();
        fs::create_dir(parent.join(".attention.json.tmp")).unwrap();

        assert!(matches!(
            store.insert_record(record(1, 0.5)),
            Err(StoreError::Io { .. })
        ));
        assert!(store.record(&RecordId::new("r1").unwrap()).is_none());
    }

    #[test]
    fn feedback_keeps_attribution_while_unsure_and_silence_stay_unlabeled() {
        let directory = tempfile::tempdir().unwrap();
        let mut store = AttentionStore::open(store_path(&directory)).unwrap();
        for id in 1..=3 {
            store.insert_record(record(id, 0.5)).unwrap();
        }
        let x_sources = store
            .record(&RecordId::new("r1").unwrap())
            .unwrap()
            .sources
            .clone();
        store
            .label(Feedback {
                record_id: RecordId::new("r1").unwrap(),
                annotator: "other".into(),
                label: FeedbackLabel::NotNeeded,
                assessed_at_ms: 101,
                source_versions: x_sources.clone(),
            })
            .unwrap();
        store
            .label(Feedback {
                record_id: RecordId::new("r1").unwrap(),
                annotator: "recipient".into(),
                label: FeedbackLabel::WantedLater,
                assessed_at_ms: 102,
                source_versions: x_sources.clone(),
            })
            .unwrap();
        assert_eq!(
            store.recipient_target(&RecordId::new("r1").unwrap()),
            Some(RecipientTarget {
                wanted: true,
                timely: false,
            })
        );
        let x_feedback = store.feedback(&RecordId::new("r1").unwrap());
        assert_eq!(x_feedback.len(), 2);
        assert_eq!(x_feedback[0].annotator.as_str(), "other");
        assert_eq!(x_feedback[0].source_versions, x_sources);
        assert_eq!(x_feedback[1].annotator.as_str(), "recipient");

        // y is unreviewed: silence is not a negative target.
        assert!(store.feedback(&RecordId::new("r2").unwrap()).is_empty());
        assert_eq!(store.recipient_target(&RecordId::new("r2").unwrap()), None);

        // z has an explicit recipient assessment, but unsure is still not a fitting target.
        let z_sources = store
            .record(&RecordId::new("r3").unwrap())
            .unwrap()
            .sources
            .clone();
        store
            .label(Feedback {
                record_id: RecordId::new("r3").unwrap(),
                annotator: "recipient".into(),
                label: FeedbackLabel::Unsure,
                assessed_at_ms: 103,
                source_versions: z_sources,
            })
            .unwrap();
        assert_eq!(store.feedback(&RecordId::new("r3").unwrap()).len(), 1);
        assert_eq!(store.recipient_target(&RecordId::new("r3").unwrap()), None);
    }

    #[test]
    fn review_sampling_spans_score_strata_and_records_actual_propensity() {
        let directory = tempfile::tempdir().unwrap();
        let mut store = AttentionStore::open(store_path(&directory)).unwrap();
        for (id, wanted) in [0.1, 0.2, 0.6, 0.7, 0.9].into_iter().enumerate() {
            store.insert_record(record(id as u64 + 1, wanted)).unwrap();
        }
        let sampled = store.sample_review(&"recipient".into(), 3, 42).unwrap();
        assert_eq!(sampled.len(), 3);
        assert!(
            sampled
                .iter()
                .any(|item| item.would_be_deferred && item.wanted_score < 0.25)
        );
        for item in sampled {
            let expected = if item.wanted_score >= 0.75 { 1.0 } else { 0.5 };
            assert_eq!(item.inclusion_probability, expected);
            assert_eq!(
                store
                    .record(&item.record_id)
                    .unwrap()
                    .selection_probability
                    .unwrap()
                    .get(),
                expected
            );
        }
    }

    #[test]
    fn invalidation_removes_scores_and_attributed_labels() {
        let directory = tempfile::tempdir().unwrap();
        let mut store = AttentionStore::open(store_path(&directory)).unwrap();
        let record = record(1, 0.8);
        let source = record.sources[0].clone();
        store.insert_record(record).unwrap();
        store
            .label(Feedback {
                record_id: RecordId::new("r1").unwrap(),
                annotator: "recipient".into(),
                label: FeedbackLabel::WantedPromptly,
                assessed_at_ms: 101,
                source_versions: vec![source.clone()],
            })
            .unwrap();

        let report = store
            .invalidate_source(source.key, Some(&source.content_hash))
            .unwrap();
        assert_eq!(report.affected_records, 1);
        let invalidated = store.record(&RecordId::new("r1").unwrap()).unwrap();
        assert_eq!(invalidated.delivery, DeliveryState::Invalidated);
        assert!(invalidated.judgment.is_none());
        assert!(store.feedback(&RecordId::new("r1").unwrap()).is_empty());
    }

    fn reviewed_store(path: Utf8PathBuf) -> AttentionStore {
        let mut store = AttentionStore::open(path).unwrap();
        let mut first = record(1, 0.1);
        first.expires_at_ms = 500;
        store.insert_record(first).unwrap();
        store.insert_record(record(2, 0.9)).unwrap();
        let mut unaffected = record(3, 0.9);
        unaffected.recipient = "other".into();
        store.insert_record(unaffected).unwrap();
        store.sample_review(&"recipient".into(), 2, 42).unwrap();
        store.sample_review(&"other".into(), 1, 42).unwrap();
        assert_eq!(reviewed_recipients(&store), ["recipient", "other"]);
        store
    }

    fn reviewed_recipients(store: &AttentionStore) -> Vec<&str> {
        store
            .state
            .review_batches
            .iter()
            .map(|batch| batch.recipient.as_str())
            .collect()
    }

    fn lose_by_revalidation(store: &mut AttentionStore) {
        store
            .revalidate(ValidationFact {
                source: source(1, "c1"),
                status: ValidationStatus::Invalid,
                checked_at_ms: 200,
            })
            .unwrap();
    }

    fn lose_by_gateway(store: &mut AttentionStore) {
        store.invalidate_source(source(1, "c1").key, None).unwrap();
    }

    fn lose_by_expiry(store: &mut AttentionStore) {
        store.prune(600).unwrap();
    }

    /// Writes the file an older build left behind: revalidation withdrew `r1` and kept its batch.
    fn write_orphaned_batch(path: &Utf8Path) -> serde_json::Value {
        let mut store = reviewed_store(path.to_path_buf());
        let batches = serde_json::to_value(&store.state.review_batches).unwrap();
        lose_by_revalidation(&mut store);
        drop(store);
        let mut value: serde_json::Value =
            serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
        value["review_batches"] = batches;
        fs::write(path, serde_json::to_vec(&value).unwrap()).unwrap();
        value
    }

    type Lose = fn(&mut AttentionStore);

    #[test]
    fn losing_a_reviewed_source_removes_only_the_batches_that_name_it() {
        let losses: [(&str, Lose); 3] = [
            ("revalidation", lose_by_revalidation),
            ("gateway", lose_by_gateway),
            ("expiry", lose_by_expiry),
        ];
        for (name, lose) in losses {
            let directory = tempfile::tempdir().unwrap();
            let path = store_path(&directory);
            let mut store = reviewed_store(path.clone());

            lose(&mut store);

            assert_eq!(reviewed_recipients(&store), ["other"], "{name}");
            store.update_limits(store.limits()).unwrap();
            drop(store);
            let reopened = AttentionStore::open(path).unwrap();
            assert_eq!(reviewed_recipients(&reopened), ["other"], "{name}");
        }
    }

    #[test]
    fn open_drops_a_batch_orphaned_by_an_older_revalidation() {
        let directory = tempfile::tempdir().unwrap();
        let path = store_path(&directory);
        write_orphaned_batch(&path);

        let mut store = AttentionStore::open(path.clone()).unwrap();

        assert_eq!(reviewed_recipients(&store), ["other"]);
        assert_eq!(
            store
                .record(&RecordId::new("r1").unwrap())
                .unwrap()
                .delivery,
            DeliveryState::Invalidated
        );
        assert!(
            store
                .record(&RecordId::new("r2").unwrap())
                .unwrap()
                .judgment
                .is_some()
        );
        store.update_limits(store.limits()).unwrap();
        let persisted: StoreState = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        assert_eq!(persisted.review_batches, store.state.review_batches);
    }

    type Tamper = fn(&mut serde_json::Value);

    #[test]
    fn open_refuses_review_provenance_that_revalidation_could_not_have_orphaned() {
        fn item<'a>(value: &'a mut serde_json::Value, id: &str) -> &'a mut serde_json::Value {
            value["review_batches"][0]["items"]
                .as_array_mut()
                .unwrap()
                .iter_mut()
                .find(|item| item["record_id"] == id)
                .unwrap()
        }
        let tampers: [(&str, Tamper); 11] = [
            ("missing record", |value| {
                value["records"].as_object_mut().unwrap().remove("r1");
            }),
            ("record still deliverable", |value| {
                value["records"]["r1"]["delivery"] = "observed".into();
            }),
            ("record keeps an outcome", |value| {
                value["records"]["r1"]["actual"] = "ordinary".into();
            }),
            ("record keeps a hypothetical", |value| {
                value["records"]["r1"]["hypothetical"] = "prompt".into();
            }),
            ("record never sampled", |value| {
                value["records"]["r1"]["selection_probability"] = serde_json::Value::Null;
            }),
            ("different sources", |value| {
                value["review_batches"][0]["source_versions"]["r1"][0]["content_hash"] =
                    "changed".into();
            }),
            ("different recipient", |value| {
                value["review_batches"][0]["recipient"] = "other".into();
            }),
            ("zero inclusion probability", |value| {
                item(value, "r1")["inclusion_probability"] = serde_json::json!(0.0);
            }),
            ("score out of range", |value| {
                item(value, "r1")["wanted_score"] = serde_json::json!(2.0);
            }),
            ("changed score on a live record", |value| {
                item(value, "r2")["wanted_score"] = serde_json::json!(0.5);
            }),
            ("unrelated batch is corrupt", |value| {
                value["review_batches"][1]["requested"] = serde_json::json!(0);
            }),
        ];
        for (name, tamper) in tampers {
            let directory = tempfile::tempdir().unwrap();
            let path = store_path(&directory);
            let mut value = write_orphaned_batch(&path);
            tamper(&mut value);
            let bytes = serde_json::to_vec(&value).unwrap();
            fs::write(&path, &bytes).unwrap();

            assert!(
                matches!(
                    AttentionStore::open(path.clone()),
                    Err(StoreError::Invalid("retained review provenance is invalid"))
                ),
                "{name}"
            );
            assert_eq!(fs::read(&path).unwrap(), bytes, "{name}");
        }
    }

    #[test]
    fn revalidation_batch_is_atomic_when_any_fact_is_invalid() {
        let directory = tempfile::tempdir().unwrap();
        let mut store = AttentionStore::open(store_path(&directory)).unwrap();
        let first = record(1, 0.8);
        let first_source = first.sources[0].clone();
        let second = record(2, 0.2);
        let second_source = second.sources[0].clone();
        store.insert_record(first).unwrap();
        store.insert_record(second).unwrap();

        let failed = store.revalidate_batch(vec![
            ValidationFact {
                source: first_source.clone(),
                status: ValidationStatus::Unknown,
                checked_at_ms: 200,
            },
            ValidationFact {
                source: source(99, "missing"),
                status: ValidationStatus::Known,
                checked_at_ms: 200,
            },
        ]);
        assert!(matches!(failed, Err(StoreError::Invalid(_))));
        assert!(store.sources_are_known(std::slice::from_ref(&first_source), 200));

        let reports = store
            .revalidate_batch(vec![
                ValidationFact {
                    source: first_source.clone(),
                    status: ValidationStatus::Unknown,
                    checked_at_ms: 201,
                },
                ValidationFact {
                    source: second_source,
                    status: ValidationStatus::Known,
                    checked_at_ms: 201,
                },
            ])
            .unwrap();
        assert_eq!(reports.len(), 2);
        assert!(!store.sources_are_known(&[first_source], 201));
    }

    #[test]
    fn record_finalization_is_one_time_and_preserves_trigger_identity() {
        let directory = tempfile::tempdir().unwrap();
        let mut store = AttentionStore::open(store_path(&directory)).unwrap();
        let now_ms: u64 = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis()
            .try_into()
            .unwrap();
        let mut initial = record(1, 0.9);
        initial.created_at_ms = now_ms;
        initial.expires_at_ms = now_ms + 3_600_000;
        initial.judgment = None;
        initial.policy_digest = None;
        initial.delivery = DeliveryState::Held;
        store.insert_record(initial.clone()).unwrap();

        let mut finalized = initial;
        finalized.sources.push(source(99, "c1"));
        finalized.judgment = record(2, 0.9).judgment;
        finalized.policy_digest = Some("fixture-fixed-v1".into());
        finalized.hypothetical = Admission::Prompt;
        finalized.actual = Admission::Prompt;
        finalized.delivery = DeliveryState::Admitted;
        store.finalize_record(finalized.clone()).unwrap();
        assert_eq!(
            store.record(&RecordId::new("r1").unwrap()).unwrap(),
            &finalized
        );

        assert!(matches!(
            store.finalize_record(finalized),
            Err(StoreError::RecordAlreadyFinalized(id)) if id.as_str() == "r1"
        ));
        assert_eq!(
            store
                .record(&RecordId::new("r1").unwrap())
                .unwrap()
                .sources
                .len(),
            2
        );
    }
    #[test]
    fn ordinary_finalization_without_policy_digest_survives_restart() {
        let directory = tempfile::tempdir().unwrap();
        let path = store_path(&directory);
        let now_ms: u64 = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis()
            .try_into()
            .unwrap();
        let mut store = AttentionStore::open(path.clone()).unwrap();
        let mut initial = record(1, 0.9);
        initial.created_at_ms = now_ms;
        initial.expires_at_ms = now_ms + 3_600_000;
        initial.judgment = None;
        initial.policy_digest = None;
        initial.hypothetical = Admission::Unknown;
        initial.actual = Admission::Unknown;
        initial.delivery = DeliveryState::Held;
        store.insert_record(initial.clone()).unwrap();

        let mut shadow = initial;
        shadow.judgment = record(2, 0.9).judgment;
        shadow.hypothetical = Admission::Prompt;
        shadow.actual = Admission::Ordinary;
        shadow.delivery = DeliveryState::Observed;
        store.finalize_record(shadow.clone()).unwrap();
        assert_eq!(
            store.record(&RecordId::new("r1").unwrap()).unwrap(),
            &shadow
        );
        drop(store);

        let reopened = AttentionStore::open(path).unwrap();
        assert_eq!(
            reopened.record(&RecordId::new("r1").unwrap()).unwrap(),
            &shadow
        );
    }

    #[test]
    fn learned_finalization_without_policy_digest_is_rejected_atomically() {
        let directory = tempfile::tempdir().unwrap();
        let mut store = AttentionStore::open(store_path(&directory)).unwrap();
        let now_ms: u64 = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis()
            .try_into()
            .unwrap();
        let mut initial = record(1, 0.9);
        initial.created_at_ms = now_ms;
        initial.expires_at_ms = now_ms + 3_600_000;
        initial.judgment = None;
        initial.policy_digest = None;
        initial.delivery = DeliveryState::Held;
        store.insert_record(initial.clone()).unwrap();

        let mut learned = initial.clone();
        learned.judgment = record(2, 0.9).judgment;
        learned.hypothetical = Admission::Prompt;
        learned.actual = Admission::Prompt;
        learned.delivery = DeliveryState::Admitted;
        assert!(matches!(
            store.finalize_record(learned),
            Err(StoreError::FinalizationMismatch(id)) if id.as_str() == "r1"
        ));
        assert_eq!(
            store.record(&RecordId::new("r1").unwrap()).unwrap(),
            &initial
        );
    }
}
