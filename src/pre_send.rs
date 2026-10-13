//! Generic pre-send hook plumbing for outbound messages.

#![warn(missing_docs)]

use serenity::model::id::{ChannelId, GuildId, MessageId, UserId};
use std::{
    collections::{HashMap, HashSet},
    fmt,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{Arc, OnceLock, RwLock},
};
use thiserror::Error;

/// Whether hook dispositions are observed or enforced.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum PipelineMode {
    /// Record findings without changing, redirecting, or stopping output.
    #[default]
    Observe,
    /// Apply hook rewrites, redirects, and halts.
    Enforce,
}

/// The Discord destination kind for an outbound message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChannelType {
    /// A guild channel visible under its normal access rules.
    Public,
    /// A private direct-message conversation.
    DirectMessage,
    /// A Discord thread within a parent channel.
    Thread,
}

/// The typed destination known before an outbound send reaches Discord.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutboundDestination {
    /// An already identified Discord channel or thread.
    Channel(ChannelId),
    /// A user whose DM channel will be resolved by the publication adapter.
    DmRecipient(UserId),
}

/// A validated, stable hook identifier.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct HookName(String);

impl HookName {
    /// Accepts nonempty ASCII lowercase letters, digits, and internal hyphens.
    pub fn parse(value: impl Into<String>) -> Result<Self, PipelineError> {
        let value = value.into();
        if valid_identifier(&value) {
            Ok(Self(value))
        } else {
            Err(PipelineErrorKind::InvalidHookName(value).into())
        }
    }

    /// Borrows the validated spelling without normalization.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for HookName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// A validated construct identifier used in hook attribution.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ConstructId(String);

impl ConstructId {
    /// Accepts nonempty ASCII lowercase letters, digits, and internal hyphens.
    pub fn parse(value: impl Into<String>) -> Result<Self, ConstructIdError> {
        let value = value.into();
        if valid_identifier(&value) {
            Ok(Self(value))
        } else {
            Err(ConstructIdError {
                value,
                kind: ConstructIdErrorKind::InvalidIdentifier,
            })
        }
    }

    /// Borrows the validated spelling without normalization.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// A rejected construct identifier and its validation category.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("invalid construct id `{value}`")]
pub struct ConstructIdError {
    /// The rejected spelling, retained without normalization.
    pub value: String,
    /// The violated identifier contract.
    #[source]
    pub kind: ConstructIdErrorKind,
}

/// Why a construct identifier cannot be used for attribution.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum ConstructIdErrorKind {
    /// Empty, non-ASCII-lowercase/digit/hyphen, or begins or ends with a hyphen.
    #[error("expected lowercase letters, digits, and internal hyphens")]
    InvalidIdentifier,
}

impl Default for ConstructId {
    fn default() -> Self {
        Self("dione".to_owned())
    }
}

/// Current-message context available to a pre-send hook.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HookContext {
    text: String,
    author_id: Option<UserId>,
    destination: OutboundDestination,
    channel_type: ChannelType,
    guild_id: Option<GuildId>,
    reply_to_message_id: Option<MessageId>,
    construct_id: ConstructId,
    metadata: HashMap<String, String>,
}

impl HookContext {
    /// Creates outbound context without optional author, reply, guild, or metadata values.
    pub fn new(
        text: impl Into<String>,
        destination: OutboundDestination,
        channel_type: ChannelType,
        construct_id: ConstructId,
    ) -> Self {
        Self {
            text: text.into(),
            author_id: None,
            destination,
            channel_type,
            guild_id: None,
            reply_to_message_id: None,
            construct_id,
            metadata: HashMap::new(),
        }
    }

    /// Borrows the outbound text visible to this hook.
    pub fn text(&self) -> &str {
        &self.text
    }

    /// Returns the typed publication destination.
    pub fn destination(&self) -> OutboundDestination {
        self.destination
    }

    /// Returns a known channel destination, absent for a DM recipient.
    pub fn channel_id(&self) -> Option<ChannelId> {
        match self.destination {
            OutboundDestination::Channel(channel_id) => Some(channel_id),
            OutboundDestination::DmRecipient(_) => None,
        }
    }

    /// Returns the recipient when the destination is a direct message.
    pub fn dm_recipient_id(&self) -> Option<UserId> {
        match self.destination {
            OutboundDestination::DmRecipient(user_id) => Some(user_id),
            OutboundDestination::Channel(_) => None,
        }
    }

    /// Returns the caller-supplied destination classification.
    pub fn channel_type(&self) -> ChannelType {
        self.channel_type
    }

    /// Returns the attributed author when available.
    pub fn author_id(&self) -> Option<UserId> {
        self.author_id
    }

    /// Returns the guild context when available.
    pub fn guild_id(&self) -> Option<GuildId> {
        self.guild_id
    }

    /// Returns the message this publication replies to, when supplied.
    pub fn reply_to_message_id(&self) -> Option<MessageId> {
        self.reply_to_message_id
    }

    /// Borrows the validated construct spelling used for attribution.
    pub fn construct_id(&self) -> &str {
        self.construct_id.as_str()
    }

    /// Borrows a caller-supplied metadata value, if present.
    pub fn metadata(&self, key: &str) -> Option<&str> {
        self.metadata.get(key).map(String::as_str)
    }

    /// Sets or clears the message being replied to.
    pub fn with_reply_to(mut self, message_id: Option<MessageId>) -> Self {
        self.reply_to_message_id = message_id;
        self
    }

    /// Adds metadata, replacing any previous value for this key.
    pub fn with_metadata(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.metadata.insert(key.into(), value.into());
        self
    }

    /// Sets or clears the attributed author.
    pub fn with_author_id(mut self, author_id: Option<UserId>) -> Self {
        self.author_id = author_id;
        self
    }
}

/// One observation produced by a pre-send hook.
#[derive(Debug, Clone, PartialEq)]
pub struct Assessment {
    hook_name: Option<HookName>,
    category: String,
    confidence: f32,
    detail: String,
}

impl Assessment {
    /// Creates an unattributed assessment, clamping finite confidence to `0..=1` and nonfinite values to zero.
    pub fn new(category: impl Into<String>, confidence: f32, detail: impl Into<String>) -> Self {
        let confidence = if confidence.is_finite() {
            confidence.clamp(0.0, 1.0)
        } else {
            0.0
        };
        Self {
            hook_name: None,
            category: category.into(),
            confidence,
            detail: detail.into(),
        }
    }

    /// Returns the hook attribution stamped by the pipeline, if any.
    pub fn hook_name(&self) -> Option<&HookName> {
        self.hook_name.as_ref()
    }

    /// Borrows the hook-defined finding category.
    pub fn category(&self) -> &str {
        &self.category
    }

    /// Returns normalized confidence between zero and one, inclusive.
    pub fn confidence(&self) -> f32 {
        self.confidence
    }

    /// Borrows the human-readable explanation.
    pub fn detail(&self) -> &str {
        &self.detail
    }

    fn attribute_to(&mut self, hook_name: &HookName) {
        self.hook_name = Some(hook_name.clone());
    }
}

/// Assessments routed back to the construct for self-correction.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ConstructFeedback(Vec<Assessment>);

impl ConstructFeedback {
    /// Collects assessments in their supplied order.
    pub fn new(assessments: Vec<Assessment>) -> Self {
        Self(assessments)
    }

    /// Borrows assessments in routing order.
    pub fn as_slice(&self) -> &[Assessment] {
        &self.0
    }

    fn append_attributed(&mut self, hook_name: &HookName, source: &Self) {
        self.0
            .extend(source.0.iter().cloned().map(|mut assessment| {
                assessment.attribute_to(hook_name);
                assessment
            }));
    }
}

/// Assessments routed to durable or operator-facing audit storage.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct AuditTrail(Vec<Assessment>);

impl AuditTrail {
    /// Collects assessments in their supplied order.
    pub fn new(assessments: Vec<Assessment>) -> Self {
        Self(assessments)
    }

    /// Borrows assessments in routing order.
    pub fn as_slice(&self) -> &[Assessment] {
        &self.0
    }

    fn append_attributed(&mut self, hook_name: &HookName, source: &Self) {
        self.0
            .extend(source.0.iter().cloned().map(|mut assessment| {
                assessment.attribute_to(hook_name);
                assessment
            }));
    }

    fn push_attributed(&mut self, hook_name: &HookName, mut assessment: Assessment) {
        assessment.attribute_to(hook_name);
        self.0.push(assessment);
    }
}

/// Assessment-free disposition returned by one hook.
#[derive(Debug, Clone, PartialEq)]
pub enum HookDecision {
    /// Leaves the current publication text and destination unchanged.
    Continue,
    /// Replaces the publication text in enforcement mode.
    Rewrite {
        /// The complete replacement text.
        text: String,
    },
    /// Prevents publication in enforcement mode.
    Halt {
        /// The explanation for withholding publication.
        reason: String,
    },
    /// Selects another Discord channel in enforcement mode.
    Redirect {
        /// The channel selected by the hook.
        channel_id: ChannelId,
    },
}

impl HookDecision {
    fn strictness(&self) -> u8 {
        match self {
            Self::Continue => 0,
            Self::Rewrite { .. } => 1,
            Self::Redirect { .. } => 2,
            Self::Halt { .. } => 3,
        }
    }
}

/// One hook's decision plus its two assessment streams.
#[derive(Debug, Clone, PartialEq)]
pub struct HookOutput {
    decision: HookDecision,
    to_construct: ConstructFeedback,
    to_audit: AuditTrail,
}

impl HookOutput {
    /// Combines a disposition with separate construct and audit assessment streams.
    pub fn new(
        decision: HookDecision,
        to_construct: ConstructFeedback,
        to_audit: AuditTrail,
    ) -> Self {
        Self {
            decision,
            to_construct,
            to_audit,
        }
    }

    fn decision(&self) -> &HookDecision {
        &self.decision
    }
    fn routed(&self) -> (&ConstructFeedback, &AuditTrail) {
        (&self.to_construct, &self.to_audit)
    }
}

/// A synchronous, immutable pre-send hook.
pub trait PreSendHook: Send + Sync {
    /// Returns this hook's stable validated registration name.
    fn name(&self) -> HookName;
    /// Assesses the current outbound context without mutating it.
    fn execute(&self, context: &HookContext) -> HookOutput;
}

/// A sink-reported failure writing one assessment stream.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("{kind}")]
pub struct SinkError {
    /// The semantic failure reported by the sink.
    #[source]
    pub kind: SinkErrorKind,
}

/// Failures a sink can report through the current synchronous contract.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum SinkErrorKind {
    /// A sink-reported explanation with no underlying error object.
    #[error("{0}")]
    Reported(String),
}

impl SinkError {
    /// Records a sink's semantic explanation without inventing an underlying cause.
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            kind: SinkErrorKind::Reported(message.into()),
        }
    }

    fn message(&self) -> &str {
        match &self.kind {
            SinkErrorKind::Reported(message) => message,
        }
    }
}

/// Receives accumulated construct-facing feedback once per pipeline run.
pub trait FeedbackSink: Send + Sync {
    /// Delivers accumulated construct feedback or reports a sink failure.
    fn record(&self, feedback: &ConstructFeedback, context: &HookContext) -> Result<(), SinkError>;
}

/// Receives accumulated audit assessments once per pipeline run.
pub trait AuditSink: Send + Sync {
    /// Delivers accumulated audit assessments or reports a sink failure.
    fn record(&self, trail: &AuditTrail, context: &HookContext) -> Result<(), SinkError>;
}

/// What to do when either routing sink fails or panics.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum SinkFailurePolicy {
    /// Preserve the send and report degraded routing in the outcome.
    #[default]
    Degrade,
    /// Stop the send when assessment delivery cannot be guaranteed.
    FailClosed,
}

/// A sink failure captured without losing the other routing stream.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("{kind}")]
pub struct SinkFailure {
    sink: SinkKind,
    /// The returned sink error or caught panic category.
    #[source]
    pub kind: SinkFailureKind,
}

/// Distinguishes a sink's returned error from a caught panic.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum SinkFailureKind {
    /// The original failure returned by the sink.
    #[error("{0}")]
    Returned(#[source] SinkError),
    /// The sink unwound without returning a typed error.
    #[error("sink panicked")]
    Panicked,
}

impl SinkFailure {
    /// Returns the stream whose delivery failed.
    pub fn sink(&self) -> SinkKind {
        self.sink
    }

    /// Borrows the human-readable explanation.
    pub fn detail(&self) -> &str {
        match &self.kind {
            SinkFailureKind::Returned(error) => error.message(),
            SinkFailureKind::Panicked => "sink panicked",
        }
    }
}

/// The assessment stream whose delivery failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SinkKind {
    /// Construct-facing self-correction assessments.
    Feedback,
    /// Operator-facing audit assessments.
    Audit,
}

impl SinkKind {
    /// Returns the stable lowercase stream label used in diagnostics.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Feedback => "feedback",
            Self::Audit => "audit",
        }
    }
}

/// Pipeline construction or fail-closed execution error.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("{kind}")]
pub struct PipelineError {
    /// The failure category and its hook context or captured sink failures.
    #[source]
    pub kind: PipelineErrorKind,
}

impl From<PipelineErrorKind> for PipelineError {
    fn from(kind: PipelineErrorKind) -> Self {
        Self { kind }
    }
}

/// Construction, override validation, and fail-closed execution failures.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum PipelineErrorKind {
    /// A rejected raw hook spelling.
    #[error("invalid pre-send hook name `{0}`")]
    InvalidHookName(String),
    /// Two registered hooks have the same validated name.
    #[error("duplicate pre-send hook name `{0}`")]
    DuplicateHookName(HookName),
    /// An override names a hook absent from this pipeline.
    #[error("unknown pre-send hook name `{0}`")]
    UnknownHookName(HookName),
    /// Both sink attempts have completed; each failure retains its own cause.
    #[error("pre-send assessment routing failed for {} sink(s)", .0.len())]
    SinkFailures(Vec<SinkFailure>),
    /// Enforcement stopped after this hook unwound.
    #[error("pre-send hook `{0}` panicked")]
    HookPanicked(HookName),
}

/// Names individual hooks bypassed for one send.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NoRly {
    hook_names: HashSet<HookName>,
}

impl NoRly {
    fn new(hook_names: impl IntoIterator<Item = HookName>) -> Self {
        Self {
            hook_names: hook_names.into_iter().collect(),
        }
    }

    fn bypasses(&self, hook_name: &HookName) -> bool {
        self.hook_names.contains(hook_name)
    }
}

/// Final disposition of one pre-send pipeline run.
#[derive(Debug, Clone, PartialEq)]
pub struct PipelineOutcome {
    decision: HookDecision,
    to_construct: ConstructFeedback,
    to_audit: AuditTrail,
    final_text: Option<String>,
    sink_failures: Vec<SinkFailure>,
}

impl PipelineOutcome {
    /// Borrows the effective disposition after applying the pipeline mode.
    pub fn decision(&self) -> &HookDecision {
        &self.decision
    }
    /// Borrows attributed feedback routed to the construct.
    pub fn to_construct(&self) -> &ConstructFeedback {
        &self.to_construct
    }
    /// Borrows attributed assessments routed to the audit sink.
    pub fn to_audit(&self) -> &AuditTrail {
        &self.to_audit
    }
    /// Borrows the publication text, absent when enforcement halted the send.
    pub fn final_text(&self) -> Option<&str> {
        self.final_text.as_deref()
    }
    /// Borrows failures from degraded sink delivery in attempt order.
    pub fn sink_failures(&self) -> &[SinkFailure] {
        &self.sink_failures
    }
}

struct NullFeedbackSink;

impl FeedbackSink for NullFeedbackSink {
    fn record(
        &self,
        _feedback: &ConstructFeedback,
        _context: &HookContext,
    ) -> Result<(), SinkError> {
        Ok(())
    }
}

struct NullAuditSink;

impl AuditSink for NullAuditSink {
    fn record(&self, _trail: &AuditTrail, _context: &HookContext) -> Result<(), SinkError> {
        Ok(())
    }
}

struct TracingFeedbackSink;

impl FeedbackSink for TracingFeedbackSink {
    fn record(&self, feedback: &ConstructFeedback, context: &HookContext) -> Result<(), SinkError> {
        for assessment in feedback.as_slice() {
            tracing::info!(
                hook = assessment
                    .hook_name()
                    .map(HookName::as_str)
                    .unwrap_or("unattributed"),
                category = assessment.category(),
                confidence = assessment.confidence(),
                construct = context.construct_id(),
                detail = assessment.detail(),
                "pre-send construct feedback"
            );
        }
        Ok(())
    }
}

struct TracingAuditSink;

impl AuditSink for TracingAuditSink {
    fn record(&self, trail: &AuditTrail, context: &HookContext) -> Result<(), SinkError> {
        for assessment in trail.as_slice() {
            tracing::info!(
                hook = assessment
                    .hook_name()
                    .map(HookName::as_str)
                    .unwrap_or("unattributed"),
                category = assessment.category(),
                confidence = assessment.confidence(),
                construct = context.construct_id(),
                channel = context.channel_id().map(ChannelId::get),
                dm_recipient = context.dm_recipient_id().map(UserId::get),
                detail = assessment.detail(),
                "pre-send audit assessment"
            );
        }
        Ok(())
    }
}

static INSTALLED_PIPELINE: OnceLock<RwLock<Option<Arc<PreSendPipeline>>>> = OnceLock::new();

/// The hooks production runs, in order.
///
/// This is the single registration seam: `main` installs exactly this set, and
/// the integration tests assert against it. Constructing the set separately in
/// a test would certify a parallel wiring rather than the shipped one.
pub(crate) fn production_hooks() -> Vec<Box<dyn PreSendHook>> {
    vec![Box::new(crate::status_lint::StatusPacketLint::new())]
}

/// Builds the pipeline `main` installs, hooks included.
///
/// `main` calls exactly this and passes no arguments of its own, so the
/// integration tests exercise the shipped expression rather than a
/// reconstruction of it. The residual is one line: nothing observes whether
/// `main` calls this at all.
pub fn production_pipeline() -> Result<Arc<PreSendPipeline>, PipelineError> {
    observe_pipeline(production_hooks())
}

/// Builds the production Observe pipeline and supplies the hook registration seam.
pub fn observe_pipeline(
    hooks: Vec<Box<dyn PreSendHook>>,
) -> Result<Arc<PreSendPipeline>, PipelineError> {
    PreSendPipeline::new(hooks).map(|pipeline| {
        Arc::new(pipeline.with_sinks(
            Box::new(TracingFeedbackSink),
            Box::new(TracingAuditSink),
            SinkFailurePolicy::Degrade,
        ))
    })
}

/// Applies lifecycle configuration while preserving Observe as the only
/// production mode. `None` is returned only for explicit disablement.
pub fn configured_pipeline(
    enabled: bool,
    hooks: Vec<Box<dyn PreSendHook>>,
) -> Result<Option<Arc<PreSendPipeline>>, PipelineError> {
    if enabled {
        observe_pipeline(hooks).map(Some)
    } else {
        Ok(None)
    }
}

/// Installs or explicitly disables the process-wide outbound pipeline.
pub fn install_pipeline(pipeline: Option<Arc<PreSendPipeline>>) {
    *INSTALLED_PIPELINE
        .get_or_init(|| RwLock::new(None))
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = pipeline;
}

pub(crate) fn installed_pipeline() -> Option<Arc<PreSendPipeline>> {
    INSTALLED_PIPELINE
        .get_or_init(|| RwLock::new(None))
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone()
}

/// Sequential pre-send hook runner with separate feedback and audit sinks.
pub struct PreSendPipeline {
    mode: PipelineMode,
    hooks: Vec<Box<dyn PreSendHook>>,
    feedback_sink: Box<dyn FeedbackSink>,
    audit_sink: Box<dyn AuditSink>,
    sink_failure_policy: SinkFailurePolicy,
}

impl PreSendPipeline {
    /// Creates a log-only pipeline. Enforcement must be enabled explicitly.
    pub fn new(hooks: Vec<Box<dyn PreSendHook>>) -> Result<Self, PipelineError> {
        Self::validate_hooks(&hooks)?;
        Ok(Self {
            mode: PipelineMode::Observe,
            hooks,
            feedback_sink: Box::new(NullFeedbackSink),
            audit_sink: Box::new(NullAuditSink),
            sink_failure_policy: SinkFailurePolicy::Degrade,
        })
    }

    /// Selects observation or enforcement for subsequent runs.
    pub fn with_mode(mut self, mode: PipelineMode) -> Self {
        self.mode = mode;
        self
    }

    /// Replaces both assessment sinks and selects their failure policy.
    pub fn with_sinks(
        mut self,
        feedback_sink: Box<dyn FeedbackSink>,
        audit_sink: Box<dyn AuditSink>,
        failure_policy: SinkFailurePolicy,
    ) -> Self {
        self.feedback_sink = feedback_sink;
        self.audit_sink = audit_sink;
        self.sink_failure_policy = failure_policy;
        self
    }

    fn validate_hooks(hooks: &[Box<dyn PreSendHook>]) -> Result<(), PipelineError> {
        let mut names = HashSet::with_capacity(hooks.len());
        for hook in hooks {
            let name = hook.name();
            if !valid_identifier(name.as_str()) {
                return Err(PipelineErrorKind::InvalidHookName(name.to_string()).into());
            }
            if !names.insert(name.clone()) {
                return Err(PipelineErrorKind::DuplicateHookName(name).into());
            }
        }
        Ok(())
    }

    /// Validates that every requested bypass names a registered hook.
    pub fn no_rly(&self, names: &[HookName]) -> Result<NoRly, PipelineError> {
        for name in names {
            if !self.hooks.iter().any(|hook| hook.name() == *name) {
                return Err(PipelineErrorKind::UnknownHookName(name.clone()).into());
            }
        }
        Ok(NoRly::new(names.iter().cloned()))
    }

    /// Runs hooks in order and routes assessments, returning fail-closed errors when configured.
    pub fn run(
        &self,
        context: &HookContext,
        no_rly: &NoRly,
    ) -> Result<PipelineOutcome, PipelineError> {
        for hook_name in &no_rly.hook_names {
            if !self.hooks.iter().any(|hook| hook.name() == *hook_name) {
                return Err(PipelineErrorKind::UnknownHookName(hook_name.clone()).into());
            }
        }
        let original_text = context.text.clone();
        let mut working_context = context.clone();
        let mut to_construct = ConstructFeedback::default();
        let mut to_audit = AuditTrail::default();
        let mut strictest = None;

        for hook in &self.hooks {
            let hook_name = hook.name();
            if no_rly.bypasses(&hook_name) {
                to_audit.push_attributed(
                    &hook_name,
                    Assessment::new(
                        "no-rly-bypass",
                        1.0,
                        format!("hook bypassed for construct `{}`", context.construct_id()),
                    ),
                );
                continue;
            }

            let result = catch_unwind(AssertUnwindSafe(|| hook.execute(&working_context)));
            let result = match result {
                Ok(result) => result,
                Err(_) if self.mode == PipelineMode::Observe => HookOutput::new(
                    HookDecision::Continue,
                    ConstructFeedback::default(),
                    AuditTrail::new(vec![Assessment::new(
                        "internal-error",
                        1.0,
                        "hook panicked during execution",
                    )]),
                ),
                Err(_) => return Err(PipelineErrorKind::HookPanicked(hook_name).into()),
            };
            let (construct_assessments, audit_assessments) = result.routed();
            if self.mode == PipelineMode::Enforce {
                to_construct.append_attributed(&hook_name, construct_assessments);
            }
            to_audit.append_attributed(&hook_name, audit_assessments);

            if self.mode == PipelineMode::Observe {
                continue;
            }

            if let HookDecision::Rewrite { text } = result.decision() {
                working_context.text.clone_from(text);
            }
            if strictest.as_ref().is_none_or(|current: &HookDecision| {
                result.decision().strictness() >= current.strictness()
            }) {
                strictest = Some(result.decision().clone());
            }
            if matches!(result.decision(), HookDecision::Halt { .. }) {
                break;
            }
        }

        let decision = if self.mode == PipelineMode::Observe {
            HookDecision::Continue
        } else {
            strictest.unwrap_or(HookDecision::Continue)
        };
        let final_text = if self.mode == PipelineMode::Observe {
            Some(original_text)
        } else if matches!(decision, HookDecision::Halt { .. }) {
            None
        } else {
            Some(working_context.text.clone())
        };
        let sink_context = HookContext {
            text: final_text.clone().unwrap_or(working_context.text),
            ..context.clone()
        };
        let sink_failures = self.route_to_sinks(&to_construct, &to_audit, &sink_context);
        if self.sink_failure_policy == SinkFailurePolicy::FailClosed && !sink_failures.is_empty() {
            return Err(PipelineErrorKind::SinkFailures(sink_failures).into());
        }

        Ok(PipelineOutcome {
            decision,
            to_construct,
            to_audit,
            final_text,
            sink_failures,
        })
    }

    fn route_to_sinks(
        &self,
        feedback: &ConstructFeedback,
        audit: &AuditTrail,
        context: &HookContext,
    ) -> Vec<SinkFailure> {
        let mut failures = Vec::new();
        capture_sink_failure(SinkKind::Feedback, &mut failures, || {
            self.feedback_sink.record(feedback, context)
        });
        capture_sink_failure(SinkKind::Audit, &mut failures, || {
            self.audit_sink.record(audit, context)
        });
        failures
    }
}

fn valid_identifier(name: &str) -> bool {
    !name.is_empty()
        && !name.starts_with('-')
        && !name.ends_with('-')
        && name
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
}

fn capture_sink_failure(
    sink: SinkKind,
    failures: &mut Vec<SinkFailure>,
    record: impl FnOnce() -> Result<(), SinkError>,
) {
    match catch_unwind(AssertUnwindSafe(record)) {
        Ok(Ok(())) => {}
        Ok(Err(error)) => failures.push(SinkFailure {
            sink,
            kind: SinkFailureKind::Returned(error),
        }),
        Err(_) => failures.push(SinkFailure {
            sink,
            kind: SinkFailureKind::Panicked,
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        error::Error as _,
        sync::{Arc, Mutex},
    };

    struct FailingSink;

    impl FeedbackSink for FailingSink {
        fn record(
            &self,
            _feedback: &ConstructFeedback,
            _context: &HookContext,
        ) -> Result<(), SinkError> {
            Err(SinkError::new("feedback unavailable"))
        }
    }

    struct PanickingAudit;

    impl AuditSink for PanickingAudit {
        fn record(&self, _trail: &AuditTrail, _context: &HookContext) -> Result<(), SinkError> {
            panic!("audit panic")
        }
    }

    struct TestHook {
        name: HookName,
        result: HookOutput,
    }

    impl PreSendHook for TestHook {
        fn name(&self) -> HookName {
            self.name.clone()
        }

        fn execute(&self, _context: &HookContext) -> HookOutput {
            self.result.clone()
        }
    }

    struct ObservingHook(Arc<Mutex<Vec<String>>>);

    impl PreSendHook for ObservingHook {
        fn name(&self) -> HookName {
            HookName::parse("observer").expect("valid test hook name")
        }

        fn execute(&self, context: &HookContext) -> HookOutput {
            self.0
                .lock()
                .expect("observation lock")
                .push(context.text().to_owned());
            output(HookDecision::Continue)
        }
    }

    struct PanickingHook;

    impl PreSendHook for PanickingHook {
        fn name(&self) -> HookName {
            HookName::parse("panicking-hook").expect("valid test hook name")
        }

        fn execute(&self, _context: &HookContext) -> HookOutput {
            panic!("hook panic")
        }
    }

    fn context() -> HookContext {
        HookContext::new(
            "original",
            OutboundDestination::Channel(ChannelId::new(2)),
            ChannelType::Public,
            ConstructId::parse("test").expect("valid construct id"),
        )
    }

    fn assessment(detail: &str) -> Assessment {
        Assessment::new("test", 0.5, detail)
    }

    fn output(decision: HookDecision) -> HookOutput {
        HookOutput::new(
            decision,
            ConstructFeedback::default(),
            AuditTrail::default(),
        )
    }

    fn assessed(
        decision: HookDecision,
        to_construct: ConstructFeedback,
        to_audit: AuditTrail,
    ) -> HookOutput {
        HookOutput::new(decision, to_construct, to_audit)
    }

    /// The production roster is asserted here rather than from an integration
    /// test, so `production_hooks` and the hook type stay crate-private.
    #[test]
    fn production_roster_contains_the_status_lint() {
        let names: Vec<String> = production_hooks()
            .iter()
            .map(|hook| hook.name().as_str().to_owned())
            .collect();
        assert!(
            names.iter().any(|name| name == "status-packet-lint"),
            "production roster is {names:?}"
        );
    }

    #[test]
    fn production_roster_is_not_empty() {
        // Guards the regression this work exists to fix: the pipeline shipped
        // for months installed with `Vec::new()`, running nothing.
        assert!(!production_hooks().is_empty());
    }

    fn pipeline(hooks: Vec<Box<dyn PreSendHook>>, mode: PipelineMode) -> PreSendPipeline {
        PreSendPipeline::new(hooks)
            .expect("valid pipeline")
            .with_mode(mode)
    }

    #[test]
    fn observe_is_default_and_preserves_original_text() {
        let pipeline = PreSendPipeline::new(vec![Box::new(TestHook {
            name: HookName::parse("halt").unwrap(),
            result: assessed(
                HookDecision::Halt {
                    reason: "stop".to_owned(),
                },
                ConstructFeedback::new(vec![assessment("feedback")]),
                AuditTrail::new(vec![assessment("audit")]),
            ),
        })])
        .expect("valid pipeline");

        let outcome = pipeline.run(&context(), &NoRly::default()).expect("run");

        assert_eq!(outcome.final_text.as_deref(), Some("original"));
        assert!(matches!(outcome.decision, HookDecision::Continue));
        assert!(outcome.to_construct.as_slice().is_empty());
        assert_eq!(outcome.to_audit.as_slice()[0].detail(), "audit");
    }

    #[test]
    fn hook_panic_observes_with_audit_but_enforcement_fails_closed() {
        let observe = pipeline(vec![Box::new(PanickingHook)], PipelineMode::Observe);
        let observed = observe
            .run(&context(), &NoRly::default())
            .expect("observe run");
        assert_eq!(observed.final_text.as_deref(), Some("original"));
        assert_eq!(observed.to_audit.as_slice()[0].category(), "internal-error");

        let enforce = pipeline(vec![Box::new(PanickingHook)], PipelineMode::Enforce);
        assert!(matches!(
            enforce.run(&context(), &NoRly::default()),
            Err(PipelineError { kind: PipelineErrorKind::HookPanicked(name) }) if name.as_str() == "panicking-hook"
        ));
    }

    #[test]
    fn enforce_applies_rewrite_and_exposes_it_to_next_hook() {
        let observed = Arc::new(Mutex::new(Vec::new()));
        let pipeline = pipeline(
            vec![
                Box::new(TestHook {
                    name: HookName::parse("rewriter").unwrap(),
                    result: output(HookDecision::Rewrite {
                        text: "rewritten".to_owned(),
                    }),
                }),
                Box::new(ObservingHook(Arc::clone(&observed))),
            ],
            PipelineMode::Enforce,
        );

        let outcome = pipeline.run(&context(), &NoRly::default()).expect("run");

        assert_eq!(outcome.final_text.as_deref(), Some("rewritten"));
        assert_eq!(*observed.lock().expect("lock"), vec!["rewritten"]);
    }

    #[test]
    fn multiple_equal_rewrites_keep_latest_verdict_and_text() {
        let rewrite = |name: &'static str, text: &str| {
            Box::new(TestHook {
                name: HookName::parse(name).unwrap(),
                result: output(HookDecision::Rewrite {
                    text: text.to_owned(),
                }),
            }) as Box<dyn PreSendHook>
        };
        let pipeline = pipeline(
            vec![rewrite("first", "one"), rewrite("second", "two")],
            PipelineMode::Enforce,
        );

        let outcome = pipeline.run(&context(), &NoRly::default()).expect("run");

        assert_eq!(outcome.final_text.as_deref(), Some("two"));
        assert!(matches!(outcome.decision, HookDecision::Rewrite { ref text } if text == "two"));
    }

    #[test]
    fn immutable_context_prevents_untyped_side_mutation() {
        fn assert_signature<H: PreSendHook>(hook: &H, context: &HookContext) {
            let _ = hook.execute(context);
        }
        let hook = TestHook {
            name: HookName::parse("immutable").unwrap(),
            result: output(HookDecision::Continue),
        };
        let context = context();

        assert_signature(&hook, &context);
        assert_eq!(context.text(), "original");
    }

    #[test]
    fn targeted_no_rly_bypass_is_audited_and_other_hook_runs() {
        let observed = Arc::new(Mutex::new(Vec::new()));
        let pipeline = pipeline(
            vec![
                Box::new(TestHook {
                    name: HookName::parse("bypassed").unwrap(),
                    result: output(HookDecision::Halt {
                        reason: "stop".to_owned(),
                    }),
                }),
                Box::new(ObservingHook(Arc::clone(&observed))),
            ],
            PipelineMode::Enforce,
        );

        let outcome = pipeline
            .run(
                &context(),
                &NoRly::new([HookName::parse("bypassed").unwrap()]),
            )
            .expect("run");

        assert_eq!(*observed.lock().expect("lock"), vec!["original"]);
        assert_eq!(
            outcome.to_audit.as_slice()[0].hook_name().unwrap().as_str(),
            "bypassed"
        );
        assert_eq!(outcome.to_audit.as_slice()[0].category(), "no-rly-bypass");
        assert!(outcome.to_audit.as_slice()[0].detail().contains("test"));
    }

    #[test]
    fn hook_attribution_is_stamped_by_pipeline() {
        let pipeline = pipeline(
            vec![Box::new(TestHook {
                name: HookName::parse("real-hook").unwrap(),
                result: assessed(
                    HookDecision::Continue,
                    ConstructFeedback::default(),
                    AuditTrail::new(vec![assessment("finding")]),
                ),
            })],
            PipelineMode::Observe,
        );

        let outcome = pipeline.run(&context(), &NoRly::default()).expect("run");

        assert_eq!(
            outcome.to_audit.as_slice()[0].hook_name().unwrap().as_str(),
            "real-hook"
        );
    }

    #[test]
    fn assessments_are_attributed_once_and_not_duplicated_into_decision() {
        let pipeline = pipeline(
            vec![Box::new(TestHook {
                name: HookName::parse("one-source").unwrap(),
                result: assessed(
                    HookDecision::Rewrite {
                        text: "rewritten".to_owned(),
                    },
                    ConstructFeedback::new(vec![assessment("construct")]),
                    AuditTrail::new(vec![assessment("audit")]),
                ),
            })],
            PipelineMode::Enforce,
        );

        let outcome = pipeline.run(&context(), &NoRly::default()).unwrap();

        assert!(
            matches!(outcome.decision(), HookDecision::Rewrite { text } if text == "rewritten")
        );
        assert_eq!(outcome.to_construct().as_slice().len(), 1);
        assert_eq!(outcome.to_audit().as_slice().len(), 1);
        assert_eq!(
            outcome.to_construct().as_slice()[0]
                .hook_name()
                .unwrap()
                .as_str(),
            "one-source"
        );
        assert_eq!(
            outcome.to_audit().as_slice()[0]
                .hook_name()
                .unwrap()
                .as_str(),
            "one-source"
        );
    }

    #[test]
    fn confidence_normalizes_non_finite_values() {
        assert_eq!(assessment("finite").confidence(), 0.5);
        assert_eq!(Assessment::new("test", f32::NAN, "nan").confidence(), 0.0);
        assert_eq!(
            Assessment::new("test", f32::INFINITY, "infinite").confidence(),
            0.0
        );
    }

    #[test]
    fn duplicate_and_invalid_hook_names_are_rejected() {
        let empty = || output(HookDecision::Continue);
        assert!(matches!(
            PreSendPipeline::new(vec![
                Box::new(TestHook { name: HookName::parse("same").unwrap(), result: empty() }),
                Box::new(TestHook { name: HookName::parse("same").unwrap(), result: empty() }),
            ]),
            Err(PipelineError { kind: PipelineErrorKind::DuplicateHookName(name) }) if name.as_str() == "same"
        ));
        assert!(matches!(
            PreSendPipeline::new(vec![Box::new(TestHook {
                name: HookName("Not Valid".to_owned()),
                result: empty(),
            })]),
            Err(PipelineError { kind: PipelineErrorKind::InvalidHookName(name) }) if name == "Not Valid"
        ));
    }

    #[test]
    fn hook_name_boundary_accepts_only_canonical_names() {
        assert_eq!(HookName::parse("tier-1").unwrap().as_str(), "tier-1");
        for invalid in ["", "-leading", "trailing-", "UPPER", "under_score"] {
            assert!(matches!(
                HookName::parse(invalid),
                Err(PipelineError {
                    kind: PipelineErrorKind::InvalidHookName(_)
                })
            ));
        }
    }

    #[test]
    fn unknown_hook_override_is_rejected_before_audit() {
        let pipeline = PreSendPipeline::new(vec![Box::new(TestHook {
            name: HookName::parse("known").unwrap(),
            result: output(HookDecision::Continue),
        })])
        .unwrap();
        let unknown = HookName::parse("unknown").unwrap();

        assert_eq!(
            pipeline.no_rly(std::slice::from_ref(&unknown)),
            Err(PipelineErrorKind::UnknownHookName(unknown).into())
        );
    }

    #[test]
    fn run_revalidates_bypass_set_against_registry() {
        let pipeline = PreSendPipeline::new(Vec::new()).unwrap();
        let unknown = HookName::parse("unknown").unwrap();
        let bypass = NoRly::new([unknown.clone()]);

        assert_eq!(
            pipeline.run(&context(), &bypass),
            Err(PipelineErrorKind::UnknownHookName(unknown).into())
        );
    }

    #[test]
    fn construct_id_rejects_empty_and_noncanonical_values() {
        assert_eq!(ConstructId::parse("syne").unwrap().as_str(), "syne");
        for invalid in ["", "Syne", "syne_2", "-syne", "syne-"] {
            assert!(ConstructId::parse(invalid).is_err());
        }
    }

    #[test]
    fn outcome_accessors_preserve_consistent_observe_invariants() {
        let outcome = PreSendPipeline::new(Vec::new())
            .unwrap()
            .run(&context(), &NoRly::default())
            .unwrap();

        assert!(matches!(outcome.decision(), HookDecision::Continue));
        assert_eq!(outcome.final_text(), Some("original"));
        assert!(outcome.to_construct().as_slice().is_empty());
        assert!(outcome.to_audit().as_slice().is_empty());
        assert!(outcome.sink_failures().is_empty());
    }

    #[test]
    fn sink_kind_strings_are_canonical() {
        assert_eq!(SinkKind::Feedback.as_str(), "feedback");
        assert_eq!(SinkKind::Audit.as_str(), "audit");
    }

    #[test]
    fn sink_errors_and_panics_degrade_explicitly() {
        let pipeline = PreSendPipeline::new(Vec::new())
            .expect("empty pipeline")
            .with_sinks(
                Box::new(FailingSink),
                Box::new(PanickingAudit),
                SinkFailurePolicy::Degrade,
            );

        let outcome = pipeline.run(&context(), &NoRly::default()).expect("run");

        assert_eq!(outcome.sink_failures.len(), 2);
        assert_eq!(outcome.sink_failures[0].sink(), SinkKind::Feedback);
        assert!(outcome.sink_failures[0].detail().contains("unavailable"));
        assert_eq!(outcome.sink_failures[1].detail(), "sink panicked");
    }

    #[test]
    fn fail_closed_sink_policy_returns_error() {
        let pipeline = PreSendPipeline::new(Vec::new())
            .expect("empty pipeline")
            .with_sinks(
                Box::new(FailingSink),
                Box::new(NullAuditSink),
                SinkFailurePolicy::FailClosed,
            );

        assert!(matches!(
            pipeline.run(&context(), &NoRly::default()),
            Err(PipelineError { kind: PipelineErrorKind::SinkFailures(failures) }) if failures.len() == 1
        ));
    }

    #[test]
    fn pipeline_errors_preserve_literal_messages_and_typed_categories() {
        let name = HookName::parse("test-hook").unwrap();
        let cases = [
            (
                PipelineErrorKind::InvalidHookName("Bad Name".to_owned()),
                "invalid pre-send hook name `Bad Name`",
            ),
            (
                PipelineErrorKind::DuplicateHookName(name.clone()),
                "duplicate pre-send hook name `test-hook`",
            ),
            (
                PipelineErrorKind::UnknownHookName(name.clone()),
                "unknown pre-send hook name `test-hook`",
            ),
            (
                PipelineErrorKind::HookPanicked(name),
                "pre-send hook `test-hook` panicked",
            ),
        ];
        for (kind, expected) in cases {
            let error = PipelineError::from(kind.clone());
            assert_eq!(error.to_string(), expected);
            assert_eq!(
                error.source().unwrap().downcast_ref::<PipelineErrorKind>(),
                Some(&kind)
            );
        }
    }

    #[test]
    fn fail_closed_routing_retains_both_sink_failures_and_returned_source() {
        let pipeline = PreSendPipeline::new(Vec::new()).unwrap().with_sinks(
            Box::new(FailingSink),
            Box::new(PanickingAudit),
            SinkFailurePolicy::FailClosed,
        );
        let error = pipeline.run(&context(), &NoRly::default()).unwrap_err();
        assert_eq!(
            error.to_string(),
            "pre-send assessment routing failed for 2 sink(s)"
        );
        let kind = error
            .source()
            .unwrap()
            .downcast_ref::<PipelineErrorKind>()
            .unwrap();
        let PipelineErrorKind::SinkFailures(failures) = kind else {
            panic!("expected routing failures")
        };
        assert_eq!(failures.len(), 2);
        assert_eq!(failures[0].sink(), SinkKind::Feedback);
        assert_eq!(failures[0].detail(), "feedback unavailable");
        let returned = failures[0]
            .source()
            .unwrap()
            .downcast_ref::<SinkFailureKind>()
            .unwrap();
        let sink_error = returned
            .source()
            .unwrap()
            .downcast_ref::<SinkError>()
            .unwrap();
        assert_eq!(
            sink_error.kind,
            SinkErrorKind::Reported("feedback unavailable".to_owned())
        );
        assert_eq!(failures[1].sink(), SinkKind::Audit);
        assert_eq!(failures[1].kind, SinkFailureKind::Panicked);
        assert_eq!(failures[1].detail(), "sink panicked");
        assert!(failures[1].kind.source().is_none());
    }

    #[test]
    fn construct_validation_preserves_rejected_spelling_and_typed_reason() {
        assert_eq!(ConstructId::parse("unit-2").unwrap().as_str(), "unit-2");
        for value in ["", "Bad Name", "unit_2", "-unit", "unit-"] {
            let error = ConstructId::parse(value).unwrap_err();
            assert_eq!(error.value, value);
            assert_eq!(error.kind, ConstructIdErrorKind::InvalidIdentifier);
            assert_eq!(error.to_string(), format!("invalid construct id `{value}`"));
            assert_eq!(
                error
                    .source()
                    .unwrap()
                    .downcast_ref::<ConstructIdErrorKind>(),
                Some(&ConstructIdErrorKind::InvalidIdentifier)
            );
        }
    }

    #[test]
    fn empty_pipeline_sends_original_text() {
        let pipeline = PreSendPipeline::new(Vec::new()).expect("empty pipeline");

        let outcome = pipeline.run(&context(), &NoRly::default()).expect("run");

        assert_eq!(outcome.final_text.as_deref(), Some("original"));
        assert!(outcome.to_audit.as_slice().is_empty());
    }

    #[test]
    fn production_lifecycle_defaults_to_observe_and_none_means_disabled() {
        let enabled = configured_pipeline(true, Vec::new())
            .expect("configured pipeline")
            .expect("enabled pipeline");
        let outcome = enabled.run(&context(), &NoRly::default()).expect("run");
        assert!(matches!(outcome.decision, HookDecision::Continue));

        assert!(
            configured_pipeline(false, Vec::new())
                .expect("disabled configuration")
                .is_none()
        );
    }
}

/// Tests for the one production effect Observe mode actually has.
///
/// `PipelineOutcome::to_audit()` is a return value, not an effect. In Observe
/// the pipeline's only visible output is `TracingAuditSink::record`, so a test
/// that inspects the outcome passes unchanged if that sink's body is replaced
/// with `Ok(())` — the assessments would be computed and emitted nowhere.
///
/// These drive `production_pipeline()` and read the emitted tracing event.
#[cfg(test)]
mod audit_sink_tests {
    use super::*;
    use crate::pre_send::{ChannelType, ConstructId, OutboundDestination};
    use serenity::model::id::ChannelId;
    use std::{
        collections::BTreeMap,
        sync::{Arc, Mutex},
    };
    use tracing_subscriber::layer::SubscriberExt;

    #[derive(Default)]
    struct Fields(BTreeMap<String, String>);

    impl tracing::field::Visit for Fields {
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn fmt::Debug) {
            self.0.insert(field.name().to_owned(), format!("{value:?}"));
        }
        fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
            self.0.insert(field.name().to_owned(), value.to_owned());
        }
    }

    #[derive(Clone, Default)]
    struct Captured(Arc<Mutex<Vec<BTreeMap<String, String>>>>);

    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Captured {
        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            _ctx: tracing_subscriber::layer::Context<'_, S>,
        ) {
            let mut fields = Fields::default();
            event.record(&mut fields);
            self.0.lock().expect("capture mutex").push(fields.0);
        }
    }

    /// Runs `text` through the shipped pipeline with a thread-scoped capturing
    /// subscriber and returns the events it emitted.
    fn emitted(text: &str) -> Vec<BTreeMap<String, String>> {
        let captured = Captured::default();
        let subscriber = tracing_subscriber::registry().with(captured.clone());
        tracing::subscriber::with_default(subscriber, || {
            let pipeline = production_pipeline().expect("pipeline builds");
            let context = HookContext::new(
                text,
                OutboundDestination::Channel(ChannelId::new(1)),
                ChannelType::Public,
                ConstructId::default(),
            );
            pipeline
                .run(&context, &NoRly::default())
                .expect("pipeline runs");
        });
        captured.0.lock().expect("capture mutex").clone()
    }

    /// The audit events only, in emission order.
    fn audit_events(text: &str) -> Vec<BTreeMap<String, String>> {
        emitted(text)
            .into_iter()
            .filter(|fields| {
                fields.get("message").map(String::as_str) == Some("pre-send audit assessment")
            })
            .collect()
    }

    fn confidence(fields: &BTreeMap<String, String>) -> f64 {
        fields
            .get("confidence")
            .unwrap_or_else(|| panic!("event carried no confidence: {fields:?}"))
            .parse()
            .expect("confidence parses")
    }

    /// Pins the whole structured event, not merely that events happened.
    ///
    /// The previous version asserted an event existed carrying *some* hook and
    /// *some* category. Deleting `detail`, `confidence`, or the destination
    /// from the sink left it green — the payload could be lost entirely while
    /// the test went on proving the plumbing was connected.
    ///
    /// The fixture produces exactly one finding, so the expected set is small
    /// enough to write out literally.
    #[test]
    fn the_audit_sink_emits_the_exact_structured_event_set() {
        let events = audit_events("\u{26A0}\u{FE0F} **dione** blocked on issue 12345");
        assert_eq!(
            events.len(),
            2,
            "expected the summary and one finding: {events:#?}"
        );

        for fields in &events {
            assert_eq!(
                fields.get("hook").map(String::as_str),
                Some("status-packet-lint"),
                "unattributed event: {fields:?}"
            );
            assert_eq!(
                fields.get("construct").map(String::as_str),
                Some("dione"),
                "construct missing from the audit record: {fields:?}"
            );
            assert_eq!(
                fields.get("channel").map(String::as_str),
                Some("1"),
                "destination missing from the audit record: {fields:?}"
            );
        }

        let summary = &events[0];
        assert_eq!(
            summary.get("category").map(String::as_str),
            Some("status-lint/summary")
        );
        assert_eq!(
            summary.get("detail").map(String::as_str),
            Some("1 status-lint finding(s)")
        );
        assert!((confidence(summary) - 1.0).abs() < 1e-6);

        let finding = &events[1];
        assert_eq!(
            finding.get("category").map(String::as_str),
            Some("status-lint/missing-link")
        );
        assert_eq!(
            finding.get("detail").map(String::as_str),
            Some("line 1: names an artifact but carries no link \u{2014} include the URL")
        );
        assert!((confidence(finding) - 0.6).abs() < 1e-6);
    }

    #[test]
    fn the_emitted_detail_carries_no_matched_content() {
        // The detail locates a finding by line number and never replicates the
        // matched value into a durable log.
        let audit = audit_events("\u{26A0}\u{FE0F} blocked on #375 and 1542814375424032792");
        // A sink emitting nothing, or emitting events with `detail` dropped,
        // passes a "nothing leaked" check perfectly. Both fail here, before
        // secrecy is examined at all.
        assert!(
            audit.len() >= 2,
            "expected the findings to be emitted; got {audit:?}"
        );
        for fields in &audit {
            let detail = fields
                .get("detail")
                .unwrap_or_else(|| panic!("event carried no detail: {fields:?}"));
            assert!(!detail.contains("#375"), "detail leaked a match: {detail}");
            assert!(
                !detail.contains("1542814375424032792"),
                "detail leaked a snowflake: {detail}"
            );
        }
    }

    #[test]
    fn a_clean_packet_emits_no_audit_event_at_all() {
        let events = emitted("\u{25B6}\u{FE0F} **status-packet lint**");
        assert!(
            !events
                .iter()
                .any(|fields| fields.get("message").map(String::as_str)
                    == Some("pre-send audit assessment")),
            "a clean packet emitted audit events: {events:?}"
        );
    }
}
