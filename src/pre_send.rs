//! Generic pre-send hook plumbing for outbound messages.

use crate::config::LoadedConfig;
use serenity::model::id::{ChannelId, GuildId, MessageId, UserId};
use std::{
    collections::{HashMap, HashSet},
    fmt,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{Arc, RwLock},
};

/// Whether hook dispositions are observed or enforced.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum PipelineMode {
    /// Record findings without changing, redirecting, or stopping output.
    #[default]
    Observe,
    /// Apply hook rewrites, redirects, and halts.
    Enforce,
}

/// The destination kind for an outbound message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChannelType {
    Public,
    DirectMessage,
    Thread,
}

/// The typed destination known before an outbound send reaches Discord.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutboundDestination {
    Channel(ChannelId),
    DmRecipient(UserId),
}

/// A validated, stable hook identifier.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct HookName(String);

impl HookName {
    pub fn parse(value: impl Into<String>) -> Result<Self, PipelineError> {
        let value = value.into();
        if valid_identifier(&value) {
            Ok(Self(value))
        } else {
            Err(PipelineError::InvalidHookName(value))
        }
    }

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
    pub fn parse(value: impl Into<String>) -> Result<Self, String> {
        let value = value.into();
        valid_identifier(&value)
            .then_some(Self(value.clone()))
            .ok_or_else(|| format!("invalid construct id `{value}`"))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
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
    /// `None` for a send outside Discord; `metadata("platform")` names it.
    destination: Option<OutboundDestination>,
    channel_type: ChannelType,
    guild_id: Option<GuildId>,
    reply_to_message_id: Option<MessageId>,
    construct_id: ConstructId,
    metadata: HashMap<String, String>,
}

impl HookContext {
    pub fn new(
        text: impl Into<String>,
        destination: OutboundDestination,
        channel_type: ChannelType,
        construct_id: ConstructId,
    ) -> Self {
        Self {
            text: text.into(),
            author_id: None,
            destination: Some(destination),
            channel_type,
            guild_id: None,
            reply_to_message_id: None,
            construct_id,
            metadata: HashMap::new(),
        }
    }

    /// Context for a send to a platform other than Discord, such as `slack`.
    /// It carries no Discord IDs, and `metadata("platform")` names the platform.
    pub fn external(
        text: impl Into<String>,
        platform: &str,
        channel_type: ChannelType,
        construct_id: ConstructId,
    ) -> Self {
        Self {
            text: text.into(),
            author_id: None,
            destination: None,
            channel_type,
            guild_id: None,
            reply_to_message_id: None,
            construct_id,
            metadata: HashMap::from([("platform".to_owned(), platform.to_owned())]),
        }
    }

    pub fn text(&self) -> &str {
        &self.text
    }

    /// The Discord destination, or `None` for a send outside Discord.
    pub fn destination(&self) -> Option<OutboundDestination> {
        self.destination
    }

    pub fn channel_id(&self) -> Option<ChannelId> {
        match self.destination {
            Some(OutboundDestination::Channel(channel_id)) => Some(channel_id),
            _ => None,
        }
    }

    pub fn dm_recipient_id(&self) -> Option<UserId> {
        match self.destination {
            Some(OutboundDestination::DmRecipient(user_id)) => Some(user_id),
            _ => None,
        }
    }

    pub fn channel_type(&self) -> ChannelType {
        self.channel_type
    }

    pub fn author_id(&self) -> Option<UserId> {
        self.author_id
    }

    pub fn guild_id(&self) -> Option<GuildId> {
        self.guild_id
    }

    pub fn reply_to_message_id(&self) -> Option<MessageId> {
        self.reply_to_message_id
    }

    pub fn construct_id(&self) -> &str {
        self.construct_id.as_str()
    }

    pub fn metadata(&self, key: &str) -> Option<&str> {
        self.metadata.get(key).map(String::as_str)
    }

    pub fn with_reply_to(mut self, message_id: Option<MessageId>) -> Self {
        self.reply_to_message_id = message_id;
        self
    }

    pub fn with_metadata(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.metadata.insert(key.into(), value.into());
        self
    }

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

    pub fn hook_name(&self) -> Option<&HookName> {
        self.hook_name.as_ref()
    }

    pub fn category(&self) -> &str {
        &self.category
    }

    pub fn confidence(&self) -> f32 {
        self.confidence
    }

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
    pub fn new(assessments: Vec<Assessment>) -> Self {
        Self(assessments)
    }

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
    pub fn new(assessments: Vec<Assessment>) -> Self {
        Self(assessments)
    }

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
    Continue,
    Rewrite { text: String },
    Halt { reason: String },
    Redirect { channel_id: ChannelId },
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
    fn name(&self) -> HookName;
    fn execute(&self, context: &HookContext) -> HookOutput;
}

/// Pipeline construction, bypass or fail-closed execution error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PipelineError {
    InvalidHookName(String),
    DuplicateHookName(String),
    UnknownHookName(HookName),
    /// A send named hooks to bypass, but no pipeline runs.
    HooksNotRegistered,
    HookPanicked(String),
}

impl fmt::Display for PipelineError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidHookName(name) => write!(formatter, "invalid pre-send hook name `{name}`"),
            Self::DuplicateHookName(name) => {
                write!(formatter, "duplicate pre-send hook name `{name}`")
            }
            Self::UnknownHookName(name) => write!(formatter, "unknown pre-send hook name `{name}`"),
            Self::HooksNotRegistered => formatter
                .write_str("no_rly_hooks named hooks, but no pre-send hooks are registered"),
            Self::HookPanicked(name) => write!(formatter, "pre-send hook `{name}` panicked"),
        }
    }
}

impl std::error::Error for PipelineError {}

/// A pipeline bundled with the names of the hooks one send bypasses, each
/// checked against that pipeline by [`bypass`].
pub struct BypassedPipeline {
    pipeline: Arc<PreSendPipeline>,
    bypassed: HashSet<HookName>,
}

/// What a send does after its hooks ran.
#[derive(Debug, Clone, PartialEq)]
pub enum Decided {
    /// Send `text`, to `redirect` when a hook redirected it.
    Send {
        text: String,
        redirect: Option<ChannelId>,
    },
    /// A hook halted the send; `feedback` is its construct feedback.
    Halted {
        reason: String,
        feedback: Vec<String>,
    },
}

/// Checks a send's bypass names against `pipeline`. `None` means no
/// pipeline runs for this send; naming hooks then is an error.
pub fn bypass(
    pipeline: Option<Arc<PreSendPipeline>>,
    names: &[HookName],
) -> Result<Option<BypassedPipeline>, PipelineError> {
    let Some(pipeline) = pipeline else {
        return if names.is_empty() {
            Ok(None)
        } else {
            Err(PipelineError::HooksNotRegistered)
        };
    };
    if let Some(unknown) = names
        .iter()
        .find(|name| !pipeline.hooks.iter().any(|hook| hook.name() == **name))
    {
        return Err(PipelineError::UnknownHookName(unknown.clone()));
    }
    Ok(Some(BypassedPipeline {
        pipeline,
        bypassed: names.iter().cloned().collect(),
    }))
}

impl BypassedPipeline {
    /// Runs the hooks over `context` with this send's bypass set.
    pub fn run(&self, context: &HookContext) -> Result<PipelineOutcome, PipelineError> {
        self.pipeline.run_with(context, &self.bypassed)
    }

    /// Runs the hooks and reduces the outcome to what the send does next.
    /// Each caller keeps its own redirect policy and error vocabulary.
    pub fn decide(&self, context: &HookContext) -> Result<Decided, PipelineError> {
        let outcome = self.run(context)?;
        Ok(match outcome.decision {
            HookDecision::Halt { reason } => Decided::Halted {
                reason,
                feedback: outcome
                    .to_construct
                    .as_slice()
                    .iter()
                    .map(|assessment| assessment.detail().to_owned())
                    .collect(),
            },
            decision => Decided::Send {
                // Every outcome but a halt carries its final text.
                text: outcome.final_text.unwrap_or_else(|| context.text.clone()),
                redirect: match decision {
                    HookDecision::Redirect { channel_id } => Some(channel_id),
                    _ => None,
                },
            },
        })
    }
}

/// Final disposition of one pre-send pipeline run.
#[derive(Debug, Clone, PartialEq)]
pub struct PipelineOutcome {
    decision: HookDecision,
    to_construct: ConstructFeedback,
    to_audit: AuditTrail,
    final_text: Option<String>,
}

impl PipelineOutcome {
    pub fn decision(&self) -> &HookDecision {
        &self.decision
    }
    pub fn to_construct(&self) -> &ConstructFeedback {
        &self.to_construct
    }
    pub fn to_audit(&self) -> &AuditTrail {
        &self.to_audit
    }
    pub fn final_text(&self) -> Option<&str> {
        self.final_text.as_deref()
    }
}

/// Emits one run's construct feedback, then its audit trail, as trace events.
fn trace_assessments(feedback: &ConstructFeedback, trail: &AuditTrail, context: &HookContext) {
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
}

type InstalledPipeline = RwLock<Option<Arc<PreSendPipeline>>>;

#[cfg(not(test))]
fn with_installed_slot<T>(use_slot: impl FnOnce(&InstalledPipeline) -> T) -> T {
    static INSTALLED_PIPELINE: InstalledPipeline = RwLock::new(None);
    use_slot(&INSTALLED_PIPELINE)
}

/// In this crate's tests each test thread has a slot of its own, so one test's
/// hooks can't halt or observe another test's send (#1053).
#[cfg(test)]
fn with_installed_slot<T>(use_slot: impl FnOnce(&InstalledPipeline) -> T) -> T {
    thread_local! {
        static INSTALLED_PIPELINE: InstalledPipeline = const { RwLock::new(None) };
    }
    INSTALLED_PIPELINE.with(use_slot)
}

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
    PreSendPipeline::new(hooks).map(Arc::new)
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
    with_installed_slot(|slot| {
        *slot
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = pipeline;
    });
}

fn installed_pipeline() -> Option<Arc<PreSendPipeline>> {
    with_installed_slot(|slot| {
        slot.read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    })
}

/// The installed pipeline when `[pre_send]` enables it.
pub(crate) fn pipeline_for(config: &LoadedConfig) -> Option<Arc<PreSendPipeline>> {
    config.pre_send.enabled.then(installed_pipeline).flatten()
}

/// Sequential pre-send hook runner. Each run traces its construct feedback
/// and audit trail.
pub struct PreSendPipeline {
    mode: PipelineMode,
    hooks: Vec<Box<dyn PreSendHook>>,
}

impl PreSendPipeline {
    /// Creates a log-only pipeline. Enforcement must be enabled explicitly.
    pub fn new(hooks: Vec<Box<dyn PreSendHook>>) -> Result<Self, PipelineError> {
        Self::validate_hooks(&hooks)?;
        Ok(Self {
            mode: PipelineMode::Observe,
            hooks,
        })
    }

    pub fn with_mode(mut self, mode: PipelineMode) -> Self {
        self.mode = mode;
        self
    }

    fn validate_hooks(hooks: &[Box<dyn PreSendHook>]) -> Result<(), PipelineError> {
        let mut names = HashSet::with_capacity(hooks.len());
        for hook in hooks {
            let name = hook.name();
            if !valid_identifier(name.as_str()) {
                return Err(PipelineError::InvalidHookName(name.to_string()));
            }
            if !names.insert(name.clone()) {
                return Err(PipelineError::DuplicateHookName(name.to_string()));
            }
        }
        Ok(())
    }

    /// Runs every hook over `context`, bypassing none.
    pub fn run(&self, context: &HookContext) -> Result<PipelineOutcome, PipelineError> {
        self.run_with(context, &HashSet::new())
    }

    fn run_with(
        &self,
        context: &HookContext,
        bypassed: &HashSet<HookName>,
    ) -> Result<PipelineOutcome, PipelineError> {
        let original_text = context.text.clone();
        let mut working_context = context.clone();
        let mut to_construct = ConstructFeedback::default();
        let mut to_audit = AuditTrail::default();
        let mut strictest = None;

        for hook in &self.hooks {
            let hook_name = hook.name();
            if bypassed.contains(&hook_name) {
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
                Err(_) => return Err(PipelineError::HookPanicked(hook_name.to_string())),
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
        trace_assessments(&to_construct, &to_audit, context);

        Ok(PipelineOutcome {
            decision,
            to_construct,
            to_audit,
            final_text,
        })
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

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

        let outcome = pipeline.run(&context()).expect("run");

        assert_eq!(outcome.final_text.as_deref(), Some("original"));
        assert!(matches!(outcome.decision, HookDecision::Continue));
        assert!(outcome.to_construct.as_slice().is_empty());
        assert_eq!(outcome.to_audit.as_slice()[0].detail(), "audit");
    }

    #[test]
    fn hook_panic_observes_with_audit_but_enforcement_fails_closed() {
        let observe = pipeline(vec![Box::new(PanickingHook)], PipelineMode::Observe);
        let observed = observe.run(&context()).expect("observe run");
        assert_eq!(observed.final_text.as_deref(), Some("original"));
        assert_eq!(observed.to_audit.as_slice()[0].category(), "internal-error");

        let enforce = pipeline(vec![Box::new(PanickingHook)], PipelineMode::Enforce);
        assert!(matches!(
            enforce.run(&context()),
            Err(PipelineError::HookPanicked(name)) if name == "panicking-hook"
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

        let outcome = pipeline.run(&context()).expect("run");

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

        let outcome = pipeline.run(&context()).expect("run");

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

        let outcome = bypass(
            Some(Arc::new(pipeline)),
            &[HookName::parse("bypassed").unwrap()],
        )
        .expect("known hook")
        .expect("a pipeline runs")
        .run(&context())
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

        let outcome = pipeline.run(&context()).expect("run");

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

        let outcome = pipeline.run(&context()).unwrap();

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
            Err(PipelineError::DuplicateHookName(name)) if name == "same"
        ));
        assert!(matches!(
            PreSendPipeline::new(vec![Box::new(TestHook {
                name: HookName("Not Valid".to_owned()),
                result: empty(),
            })]),
            Err(PipelineError::InvalidHookName(name)) if name == "Not Valid"
        ));
    }

    #[test]
    fn hook_name_boundary_accepts_only_canonical_names() {
        assert_eq!(HookName::parse("tier-1").unwrap().as_str(), "tier-1");
        for invalid in ["", "-leading", "trailing-", "UPPER", "under_score"] {
            assert!(matches!(
                HookName::parse(invalid),
                Err(PipelineError::InvalidHookName(_))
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

        assert!(matches!(
            bypass(Some(Arc::new(pipeline)), std::slice::from_ref(&unknown)),
            Err(PipelineError::UnknownHookName(name)) if name == unknown
        ));
    }

    #[test]
    fn bypass_names_without_a_pipeline_are_rejected() {
        let named = HookName::parse("known").unwrap();
        assert!(matches!(
            bypass(None, std::slice::from_ref(&named)),
            Err(PipelineError::HooksNotRegistered)
        ));
        assert!(matches!(bypass(None, &[]), Ok(None)));
    }

    #[test]
    fn decide_reduces_halt_and_redirect() {
        let decide = |decision: HookDecision, to_construct: ConstructFeedback| {
            let pipeline = pipeline(
                vec![Box::new(TestHook {
                    name: HookName::parse("decider").unwrap(),
                    result: assessed(decision, to_construct, AuditTrail::default()),
                })],
                PipelineMode::Enforce,
            );
            bypass(Some(Arc::new(pipeline)), &[])
                .unwrap()
                .unwrap()
                .decide(&context())
                .unwrap()
        };
        assert_eq!(
            decide(
                HookDecision::Halt {
                    reason: "stop".to_owned()
                },
                ConstructFeedback::new(vec![assessment("rephrase")]),
            ),
            Decided::Halted {
                reason: "stop".to_owned(),
                feedback: vec!["rephrase".to_owned()],
            }
        );
        assert_eq!(
            decide(
                HookDecision::Redirect {
                    channel_id: ChannelId::new(9)
                },
                ConstructFeedback::default(),
            ),
            Decided::Send {
                text: "original".to_owned(),
                redirect: Some(ChannelId::new(9)),
            }
        );
    }

    #[test]
    fn construct_id_rejects_empty_and_noncanonical_values() {
        assert_eq!(ConstructId::parse("nyx").unwrap().as_str(), "nyx");
        for invalid in ["", "Nyx", "nyx_2", "-nyx", "nyx-"] {
            assert!(ConstructId::parse(invalid).is_err());
        }
    }

    #[test]
    fn outcome_accessors_preserve_consistent_observe_invariants() {
        let outcome = PreSendPipeline::new(Vec::new())
            .unwrap()
            .run(&context())
            .unwrap();

        assert!(matches!(outcome.decision(), HookDecision::Continue));
        assert_eq!(outcome.final_text(), Some("original"));
        assert!(outcome.to_construct().as_slice().is_empty());
        assert!(outcome.to_audit().as_slice().is_empty());
    }

    #[test]
    fn empty_pipeline_sends_original_text() {
        let pipeline = PreSendPipeline::new(Vec::new()).expect("empty pipeline");

        let outcome = pipeline.run(&context()).expect("run");

        assert_eq!(outcome.final_text.as_deref(), Some("original"));
        assert!(outcome.to_audit.as_slice().is_empty());
    }

    #[test]
    fn production_lifecycle_defaults_to_observe_and_none_means_disabled() {
        let enabled = configured_pipeline(true, Vec::new())
            .expect("configured pipeline")
            .expect("enabled pipeline");
        let outcome = enabled.run(&context()).expect("run");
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
/// the pipeline's only visible output is the trace events `run` emits, so a
/// test that inspects the outcome passes unchanged if `trace_assessments`
/// emits nothing — the assessments would be computed and emitted nowhere.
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
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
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
        crate::harness::test_support::ask_every_subscriber();
        let subscriber = tracing_subscriber::registry().with(captured.clone());
        tracing::subscriber::with_default(subscriber, || {
            let pipeline = production_pipeline().expect("pipeline builds");
            let context = HookContext::new(
                text,
                OutboundDestination::Channel(ChannelId::new(1)),
                ChannelType::Public,
                ConstructId::default(),
            );
            pipeline.run(&context).expect("pipeline runs");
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
