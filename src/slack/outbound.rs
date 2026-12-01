//! Runs Dione's configured outbound checks on a Slack reply before it posts.
//!
//! The order matches Discord's reply path: the contradictionary's `auto`
//! rewrites, then the pre-send hooks, then the contradictionary judge. A
//! judged bounce holds the reply in the shared consent gate, so `no_rly` and
//! `rephrase` release it to the same Slack thread.

use super::{
    SlackReplyHandle, SlackSurface,
    runtime::{SlackBridge, SlackReplyReceipt, SlackRuntimeError},
};
use crate::{
    config::LoadedConfig,
    contradictionary::{AutoRewrite, DiaryRecord, append_diary_record},
    no_rly::{BounceTicket, ConsentGate, OutboundJudge, RejectReason, SlackReplyRequest, Verdict},
    pre_send::{ChannelType, HookContext, HookDecision, HookName, PipelineError},
};
use camino::{Utf8Path, Utf8PathBuf};
use std::{sync::Arc, time::Instant};
use thiserror::Error;

/// Applies consent and pre-send checks to Slack replies, then posts them.
pub(crate) struct SlackOutbound {
    bridge: Arc<SlackBridge>,
    gate: Arc<ConsentGate>,
    state_dir: Utf8PathBuf,
}

/// What became of a reply that passed its argument checks.
#[derive(Debug)]
pub(crate) enum SlackReplyOutcome {
    /// Slack posted it once.
    Sent(SlackReplyReceipt),
    /// The contradictionary held it under a single-use handle. Nothing posted.
    Held(BounceTicket),
}

/// The outcome plus each `auto` rewrite applied before the checks.
#[derive(Debug)]
pub(crate) struct SlackReplyReport {
    pub(crate) outcome: SlackReplyOutcome,
    pub(crate) auto_rewrites: Vec<AutoRewrite>,
}

/// A reply refused before it reached Slack, or a Slack send that failed.
#[derive(Debug, Error)]
pub(crate) enum SlackOutboundError {
    #[error(transparent)]
    Slack(#[from] SlackRuntimeError),
    /// A pre-send hook halted the reply. Nothing posted.
    #[error("{reason}")]
    HookHalted {
        reason: String,
        feedback: Vec<String>,
    },
    /// A pre-send hook redirected the reply to a Discord channel.
    #[error("a pre-send hook redirect cannot apply to a Slack reply")]
    RedirectUnsupported,
    #[error("pre-send pipeline failed: {0}")]
    Pipeline(#[source] PipelineError),
    /// `no_rly_hooks` named hooks, but no pre-send pipeline runs.
    #[error("no_rly_hooks named hooks, but no pre-send hooks are registered")]
    HooksNotRegistered,
    #[error("pre-send pipeline task failed: {0}")]
    PipelineTask(#[source] tokio::task::JoinError),
}

impl SlackOutbound {
    pub(crate) fn new(
        bridge: Arc<SlackBridge>,
        gate: Arc<ConsentGate>,
        state_dir: &Utf8Path,
    ) -> Self {
        Self {
            bridge,
            gate,
            state_dir: state_dir.to_owned(),
        }
    }

    /// Checks `text` and posts it once, or holds it and posts nothing.
    /// `no_rly_hooks` names pre-send hooks to bypass, as on Discord's `reply`.
    pub(crate) async fn reply(
        &self,
        handle: &SlackReplyHandle,
        text: &str,
        no_rly_hooks: &[HookName],
    ) -> Result<SlackReplyReport, SlackOutboundError> {
        let config = crate::config::load_config(&self.state_dir);
        let destination = self.bridge.check_reply(handle, text)?;
        let (written, auto_rewrites) = match config
            .contradictionary
            .as_ref()
            .and_then(|contradictionary| contradictionary.apply_auto(text))
        {
            Some(rewritten) => (rewritten.content, rewritten.rewrites),
            None => (text.to_owned(), Vec::new()),
        };
        let channel_type = match destination.surface {
            SlackSurface::DirectMessage => ChannelType::DirectMessage,
            SlackSurface::Mention => ChannelType::Thread,
        };
        let context = HookContext::external(
            written.as_str(),
            "slack",
            channel_type,
            config.pre_send_construct_id.clone(),
        )
        .with_metadata("outbound_surface", "slack_reply")
        .with_metadata("slack_team_id", destination.team_id.as_str())
        .with_metadata("slack_channel_id", destination.channel_id.as_str())
        .with_metadata("slack_thread_ts", destination.thread_ts.as_str());
        let content = run_pre_send(&config, context, no_rly_hooks)
            .await?
            .unwrap_or(written);

        if let Some(judge) = config.contradictionary.as_ref()
            && let Verdict::Bounce(reason) = judge.judge(&content)
        {
            let ticket = self.hold(&config, handle, &content, reason).await;
            return Ok(SlackReplyReport {
                outcome: SlackReplyOutcome::Held(ticket),
                auto_rewrites,
            });
        }
        let receipt = self.bridge.reply(handle, &content).await?;
        let mut records: Vec<_> = auto_rewrites
            .iter()
            .map(|rewrite| DiaryRecord::auto_now(rewrite, text, &content))
            .collect();
        // A partial send writes only its `auto` records, as Discord's does.
        if receipt.unsent.is_none()
            && let Some(contradictionary) = config.contradictionary.as_ref()
        {
            records.extend(contradictionary.sent_records(&content));
        }
        self.append_diary(&records);
        Ok(SlackReplyReport {
            outcome: SlackReplyOutcome::Sent(receipt),
            auto_rewrites,
        })
    }

    async fn hold(
        &self,
        config: &LoadedConfig,
        handle: &SlackReplyHandle,
        content: &str,
        reason: RejectReason,
    ) -> BounceTicket {
        let ticket = self
            .gate
            .bounce(
                SlackReplyRequest::new(handle.clone(), content.to_owned()),
                reason,
                config.no_rly_hold_ttl(),
                config.no_rly_max_pending(),
                Instant::now(),
            )
            .await;
        tracing::info!(
            handle = %ticket.handle,
            reason = %ticket.reason,
            "contradictionary held outbound Slack reply"
        );
        self.append_diary(&[DiaryRecord::held_now(&ticket.reason.to_string(), content)]);
        ticket
    }

    fn append_diary(&self, records: &[DiaryRecord]) {
        for record in records {
            if let Err(error) = append_diary_record(self.state_dir.as_std_path(), record) {
                tracing::warn!(%error, action = ?record.action, "failed to append contradictionary record to diary");
            }
        }
    }
}

/// Runs the installed pre-send pipeline when `[pre_send]` enables it. Returns
/// the rewritten text, if a hook rewrote it.
async fn run_pre_send(
    config: &LoadedConfig,
    context: HookContext,
    no_rly_hooks: &[HookName],
) -> Result<Option<String>, SlackOutboundError> {
    let Some(pipeline) = config
        .pre_send
        .enabled
        .then(crate::pre_send::installed_pipeline)
        .flatten()
    else {
        if !no_rly_hooks.is_empty() {
            return Err(SlackOutboundError::HooksNotRegistered);
        }
        return Ok(None);
    };
    let no_rly = pipeline
        .no_rly(no_rly_hooks)
        .map_err(SlackOutboundError::Pipeline)?;
    let outcome = tokio::task::spawn_blocking(move || pipeline.run(&context, &no_rly))
        .await
        .map_err(SlackOutboundError::PipelineTask)?
        .map_err(SlackOutboundError::Pipeline)?;
    for failure in outcome.sink_failures() {
        tracing::warn!(
            sink = failure.sink().as_str(),
            error = failure.detail(),
            "pre-send assessment sink degraded"
        );
    }
    match outcome.decision() {
        HookDecision::Halt { reason } => Err(SlackOutboundError::HookHalted {
            reason: reason.clone(),
            feedback: outcome
                .to_construct()
                .as_slice()
                .iter()
                .map(|assessment| assessment.detail().to_owned())
                .collect(),
        }),
        HookDecision::Redirect { .. } => Err(SlackOutboundError::RedirectUnsupported),
        HookDecision::Continue | HookDecision::Rewrite { .. } => {
            Ok(outcome.final_text().map(str::to_owned))
        }
    }
}
