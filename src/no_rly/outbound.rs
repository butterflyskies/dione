//! The platform-independent owner of consent holds and diary records.
//!
//! Discord's `reply` and Slack's `slack_reply` hold a judged reply through
//! [`Consent::hold`]. The `no_rly` and `rephrase` tools act on a held reply
//! through [`Consent::release`] and [`Consent::rephrase`], whichever platform
//! it belongs to, and [`Platforms`] sends it there. Every send settles the
//! diary records it owes by one rule, [`due`].

use crate::{
    config::LoadedConfig,
    contradictionary::{Action, AutoRewrite, DiaryRecord, append_diary_record},
    no_rly::{
        consent::{
            BounceTicket, ConsentGate, DeliverReply, DeliveryCause, HeldReply, RejectedHandle,
            Released, Rephrased, Replacement, ReplyRequest, SlackReplyRequest,
        },
        delivery::DeliverError,
        judge::RejectReason,
        queue::HoldHandle,
    },
    slack::{outbound::SlackHeld, runtime::SlackReplyReceipt},
};
use camino::Utf8Path;
use serenity::model::id::MessageId;
use std::time::Instant;

/// How much of one message a send published.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Landed {
    /// Every chunk.
    All,
    /// Some chunks, and the message's hold resumes the rest later.
    PartHeld,
    /// Some chunks, and nothing sends the rest.
    PartAbandoned,
}

/// The records due in the diary when a send of a message that owes `owed`
/// stops.
///
/// A complete send owes every record. A partial send that its hold resumes
/// owes none yet: the hold carries them to the send that finishes the
/// message. A partial send that nothing resumes owes only its `auto`
/// records, because the rewrite reached the room; its other records describe
/// a message that never landed whole.
pub(crate) fn due(owed: Vec<DiaryRecord>, landed: Landed) -> Vec<DiaryRecord> {
    match landed {
        Landed::All => owed,
        Landed::PartHeld => Vec::new(),
        Landed::PartAbandoned => owed
            .into_iter()
            .filter(|record| record.action == Action::Auto)
            .collect(),
    }
}

/// Consent holds and diary records under one process's configuration.
#[derive(Clone, Copy)]
pub(crate) struct Consent<'a> {
    gate: &'a ConsentGate,
    config: &'a LoadedConfig,
    state_dir: &'a Utf8Path,
}

/// A rephrase's outcome and each `auto` rewrite applied to the replacement.
#[derive(Debug)]
pub(crate) struct RephraseReport {
    pub(crate) result: Result<Rephrased, RejectedHandle>,
    pub(crate) auto_rewrites: Vec<AutoRewrite>,
}

impl<'a> Consent<'a> {
    pub(crate) fn new(
        gate: &'a ConsentGate,
        config: &'a LoadedConfig,
        state_dir: &'a Utf8Path,
    ) -> Self {
        Self {
            gate,
            config,
            state_dir,
        }
    }

    /// Holds a judged reply under a single-use handle and records the hold.
    pub(crate) async fn hold(
        &self,
        request: impl Into<HeldReply>,
        reason: RejectReason,
    ) -> BounceTicket {
        let request = request.into();
        let content = request.content().to_owned();
        let ticket = self
            .gate
            .bounce(
                request,
                reason,
                self.config.no_rly_hold_ttl(),
                self.config.no_rly_max_pending(),
                Instant::now(),
            )
            .await;
        tracing::info!(
            handle = %ticket.handle,
            reason = %ticket.reason,
            "contradictionary held outbound message"
        );
        // The gate firing is an evaluation, and every evaluation is recorded.
        self.record(vec![DiaryRecord::held_now(
            &ticket.reason.to_string(),
            &content,
        )])
        .await;
        ticket
    }

    /// Sends a held reply byte-identical and consumes its handle.
    pub(crate) async fn release<D: DeliverReply>(
        &self,
        deliver: &D,
        handle: &HoldHandle,
    ) -> Result<Released, RejectedHandle> {
        let released = self.gate.release(deliver, handle, Instant::now()).await?;
        tracing::info!(%handle, latency_ms = released.latency_ms, "no_rly released held message");
        Ok(released)
    }

    /// Replaces a held reply's text with `written`, after the `auto`
    /// rewrites. A clean replacement is sent; a bounced one is held again
    /// under a handle chained to `handle`.
    pub(crate) async fn rephrase<D: DeliverReply>(
        &self,
        deliver: &D,
        handle: &HoldHandle,
        written: &str,
    ) -> RephraseReport {
        let rewritten = self
            .config
            .contradictionary
            .as_ref()
            .and_then(|contradictionary| contradictionary.apply_auto(written));
        let replacement = match &rewritten {
            Some(rewritten) => Replacement {
                written,
                send: &rewritten.content,
                diary_records: self.rewrite_records(
                    &rewritten.rewrites,
                    written,
                    &rewritten.content,
                ),
            },
            None => Replacement::from(written),
        };
        // A config reload can disable the contradictionary while a handle is
        // in flight; the replacement then goes out unjudged rather than
        // stranding.
        let result = self
            .gate
            .rephrase(
                deliver,
                self.config.contradictionary.as_deref(),
                handle,
                replacement,
                self.config.no_rly_hold_ttl(),
                Instant::now(),
            )
            .await;
        match &result {
            Ok(Rephrased::Sent { .. }) => {
                tracing::info!(%handle, "rephrase sent replacement for held message")
            }
            Ok(Rephrased::ReBounced(ticket)) => {
                tracing::info!(old_handle = %handle, new_handle = %ticket.handle, reason = %ticket.reason, "rephrase bounced again; chained new handle");
                self.record(vec![DiaryRecord::held_now(
                    &ticket.reason.to_string(),
                    written,
                )])
                .await;
            }
            Err(_) => {}
        }
        RephraseReport {
            result,
            auto_rewrites: rewritten
                .map(|rewritten| rewritten.rewrites)
                .unwrap_or_default(),
        }
    }

    /// The records a send of `content` owes once every chunk lands: the
    /// records its request carries, or else its send-side scan.
    pub(crate) fn owed(&self, pending: &[DiaryRecord], content: &str) -> Vec<DiaryRecord> {
        if !pending.is_empty() {
            return pending.to_vec();
        }
        self.config
            .contradictionary
            .as_ref()
            .map(|contradictionary| contradictionary.sent_records(content))
            .unwrap_or_default()
    }

    /// The records a rewritten send owes once it lands: one `auto` record
    /// per rewrite, then the send-side records for the sent text. A request
    /// carries them in place of the send-side scan. Empty when nothing was
    /// rewritten, so the send scans its own text.
    pub(crate) fn rewrite_records(
        &self,
        rewrites: &[AutoRewrite],
        written: &str,
        sent: &str,
    ) -> Vec<DiaryRecord> {
        if rewrites.is_empty() {
            return Vec::new();
        }
        let mut records: Vec<_> = rewrites
            .iter()
            .map(|rewrite| DiaryRecord::auto_now(rewrite, written, sent))
            .collect();
        records.extend(self.owed(&[], sent));
        records
    }

    /// Appends `records` to the diary on the blocking pool, in order. A
    /// failed write is logged, never raised: the send it describes already
    /// happened.
    pub(crate) async fn record(&self, records: Vec<DiaryRecord>) {
        if records.is_empty() {
            return;
        }
        let state_dir = self.state_dir.to_owned();
        let written = tokio::task::spawn_blocking(move || {
            for record in &records {
                if let Err(error) = append_diary_record(state_dir.as_std_path(), record) {
                    tracing::warn!(
                        %error,
                        action = ?record.action,
                        "failed to append contradictionary record to diary"
                    );
                }
            }
        })
        .await;
        if let Err(error) = written {
            tracing::warn!(%error, "contradictionary diary writer failed");
        }
    }
}

/// Sends each held reply to its own platform: a Discord reply through
/// `discord`, a Slack reply through the Slack bridge when this process runs
/// one.
pub(crate) struct Platforms<'a, D> {
    discord: &'a D,
    slack: Option<SlackHeld<'a>>,
}

impl<'a, D> Platforms<'a, D> {
    pub(crate) fn new(discord: &'a D, slack: Option<SlackHeld<'a>>) -> Self {
        Self { discord, slack }
    }
}

impl<D: DeliverReply> DeliverReply for Platforms<'_, D> {
    async fn deliver(&self, request: &ReplyRequest) -> Result<Vec<MessageId>, DeliverError> {
        self.discord.deliver(request).await
    }

    async fn deliver_slack(
        &self,
        request: &SlackReplyRequest,
    ) -> Result<SlackReplyReceipt, DeliveryCause> {
        match &self.slack {
            Some(slack) => slack.deliver(request).await,
            None => Err(DeliveryCause::SlackUnavailable),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn owed() -> Vec<DiaryRecord> {
        let rewrite = AutoRewrite {
            pattern: "utilize".into(),
            matched: "utilize".into(),
            replacement: "use".into(),
        };
        vec![
            DiaryRecord::auto_now(&rewrite, "we utilize it", "we use it"),
            DiaryRecord::log_now("shipped", "we use it"),
        ]
    }

    fn actions(records: &[DiaryRecord]) -> Vec<Action> {
        records.iter().map(|record| record.action).collect()
    }

    #[test]
    fn a_complete_send_owes_every_record() {
        assert_eq!(
            actions(&due(owed(), Landed::All)),
            [Action::Auto, Action::Log]
        );
    }

    #[test]
    fn a_partial_send_its_hold_resumes_owes_nothing_yet() {
        assert!(due(owed(), Landed::PartHeld).is_empty());
    }

    #[test]
    fn a_partial_send_nothing_resumes_owes_only_its_auto_records() {
        assert_eq!(actions(&due(owed(), Landed::PartAbandoned)), [Action::Auto]);
    }
}
