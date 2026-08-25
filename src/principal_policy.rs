//! Typed admission and attention policy primitives.
//!
//! This module first captures the exact behavior of Dione's legacy
//! `allow_from`, `dm_policy`, and `require_mention` configuration. Runtime
//! integration remains in [`crate::gate`] until the typed policy cutover is
//! complete.

use crate::config::DmPolicy;

/// Whether a principal may enter a receiver's context.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Admission {
    /// Admit the principal's message.
    Admit,
    /// Hold the message as an access request.
    Request,
    /// Reject the message.
    Reject,
}

/// Whether admitted traffic may wake the receiver.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Attention {
    /// Deliver admitted traffic without requiring a mention.
    Normal,
    /// Deliver admitted traffic only when the receiver is mentioned.
    MentionOnly,
    /// Do not push or wake on admitted traffic.
    Quiet,
}

/// The typed result of translating a legacy access rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LegacyPolicyTranslation {
    /// The translated admission decision.
    pub admission: Admission,
    /// The translated attention policy.
    pub attention: Attention,
}

impl LegacyPolicyTranslation {
    /// Translate legacy DM configuration for one direct sender.
    pub fn dm(dm_policy: DmPolicy, sender_is_allowed: bool) -> Self {
        let admission = match (dm_policy, sender_is_allowed) {
            (DmPolicy::Disabled, _) => Admission::Reject,
            (_, true) => Admission::Admit,
            (DmPolicy::Queue, false) => Admission::Request,
            (DmPolicy::Drop, false) => Admission::Reject,
            (_, false) => Admission::Reject,
        };
        Self {
            admission,
            attention: Attention::Normal,
        }
    }

    /// Translate legacy guild-channel configuration for one direct sender.
    pub fn guild(
        channel_is_configured: bool,
        require_mention: bool,
        identity_filter_is_active: bool,
        sender_is_allowed: bool,
    ) -> Self {
        let admission = if !channel_is_configured
            || (identity_filter_is_active && !sender_is_allowed)
        {
            Admission::Reject
        } else {
            Admission::Admit
        };
        let attention = if require_mention {
            Attention::MentionOnly
        } else {
            Attention::Normal
        };
        Self {
            admission,
            attention,
        }
    }
}
