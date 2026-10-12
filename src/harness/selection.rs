//! Construction selection and resource-free harness metadata.
use super::{AttentionPolicy, CodexSessionOptions, HarnessSession, HarnessSessionError};
use camino::Utf8Path;
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum, Default)]
pub(crate) enum HarnessSelection {
    /// Emit Claude Code channel notifications on MCP stdout.
    #[default]
    ClaudeCode,
    /// Persist events for explicit pull through MCP tools.
    Codex,
    /// Emit versioned Dione events for the Oh My Pi extension.
    OhMyPi,
}
impl HarnessSelection {
    pub(crate) const fn attention_policy(self) -> AttentionPolicy {
        match self {
            Self::ClaudeCode => super::claude::ATTENTION_POLICY,
            Self::Codex => super::codex::ATTENTION_POLICY,
            Self::OhMyPi => super::oh_my_pi::ATTENTION_POLICY,
        }
    }
    pub(crate) fn prepare(
        self,
        state_dir: &Utf8Path,
        options: CodexSessionOptions,
    ) -> Result<HarnessSession, HarnessSessionError> {
        match self {
            Self::ClaudeCode => Ok(HarnessSession::claude()),
            Self::Codex => HarnessSession::codex(state_dir, options),
            Self::OhMyPi => Ok(HarnessSession::oh_my_pi()),
        }
    }
}
