//! Prepared and running ownership of a harness session.
use super::{
    HarnessConnection,
    claude_inbox::{ClaudeInbox, RunningClaudeInbox},
    codex_session::{CodexSession, CodexSessionOptions, RunningCodexSession},
    omp_session::{OmpSession, RunningOmpSession},
};
use crate::{
    attention::delivery::AttentionDeliveryGuard,
    codex::{CodexDeliveryError, CodexQueueError},
    config::LoadedConfig,
    delivery::Inbox,
    ingress_ledger::QueuedMessage,
};
use camino::Utf8Path;
use std::{error::Error, sync::Arc};
use thiserror::Error;
use tokio::{sync::watch, task::JoinError};
use tokio_util::sync::CancellationToken;

/// A prepared connection whose delivery worker has not started.
#[must_use]
pub struct HarnessSession {
    connection: HarnessConnection,
    lifecycle: PreparedLifecycle,
}

enum PreparedLifecycle {
    /// The inbox exists only when Slack or Teams is enabled.
    Claude(Option<Box<ClaudeInbox>>),
    OhMyPi,
    OmpResident(Box<OmpSession>),
    Codex(Box<CodexSession>),
}

/// Owns the connection until delivery shutdown has completed.
#[must_use]
pub struct RunningHarnessSession {
    connection: HarnessConnection,
    lifecycle: RunningLifecycle,
}

enum RunningLifecycle {
    Claude(Option<RunningClaudeInbox>),
    OhMyPi,
    OmpResident(RunningOmpSession),
    Codex(RunningCodexSession),
}

impl HarnessSession {
    /// Prepares Claude notifications on the shared MCP writer.
    pub fn claude() -> Self {
        Self {
            connection: HarnessConnection::claude(),
            lifecycle: PreparedLifecycle::Claude(None),
        }
    }

    /// Opens Claude's durable inbox, so Slack and Teams can hand it events.
    pub(crate) async fn claude_resident(state_dir: &Utf8Path) -> Result<Self, HarnessSessionError> {
        let inbox = ClaudeInbox::open(state_dir)
            .await
            .map_err(|source| HarnessSessionError {
                kind: HarnessSessionErrorKind::Claude(Box::new(source)),
            })?;
        Ok(Self {
            connection: HarnessConnection::claude_with_inbox(inbox.link()),
            lifecycle: PreparedLifecycle::Claude(Some(Box::new(inbox))),
        })
    }

    /// Prepares Oh My Pi events on the shared MCP writer.
    pub fn oh_my_pi() -> Self {
        Self {
            connection: HarnessConnection::oh_my_pi(),
            lifecycle: PreparedLifecycle::OhMyPi,
        }
    }

    pub(crate) async fn oh_my_pi_resident(
        state_dir: &Utf8Path,
    ) -> Result<Self, HarnessSessionError> {
        let session = OmpSession::open(state_dir)
            .await
            .map_err(|source| HarnessSessionError {
                kind: HarnessSessionErrorKind::Omp(Box::new(source)),
            })?;
        let connection = HarnessConnection::oh_my_pi_with_control(session.control());
        Ok(Self {
            connection,
            lifecycle: PreparedLifecycle::OmpResident(Box::new(session)),
        })
    }

    /// Returns the durable inbox that resident platforms hand their events to.
    pub(crate) fn resident_inbox(&self) -> Result<Inbox, HarnessSessionError> {
        match &self.lifecycle {
            PreparedLifecycle::Codex(session) => Ok(Inbox::new(session.codex_admission())),
            PreparedLifecycle::OmpResident(session) => Ok(Inbox::new(session.admission())),
            PreparedLifecycle::Claude(Some(inbox)) => Ok(Inbox::new(inbox.admission())),
            PreparedLifecycle::Claude(None) | PreparedLifecycle::OhMyPi => {
                Err(HarnessSessionError {
                    kind: HarnessSessionErrorKind::ResidentUnavailable,
                })
            }
        }
    }

    /// The Discord messages an earlier process left in the durable inbox. Only
    /// Codex keeps Discord messages there.
    pub(crate) async fn queued_messages(&self) -> Vec<QueuedMessage> {
        match &self.lifecycle {
            PreparedLifecycle::Codex(session) => session.codex_admission().queued_messages().await,
            PreparedLifecycle::Claude(_)
            | PreparedLifecycle::OhMyPi
            | PreparedLifecycle::OmpResident(_) => Vec::new(),
        }
    }

    /// Opens the durable inbox without resolving or starting live delivery.
    pub async fn codex(
        state_dir: &Utf8Path,
        options: CodexSessionOptions,
    ) -> Result<Self, HarnessSessionError> {
        let session = CodexSession::prepare(state_dir, options).await?;
        Ok(Self {
            connection: session.connection(),
            lifecycle: PreparedLifecycle::Codex(Box::new(session)),
        })
    }

    /// Returns the same complete connection retained by this session.
    pub fn connection(&self) -> HarnessConnection {
        self.connection.clone()
    }

    /// Starts delivery after the shared attention authority has been created.
    /// The Codex worker reads its preamble settings from `published`.
    pub async fn start(
        self,
        published: watch::Receiver<Arc<LoadedConfig>>,
        attention: Arc<dyn AttentionDeliveryGuard>,
        process_shutdown: CancellationToken,
    ) -> Result<RunningHarnessSession, HarnessSessionError> {
        let lifecycle = match self.lifecycle {
            PreparedLifecycle::Claude(inbox) => RunningLifecycle::Claude(
                inbox.map(|inbox| inbox.start(self.connection.output().clone(), process_shutdown)),
            ),
            PreparedLifecycle::OhMyPi => RunningLifecycle::OhMyPi,
            PreparedLifecycle::OmpResident(session) => RunningLifecycle::OmpResident(
                session.start(self.connection.output().clone(), process_shutdown),
            ),
            PreparedLifecycle::Codex(session) => RunningLifecycle::Codex(
                session
                    .start(published, attention, process_shutdown)
                    .await?,
            ),
        };
        Ok(RunningHarnessSession {
            connection: self.connection,
            lifecycle,
        })
    }
}

impl RunningHarnessSession {
    /// Stops delivery after accepted ingress and replies have drained.
    pub async fn shutdown(self) -> Result<(), HarnessSessionError> {
        let result = match self.lifecycle {
            RunningLifecycle::Claude(None) | RunningLifecycle::OhMyPi => Ok(()),
            RunningLifecycle::Claude(Some(inbox)) => {
                inbox
                    .shutdown()
                    .await
                    .map_err(|source| HarnessSessionError {
                        kind: HarnessSessionErrorKind::Claude(Box::new(source)),
                    })
            }
            RunningLifecycle::OmpResident(session) => {
                session
                    .shutdown()
                    .await
                    .map_err(|source| HarnessSessionError {
                        kind: HarnessSessionErrorKind::Omp(Box::new(source)),
                    })
            }
            RunningLifecycle::Codex(session) => session.shutdown().await,
        };
        drop(self.connection);
        result
    }
}

/// A harness preparation, startup, or shutdown failure.
#[derive(Debug, Error)]
#[error(transparent)]
pub struct HarnessSessionError {
    /// The failed lifecycle operation and its original source.
    pub kind: HarnessSessionErrorKind,
}

/// Failures of the concrete session lifecycle.
#[derive(Debug, Error)]
pub enum HarnessSessionErrorKind {
    /// Claude's resident inbox could not open, or its delivery failed.
    #[error("Claude resident inbox failed")]
    Claude(#[source] Box<dyn Error + Send + Sync>),
    /// The child-owned OMP inbox or worker failed.
    #[error("OMP resident session failed")]
    Omp(#[source] Box<dyn Error + Send + Sync>),
    /// The durable inbox could not be opened.
    #[error("failed to open Codex event queue")]
    QueueOpen(#[source] CodexQueueError),
    /// No usable delivery configuration could be resolved.
    #[error("failed to configure Codex live delivery")]
    Configure(#[source] CodexDeliveryError),
    /// The environment fallback contained an invalid thread identifier.
    #[error("invalid CODEX_THREAD_ID")]
    EnvironmentThread(#[source] CodexQueueError),
    /// The initial thread binding could not be durably committed.
    #[error("failed to persist initial Codex thread binding")]
    InitialBinding(#[source] CodexQueueError),
    /// This session has no durable inbox for resident platforms.
    #[error("resident Teams or Slack ingress requires a prepared Codex or OMP session")]
    ResidentUnavailable,
    /// The owned worker could not be joined during shutdown.
    #[error("Codex delivery worker panicked during drain")]
    Join(#[source] JoinError),
}

#[cfg(test)]
#[path = "session_tests.rs"]
pub(super) mod tests;
