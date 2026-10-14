//! Codex queue, binding, and delivery task ownership.
use super::{
    HarnessConnection,
    session::{HarnessSessionError, HarnessSessionErrorKind},
};
use crate::{
    attention::delivery::AttentionDeliveryGuard,
    codex::{CodexDeliveryConfig, CodexEventQueue, CodexThreadId, run_delivery_worker},
    config::DeliveryConfig,
    teams::delivery::TeamsDelivery,
};
use camino::{Utf8Path, Utf8PathBuf};
use std::{env, sync::Arc};
use tokio::{sync::watch, task::JoinHandle};
use tokio_util::sync::CancellationToken;

/// Optional CLI overrides resolved only when live delivery starts.
pub struct CodexSessionOptions {
    legacy_scope: crate::codex::LegacyDiscordScope,
    socket_path: Option<Utf8PathBuf>,
    initial_thread: Option<CodexThreadId>,
}

impl CodexSessionOptions {
    /// Retains overrides without reading environment or opening a socket.
    pub fn new(
        socket_path: Option<Utf8PathBuf>,
        initial_thread: Option<CodexThreadId>,
        legacy_scope: crate::codex::LegacyDiscordScope,
    ) -> Self {
        Self {
            legacy_scope,
            socket_path,
            initial_thread,
        }
    }
}

pub(super) struct CodexSession {
    queue: CodexEventQueue,
    binding_tx: watch::Sender<Option<CodexThreadId>>,
    binding_rx: watch::Receiver<Option<CodexThreadId>>,
    options: CodexSessionOptions,
}

pub(super) struct RunningCodexSession {
    cancellation: CancellationToken,
    worker: JoinHandle<()>,
}

impl CodexSession {
    pub(super) fn prepare(
        state_dir: &Utf8Path,
        options: CodexSessionOptions,
    ) -> Result<Self, HarnessSessionError> {
        let queue =
            CodexEventQueue::load(state_dir, options.legacy_scope.clone()).map_err(|source| {
                HarnessSessionError {
                    kind: HarnessSessionErrorKind::QueueOpen(source),
                }
            })?;
        let (binding_tx, binding_rx) = watch::channel(None);
        Ok(Self {
            queue,
            binding_tx,
            binding_rx,
            options,
        })
    }

    pub(super) fn connection(&self) -> HarnessConnection {
        HarnessConnection::codex(self.queue.clone(), self.binding_tx.clone())
    }

    pub(super) fn teams_delivery(&self) -> TeamsDelivery {
        self.queue.clone().into()
    }

    pub(super) async fn start(
        self,
        delivery: &DeliveryConfig,
        attention: Arc<dyn AttentionDeliveryGuard>,
        process_shutdown: CancellationToken,
    ) -> Result<RunningCodexSession, HarnessSessionError> {
        self.start_with_thread_environment(delivery, attention, process_shutdown, || {
            env::var("CODEX_THREAD_ID").ok()
        })
        .await
    }

    async fn start_with_thread_environment(
        self,
        delivery: &DeliveryConfig,
        attention: Arc<dyn AttentionDeliveryGuard>,
        process_shutdown: CancellationToken,
        environment_thread: impl FnOnce() -> Option<String>,
    ) -> Result<RunningCodexSession, HarnessSessionError> {
        let mut config = CodexDeliveryConfig::resolve(
            self.options.socket_path,
            self.options.legacy_scope.clone(),
        )
        .map_err(|source| HarnessSessionError {
            kind: HarnessSessionErrorKind::Configure(source),
        })?;
        config.preamble_mode = delivery.preamble_mode;
        config.preamble_template = delivery.preamble_template.clone();
        config.attention_guard = Some(attention);
        let initial_thread = match self.options.initial_thread {
            Some(thread) => Some(thread),
            None => environment_thread()
                .map(|value| value.parse())
                .transpose()
                .map_err(|source| HarnessSessionError {
                    kind: HarnessSessionErrorKind::EnvironmentThread(source),
                })?,
        };
        self.queue
            .bind_live_thread(initial_thread.clone())
            .await
            .map_err(|source| HarnessSessionError {
                kind: HarnessSessionErrorKind::InitialBinding(source),
            })?;
        self.binding_tx.send_replace(initial_thread);
        let cancellation = CancellationToken::new();
        let worker_cancel = cancellation.clone();
        let worker = tokio::spawn(async move {
            if let Err(error) =
                run_delivery_worker(self.queue, config, self.binding_rx, worker_cancel).await
            {
                tracing::error!(error = %error, "Codex live delivery worker exited");
                process_shutdown.cancel();
            }
        });
        Ok(RunningCodexSession {
            cancellation,
            worker,
        })
    }
}

impl RunningCodexSession {
    pub(super) async fn shutdown(self) -> Result<(), HarnessSessionError> {
        self.cancellation.cancel();
        self.worker.await.map_err(|source| HarnessSessionError {
            kind: HarnessSessionErrorKind::Join(source),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{
        super::session::tests::{Guard, peer, receive, wait_for_worker},
        *,
    };
    use serde_json::json;
    use std::time::Duration;
    use tempfile::TempDir;
    use tokio::{net::UnixListener, sync::Notify, time::timeout};

    #[tokio::test]
    async fn harness_session_without_initial_thread_waits_for_mcp_binding() {
        let dir = TempDir::new().unwrap();
        let root = Utf8PathBuf::from_path_buf(dir.path().to_owned()).unwrap();
        let path = root.join("app.sock");
        let listener = UnixListener::bind(&path).unwrap();
        let session = CodexSession::prepare(
            &root,
            CodexSessionOptions::new(
                Some(path),
                None,
                crate::codex::LegacyDiscordScope::new(crate::core::ModuleInstanceId::new(
                    crate::core::ProviderId::new("discord").unwrap(),
                    crate::core::ModuleSlotId::new("primary").unwrap(),
                )),
            ),
        )
        .unwrap();
        let connection = session.connection();
        let running = session
            .start_with_thread_environment(
                &DeliveryConfig::default(),
                Arc::new(Guard),
                CancellationToken::new(),
                || None,
            )
            .await
            .unwrap();
        assert!(
            timeout(Duration::from_millis(50), listener.accept())
                .await
                .is_err()
        );
        let barrier = Arc::new(Notify::new());
        let (peer, mut received) = peer(listener, barrier.clone());
        wait_for_worker(&connection).await;
        connection
            .protocol()
            .call("bind_codex_thread", &json!({"thread_id":"late-thread"}))
            .await
            .unwrap()
            .unwrap();
        connection
            .deliver(&crate::harness::test_support::text("late binding delivery"))
            .await
            .unwrap();
        assert_eq!(receive(&mut received).await["method"], "initialize");
        barrier.notify_one();
        let delivered = receive(&mut received).await;
        assert_eq!(delivered["params"]["threadId"], "late-thread");
        assert!(delivered.to_string().contains("late binding delivery"));
        running.shutdown().await.unwrap();
        peer.abort();
    }

    #[tokio::test]
    async fn harness_session_rejects_environment_thread_before_connecting() {
        let dir = TempDir::new().unwrap();
        let root = Utf8PathBuf::from_path_buf(dir.path().to_owned()).unwrap();
        let path = root.join("app.sock");
        let listener = UnixListener::bind(&path).unwrap();
        let session = CodexSession::prepare(
            &root,
            CodexSessionOptions::new(
                Some(path),
                None,
                crate::codex::LegacyDiscordScope::new(crate::core::ModuleInstanceId::new(
                    crate::core::ProviderId::new("discord").unwrap(),
                    crate::core::ModuleSlotId::new("primary").unwrap(),
                )),
            ),
        )
        .unwrap();
        let error = match session
            .start_with_thread_environment(
                &DeliveryConfig::default(),
                Arc::new(Guard),
                CancellationToken::new(),
                || Some("\n".into()),
            )
            .await
        {
            Ok(_) => panic!("invalid environment thread must fail startup"),
            Err(error) => error,
        };
        assert_eq!(error.to_string(), "invalid CODEX_THREAD_ID");
        assert!(matches!(
            error.kind,
            HarnessSessionErrorKind::EnvironmentThread(
                crate::codex::CodexQueueError::InvalidThreadId
            )
        ));
        assert!(
            timeout(Duration::from_millis(50), listener.accept())
                .await
                .is_err()
        );
    }
}
