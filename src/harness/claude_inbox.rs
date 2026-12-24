//! Claude Code's durable resident inbox.
//!
//! Claude Code does not acknowledge `notifications/claude/channel`, so an
//! event counts as delivered once its stdout write succeeds.
use super::{
    LiveDelivery, ProtocolOutput,
    inbox_codec::{InboxCodec, RESIDENT_LEASE, resident_options},
    live_delivery::Retry,
    output::ProtocolOutputError,
    supervise_delivery,
};
use crate::{
    delivery::{
        Admission, InboxError, InboxErrorKind, InboxEvent, ProviderEventKey, ResidentInbox,
    },
    durable::{
        BindingController, DurableQueue, EndpointId, EventId, IdentityError, QueueError,
        QueueErrorKind, ResidentHandle,
    },
};
use camino::Utf8Path;
use futures_util::future::BoxFuture;
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use thiserror::Error;
use tokio::task::{JoinError, JoinHandle};
use tokio_util::sync::CancellationToken;

#[cfg(test)]
#[path = "claude_inbox_tests.rs"]
mod tests;

/// The one endpoint this host binds. Every Claude process on a state
/// directory inherits the same backlog.
const ENDPOINT: &str = "claude";
/// The queue caps a lease wait at 55 seconds.
const LEASE_WAIT: Duration = Duration::from_secs(55);
type Queue = DurableQueue<InboxEvent, ProviderEventKey>;

#[derive(Debug, Error)]
pub(crate) enum ClaudeInboxError {
    #[error("invalid Claude inbox endpoint")]
    Endpoint(#[source] IdentityError),
    #[error("Claude inbox storage failed")]
    Queue(#[from] QueueError),
    #[error("failed to write a Claude channel notification")]
    Output(#[source] ProtocolOutputError),
    #[error("Claude inbox delivery has stopped")]
    Stopped,
    #[error("Claude inbox delivery worker panicked")]
    Worker(#[source] JoinError),
}

/// Lifecycle signals that the MCP adapter sends to the delivery pump.
#[derive(Clone)]
pub(crate) struct ClaudeLink {
    initialized: CancellationToken,
    stopped: CancellationToken,
}
impl ClaudeLink {
    /// Claude Code sent `notifications/initialized`. Later calls do nothing.
    pub(crate) fn initialized(&self) {
        self.initialized.cancel();
    }
    /// The stdio connection closed. Delivery stops and admission refuses.
    pub(crate) fn disconnected(&self) {
        self.stopped.cancel();
    }
}

/// A store whose lifetime lock this process holds.
pub(crate) struct ClaudeInbox {
    queue: Queue,
    resident: ResidentHandle<InboxEvent, ProviderEventKey>,
    endpoint: EndpointId,
    link: ClaudeLink,
    live: LiveDelivery,
}
#[derive(Clone)]
pub(crate) struct ClaudeAdmission {
    queue: Queue,
    stopped: CancellationToken,
}
pub(crate) struct RunningClaudeInbox {
    queue: Queue,
    stopped: CancellationToken,
    pump: JoinHandle<Result<(), ClaudeInboxError>>,
}

impl ClaudeInbox {
    /// Takes the store lock and rebinds the fixed endpoint, which hands this
    /// process every event a dead one left behind and clears its leases.
    pub(crate) async fn open(directory: &Utf8Path) -> Result<Self, ClaudeInboxError> {
        let queue = Queue::open(
            directory.to_owned(),
            Arc::new(InboxCodec::new(|endpoint| endpoint == ENDPOINT)),
            resident_options(
                "claude-inbox.json",
                "claude-inbox.lock",
                "claude",
                "claude-stdio",
            ),
        )
        .await?;
        let endpoint = EndpointId::new(ENDPOINT).map_err(ClaudeInboxError::Endpoint)?;
        let resident = queue
            .binding_controller()
            .rebind_resident(endpoint.clone())
            .await?;
        Ok(Self {
            queue,
            resident,
            endpoint,
            link: ClaudeLink {
                initialized: CancellationToken::new(),
                stopped: CancellationToken::new(),
            },
            live: LiveDelivery::default(),
        })
    }
    pub(crate) fn admission(&self) -> ClaudeAdmission {
        ClaudeAdmission {
            queue: self.queue.clone(),
            stopped: self.link.stopped.clone(),
        }
    }
    pub(crate) fn link(&self) -> ClaudeLink {
        self.link.clone()
    }
    pub(crate) fn live_delivery(&self) -> LiveDelivery {
        self.live.clone()
    }
    /// Spawns the pump. It waits for `notifications/initialized`. A storage
    /// failure is retried and Claude is told; only a dead output stops the process.
    pub(crate) fn start(
        self,
        output: ProtocolOutput,
        process_shutdown: CancellationToken,
    ) -> RunningClaudeInbox {
        let stopped = self.link.stopped.clone();
        let queue = self.queue.clone();
        let pump = Pump {
            controller: self.queue.binding_controller(),
            resident: self.resident,
            endpoint: self.endpoint,
            output: output.clone(),
            live: self.live.clone(),
            failed: false,
            written: None,
        };
        let live = self.live;
        let initialized = self.link.initialized;
        let pump_stopped = stopped.clone();
        let pump_shutdown = process_shutdown.clone();
        let supervised = supervise_delivery(
            stopped.clone(),
            process_shutdown,
            live.clone(),
            async move {
                tokio::select! {
                    biased;
                    _ = pump_stopped.cancelled() => Ok(()),
                    _ = pump_shutdown.cancelled() => Ok(()),
                    result = pump.run(&initialized) => result,
                }
            },
        );
        let pump = tokio::spawn(async move {
            let result = supervised.await;
            if live.has_crashed()
                && let Some(notice) = live.notice()
            {
                let _ = output.write(&live_delivery_notice(&notice)).await;
            }
            result
        });
        RunningClaudeInbox {
            queue,
            stopped,
            pump,
        }
    }
}

impl RunningClaudeInbox {
    /// Stops the pump and drains accepted durable work, including on failure.
    /// Ingress must finish first; the stopped token is not an atomic admission seal.
    /// Canceling this future does not promise quiescence or release other queue owners.
    pub(crate) async fn shutdown(self) -> Result<(), ClaudeInboxError> {
        self.stopped.cancel();
        let result = self.pump.await.map_err(ClaudeInboxError::Worker);
        self.queue.drain_owned().await;
        result?
    }
}

impl ResidentInbox for ClaudeAdmission {
    fn admit(
        &self,
        event: InboxEvent,
        deliver_after: Option<chrono::DateTime<chrono::Utc>>,
    ) -> BoxFuture<'_, Result<Admission, InboxError>> {
        Box::pin(async move {
            if self.stopped.is_cancelled() {
                return Err(InboxError::new(
                    InboxErrorKind::Unavailable,
                    ClaudeInboxError::Stopped,
                ));
            }
            let key = event.key().clone();
            admission(
                self.queue
                    .enqueue_resident_with(Some(key), deliver_after, move || {
                        Ok::<_, QueueError>((event, false))
                    })
                    .await,
            )
        })
    }
}

fn admission(result: Result<Admission, QueueError>) -> Result<Admission, InboxError> {
    match result {
        Ok(outcome) => Ok(outcome),
        Err(error) if matches!(&error.kind, QueueErrorKind::DurabilityUncertain(_)) => {
            Ok(Admission::CommittedDurabilityUncertain(Box::new(error)))
        }
        Err(error) if matches!(&error.kind, QueueErrorKind::CompletionUnknown(_)) => {
            Ok(Admission::CompletionUnknown(Box::new(error)))
        }
        Err(error) => Err(InboxError::new(InboxErrorKind::from(&error.kind), error)),
    }
}

struct Pump {
    controller: BindingController<InboxEvent, ProviderEventKey>,
    resident: ResidentHandle<InboxEvent, ProviderEventKey>,
    endpoint: EndpointId,
    output: ProtocolOutput,
    live: LiveDelivery,
    /// Whether the last attempt failed, and may have left a lease behind.
    failed: bool,
    /// The last event Claude got. If saving that failed, the event comes
    /// again and must not be shown twice.
    written: Option<EventId>,
}
impl Pump {
    /// Holds at most one lease and settles it before taking the next, so
    /// Claude Code sees events in admission order.
    async fn run(mut self, initialized: &CancellationToken) -> Result<(), ClaudeInboxError> {
        initialized.cancelled().await;
        let mut retry = Retry::new(self.live.clone());
        // The caller drops this future to stop the pump.
        let never = CancellationToken::new();
        loop {
            match self.deliver_next().await {
                Ok(()) => {
                    self.failed = false;
                    // Only a whole attempt counts, so Claude doesn't hear of a
                    // recovery that fails again while saving.
                    if self.live.running() {
                        self.write(&live_delivery_notice("Dione's live delivery works again."))
                            .await?;
                    }
                }
                Err(error @ ClaudeInboxError::Output(_)) => return Err(error),
                Err(error) => {
                    if retry.failed(&error)
                        && let Some(notice) = self.live.notice()
                    {
                        self.write(&live_delivery_notice(&notice)).await?;
                    }
                    self.failed = true;
                    retry.wait(&never).await;
                }
            }
        }
    }
    async fn deliver_next(&mut self) -> Result<(), ClaudeInboxError> {
        // Rebinding hands back the event a failed attempt leased, so nothing
        // later overtakes it. A new process does the same.
        let wait = if self.failed {
            self.resident = self
                .controller
                .rebind_resident(self.endpoint.clone())
                .await?;
            // An empty inbox shows the recovery at once.
            Duration::ZERO
        } else {
            self.resident = self.controller.renew_resident().await?;
            self.live.running();
            LEASE_WAIT
        };
        let Some(event) = self
            .resident
            .next_event(&self.endpoint, wait, RESIDENT_LEASE)
            .await?
        else {
            return Ok(());
        };
        if self.written != Some(event.event_id) {
            self.write(&notification(&event.payload)).await?;
            self.written = Some(event.event_id);
        }
        self.resident
            .ack_checked(&self.endpoint, &event.delivery_token)
            .await?;
        Ok(())
    }
    async fn write(&self, frame: &Value) -> Result<(), ClaudeInboxError> {
        self.output
            .write(frame)
            .await
            .map_err(ClaudeInboxError::Output)
    }
}

fn live_delivery_notice(text: &str) -> Value {
    super::frame::claude_channel(text, [("type", json!("live_delivery"))])
}

fn notification(event: &InboxEvent) -> Value {
    super::frame::claude_channel(
        event.content(),
        event.meta().iter().map(|(key, value)| (key, json!(value))),
    )
}
