//! Claude Code's durable resident inbox.
//!
//! Claude Code does not acknowledge `notifications/claude/channel`, so an
//! event counts as delivered once its stdout write succeeds.
use super::{ProtocolOutput, inbox_codec::InboxCodec, output::ProtocolOutputError};
use crate::{
    delivery::{
        Admission, InboxError, InboxErrorKind, InboxEvent, MetaValue, ProviderEventKey,
        ResidentInbox,
    },
    durable::{
        AdmissionOutcome, BindingController, DurableQueue, EndpointId, IdentityError, LeasedEvent,
        QueueError, QueueErrorKind, QueueOptions, ReplayClass, ResidentHandle,
    },
};
use camino::Utf8Path;
use futures_util::future::BoxFuture;
use serde_json::{Map, Value, json};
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
const LEASE_DURATION: Duration = Duration::from_secs(120);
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
            QueueOptions {
                file_name: "claude-inbox.json",
                lock_name: "claude-inbox.lock",
                consumer_prefix: "claude",
                resident_label: "claude-stdio",
                replay_class: |_| ReplayClass::Timed,
                rolling_limit: 0,
                timed_limit: 8192,
                timed_retention: chrono::Duration::days(7),
            },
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
    /// Spawns the pump. It waits for `notifications/initialized`, and a failure
    /// stops the process so the next one can replay what is left.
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
            output,
        };
        let initialized = self.link.initialized;
        let pump_stopped = stopped.clone();
        let pump = tokio::spawn(async move {
            let result = tokio::select! {
                biased;
                _ = pump_stopped.cancelled() => Ok(()),
                _ = process_shutdown.cancelled() => Ok(()),
                result = pump.run(&initialized) => result,
            };
            pump_stopped.cancel();
            if result.is_err() {
                process_shutdown.cancel();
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

fn admission(result: Result<AdmissionOutcome, QueueError>) -> Result<Admission, InboxError> {
    match result {
        Ok(outcome) => Ok(outcome.into()),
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
}
impl Pump {
    /// Holds at most one lease and settles it before taking the next, so
    /// Claude Code sees events in admission order.
    async fn run(mut self, initialized: &CancellationToken) -> Result<(), ClaudeInboxError> {
        initialized.cancelled().await;
        loop {
            let Some(event) = self.next().await? else {
                continue;
            };
            self.output
                .write(&notification(&event.payload))
                .await
                .map_err(ClaudeInboxError::Output)?;
            self.resident
                .ack_checked(&self.endpoint, &event.delivery_token)
                .await?;
        }
    }
    async fn next(&mut self) -> Result<Option<LeasedEvent<InboxEvent>>, QueueError> {
        self.resident = self.controller.renew_resident().await?;
        self.resident
            .next_event(&self.endpoint, LEASE_WAIT, LEASE_DURATION)
            .await
    }
}

/// Claude Code accepts only string channel attributes.
fn notification(event: &InboxEvent) -> Value {
    let meta: Map<String, Value> = event
        .meta()
        .iter()
        .map(|(key, value)| {
            let value = match value {
                MetaValue::Text(value) => value.clone(),
                MetaValue::Flag(value) => value.to_string(),
            };
            (key.to_owned(), Value::String(value))
        })
        .collect();
    json!({
        "jsonrpc": "2.0",
        "method": "notifications/claude/channel",
        "params": { "content": event.content(), "meta": meta },
    })
}
