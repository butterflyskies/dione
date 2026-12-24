//! Legacy payload validation and projection over one shared durable owner.
use super::{
    AttentionInvalidation, AttentionInvalidationResult, CodexQueueError, CodexQueueErrorKind,
    CodexThreadId, ConsumerId, ConsumerRegistrationResult, DeliveryToken, HandoffResult,
    LeasedEvent, LegacyDiscordScope, QueueStatus,
    queue_codec::{CONSUMER_PREFIX, LegacyPayload, LegacyQueueCodec, LegacyReplayIdentity},
};
use crate::{
    delivery::{
        Admission, InboxError, InboxErrorKind, InboxEvent, ProviderEventKey, ResidentInbox,
    },
    durable::{
        self, DurableQueue, EndpointId, FirstBinding, QueueErrorKind, QueueOptions, ResidentHandle,
    },
    ingress_ledger::QueuedMessage,
};
use camino::Utf8Path;
use chrono::TimeDelta;
use futures_util::future::BoxFuture;
use serde_json::Value;
use std::{sync::Arc, time::Duration};
use tokio::sync::watch;

/// The legacy Codex facade; all mutable queue state belongs to the common owner.
#[derive(Clone)]
pub struct CodexEventQueue {
    scope: LegacyDiscordScope,
    inner: DurableQueue<LegacyPayload, LegacyReplayIdentity>,
}
/// Owner-issued capability for the prepared resident worker.
#[derive(Clone)]
pub(crate) struct CodexResidentHandle {
    inner: ResidentHandle<LegacyPayload, LegacyReplayIdentity>,
}
/// Owner-issued binding control; obtaining it does not register a consumer.
#[derive(Clone)]
pub(crate) struct CodexBindingController {
    inner: durable::BindingController<LegacyPayload, LegacyReplayIdentity>,
}
fn options() -> QueueOptions<LegacyReplayIdentity> {
    QueueOptions {
        file_name: "codex-inbox.json",
        lock_name: "codex-inbox.lock",
        consumer_prefix: CONSUMER_PREFIX,
        resident_label: "dione-live-app-server",
        replay_class: LegacyReplayIdentity::class,
        rolling_limit: 10_000,
        timed_limit: 10_000,
        timed_retention: TimeDelta::days(30),
    }
}
fn leased(value: durable::LeasedEvent<LegacyPayload>) -> LeasedEvent {
    let attention = value.payload.scheduling();
    LeasedEvent {
        event_id: value.event_id,
        delivery_token: value.delivery_token,
        lease_expires_at: value.lease_expires_at,
        consumer_id: value.consumer_id,
        event: value.payload.into_value(),
        attention,
    }
}
fn endpoint(value: CodexThreadId) -> Result<EndpointId, CodexQueueError> {
    EndpointId::new(value.as_str()).map_err(|error| {
        durable::QueueError::new("validate Codex endpoint", QueueErrorKind::Identity(error)).into()
    })
}
impl CodexEventQueue {
    /// Opens the legacy format synchronously. Async callers should use open.
    pub fn load(state_dir: &Utf8Path, scope: LegacyDiscordScope) -> Result<Self, CodexQueueError> {
        let inner = DurableQueue::load(
            state_dir,
            Arc::new(LegacyQueueCodec::new(scope.clone())),
            options(),
        )?;
        Ok(Self { scope, inner })
    }
    /// Opens and decodes the store outside async runtime workers.
    pub async fn open(
        state_dir: &Utf8Path,
        scope: LegacyDiscordScope,
    ) -> Result<Self, CodexQueueError> {
        let inner = DurableQueue::open(
            state_dir.to_owned(),
            Arc::new(LegacyQueueCodec::new(scope.clone())),
            options(),
        )
        .await?;
        Ok(Self { scope, inner })
    }
    pub(crate) fn binding_controller(&self) -> CodexBindingController {
        CodexBindingController {
            inner: self.inner.binding_controller(),
        }
    }
    pub(crate) fn legacy_scope(&self) -> &LegacyDiscordScope {
        &self.scope
    }
    /// Persists public work; false is a known duplicate, while an error may retain a commit.
    pub async fn enqueue(&self, value: Value) -> Result<bool, CodexQueueError> {
        let scope = self.scope.clone();
        let replay_key = LegacyReplayIdentity::from_payload(&value);
        self.inner
            .enqueue_with::<CodexQueueError>(replay_key, None, move || {
                let payload = LegacyPayload::new(value, &scope)?;
                let deferrable = payload.attention().is_some();
                Ok((payload, deferrable))
            })
            .await
    }
    #[cfg(test)]
    pub(crate) async fn enqueue_live(
        &self,
        value: Value,
        key: ProviderEventKey,
    ) -> Result<Admission, CodexQueueError> {
        self.enqueue_live_after(value, key, None).await
    }
    /// Like [`Self::enqueue_live`], holding the event from the thread until
    /// `deliver_after`.
    pub(crate) async fn enqueue_live_after(
        &self,
        value: Value,
        key: ProviderEventKey,
        deliver_after: Option<chrono::DateTime<chrono::Utc>>,
    ) -> Result<Admission, CodexQueueError> {
        let scope = self.scope.clone();
        self.inner
            .enqueue_resident_with::<CodexQueueError>(
                Some(LegacyReplayIdentity::Provider(key)),
                deliver_after,
                move || {
                    let payload = LegacyPayload::new(value, &scope)?;
                    let deferrable = payload.attention().is_some();
                    Ok((payload, deferrable))
                },
            )
            .await
    }
    /// Leases only work available to this public pull registration.
    pub async fn next_event(
        &self,
        consumer: &ConsumerId,
        wait: Duration,
        lease: Duration,
    ) -> Result<Option<LeasedEvent>, CodexQueueError> {
        self.inner
            .next_event(consumer, wait, lease)
            .await
            .map(|event| event.map(leased))
            .map_err(Into::into)
    }
    /// Acknowledges a public lease using its exact token.
    pub async fn acknowledge(
        &self,
        consumer: &ConsumerId,
        token: &DeliveryToken,
    ) -> Result<(), CodexQueueError> {
        self.inner
            .ack(consumer, token)
            .await
            .map(|_| ())
            .map_err(Into::into)
    }
    /// Registers a public pull consumer without granting resident authority.
    pub async fn register_consumer(
        &self,
        label: String,
        ttl: Duration,
        primary: bool,
        claim: bool,
    ) -> Result<ConsumerRegistrationResult, CodexQueueError> {
        self.inner
            .register_consumer(label, ttl, primary, claim)
            .await
            .map_err(Into::into)
    }
    pub(crate) async fn register_live_consumer(
        &self,
    ) -> Result<CodexResidentHandle, CodexQueueError> {
        Ok(CodexResidentHandle {
            inner: self.inner.register_resident().await?,
        })
    }
    /// The Discord messages in the queue, oldest first. An edit repeats its
    /// message with the newer text.
    pub(crate) async fn queued_messages(&self) -> Vec<QueuedMessage> {
        self.inner
            .read_entries(|payload, keys| {
                // Other platforms' events carry a provider key.
                let discord = !keys
                    .iter()
                    .any(|key| matches!(key, LegacyReplayIdentity::Provider(_)));
                discord.then(|| payload.discord_message()).flatten()
            })
            .await
    }
    /// Reads queue diagnostics without granting capabilities.
    pub async fn status(&self) -> QueueStatus {
        self.inner.status().await
    }
    /// Atomically transfers primary pull ownership and optionally its pending work.
    pub async fn handoff(
        &self,
        from: &ConsumerId,
        to: &ConsumerId,
        pending: bool,
    ) -> Result<HandoffResult, CodexQueueError> {
        self.inner
            .handoff(from, to, pending)
            .await
            .map_err(Into::into)
    }
    /// Claims an expired primary and returns the pending records reassigned.
    pub async fn claim_primary(
        &self,
        consumer: &ConsumerId,
        orphaned: bool,
    ) -> Result<usize, CodexQueueError> {
        self.inner
            .claim_primary(consumer, orphaned)
            .await
            .map_err(Into::into)
    }
    /// Invalidates already-validated managed records in the common transaction.
    pub async fn invalidate_attention(
        &self,
        selector: AttentionInvalidation<'_>,
    ) -> Result<AttentionInvalidationResult, CodexQueueError> {
        if let AttentionInvalidation::Source(source) = selector
            && (source.conversation().module() != self.scope.module()
                || source.conversation().local().as_numeric().is_none()
                || source.local().as_numeric().is_none())
        {
            return Ok(AttentionInvalidationResult {
                removed: 0,
                invalidated_leases: 0,
            });
        }
        match selector {
            AttentionInvalidation::Source(source) => {
                let source = source.clone();
                self.inner
                    .invalidate(move |payload| {
                        payload
                            .attention()
                            .is_some_and(|owned| owned.descriptor().source() == &source)
                    })
                    .await
                    .map_err(Into::into)
            }
            AttentionInvalidation::Record(record) => {
                let record = record.clone();
                self.inner
                    .invalidate(move |payload| {
                        payload
                            .attention()
                            .is_some_and(|owned| owned.descriptor().record() == &record)
                    })
                    .await
                    .map_err(Into::into)
            }
        }
    }
    pub(crate) async fn drain_owned(&self) {
        self.inner.drain_owned().await;
    }
    #[cfg(test)]
    pub(crate) fn test_set_now(&self, now: chrono::DateTime<chrono::Utc>) {
        self.inner.test_set_now(now)
    }
    #[cfg(test)]
    pub(crate) fn test_changed(&self) -> Arc<tokio::sync::Notify> {
        self.inner.test_changed()
    }
    #[cfg(test)]
    pub(crate) fn pause_owned_completion_for_test(
        &self,
        lose: bool,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Sender<()>,
    ) {
        self.inner.test_pause_owned_completion(lose)
    }
    #[cfg(test)]
    pub(crate) fn pause_binding_publish_for_test(
        &self,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Sender<()>,
    ) {
        self.inner.test_pause_binding_publish()
    }
    #[cfg(test)]
    pub(crate) async fn test_snapshot(
        &self,
    ) -> durable::QueueSnapshot<LegacyPayload, LegacyReplayIdentity> {
        self.inner.test_snapshot().await
    }
    #[cfg(test)]
    pub(crate) async fn test_mutate_snapshot(
        &self,
        mutate: impl FnOnce(&mut durable::QueueSnapshot<LegacyPayload, LegacyReplayIdentity>),
    ) {
        self.inner.test_mutate_snapshot(mutate).await;
    }
    #[cfg(test)]
    pub(crate) async fn test_set_persist_failure(&self, failure: Option<durable::PersistFailure>) {
        self.inner.test_set_persist_failure(failure).await;
    }
    #[cfg(test)]
    pub(crate) async fn test_state(
        &self,
    ) -> (
        durable::QueueSnapshot<LegacyPayload, LegacyReplayIdentity>,
        bool,
        usize,
    ) {
        self.inner.test_state().await
    }
    #[cfg(test)]
    pub(crate) async fn test_directory_sync_attempts(&self) -> usize {
        self.inner.test_directory_sync_attempts().await
    }
}
impl CodexResidentHandle {
    #[cfg(test)]
    pub(crate) fn consumer_id(&self) -> &ConsumerId {
        self.inner.consumer_id()
    }
    pub(crate) async fn next_event(
        &self,
        thread: &CodexThreadId,
        wait: Duration,
        lease: Duration,
    ) -> Result<Option<LeasedEvent>, CodexQueueError> {
        self.inner
            .next_event(&endpoint(thread.clone())?, wait, lease)
            .await
            .map(|event| event.map(leased))
            .map_err(Into::into)
    }
    pub(crate) async fn acknowledge(&self, token: &DeliveryToken) -> Result<(), CodexQueueError> {
        self.inner.ack(token).await.map(|_| ()).map_err(Into::into)
    }
    pub(crate) async fn defer_attention(
        &self,
        token: &DeliveryToken,
        delay: Duration,
    ) -> Result<(), CodexQueueError> {
        self.inner
            .defer(token, delay)
            .await
            .map(|_| ())
            .map_err(Into::into)
    }
    #[cfg(test)]
    pub(crate) async fn bind_live_thread(
        &self,
        thread: Option<CodexThreadId>,
    ) -> Result<(), CodexQueueError> {
        self.inner
            .bind(thread.map(endpoint).transpose()?)
            .await
            .map_err(Into::into)
    }
}

impl CodexBindingController {
    #[cfg(test)]
    pub(crate) async fn bind_live_thread(
        &self,
        thread: Option<CodexThreadId>,
    ) -> Result<(), CodexQueueError> {
        self.inner
            .bind(thread.map(endpoint).transpose()?)
            .await
            .map_err(Into::into)
    }
    pub(crate) async fn bind_live_thread_and_publish(
        &self,
        thread: Option<CodexThreadId>,
        binding: &watch::Sender<Option<EndpointId>>,
    ) -> Result<(), CodexQueueError> {
        self.inner
            .bind_and_publish(thread.map(endpoint).transpose()?, binding.clone())
            .await
            .map_err(Into::into)
    }
    /// Binds the thread this process was started for, unless one was bound since.
    pub(crate) async fn bind_startup_thread_and_publish(
        &self,
        thread: Option<CodexThreadId>,
        binding: &watch::Sender<Option<EndpointId>>,
    ) -> Result<(), CodexQueueError> {
        self.inner
            .bind_at_startup_and_publish(thread.map(endpoint).transpose()?, binding.clone())
            .await
            .map_err(Into::into)
    }
    /// Binds `thread` unless another thread is bound.
    pub(crate) async fn bind_first_live_thread_and_publish(
        &self,
        thread: CodexThreadId,
        binding: &watch::Sender<Option<EndpointId>>,
    ) -> Result<FirstBinding, CodexQueueError> {
        self.inner
            .bind_first_and_publish(endpoint(thread)?, binding.clone())
            .await
            .map_err(Into::into)
    }
}

/// Codex stores each resident event as its rendered channel notification, so
/// `codex-inbox.json` keeps the shape it had before the shared contract.
impl ResidentInbox for CodexEventQueue {
    fn admit(
        &self,
        event: InboxEvent,
        deliver_after: Option<chrono::DateTime<chrono::Utc>>,
    ) -> BoxFuture<'_, Result<Admission, InboxError>> {
        Box::pin(async move {
            let notification = crate::harness::frame::channel(event.content(), event.meta());
            admission(
                self.enqueue_live_after(notification, event.key().clone(), deliver_after)
                    .await,
            )
        })
    }
}

/// Classifies one Codex live admission, keeping the cause. A queue refusal
/// takes the shared classification, except one that may hold a commit; an
/// adapter refusal is storage.
pub(super) fn admission(
    result: Result<Admission, CodexQueueError>,
) -> Result<Admission, InboxError> {
    result.or_else(|error| {
        let kind = match &error.kind {
            CodexQueueErrorKind::Durable(queue) => match &queue.kind {
                QueueErrorKind::DurabilityUncertain(_) => {
                    return Ok(Admission::CommittedDurabilityUncertain(Box::new(error)));
                }
                QueueErrorKind::CompletionUnknown(_) => {
                    return Ok(Admission::CompletionUnknown(Box::new(error)));
                }
                kind => InboxErrorKind::from(kind),
            },
            CodexQueueErrorKind::LegacyAttention(_) | CodexQueueErrorKind::InvalidThreadId => {
                InboxErrorKind::Storage
            }
        };
        Err(InboxError::new(kind, error))
    })
}
