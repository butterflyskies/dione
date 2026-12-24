//! Accepted operations retain the owner until blocking persistence finishes.
use super::{
    ConsumerId, ConsumerRegistrationResult, DeliveryToken, EndpointId, HandoffResult, LeasedEvent,
    QueueCodec, QueueError, QueueErrorKind, QueueOptions, QueueStatus, RemovalResult,
    engine::{self, Access, AdmissionRoute, RegistrationRequest},
    state::{ConsumerKind, FirstBinding},
    store::DurableStore,
};
#[cfg(test)]
use super::{QueueSnapshot, store::PersistFailure};
use crate::{delivery::Admission as PlatformAdmission, owned_lane::OwnedLane};
use camino::{Utf8Path, Utf8PathBuf};
use chrono::{DateTime, Utc};
#[cfg(test)]
use std::sync::Mutex as StdMutex;
use std::{hash::Hash, sync::Arc, time::Duration};
#[cfg(test)]
use tokio::sync::oneshot;
use tokio::{
    sync::{Notify, watch},
    task::{JoinError, spawn_blocking},
    time::{Instant, timeout},
};

/// One fresh payload has at most one replay identity.
#[derive(Debug, Clone)]
pub struct Admission<P, K> {
    /// Adapter-validated immutable payload.
    pub payload: P,
    /// Exact optional identity used for replay suppression.
    pub replay_key: Option<K>,
    /// Whether the owner permits deferring this payload.
    pub deferrable: bool,
    /// The earliest time a consumer may lease the payload, for a delay the
    /// owner applies after admission. `None` makes it available at once.
    pub deliver_after: Option<DateTime<Utc>>,
}
#[cfg(test)]
struct CompletionGate {
    reached: oneshot::Sender<()>,
    release: oneshot::Receiver<()>,
    lose_response: bool,
}
#[cfg(test)]
struct BindingGate {
    reached: oneshot::Sender<()>,
    release: oneshot::Receiver<()>,
}
/// One generic queue owner serializes durable transitions and accepted operations.
pub struct DurableQueue<P, K> {
    store: OwnedLane<DurableStore<P, K>>,
    changed: Arc<Notify>,
    #[cfg(test)]
    completion_gate: Arc<StdMutex<Option<CompletionGate>>>,
    #[cfg(test)]
    binding_gate: Arc<StdMutex<Option<BindingGate>>>,
    #[cfg(test)]
    clock: Arc<StdMutex<Option<DateTime<Utc>>>>,
}
impl<P, K> Clone for DurableQueue<P, K> {
    fn clone(&self) -> Self {
        Self {
            store: self.store.clone(),
            changed: Arc::clone(&self.changed),
            #[cfg(test)]
            completion_gate: Arc::clone(&self.completion_gate),
            #[cfg(test)]
            binding_gate: Arc::clone(&self.binding_gate),
            #[cfg(test)]
            clock: Arc::clone(&self.clock),
        }
    }
}
/// Owner-issued authority for resident consumption; a consumer identifier cannot construct it.
pub struct ResidentHandle<P, K> {
    queue: DurableQueue<P, K>,
    consumer: ConsumerId,
}
impl<P, K> Clone for ResidentHandle<P, K> {
    fn clone(&self) -> Self {
        Self {
            queue: self.queue.clone(),
            consumer: self.consumer.clone(),
        }
    }
}
/// Owner-issued binding authority, independent of any consumer registration.
pub(crate) struct BindingController<P, K> {
    queue: DurableQueue<P, K>,
}
impl<P, K> Clone for BindingController<P, K> {
    fn clone(&self) -> Self {
        Self {
            queue: self.queue.clone(),
        }
    }
}
fn completion_error(source: JoinError) -> QueueError {
    QueueError::new(
        "await owned durable operation",
        QueueErrorKind::CompletionUnknown(source),
    )
}
fn wakes_commit<T>(result: &Result<T, QueueError>) -> bool {
    result.is_ok()
        || matches!(
            result,
            Err(QueueError {
                kind: QueueErrorKind::DurabilityUncertain(_),
                ..
            })
        )
}
/// Tells the delivery worker which endpoint the store retains, if that changed.
fn publish_endpoint(retained: Option<&EndpointId>, sender: &watch::Sender<Option<EndpointId>>) {
    sender.send_if_modified(|published| {
        if published.as_ref() == retained {
            return false;
        }
        *published = retained.cloned();
        true
    });
}
/// An enqueue wakes consumers when it made an event visible: a new insert, or
/// one whose directory sync failed. A duplicate inserts nothing.
fn enqueue_wakes(result: &Result<bool, QueueError>) -> bool {
    matches!(
        result,
        Ok(true)
            | Err(QueueError {
                kind: QueueErrorKind::DurabilityUncertain(_),
                ..
            })
    )
}
impl<P: Clone + Send + 'static, K: Clone + Eq + Hash + Send + 'static> DurableQueue<P, K> {
    /// Opens synchronously for compatibility callers outside an async executor.
    pub fn load(
        directory: &Utf8Path,
        codec: Arc<dyn QueueCodec<Payload = P, Key = K>>,
        options: QueueOptions<K>,
    ) -> Result<Self, QueueError> {
        let store = DurableStore::load(directory, codec, options)?;
        Ok(Self {
            store: OwnedLane::new(store),
            changed: Arc::new(Notify::new()),
            #[cfg(test)]
            completion_gate: Arc::new(StdMutex::new(None)),
            #[cfg(test)]
            binding_gate: Arc::new(StdMutex::new(None)),
            #[cfg(test)]
            clock: Arc::new(StdMutex::new(None)),
        })
    }
    /// Opens the store without blocking an async executor worker.
    pub async fn open(
        directory: Utf8PathBuf,
        codec: Arc<dyn QueueCodec<Payload = P, Key = K>>,
        options: QueueOptions<K>,
    ) -> Result<Self, QueueError> {
        spawn_blocking(move || Self::load(&directory, codec, options))
            .await
            .map_err(completion_error)?
    }
    async fn run_owned<R: Send + 'static>(
        &self,
        operation: impl FnOnce(&mut DurableStore<P, K>) -> R + Send + 'static,
        wakes: impl FnOnce(&R) -> bool + Send + 'static,
    ) -> Result<R, JoinError> {
        let changed = Arc::clone(&self.changed);
        #[cfg(test)]
        let completion_gate = Arc::clone(&self.completion_gate);
        self.store
            .run(move |store| {
                #[cfg(test)]
                let gate = completion_gate
                    .lock()
                    .unwrap_or_else(|poison| poison.into_inner())
                    .take();
                let result = operation(store);
                if wakes(&result) {
                    changed.notify_waiters();
                }
                #[cfg(test)]
                if let Some(gate) = gate {
                    let _ = gate.reached.send(());
                    let _ = gate.release.blocking_recv();
                    assert!(
                        !gate.lose_response,
                        "injected owned-operation response loss"
                    );
                }
                result
            })
            .await
    }
    fn now(&self) -> DateTime<Utc> {
        #[cfg(test)]
        if let Some(now) = *self
            .clock
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
        {
            return now;
        }
        Utc::now()
    }
    /// Waits until previously accepted operations release ownership.
    pub async fn drain_owned(&self) {
        self.store.drain().await;
    }
    #[cfg(test)]
    /// Inserts a prevalidated test payload through the production preparation path.
    pub async fn enqueue(&self, admission: Admission<P, K>) -> Result<bool, QueueError> {
        self.enqueue_with(admission.replay_key, admission.deliver_after, move || {
            Ok((admission.payload, admission.deferrable))
        })
        .await
    }
    /// Admits public work; false is a known duplicate, while an error may retain a commit.
    pub(crate) async fn enqueue_with<E: From<QueueError> + Send + 'static>(
        &self,
        replay_key: Option<K>,
        deliver_after: Option<DateTime<Utc>>,
        prepare: impl FnOnce() -> Result<(P, bool), E> + Send + 'static,
    ) -> Result<bool, E> {
        self.admit(AdmissionRoute::Public, replay_key, deliver_after, prepare)
            .await?
            .map_err(E::from)
    }
    #[cfg(test)]
    /// Admits a prevalidated test payload through the production resident path.
    pub(crate) async fn enqueue_resident(
        &self,
        admission: Admission<P, K>,
    ) -> Result<PlatformAdmission, QueueError> {
        self.enqueue_resident_with(admission.replay_key, admission.deliver_after, move || {
            Ok((admission.payload, admission.deferrable))
        })
        .await
    }
    /// Admits work only a bound resident may lease, reporting each outcome as a fact.
    pub(crate) async fn enqueue_resident_with<E: From<QueueError> + Send + 'static>(
        &self,
        replay_key: Option<K>,
        deliver_after: Option<DateTime<Utc>>,
        prepare: impl FnOnce() -> Result<(P, bool), E> + Send + 'static,
    ) -> Result<PlatformAdmission, E> {
        Ok(
            match self
                .admit(AdmissionRoute::Resident, replay_key, deliver_after, prepare)
                .await?
            {
                Ok(true) => PlatformAdmission::Committed,
                Ok(false) => PlatformAdmission::Duplicate,
                Err(QueueError {
                    kind: QueueErrorKind::CompletionUnknown(lost),
                    ..
                }) => PlatformAdmission::CompletionUnknown(Box::new(lost)),
                Err(uncertain) => {
                    PlatformAdmission::CommittedDurabilityUncertain(Box::new(uncertain))
                }
            },
        )
    }
    /// Runs the prior durability barrier, then suppresses a known replay before
    /// adapter validation. The stored payload is not leased before `deliver_after`.
    /// `Ok(Err)` holds a commit that may be visible: an uncertain sync or a lost answer.
    async fn admit<E: From<QueueError> + Send + 'static>(
        &self,
        route: AdmissionRoute,
        replay_key: Option<K>,
        deliver_after: Option<DateTime<Utc>>,
        prepare: impl FnOnce() -> Result<(P, bool), E> + Send + 'static,
    ) -> Result<Result<bool, QueueError>, E> {
        let queue = self.clone();
        self.run_owned(
            move |store| {
                store.sync_prior().map_err(E::from)?;
                let now = queue.now();
                if replay_key
                    .as_ref()
                    .is_some_and(|key| engine::duplicate(&store.state, &store.options, key, now))
                {
                    return Ok(Ok(false));
                }
                let (payload, deferrable) = prepare()?;
                let admission = Admission {
                    payload,
                    replay_key,
                    deferrable,
                    deliver_after,
                };
                match store.transaction(move |state, options| {
                    engine::enqueue(state, options, admission, route, now)
                }) {
                    Err(cause) if !matches!(cause.kind, QueueErrorKind::DurabilityUncertain(_)) => {
                        Err(E::from(cause))
                    }
                    outcome => Ok(outcome),
                }
            },
            |result| matches!(result, Ok(outcome) if enqueue_wakes(outcome)),
        )
        .await
        .unwrap_or_else(|lost| Ok(Err(completion_error(lost))))
    }
    /// Leases one public event for an active pull consumer.
    pub async fn next_event(
        &self,
        consumer: &ConsumerId,
        wait: Duration,
        lease: Duration,
    ) -> Result<Option<LeasedEvent<P>>, QueueError> {
        self.next_matching(consumer.clone(), None, wait, lease)
            .await
    }
    async fn next_matching(
        &self,
        consumer: ConsumerId,
        endpoint: Option<EndpointId>,
        wait: Duration,
        lease: Duration,
    ) -> Result<Option<LeasedEvent<P>>, QueueError> {
        let deadline = Instant::now() + wait.min(Duration::from_secs(55));
        loop {
            let notification = self.changed.notified();
            tokio::pin!(notification);
            notification.as_mut().enable();
            let consumer = consumer.clone();
            let endpoint = endpoint.clone();
            let queue = self.clone();
            let poll = self
                .run_owned(
                    move |store| {
                        let mut retained = None;
                        let result = store.transaction(|state, _| {
                            let access = if endpoint.is_some() {
                                Access::Resident(&consumer)
                            } else {
                                Access::Pull(&consumer)
                            };
                            let poll = engine::lease(
                                state,
                                access,
                                endpoint.as_ref(),
                                queue.now(),
                                lease,
                            )?;
                            retained = Some(poll.clone());
                            Ok(poll)
                        });
                        match result {
                            Err(QueueError {
                                kind: QueueErrorKind::DurabilityUncertain(_),
                                ..
                            }) if retained.is_some() => retained.ok_or_else(|| {
                                QueueError::new(
                                    "lease retained event",
                                    QueueErrorKind::UnknownDeliveryToken,
                                )
                            }),
                            other => other,
                        }
                    },
                    |_| false,
                )
                .await
                .map_err(completion_error)??;
            if poll.event.is_some() {
                return Ok(poll.event);
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Ok(None);
            }
            let delay = poll
                .deferred_for
                .map_or(remaining, |deferred| deferred.min(remaining));
            let _ = timeout(delay, notification).await;
        }
    }
    /// Acknowledges an owned public lease and retains its replay receipt.
    pub async fn ack(
        &self,
        consumer: &ConsumerId,
        token: &DeliveryToken,
    ) -> Result<bool, QueueError> {
        let consumer = consumer.clone();
        let token = token.clone();
        let queue = self.clone();
        self.run_owned(
            move |store| {
                store.transaction(|state, options| {
                    engine::ack(state, options, Access::Pull(&consumer), &token, queue.now())
                })
            },
            Result::is_ok,
        )
        .await
        .map_err(completion_error)?
    }
    /// Removes each matching immutable payload once in a single transaction.
    pub async fn invalidate(
        &self,
        predicate: impl Fn(&P) -> bool + Send + 'static,
    ) -> Result<RemovalResult, QueueError> {
        self.run_owned(
            move |store| store.transaction(|state, _| Ok(engine::invalidate(state, predicate))),
            Result::is_ok,
        )
        .await
        .map_err(completion_error)?
    }
    /// Reads the queued entries in order, leasing and changing none.
    pub(crate) async fn read_entries<T>(
        &self,
        mut read: impl FnMut(&P, &[K]) -> Option<T>,
    ) -> Vec<T> {
        let store = self.store.lock().await;
        store
            .state
            .entries
            .iter()
            .filter_map(|entry| read(&entry.payload, &entry.replay_keys))
            .collect()
    }
    /// Reads current queue and registration diagnostics.
    pub async fn status(&self) -> QueueStatus {
        let store = self.store.lock().await;
        engine::status(&store.state, self.now())
    }
    /// Registers a pull consumer with optional primary ownership and unassigned work.
    pub async fn register_consumer(
        &self,
        label: String,
        ttl: Duration,
        make_primary: bool,
        claim_unassigned: bool,
    ) -> Result<ConsumerRegistrationResult, QueueError> {
        let queue = self.clone();
        self.run_owned(
            move |store| {
                store.transaction(|state, options| {
                    engine::register(
                        state,
                        options,
                        RegistrationRequest {
                            label,
                            ttl,
                            make_primary,
                            claim_unassigned,
                            kind: ConsumerKind::Pull,
                        },
                        queue.now(),
                    )
                })
            },
            Result::is_ok,
        )
        .await
        .map_err(completion_error)?
    }
    /// Transfers primary pull ownership and optionally moves pending public records.
    pub async fn handoff(
        &self,
        from: &ConsumerId,
        to: &ConsumerId,
        move_pending: bool,
    ) -> Result<HandoffResult, QueueError> {
        let from = from.clone();
        let to = to.clone();
        let queue = self.clone();
        self.run_owned(
            move |store| {
                store.transaction(|state, _| {
                    engine::handoff(state, &from, &to, move_pending, queue.now())
                })
            },
            Result::is_ok,
        )
        .await
        .map_err(completion_error)?
    }
    /// Claims vacant primary ownership and optionally reassigns orphaned public records.
    pub async fn claim_primary(
        &self,
        consumer: &ConsumerId,
        claim_orphaned: bool,
    ) -> Result<usize, QueueError> {
        let consumer = consumer.clone();
        let queue = self.clone();
        self.run_owned(
            move |store| {
                store.transaction(|state, _| {
                    engine::claim(state, &consumer, claim_orphaned, queue.now())
                })
            },
            Result::is_ok,
        )
        .await
        .map_err(completion_error)?
    }
    /// Creates binding authority without claiming a consumer or changing stored state.
    pub(crate) fn binding_controller(&self) -> BindingController<P, K> {
        BindingController {
            queue: self.clone(),
        }
    }
    /// Creates resident authority for the prepared in-process session owner.
    pub(crate) async fn register_resident(&self) -> Result<ResidentHandle<P, K>, QueueError> {
        let queue = self.clone();
        let registration = self
            .run_owned(
                move |store| {
                    store.transaction(|state, options| {
                        engine::register(
                            state,
                            options,
                            RegistrationRequest {
                                label: options.resident_label.to_owned(),
                                ttl: Duration::from_secs(86_400),
                                make_primary: true,
                                claim_unassigned: false,
                                kind: ConsumerKind::Resident,
                            },
                            queue.now(),
                        )
                    })
                },
                Result::is_ok,
            )
            .await
            .map_err(completion_error)??;
        Ok(ResidentHandle {
            queue: self.clone(),
            consumer: registration.consumer_id,
        })
    }
    #[cfg(test)]
    pub(crate) fn test_pause_owned_completion(
        &self,
        lose_response: bool,
    ) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (reached_tx, reached_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        *self
            .completion_gate
            .lock()
            .unwrap_or_else(|poison| poison.into_inner()) = Some(CompletionGate {
            reached: reached_tx,
            release: release_rx,
            lose_response,
        });
        (reached_rx, release_tx)
    }
    #[cfg(test)]
    pub(crate) fn test_pause_binding_publish(
        &self,
    ) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (reached_tx, reached_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        *self
            .binding_gate
            .lock()
            .unwrap_or_else(|poison| poison.into_inner()) = Some(BindingGate {
            reached: reached_tx,
            release: release_rx,
        });
        (reached_rx, release_tx)
    }
    #[cfg(test)]
    pub(crate) async fn test_set_persist_failure(&self, failure: Option<PersistFailure>) {
        self.store.lock().await.directory.failure = failure;
    }
    #[cfg(test)]
    pub(crate) async fn test_directory_sync_attempts(&self) -> usize {
        self.store.lock().await.directory.sync_attempts
    }
    #[cfg(test)]
    pub(crate) async fn test_snapshot(&self) -> QueueSnapshot<P, K> {
        self.store.lock().await.state.clone()
    }
    #[cfg(test)]
    pub(crate) async fn test_mutate_snapshot(&self, mutate: impl FnOnce(&mut QueueSnapshot<P, K>)) {
        mutate(&mut self.store.lock().await.state);
    }
    #[cfg(test)]
    pub(crate) fn test_changed(&self) -> Arc<Notify> {
        Arc::clone(&self.changed)
    }
    #[cfg(test)]
    pub(crate) async fn test_state(&self) -> (QueueSnapshot<P, K>, bool, usize) {
        self.store.lock().await.test_state()
    }
    #[cfg(test)]
    pub(crate) fn test_set_now(&self, now: DateTime<Utc>) {
        *self
            .clock
            .lock()
            .unwrap_or_else(|poison| poison.into_inner()) = Some(now);
    }
}
impl<P: Clone + Send + 'static, K: Clone + Eq + Hash + Send + 'static> ResidentHandle<P, K> {
    /// Registration identity for diagnostics; this identity alone grants no authority.
    #[cfg(test)]
    pub fn consumer_id(&self) -> &ConsumerId {
        &self.consumer
    }
    /// Leases only a record for the caller's captured endpoint.
    pub async fn next_event(
        &self,
        endpoint: &EndpointId,
        wait: Duration,
        lease: Duration,
    ) -> Result<Option<LeasedEvent<P>>, QueueError> {
        self.queue
            .next_matching(self.consumer.clone(), Some(endpoint.clone()), wait, lease)
            .await
    }
    /// Settles only an unexpired resident lease for the exact captured endpoint.
    pub(crate) async fn ack_checked(
        &self,
        endpoint: &EndpointId,
        token: &DeliveryToken,
    ) -> Result<bool, QueueError> {
        let consumer = self.consumer.clone();
        let endpoint = endpoint.clone();
        let token = token.clone();
        let queue = self.queue.clone();
        self.queue
            .run_owned(
                move |store| {
                    store.transaction(|state, options| {
                        engine::ack_checked(
                            state,
                            options,
                            &consumer,
                            &endpoint,
                            &token,
                            queue.now(),
                        )
                    })
                },
                wakes_commit,
            )
            .await
            .map_err(completion_error)?
    }
    /// Acknowledges a resident-owned lease.
    pub async fn ack(&self, token: &DeliveryToken) -> Result<bool, QueueError> {
        let consumer = self.consumer.clone();
        let token = token.clone();
        let queue = self.queue.clone();
        self.queue
            .run_owned(
                move |store| {
                    store.transaction(|state, options| {
                        engine::ack(
                            state,
                            options,
                            Access::Resident(&consumer),
                            &token,
                            queue.now(),
                        )
                    })
                },
                Result::is_ok,
            )
            .await
            .map_err(completion_error)?
    }
    /// Releases an eligible resident lease until the bounded deferral expires.
    pub async fn defer(&self, token: &DeliveryToken, delay: Duration) -> Result<bool, QueueError> {
        let consumer = self.consumer.clone();
        let token = token.clone();
        let queue = self.queue.clone();
        self.queue
            .run_owned(
                move |store| {
                    store.transaction(|state, _| {
                        engine::defer(state, &consumer, &token, queue.now(), delay)
                    })
                },
                Result::is_ok,
            )
            .await
            .map_err(completion_error)?
    }
    #[cfg(test)]
    /// Changes the exact endpoint retained for future resident admissions.
    pub async fn bind(&self, endpoint: Option<EndpointId>) -> Result<(), QueueError> {
        self.queue.binding_controller().bind(endpoint).await
    }
    #[cfg(test)]
    /// Publishes retained binding through the same accepted operation owner.
    pub async fn bind_and_publish(
        &self,
        endpoint: Option<EndpointId>,
        sender: watch::Sender<Option<EndpointId>>,
    ) -> Result<(), QueueError> {
        self.queue
            .binding_controller()
            .bind_and_publish(endpoint, sender)
            .await
    }
}
impl<P: Clone + Send + 'static, K: Clone + Eq + Hash + Send + 'static> BindingController<P, K> {
    /// Renews authority and recovers orphaned private work for the retained endpoint.
    pub(crate) async fn renew_resident(&self) -> Result<ResidentHandle<P, K>, QueueError> {
        self.transition_resident(None).await
    }

    /// Atomically renews authority, binds future work, and revokes this endpoint's leases.
    pub(crate) async fn rebind_resident(
        &self,
        endpoint: EndpointId,
    ) -> Result<ResidentHandle<P, K>, QueueError> {
        self.transition_resident(Some(endpoint)).await
    }

    async fn transition_resident(
        &self,
        endpoint: Option<EndpointId>,
    ) -> Result<ResidentHandle<P, K>, QueueError> {
        let queue = self.queue.clone();
        let registration = self
            .queue
            .run_owned(
                move |store| {
                    store.transaction(|state, options| match endpoint {
                        Some(endpoint) => {
                            engine::rebind_resident(state, options, endpoint, queue.now())
                        }
                        None => {
                            let endpoint = state.endpoint.clone();
                            engine::renew_resident(state, options, endpoint.as_ref(), queue.now())
                        }
                    })
                },
                wakes_commit,
            )
            .await
            .map_err(completion_error)??;
        Ok(ResidentHandle {
            queue: self.queue.clone(),
            consumer: registration.consumer_id,
        })
    }

    #[cfg(test)]
    /// Changes the exact endpoint retained for future resident admissions.
    pub async fn bind(&self, endpoint: Option<EndpointId>) -> Result<(), QueueError> {
        self.queue
            .run_owned(
                move |store| {
                    store.transaction(|state, _| {
                        state.endpoint = endpoint;
                        Ok(())
                    })
                },
                Result::is_ok,
            )
            .await
            .map_err(completion_error)?
    }
    /// Publishes the retained endpoint before accepted ownership is released.
    pub async fn bind_and_publish(
        &self,
        endpoint: Option<EndpointId>,
        sender: watch::Sender<Option<EndpointId>>,
    ) -> Result<(), QueueError> {
        self.bind_where(endpoint, sender, false).await
    }
    /// Binds what this process was started with, unless something was bound
    /// meanwhile, even the endpoint the store already named.
    pub(crate) async fn bind_at_startup_and_publish(
        &self,
        endpoint: Option<EndpointId>,
        sender: watch::Sender<Option<EndpointId>>,
    ) -> Result<(), QueueError> {
        self.bind_where(endpoint, sender, true).await
    }
    /// The check that a startup bind needs and the change are one owned operation.
    async fn bind_where(
        &self,
        endpoint: Option<EndpointId>,
        sender: watch::Sender<Option<EndpointId>>,
        startup: bool,
    ) -> Result<(), QueueError> {
        #[cfg(test)]
        let gate = self
            .queue
            .binding_gate
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .take();
        self.queue
            .run_owned(
                move |store| {
                    if startup {
                        if store.bound {
                            return Ok(());
                        }
                        store.startup = endpoint.clone();
                        // Set before the save, so that a failed one leaves it in
                        // memory: what arrives meanwhile isn't an earlier
                        // process's.
                        store.state.endpoint = endpoint.clone();
                    }
                    let result = store.bind(endpoint);
                    #[cfg(test)]
                    if let Some(gate) = gate {
                        let _ = gate.reached.send(());
                        let _ = gate.release.blocking_recv();
                    }
                    publish_endpoint(store.state.endpoint.as_ref(), &sender);
                    result
                },
                wakes_commit,
            )
            .await
            .map_err(completion_error)?
    }
    /// Like [`Self::bind_and_publish`], but never replaces another endpoint that
    /// this process has bound or was started for. One that only an earlier
    /// process bound doesn't count.
    /// The check and the change are one owned operation.
    pub(crate) async fn bind_first_and_publish(
        &self,
        endpoint: EndpointId,
        sender: watch::Sender<Option<EndpointId>>,
    ) -> Result<FirstBinding, QueueError> {
        self.queue
            .run_owned(
                move |store| {
                    let current = if store.bound {
                        &store.state.endpoint
                    } else {
                        &store.startup
                    };
                    let found = match current {
                        Some(current) if *current != endpoint => return Ok(FirstBinding::Taken),
                        Some(_) => FirstBinding::Current,
                        None => FirstBinding::Bound {
                            unbound: engine::unbound(&store.state),
                        },
                    };
                    let result = store.bind(Some(endpoint)).map(|()| found);
                    publish_endpoint(store.state.endpoint.as_ref(), &sender);
                    result
                },
                wakes_commit,
            )
            .await
            .map_err(completion_error)?
    }
}
