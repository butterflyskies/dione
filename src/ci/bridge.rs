//! Owned operations serialize each observation/admission. A hint batch may interleave
//! after an error releases the registry; every continuation rechecks pending state.
use super::{
    api::{JobSource, SourceError, SourceErrorKind},
    model::{CiScope, Decision, RunId, Selection, SourceLabel, WaitId, decide},
    store::{Store, StoreError, WaitState},
};
use crate::delivery::{
    Admission, Inbox, InboxError, InboxEvent, InboxEventError, InboxMeta, ProviderEventKey,
};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex as AdmissionMutex};
use thiserror::Error;
use tokio::{
    sync::{Mutex, Semaphore},
    time::{Duration, Instant, timeout_at},
};
use tokio_util::task::TaskTracker;

pub(super) enum Command {
    Register(WaitId, Selection),
    Withdraw(WaitId),
    Hint(RunId),
}
#[cfg(test)]
struct ErrorPause {
    entered: tokio::sync::Notify,
    resume: tokio::sync::Semaphore,
}
pub(super) struct Bridge {
    pub(super) source: Arc<dyn JobSource>,
    label: SourceLabel,
    accepting: AdmissionMutex<bool>,
    pub(super) inbox: Inbox,
    pub(super) scope: CiScope,
    pub(super) store: Arc<Mutex<Store>>,
    tasks: TaskTracker,
    pub(super) slots: Arc<Semaphore>,
    #[cfg(test)]
    error_pause: AdmissionMutex<Option<Arc<ErrorPause>>>,
}
impl Bridge {
    pub(super) fn new(
        source: Arc<dyn JobSource>,
        inbox: Inbox,
        scope: CiScope,
        label: SourceLabel,
        store: Store,
    ) -> Self {
        Self {
            source,
            inbox,
            scope,
            label,
            store: Arc::new(Mutex::new(store)),
            tasks: TaskTracker::new(),
            slots: Arc::new(Semaphore::new(8)),
            accepting: AdmissionMutex::new(true),
            #[cfg(test)]
            error_pause: AdmissionMutex::new(None),
        }
    }
    pub(super) fn stop_admission(&self) {
        let mut accepting = match self.accepting.lock() {
            Ok(guard) => guard,
            Err(poison) => poison.into_inner(),
        };
        *accepting = false;
        self.tasks.close();
    }

    pub(super) async fn execute(self: &Arc<Self>, command: Command) -> Result<Value, CiError> {
        let task = {
            let accepting = self.accepting.lock().map_err(|_| CiErrorKind::Stopped)?;
            if !*accepting {
                return Err(CiError {
                    kind: CiErrorKind::Stopped,
                });
            }
            let slot = self
                .slots
                .clone()
                .try_acquire_owned()
                .map_err(|_| CiErrorKind::Busy)?;
            let this = self.clone();
            self.tasks.spawn(async move {
                let _slot = slot;
                this.execute_owned(command).await
            })
        };
        task.await.map_err(CiErrorKind::OperationLost)?
    }
    async fn execute_owned(&self, command: Command) -> Result<Value, CiError> {
        let mut store = self.store.clone().lock_owned().await;
        store.healthy()?;
        let deadline = Instant::now() + Duration::from_secs(30);
        match command {
            Command::Register(id, selection) => {
                if let Some(wait) = store.find(&id) {
                    if !store.same_selection(&id, &selection) {
                        return Err(CiError {
                            kind: CiErrorKind::RequestConflict,
                        });
                    }
                    return Ok(json!({
                        "request_id": id,
                        "state": wait.state,
                        "pins": wait.pins,
                        "registered_status": wait.registered_status,
                    }));
                }
                store.ensure_capacity()?;
                let observed = timeout_at(deadline, self.source.observe(&selection))
                    .await
                    .map_err(|_| CiErrorKind::ObservationTimeout)??;
                let request = id.clone();
                store = persist(store, move |store| {
                    store.add(id, observed.pins, observed.status)
                })
                .await?;
                store = self.check(store, &request, deadline).await?;
                let wait = store.find(&request).ok_or(CiErrorKind::RequestConflict)?;
                Ok(json!({
                    "request_id": request,
                    "state": wait.state,
                    "pins": wait.pins,
                    "registered_status": wait.registered_status,
                }))
            }
            Command::Withdraw(id) => {
                let state = store
                    .find(&id)
                    .map(|wait| wait.state)
                    .ok_or(CiErrorKind::UnknownWait)?;
                match state {
                    WaitState::Pending => {
                        let key = id.clone();
                        store = persist(store, move |s| s.set(&key, WaitState::Withdrawn)).await?;
                    }
                    WaitState::Withdrawn | WaitState::Stale => {}
                    WaitState::Committed | WaitState::AdmissionUnknown => {
                        return Ok(json!({
                            "request_id": id,
                            "state": state,
                            "cancellation": "too_late_or_unknown",
                        }));
                    }
                }
                Ok(json!({
                    "request_id": id,
                    "state": store.find(&id).ok_or(CiErrorKind::UnknownWait)?.state,
                }))
            }
            Command::Hint(run) => {
                let requests: Vec<_> = store
                    .waits()
                    .iter()
                    .filter(|wait| {
                        wait.state == WaitState::Pending && wait.pins.selection.run == run
                    })
                    .map(|wait| wait.request.clone())
                    .collect();
                let mut first_error = None;
                for request in requests {
                    // A per-wait observation/refusal must not starve other waits.
                    // Persistence uncertainty remains a registry-wide stop.
                    match self.check(store, &request, deadline).await {
                        Ok(next) => store = next,
                        Err(error) => {
                            #[cfg(test)]
                            {
                                let pause = self.error_pause.lock().unwrap().take();
                                if let Some(pause) = pause {
                                    pause.entered.notify_one();
                                    pause.resume.acquire().await.unwrap().forget();
                                }
                            }
                            store = self.store.clone().lock_owned().await;
                            store.healthy()?;
                            if first_error.is_none() {
                                first_error = Some(error);
                            } else {
                                tracing::warn!(%error, "additional CI wait failed during hint");
                            }
                        }
                    }
                }
                match first_error {
                    Some(error) => Err(error),
                    None => Ok(json!({"hint":"processed"})),
                }
            }
        }
    }
    async fn check(
        &self,
        mut store: tokio::sync::OwnedMutexGuard<Store>,
        id: &WaitId,
        deadline: Instant,
    ) -> Result<tokio::sync::OwnedMutexGuard<Store>, CiError> {
        let wait = store.find(id).ok_or(CiErrorKind::UnknownWait)?.clone();
        if wait.state != WaitState::Pending {
            return Ok(store);
        }
        let fresh = match timeout_at(deadline, self.source.observe(&wait.pins.selection))
            .await
            .map_err(|_| CiErrorKind::ObservationTimeout)?
        {
            Ok(fresh) => fresh,
            Err(SourceError {
                kind: SourceErrorKind::Unbound,
            }) => {
                let key = id.clone();
                return persist(store, move |s| s.set(&key, WaitState::Stale)).await;
            }
            Err(error) => return Err(error.into()),
        };
        match decide(&wait.pins, &fresh) {
            Decision::Pending => Ok(store),
            Decision::Stale => {
                let key = id.clone();
                persist(store, move |s| s.set(&key, WaitState::Stale)).await
            }
            Decision::Finished(outcome) => {
                let content = format!(
                    "Selected CI job finished for {} (wait {}). Outcome: {}. PR {} / run {} / job {} / task {}. Head {}. PR base pin {} (not tested-integration-base evidence). Branch-protection policy unknown; this is not all-required-green or merge readiness.",
                    self.label.as_str(),
                    id.as_str(),
                    serde_json::to_string(&outcome)?.trim_matches('"'),
                    wait.pins.selection.pull.get(),
                    wait.pins.selection.run.get(),
                    wait.pins.selection.job.get(),
                    wait.pins.task.get(),
                    wait.pins.head.as_str(),
                    wait.pins.base.as_str()
                );
                let meta = InboxMeta::new([
                    ("provider", "forgejo_ci".into()),
                    ("source", self.label.as_str().into()),
                    ("request_id", id.as_str().into()),
                ])?;
                let event = InboxEvent::new(
                    ProviderEventKey::ForgejoCi {
                        scope: self.scope.clone(),
                        request: id.clone(),
                    },
                    content,
                    meta,
                )?;
                let key = id.clone();
                store = persist(store, move |s| s.set(&key, WaitState::AdmissionUnknown)).await?;
                match self.inbox.admit(event).await {
                    Err(error) => {
                        // All InboxError variants refuse before commit. Ambiguous admissions
                        // are Ok variants below, never this retryable state.
                        let key = id.clone();
                        persist(store, move |s| s.set(&key, WaitState::Pending)).await?;
                        Err(error.into())
                    }
                    Ok(Admission::Committed | Admission::Duplicate) => {
                        let key = id.clone();
                        persist(store, move |s| s.set(&key, WaitState::Committed)).await
                    }
                    Ok(
                        Admission::CommittedDurabilityUncertain(_)
                        | Admission::CompletionUnknown(_),
                    ) => Ok(store),
                }
            }
        }
    }
    pub(super) async fn drain(&self) {
        self.stop_admission();
        self.tasks.wait().await;
    }
}
async fn persist(
    mut store: tokio::sync::OwnedMutexGuard<Store>,
    operation: impl FnOnce(&mut Store) -> Result<(), StoreError> + Send + 'static,
) -> Result<tokio::sync::OwnedMutexGuard<Store>, CiError> {
    tokio::task::spawn_blocking(move || {
        operation(&mut store)?;
        Ok(store)
    })
    .await
    .map_err(CiErrorKind::OperationLost)?
}
#[derive(Debug, Error)]
#[error(transparent)]
/// A typed failure at the CI bridge boundary.
pub(crate) struct CiError {
    #[from]
    pub kind: CiErrorKind,
}
impl From<SourceError> for CiError {
    fn from(source: SourceError) -> Self {
        Self {
            kind: CiErrorKind::Source(source),
        }
    }
}
impl From<StoreError> for CiError {
    fn from(source: StoreError) -> Self {
        Self {
            kind: CiErrorKind::Store(source),
        }
    }
}
impl From<InboxError> for CiError {
    fn from(source: InboxError) -> Self {
        Self {
            kind: CiErrorKind::Inbox(source),
        }
    }
}
impl From<InboxEventError> for CiError {
    fn from(source: InboxEventError) -> Self {
        Self {
            kind: CiErrorKind::Event(source),
        }
    }
}
impl From<serde_json::Error> for CiError {
    fn from(source: serde_json::Error) -> Self {
        Self {
            kind: CiErrorKind::Json(source),
        }
    }
}
#[derive(Debug, Error)]
pub(crate) enum CiErrorKind {
    #[error("CI admission has stopped")]
    Stopped,
    #[error("CI operation observation deadline exceeded")]
    ObservationTimeout,
    #[error(transparent)]
    Source(#[from] SourceError),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error("CI inbox refused admission before commit; wait remains pending")]
    Inbox(#[from] InboxError),
    #[error("CI notification shape is invalid")]
    Event(#[from] InboxEventError),
    #[error("CI result encoding failed")]
    Json(#[from] serde_json::Error),
    #[error("CI owned operation completion is unknown")]
    OperationLost(#[source] tokio::task::JoinError),
    #[error("CI request key was reused for another selection")]
    RequestConflict,
    #[error("unknown CI wait request")]
    UnknownWait,
    #[error("CI request capacity exhausted")]
    Busy,
}

#[cfg(test)]
pub(in crate::ci) mod tests {
    use super::*;
    use crate::{
        ci::model::{CiScope, JobStatus, Observation, Pins},
        codex::{CodexEventQueue, CodexThreadId, LegacyDiscordScope},
        core::{ModuleInstanceId, ModuleSlotId, ProviderId},
    };
    use camino::Utf8PathBuf;
    use futures_util::future::BoxFuture;
    use serde_json::json;
    use std::{
        sync::{
            Mutex as StdMutex,
            atomic::{AtomicUsize, Ordering},
        },
        time::Duration,
    };

    pub(in crate::ci) struct FakeSource {
        pub(in crate::ci) fresh: StdMutex<Observation>,
        pub(in crate::ci) calls: AtomicUsize,
    }
    impl JobSource for FakeSource {
        fn observe<'a>(
            &'a self,
            _: &'a Selection,
        ) -> BoxFuture<'a, Result<Observation, SourceError>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let fresh = self.fresh.lock().unwrap().clone();
            Box::pin(async { Ok(fresh) })
        }
    }
    pub(in crate::ci) struct Fixture {
        _directory: tempfile::TempDir,
        root: Utf8PathBuf,
        pub(in crate::ci) bridge: Arc<Bridge>,
        pub(in crate::ci) source: Arc<FakeSource>,
        pub(in crate::ci) queue: CodexEventQueue,
    }
    pub(in crate::ci) async fn fixture(bound: bool) -> Fixture {
        let directory = tempfile::TempDir::new().unwrap();
        let root = Utf8PathBuf::from_path_buf(directory.path().to_owned()).unwrap();
        let pins: Pins = serde_json::from_value(json!({"selection":{"pull":1,"run":2,"job":3},"head":"a".repeat(40),"base":"b".repeat(40),"task":4})).unwrap();
        let source = Arc::new(FakeSource {
            fresh: StdMutex::new(Observation {
                pins,
                status: JobStatus::Running,
            }),
            calls: AtomicUsize::new(0),
        });
        let queue = CodexEventQueue::open(
            &root,
            LegacyDiscordScope::new(ModuleInstanceId::new(
                ProviderId::new("discord").unwrap(),
                ModuleSlotId::new("primary").unwrap(),
            )),
        )
        .await
        .unwrap();
        if bound {
            let resident = queue.register_live_consumer().await.unwrap();
            resident
                .bind_live_thread(Some(CodexThreadId::parse("test-seat-thread").unwrap()))
                .await
                .unwrap();
        }
        let scope = CiScope::from_source("https://forgejo.test/", &["owner".into(), "repo".into()]);
        let store = Store::load(&root, scope.clone()).unwrap();
        let bridge = Arc::new(Bridge::new(
            source.clone(),
            Inbox::new(queue.clone()),
            scope,
            SourceLabel::parse("https://forgejo.test/owner/repo".to_owned()).unwrap(),
            store,
        ));
        Fixture {
            _directory: directory,
            root,
            bridge,
            source,
            queue,
        }
    }
    fn id(number: u8) -> WaitId {
        WaitId::try_from(format!("a68e0022-3afe-414b-9e02-e5c7e9fad7{number:02}")).unwrap()
    }
    pub(in crate::ci) fn selection(f: &Fixture) -> Selection {
        f.source.fresh.lock().unwrap().pins.selection.clone()
    }
    pub(in crate::ci) async fn register(f: &Fixture, number: u8) -> Value {
        f.bridge
            .execute(Command::Register(id(number), selection(f)))
            .await
            .unwrap()
    }
    async fn hint(f: &Fixture) {
        f.bridge
            .execute(Command::Hint(selection(f).run))
            .await
            .unwrap();
    }
    #[tokio::test]
    async fn success_recover_and_request_retries_admit_once_through_actual_codex_codec() {
        let f = fixture(true).await;
        assert_eq!(register(&f, 1).await["state"], "pending");
        f.source.fresh.lock().unwrap().status = JobStatus::Success;
        hint(&f).await;
        hint(&f).await;
        assert_eq!(register(&f, 1).await["state"], "committed");
        assert_eq!(f.queue.status().await.queued, 1);
        let snapshot: Value = serde_json::from_slice(
            &tokio::fs::read(f.root.join("codex-inbox.json"))
                .await
                .unwrap(),
        )
        .unwrap();
        assert!(snapshot.to_string().contains("forgejo_ci"));
        assert!(
            snapshot
                .to_string()
                .contains("not all-required-green or merge readiness")
        );
        let calls = f.source.calls.load(Ordering::SeqCst);
        register(&f, 1).await;
        assert_eq!(calls, f.source.calls.load(Ordering::SeqCst));
        register(&f, 2).await;
        assert_eq!(f.queue.status().await.queued, 2);
        f.bridge.drain().await;
    }
    struct FailFirstObservation {
        fresh: Observation,
        calls: AtomicUsize,
    }
    impl JobSource for FailFirstObservation {
        fn observe<'a>(
            &'a self,
            _: &'a Selection,
        ) -> BoxFuture<'a, Result<Observation, SourceError>> {
            let first = self.calls.fetch_add(1, Ordering::SeqCst) == 0;
            let fresh = self.fresh.clone();
            Box::pin(async move {
                if first {
                    Err(SourceError {
                        kind: SourceErrorKind::Shape,
                    })
                } else {
                    Ok(fresh)
                }
            })
        }
    }
    #[tokio::test]
    async fn one_wait_observation_error_does_not_starve_the_next_wait() {
        let mut f = fixture(true).await;
        register(&f, 1).await;
        register(&f, 2).await;
        let mut fresh = f.source.fresh.lock().unwrap().clone();
        fresh.status = JobStatus::Success;
        Arc::get_mut(&mut f.bridge).unwrap().source = Arc::new(FailFirstObservation {
            fresh,
            calls: AtomicUsize::new(0),
        });
        assert!(
            f.bridge
                .execute(Command::Hint(selection(&f).run))
                .await
                .is_err()
        );
        let store = f.bridge.store.lock().await;
        assert_eq!(store.find(&id(1)).unwrap().state, WaitState::Pending);
        assert_eq!(store.find(&id(2)).unwrap().state, WaitState::Committed);
        assert_eq!(f.queue.status().await.queued, 1);
    }
    #[tokio::test]
    async fn error_reacquisition_respects_real_withdraw_and_intervening_hint() {
        let mut f = fixture(true).await;
        register(&f, 1).await;
        register(&f, 2).await;
        let mut fresh = f.source.fresh.lock().unwrap().clone();
        fresh.status = JobStatus::Success;
        Arc::get_mut(&mut f.bridge).unwrap().source = Arc::new(FailFirstObservation {
            fresh,
            calls: AtomicUsize::new(0),
        });
        let pause = Arc::new(ErrorPause {
            entered: tokio::sync::Notify::new(),
            resume: Semaphore::new(0),
        });
        *f.bridge.error_pause.lock().unwrap() = Some(pause.clone());
        let bridge = f.bridge.clone();
        let run = selection(&f).run;
        let original = tokio::spawn(async move { bridge.execute(Command::Hint(run)).await });
        pause.entered.notified().await;
        assert_eq!(
            f.bridge.execute(Command::Withdraw(id(2))).await.unwrap()["state"],
            "withdrawn"
        );
        hint(&f).await;
        pause.resume.add_permits(1);
        assert!(original.await.unwrap().is_err());
        assert_eq!(f.queue.status().await.queued, 1);
        let store = f.bridge.store.lock().await;
        assert_eq!(store.find(&id(1)).unwrap().state, WaitState::Committed);
        assert_eq!(store.find(&id(2)).unwrap().state, WaitState::Withdrawn);
    }
    #[tokio::test]
    async fn full_retention_refuses_new_id_before_reads_but_keeps_existing_idempotency() {
        let f = fixture(true).await;
        let observed = f.source.fresh.lock().unwrap().clone();
        {
            let mut store = f.bridge.store.lock().await;
            for number in 0..128 {
                store
                    .add(
                        WaitId::try_from(format!("a68e0022-3afe-414b-9e02-{number:012}")).unwrap(),
                        observed.pins.clone(),
                        observed.status,
                    )
                    .unwrap();
            }
        }
        let before = f.source.calls.load(Ordering::SeqCst);
        assert!(matches!(
            f.bridge
                .execute(Command::Register(id(1), selection(&f)))
                .await,
            Err(CiError {
                kind: CiErrorKind::Store(StoreError {
                    kind: super::super::store::StoreErrorKind::Full
                })
            })
        ));
        let existing = WaitId::try_from("a68e0022-3afe-414b-9e02-000000000000".to_owned()).unwrap();
        assert_eq!(
            f.bridge
                .execute(Command::Register(existing.clone(), selection(&f)))
                .await
                .unwrap()["state"],
            "pending"
        );
        let mut different = selection(&f);
        different.job = serde_json::from_value(json!(9)).unwrap();
        assert!(matches!(
            f.bridge
                .execute(Command::Register(existing, different))
                .await,
            Err(CiError {
                kind: CiErrorKind::RequestConflict
            })
        ));
        assert_eq!(f.source.calls.load(Ordering::SeqCst), before);
    }
    struct AdmissionFixture {
        mode: u8,
        calls: Arc<AtomicUsize>,
    }
    impl crate::delivery::ResidentInbox for AdmissionFixture {
        fn admit(
            &self,
            _: InboxEvent,
            _: Option<chrono::DateTime<chrono::Utc>>,
        ) -> BoxFuture<'_, Result<Admission, InboxError>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                let cause = || std::io::Error::other("synthetic admission fault");
                match self.mode {
                    0 => Err(InboxError::new(
                        crate::delivery::InboxErrorKind::ReplayCapacity,
                        cause(),
                    )),
                    1 => Err(InboxError::new(
                        crate::delivery::InboxErrorKind::Storage,
                        cause(),
                    )),
                    2 => Ok(Admission::CommittedDurabilityUncertain(Box::new(cause()))),
                    3 => Ok(Admission::CompletionUnknown(Box::new(cause()))),
                    _ => unreachable!(),
                }
            })
        }
    }
    #[tokio::test]
    async fn all_precommit_refusals_preserve_every_sibling_pending_and_withdrawable() {
        for mode in [0, 1] {
            let mut f = fixture(true).await;
            let calls = Arc::new(AtomicUsize::new(0));
            Arc::get_mut(&mut f.bridge).unwrap().inbox = Inbox::new(AdmissionFixture {
                mode,
                calls: calls.clone(),
            });
            for number in 1..=3 {
                register(&f, number).await;
            }
            f.source.fresh.lock().unwrap().status = JobStatus::Success;
            let error = f
                .bridge
                .execute(Command::Hint(selection(&f).run))
                .await
                .unwrap_err();
            assert!(error.to_string().contains("wait remains pending"));
            assert_eq!(calls.load(Ordering::SeqCst), 3);
            for number in 1..=3 {
                assert_eq!(
                    f.bridge.store.lock().await.find(&id(number)).unwrap().state,
                    WaitState::Pending
                );
                assert_eq!(
                    f.bridge
                        .execute(Command::Withdraw(id(number)))
                        .await
                        .unwrap()["state"],
                    "withdrawn"
                );
            }
        }
    }
    #[tokio::test]
    async fn ambiguous_admission_and_persisted_crash_state_stay_unknown_without_retries() {
        for mode in [2, 3, 4] {
            let mut f = fixture(true).await;
            let calls = Arc::new(AtomicUsize::new(0));
            Arc::get_mut(&mut f.bridge).unwrap().inbox = Inbox::new(AdmissionFixture {
                mode,
                calls: calls.clone(),
            });
            register(&f, 1).await;
            if mode == 4 {
                // The durable state visible after a crash between premark and answer.
                f.bridge
                    .store
                    .lock()
                    .await
                    .set(&id(1), WaitState::AdmissionUnknown)
                    .unwrap();
            }
            f.source.fresh.lock().unwrap().status = JobStatus::Success;
            hint(&f).await;
            assert_eq!(
                f.bridge.execute(Command::Withdraw(id(1))).await.unwrap()["state"],
                "admission_unknown"
            );
            let admitted = calls.load(Ordering::SeqCst);
            hint(&f).await;
            assert_eq!(calls.load(Ordering::SeqCst), admitted);
            assert_eq!(admitted, usize::from(mode != 4));
        }
    }
    #[tokio::test]
    async fn changed_head_base_task_and_withdrawal_never_admit() {
        for change in 0..4 {
            let f = fixture(true).await;
            register(&f, 1).await;
            if change == 3 {
                assert_eq!(
                    f.bridge.execute(Command::Withdraw(id(1))).await.unwrap()["state"],
                    "withdrawn"
                );
            }
            {
                let mut fresh = f.source.fresh.lock().unwrap();
                fresh.status = JobStatus::Success;
                match change {
                    0 => fresh.pins.head = "c".repeat(40).try_into().unwrap(),
                    1 => fresh.pins.base = "c".repeat(40).try_into().unwrap(),
                    2 => fresh.pins.task = serde_json::from_value(json!(5)).unwrap(),
                    3 => {}
                    _ => unreachable!(),
                }
            }
            hint(&f).await;
            assert_eq!(f.queue.status().await.queued, 0);
            assert_eq!(
                register(&f, 1).await["state"],
                if change == 3 { "withdrawn" } else { "stale" }
            );
        }
    }
    #[tokio::test]
    async fn unavailable_precommit_admission_preserves_pending_and_is_withdrawable() {
        let f = fixture(false).await;
        register(&f, 1).await;
        f.source.fresh.lock().unwrap().status = JobStatus::Failure;
        assert!(
            f.bridge
                .execute(Command::Hint(selection(&f).run))
                .await
                .is_err()
        );
        let response = f.bridge.execute(Command::Withdraw(id(1))).await.unwrap();
        assert_eq!(response["state"], "withdrawn");
        let calls = f.source.calls.load(Ordering::SeqCst);
        hint(&f).await;
        assert_eq!(calls, f.source.calls.load(Ordering::SeqCst));
        assert_eq!(f.queue.status().await.queued, 0);
    }
    #[tokio::test]
    async fn conflicting_id_and_unselected_run_do_not_make_source_calls() {
        let f = fixture(true).await;
        register(&f, 1).await;
        let mut other = selection(&f);
        other.job = serde_json::from_value(json!(9)).unwrap();
        assert!(matches!(
            f.bridge.execute(Command::Register(id(1), other)).await,
            Err(CiError {
                kind: CiErrorKind::RequestConflict
            })
        ));
        let calls = f.source.calls.load(Ordering::SeqCst);
        f.bridge
            .execute(Command::Hint(serde_json::from_value(json!(9)).unwrap()))
            .await
            .unwrap();
        assert_eq!(calls, f.source.calls.load(Ordering::SeqCst));
        assert_eq!(f.queue.status().await.queued, 0);
    }
    #[tokio::test]
    async fn concurrent_terminal_hints_share_one_real_durable_admission() {
        let f = fixture(true).await;
        register(&f, 1).await;
        f.source.fresh.lock().unwrap().status = JobStatus::Cancelled;
        let (a, b) = tokio::join!(
            f.bridge.execute(Command::Hint(selection(&f).run)),
            f.bridge.execute(Command::Hint(selection(&f).run))
        );
        a.unwrap();
        b.unwrap();
        assert_eq!(f.queue.status().await.queued, 1);
        let resident = f.queue.register_live_consumer().await.unwrap();
        resident
            .bind_live_thread(Some(CodexThreadId::parse("next-seat-thread").unwrap()))
            .await
            .unwrap();
        assert_eq!(f.queue.status().await.queued, 1);
        tokio::time::timeout(Duration::from_secs(2), f.bridge.drain())
            .await
            .unwrap();
    }
    #[tokio::test]
    async fn accepted_operation_survives_callers_cancellation_and_capacity_refuses_before_source_reads()
     {
        let f = fixture(true).await;
        let all = f.bridge.slots.clone().acquire_many_owned(8).await.unwrap();
        assert!(matches!(
            f.bridge
                .execute(Command::Register(id(1), selection(&f)))
                .await,
            Err(CiError {
                kind: CiErrorKind::Busy
            })
        ));
        assert_eq!(f.source.calls.load(Ordering::SeqCst), 0);
        drop(all);
        let guard = f.bridge.store.lock().await;
        let bridge = f.bridge.clone();
        let selected = selection(&f);
        let caller =
            tokio::spawn(async move { bridge.execute(Command::Register(id(1), selected)).await });
        tokio::time::timeout(Duration::from_secs(2), async {
            while f.bridge.slots.available_permits() == 8 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        caller.abort();
        drop(guard);
        f.bridge.drain().await;
        assert_eq!(
            f.bridge.store.lock().await.find(&id(1)).unwrap().state,
            WaitState::Pending
        );
        assert_eq!(f.source.calls.load(Ordering::SeqCst), 2);
    }
    #[tokio::test]
    async fn failed_pre_admission_persistence_never_reaches_the_real_inbox() {
        let f = fixture(true).await;
        register(&f, 1).await;
        tokio::fs::write(
            f.root.join("ci-selected-waits.tmp"),
            b"retained crash evidence",
        )
        .await
        .unwrap();
        f.source.fresh.lock().unwrap().status = JobStatus::Success;
        assert!(
            f.bridge
                .execute(Command::Hint(selection(&f).run))
                .await
                .is_err()
        );
        assert_eq!(f.queue.status().await.queued, 0);
        assert!(f.bridge.execute(Command::Withdraw(id(1))).await.is_err());
    }
    struct StalledSource;
    impl JobSource for StalledSource {
        fn observe<'a>(
            &'a self,
            _: &'a Selection,
        ) -> BoxFuture<'a, Result<Observation, SourceError>> {
            Box::pin(std::future::pending())
        }
    }
    #[tokio::test(start_paused = true)]
    async fn an_observation_deadline_does_not_create_a_wait_or_notification() {
        let mut f = fixture(true).await;
        let selected = selection(&f);
        Arc::get_mut(&mut f.bridge).unwrap().source = Arc::new(StalledSource);
        assert!(matches!(
            f.bridge.execute(Command::Register(id(1), selected)).await,
            Err(CiError {
                kind: CiErrorKind::ObservationTimeout
            })
        ));
        assert!(f.bridge.store.lock().await.waits().is_empty());
        assert_eq!(f.queue.status().await.queued, 0);
    }
    #[tokio::test]
    async fn stopped_admission_refuses_every_command_without_effects_even_after_drain() {
        let f = fixture(true).await;
        let selected = selection(&f);
        f.bridge.drain().await;
        for command in [
            Command::Register(id(1), selected.clone()),
            Command::Withdraw(id(1)),
            Command::Hint(selected.run),
        ] {
            assert!(matches!(
                f.bridge.execute(command).await,
                Err(CiError {
                    kind: CiErrorKind::Stopped
                })
            ));
        }
        assert_eq!(f.source.calls.load(Ordering::SeqCst), 0);
        assert!(f.bridge.store.lock().await.waits().is_empty());
        assert_eq!(f.queue.status().await.queued, 0);
        assert_eq!(f.bridge.slots.available_permits(), 8);
    }
    #[tokio::test]
    async fn sealed_cutover_waits_for_accepted_work_after_its_caller_is_cancelled() {
        let f = fixture(true).await;
        let selected = selection(&f);
        let guard = f.bridge.store.lock().await;
        let bridge = f.bridge.clone();
        let caller =
            tokio::spawn(async move { bridge.execute(Command::Register(id(1), selected)).await });
        tokio::time::timeout(Duration::from_secs(2), async {
            while f.bridge.slots.available_permits() == 8 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        f.bridge.stop_admission();
        caller.abort();
        let bridge = f.bridge.clone();
        let drain = tokio::spawn(async move { bridge.drain().await });
        tokio::task::yield_now().await;
        assert!(!drain.is_finished());
        assert!(matches!(
            f.bridge.execute(Command::Withdraw(id(1))).await,
            Err(CiError {
                kind: CiErrorKind::Stopped
            })
        ));
        drop(guard);
        tokio::time::timeout(Duration::from_secs(2), drain)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(f.source.calls.load(Ordering::SeqCst), 2);
        assert_eq!(
            f.bridge.store.lock().await.find(&id(1)).unwrap().state,
            WaitState::Pending
        );
        assert_eq!(f.bridge.slots.available_permits(), 8);
    }
    #[tokio::test]
    async fn entry_racing_seal_is_either_tracked_and_drained_or_rejected_before_effects() {
        for _ in 0..12 {
            let f = fixture(true).await;
            let selected = selection(&f);
            let barrier = Arc::new(tokio::sync::Barrier::new(3));
            let entering = f.bridge.clone();
            let entry_barrier = barrier.clone();
            let entry = tokio::spawn(async move {
                entry_barrier.wait().await;
                entering.execute(Command::Register(id(1), selected)).await
            });
            let closing = f.bridge.clone();
            let close_barrier = barrier.clone();
            let close = tokio::spawn(async move {
                close_barrier.wait().await;
                closing.drain().await
            });
            barrier.wait().await;
            let result = entry.await.unwrap();
            close.await.unwrap();
            match result {
                Ok(value) => {
                    assert_eq!(value["state"], "pending");
                    assert_eq!(f.source.calls.load(Ordering::SeqCst), 2);
                    assert_eq!(f.bridge.store.lock().await.waits().len(), 1);
                }
                Err(CiError {
                    kind: CiErrorKind::Stopped,
                }) => {
                    assert_eq!(f.source.calls.load(Ordering::SeqCst), 0);
                    assert!(f.bridge.store.lock().await.waits().is_empty());
                }
                other => panic!("unexpected entry disposition: {other:?}"),
            }
            assert_eq!(f.bridge.slots.available_permits(), 8);
            assert!(matches!(
                f.bridge.execute(Command::Withdraw(id(1))).await,
                Err(CiError {
                    kind: CiErrorKind::Stopped
                })
            ));
        }
    }
    #[tokio::test]
    async fn actual_rendered_notification_identifies_fixed_source_and_canonical_explicit_wait() {
        let f = fixture(true).await;
        register(&f, 1).await;
        f.source.fresh.lock().unwrap().status = JobStatus::Success;
        hint(&f).await;
        let stored = f.queue.test_snapshot().await;
        let rendered = stored.entries[0].payload.clone().into_value();
        assert_eq!(rendered["method"], "notifications/claude/channel");
        assert_eq!(
            rendered["params"]["meta"]["source"],
            "https://forgejo.test/owner/repo"
        );
        assert_eq!(
            rendered["params"]["meta"]["request_id"],
            "a68e0022-3afe-414b-9e02-e5c7e9fad701"
        );
        let text = rendered["params"]["content"].as_str().unwrap();
        assert!(text.contains("https://forgejo.test/owner/repo"));
        assert!(text.contains("a68e0022-3afe-414b-9e02-e5c7e9fad701"));
        assert!(text.contains("not all-required-green or merge readiness"));
    }
}
