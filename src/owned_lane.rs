//! One owner for each store's accepted writes.
//!
//! An operation is accepted when it takes the lane's lock. From then on the
//! lock moves onto the blocking pool with the operation, so dropping the
//! caller cannot cancel the commit or let the next writer in early. A caller
//! dropped while it still waits has no effect. Waiters are served FIFO.

use std::sync::Arc;
use tokio::{
    sync::{Mutex, MutexGuard},
    task::{JoinError, spawn_blocking},
};

/// A FIFO lane whose accepted operations outlive their caller.
pub(crate) struct OwnedLane<T>(Arc<Mutex<T>>);

impl<T> Clone for OwnedLane<T> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<T: Send + 'static> OwnedLane<T> {
    pub(crate) fn new(value: T) -> Self {
        Self(Arc::new(Mutex::new(value)))
    }

    /// Runs `operation` on the blocking pool once the lane is free. A panic
    /// comes back as the `JoinError` and releases the lane.
    pub(crate) async fn run<R: Send + 'static>(
        &self,
        operation: impl FnOnce(&mut T) -> R + Send + 'static,
    ) -> Result<R, JoinError> {
        let mut owned = Arc::clone(&self.0).lock_owned().await;
        spawn_blocking(move || operation(&mut owned)).await
    }

    /// Borrows the lane from async code, for in-memory reads and for guards
    /// that must exclude every accepted operation.
    pub(crate) async fn lock(&self) -> MutexGuard<'_, T> {
        self.0.lock().await
    }

    /// Returns once every operation accepted before this call has finished.
    pub(crate) async fn drain(&self) {
        drop(self.0.lock().await);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        mpsc,
    };

    #[tokio::test]
    async fn an_accepted_operation_outlives_its_dropped_caller() {
        let lane = OwnedLane::new(());
        let done = Arc::new(AtomicBool::new(false));
        let (reached, started) = tokio::sync::oneshot::channel();
        let (release, gate) = mpsc::channel::<()>();
        let caller = tokio::spawn({
            let lane = lane.clone();
            let done = Arc::clone(&done);
            async move {
                lane.run(move |_| {
                    reached.send(()).unwrap();
                    gate.recv().unwrap();
                    done.store(true, Ordering::SeqCst);
                })
                .await
            }
        });
        started.await.unwrap();
        caller.abort();
        assert!(caller.await.unwrap_err().is_cancelled());
        assert!(
            lane.0.try_lock().is_err(),
            "the operation still owns the lane"
        );
        release.send(()).unwrap();
        lane.drain().await;
        assert!(done.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn a_caller_dropped_while_waiting_never_runs() {
        let lane = OwnedLane::new(0_u32);
        let held = lane.lock().await;
        let waiter = tokio::spawn({
            let lane = lane.clone();
            async move { lane.run(|count| *count += 1).await }
        });
        tokio::task::yield_now().await;
        waiter.abort();
        assert!(waiter.await.unwrap_err().is_cancelled());
        drop(held);
        lane.run(|count| *count += 10).await.unwrap();
        assert_eq!(*lane.lock().await, 10);
    }

    #[tokio::test]
    async fn a_panic_reports_the_join_error_and_frees_the_lane() {
        let lane = OwnedLane::new(());
        let error = lane
            .run::<()>(|_| panic!("lane panic sentinel"))
            .await
            .unwrap_err();
        assert!(error.is_panic());
        assert_eq!(lane.run(|_| 7).await.unwrap(), 7);
    }
}
