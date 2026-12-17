//! One owner for each store's accepted writes.
//!
//! An operation is accepted when it takes the lane's lock. From then on the
//! lock moves onto the blocking pool with the operation, so dropping the
//! caller cannot cancel the commit or let the next writer in early. A caller
//! dropped while it still waits has no effect. Waiters are served FIFO.
//!
//! The turn and the value are separate locks so that an operation gives up
//! its reference to the value before it gives up its turn. Once `drain`
//! returns, the lane's own handles are the only ones left, and dropping the
//! last of them drops the value, with any file lock it holds, at once.

use std::{
    ops::{Deref, DerefMut},
    sync::Arc,
};
use tokio::{
    sync::{Mutex, MutexGuard, OwnedMutexGuard},
    task::{JoinError, spawn_blocking},
};

/// A FIFO lane whose accepted operations outlive their caller.
pub(crate) struct OwnedLane<T> {
    turn: Arc<Mutex<()>>,
    value: Arc<Mutex<T>>,
}

impl<T> Clone for OwnedLane<T> {
    fn clone(&self) -> Self {
        Self {
            turn: Arc::clone(&self.turn),
            value: Arc::clone(&self.value),
        }
    }
}

/// An accepted operation's hold on the lane. Fields drop in declaration
/// order, on unwinding too, so the value reference goes before the turn.
struct Accepted<T> {
    value: Arc<Mutex<T>>,
    _turn: OwnedMutexGuard<()>,
}

impl<T> Accepted<T> {
    /// Takes the whole hold by value: a closure that named only `value`
    /// would capture that field alone and leave the turn with the caller.
    fn run<R>(self, operation: impl FnOnce(&mut T) -> R) -> R {
        // The value lock is never contended: only the turn holder takes it.
        operation(&mut self.value.blocking_lock())
    }
}

/// A borrow of the lane's value from async code, holding its turn.
pub(crate) struct LaneGuard<'a, T> {
    value: MutexGuard<'a, T>,
    _turn: MutexGuard<'a, ()>,
}

impl<T> Deref for LaneGuard<'_, T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.value
    }
}

impl<T> DerefMut for LaneGuard<'_, T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.value
    }
}

impl<T: Send + 'static> OwnedLane<T> {
    pub(crate) fn new(value: T) -> Self {
        Self {
            turn: Arc::new(Mutex::new(())),
            value: Arc::new(Mutex::new(value)),
        }
    }

    /// Runs `operation` on the blocking pool once the lane is free. A panic
    /// comes back as the `JoinError` and releases the lane.
    pub(crate) async fn run<R: Send + 'static>(
        &self,
        operation: impl FnOnce(&mut T) -> R + Send + 'static,
    ) -> Result<R, JoinError> {
        let accepted = Accepted {
            _turn: Arc::clone(&self.turn).lock_owned().await,
            value: Arc::clone(&self.value),
        };
        spawn_blocking(move || accepted.run(operation)).await
    }

    /// Borrows the lane from async code, for in-memory reads and for guards
    /// that must exclude every accepted operation.
    pub(crate) async fn lock(&self) -> LaneGuard<'_, T> {
        let turn = self.turn.lock().await;
        LaneGuard {
            value: self.value.lock().await,
            _turn: turn,
        }
    }

    /// Returns once every operation accepted before this call has finished
    /// and released its reference to the value.
    pub(crate) async fn drain(&self) {
        drop(self.turn.lock().await);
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
            lane.turn.try_lock().is_err(),
            "the operation still owns the lane"
        );
        release.send(()).unwrap();
        lane.drain().await;
        assert!(done.load(Ordering::SeqCst));
    }

    /// Sets its flag when dropped, slowly, so that a turn released before
    /// the value reference is let go would be seen with the flag still clear.
    struct SlowDrop(Arc<AtomicBool>);

    impl Drop for SlowDrop {
        fn drop(&mut self) {
            std::thread::sleep(std::time::Duration::from_millis(50));
            self.0.store(true, Ordering::SeqCst);
        }
    }

    #[tokio::test]
    async fn a_drained_lane_holds_no_reference_from_a_dropped_caller() {
        let dropped = Arc::new(AtomicBool::new(false));
        let lane = OwnedLane::new(SlowDrop(Arc::clone(&dropped)));
        let (reached, started) = tokio::sync::oneshot::channel();
        let (release, gate) = mpsc::channel::<()>();
        let caller = tokio::spawn({
            let lane = lane.clone();
            async move {
                lane.run(move |_| {
                    reached.send(()).unwrap();
                    gate.recv().unwrap();
                })
                .await
            }
        });
        started.await.unwrap();
        caller.abort();
        assert!(caller.await.unwrap_err().is_cancelled());
        // Keep only the turn, so the operation holds the last value reference.
        let turn = Arc::clone(&lane.turn);
        drop(lane);
        assert!(!dropped.load(Ordering::SeqCst));
        release.send(()).unwrap();
        drop(turn.lock().await);
        assert!(
            dropped.load(Ordering::SeqCst),
            "the value outlived the turn of the operation that held it"
        );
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
