//! Supervision for a host's long-running workers.
use super::LiveDelivery;
use futures_util::FutureExt as _;
use std::panic::AssertUnwindSafe;
use tokio_util::sync::CancellationToken;

/// Runs a delivery worker to its end, then cancels `stop`. Such a worker
/// retries its own failures, so an error means the MCP output is gone, and
/// cancels `process_shutdown`. A panic only takes live delivery down: MCP stays
/// up and `live` reports the crash.
pub(crate) async fn supervise_delivery<E>(
    stop: CancellationToken,
    process_shutdown: CancellationToken,
    live: LiveDelivery,
    work: impl Future<Output = Result<(), E>>,
) -> Result<(), E> {
    let result = AssertUnwindSafe(work).catch_unwind().await;
    let result = result.unwrap_or_else(|_| {
        tracing::error!("live delivery worker panicked; MCP stays up without live delivery");
        live.crashed();
        Ok(())
    });
    stop.cancel();
    if result.is_err() {
        process_shutdown.cancel();
    }
    result
}

/// Runs `work` to its end, then cancels `stop`. A failure or a panic also
/// cancels `process_shutdown`, so the process exits and the next one replays
/// what is left.
pub(crate) async fn supervise<E>(
    stop: CancellationToken,
    process_shutdown: CancellationToken,
    work: impl Future<Output = Result<(), E>>,
) -> Result<(), E> {
    let mut guard = Guard {
        stop,
        process_shutdown: Some(process_shutdown),
    };
    let result = work.await;
    if result.is_ok() {
        guard.process_shutdown = None;
    }
    result
}

/// Cancels on drop, so a panic unwinding through `supervise` still stops.
struct Guard {
    stop: CancellationToken,
    process_shutdown: Option<CancellationToken>,
}
impl Drop for Guard {
    fn drop(&mut self) {
        self.stop.cancel();
        if let Some(process_shutdown) = &self.process_shutdown {
            process_shutdown.cancel();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn run(work: impl Future<Output = Result<(), ()>> + Send + 'static) -> [bool; 2] {
        let stop = CancellationToken::new();
        let process_shutdown = CancellationToken::new();
        let _ = tokio::spawn(supervise(stop.clone(), process_shutdown.clone(), work)).await;
        [stop.is_cancelled(), process_shutdown.is_cancelled()]
    }

    #[tokio::test]
    async fn a_worker_that_ends_stops_its_host_and_only_a_failure_stops_the_process() {
        assert_eq!(run(async { Ok(()) }).await, [true, false]);
        assert_eq!(run(async { Err(()) }).await, [true, true]);
    }

    #[tokio::test]
    async fn a_panicking_worker_stops_its_host_and_the_process() {
        assert_eq!(run(async { panic!("worker bug") }).await, [true, true]);
    }

    async fn deliver(work: impl Future<Output = Result<(), ()>>) -> ([bool; 2], LiveDelivery) {
        let stop = CancellationToken::new();
        let process_shutdown = CancellationToken::new();
        let live = LiveDelivery::default();
        let _ =
            supervise_delivery(stop.clone(), process_shutdown.clone(), live.clone(), work).await;
        ([stop.is_cancelled(), process_shutdown.is_cancelled()], live)
    }

    #[tokio::test]
    async fn a_panicking_delivery_worker_leaves_the_process_up_and_says_so() {
        let (stopped, live) = deliver(async { panic!("worker bug") }).await;
        assert_eq!(stopped, [true, false]);
        assert_eq!(live.status()["state"], "stopped");
    }

    #[tokio::test]
    async fn a_delivery_worker_without_mcp_output_stops_the_process() {
        assert_eq!(deliver(async { Err(()) }).await.0, [true, true]);
        assert_eq!(deliver(async { Ok(()) }).await.0, [true, false]);
    }
}
