//! Whether the worker that pushes saved events to the harness is working, and
//! why not. Status tools and tool results read it, so a seat that stops
//! receiving events can find out.
use chrono::{DateTime, SecondsFormat, Utc};
use serde_json::{Value, json};
use std::{
    error::Error,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

const FIRST_DELAY: Duration = Duration::from_secs(1);
const LONGEST_DELAY: Duration = Duration::from_secs(30);

/// One delivery worker's state, shared with the connection that reports it.
#[derive(Clone, Debug, Default)]
pub(crate) struct LiveDelivery(Arc<Mutex<State>>);

#[derive(Debug, Default)]
enum State {
    /// Not registered yet.
    #[default]
    Starting,
    /// Works, but no session is bound, so nothing is delivered.
    Unbound,
    Running,
    /// Failed, and tried again without a restart.
    Retrying(Failure),
    /// Crashed. Only a restart brings it back.
    Stopped(Failure),
}

#[derive(Debug)]
struct Failure {
    reason: String,
    since: DateTime<Utc>,
}

impl LiveDelivery {
    fn state(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Records working delivery. Returns whether it had failed before.
    pub(crate) fn running(&self) -> bool {
        let mut state = self.state();
        match *state {
            State::Stopped(_) => false,
            State::Starting | State::Unbound | State::Running => {
                *state = State::Running;
                false
            }
            State::Retrying(_) => {
                *state = State::Running;
                true
            }
        }
    }

    /// Records that the worker is ready but has no session to deliver to.
    pub(crate) fn unbound(&self) {
        let mut state = self.state();
        if !matches!(*state, State::Stopped(_)) {
            *state = State::Unbound;
        }
    }

    /// Records a failure that is retried. Returns whether delivery worked
    /// before it. A later failure keeps the time of the first.
    pub(crate) fn failed(&self, error: &(dyn Error + 'static)) -> bool {
        let reason = causes(error);
        let mut state = self.state();
        match &mut *state {
            State::Stopped(_) => false,
            State::Retrying(failure) => {
                failure.reason = reason;
                false
            }
            State::Starting | State::Unbound | State::Running => {
                *state = State::Retrying(Failure {
                    reason,
                    since: Utc::now(),
                });
                true
            }
        }
    }

    /// Records a crash. Nothing overwrites it.
    pub(crate) fn crashed(&self) {
        *self.state() = State::Stopped(Failure {
            reason: "the delivery worker crashed".to_owned(),
            since: Utc::now(),
        });
    }

    /// Whether only a restart brings delivery back.
    pub(crate) fn has_crashed(&self) -> bool {
        matches!(*self.state(), State::Stopped(_))
    }

    /// The machine-readable state for status tools.
    pub(crate) fn status(&self) -> Value {
        let (state, failure) = match &*self.state() {
            State::Starting => return json!({ "state": "starting" }),
            State::Unbound => return json!({ "state": "unbound" }),
            State::Running => return json!({ "state": "running" }),
            State::Retrying(failure) => ("retrying", failure.json()),
            State::Stopped(failure) => ("stopped", failure.json()),
        };
        let mut status = failure;
        status["state"] = json!(state);
        status
    }

    /// A sentence for the seat while delivery is down.
    pub(crate) fn notice(&self) -> Option<String> {
        let (failure, next) = match &*self.state() {
            State::Starting | State::Unbound | State::Running => return None,
            State::Retrying(failure) => (failure.to_string(), "Dione keeps trying."),
            State::Stopped(failure) => (failure.to_string(), "Dione needs a restart."),
        };
        Some(format!(
            "Dione's live delivery is down {failure}. New messages may not reach you. {next}"
        ))
    }
}

impl Failure {
    fn since(&self) -> String {
        self.since.to_rfc3339_opts(SecondsFormat::Secs, true)
    }
    fn json(&self) -> Value {
        json!({ "reason": self.reason, "since": self.since() })
    }
}
impl std::fmt::Display for Failure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "since {}: {}", self.since(), self.reason)
    }
}

/// The error with every cause its own message does not already repeat.
fn causes(error: &(dyn Error + 'static)) -> String {
    let mut text = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        let cause_text = cause.to_string();
        if !text.contains(&cause_text) {
            text.push_str(": ");
            text.push_str(&cause_text);
        }
        source = cause.source();
    }
    text
}

/// Paces a worker that failed: 1 s after the first failure, doubling to 30 s.
/// It starts over once an attempt has lasted longer than that, not on every
/// recovery, so a worker that works and fails in turns still slows down.
pub(super) struct Retry {
    live: LiveDelivery,
    delay: Duration,
    attempt: Instant,
}
impl Retry {
    pub(super) fn new(live: LiveDelivery) -> Self {
        Self {
            live,
            delay: FIRST_DELAY,
            attempt: Instant::now(),
        }
    }

    /// Records and logs the failure. Returns whether delivery worked before it.
    pub(super) fn failed(&mut self, error: &(dyn Error + 'static)) -> bool {
        if self.attempt.elapsed() > LONGEST_DELAY {
            self.delay = FIRST_DELAY;
        }
        let newly = self.live.failed(error);
        if newly {
            tracing::error!(%error, "live delivery is down; retrying");
        } else {
            tracing::warn!(%error, "live delivery is still down; retrying");
        }
        newly
    }

    /// Waits before the next attempt. Returns false when `stop` ends the worker.
    pub(super) async fn wait(&mut self, stop: &CancellationToken) -> bool {
        let delay = self.delay;
        self.delay = (delay * 2).min(LONGEST_DELAY);
        tokio::select! {
            biased;
            () = stop.cancelled() => false,
            () = tokio::time::sleep(delay) => {
                self.attempt = Instant::now();
                true
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io;

    #[derive(Debug, thiserror::Error)]
    #[error("cannot save the inbox")]
    struct Outer(#[source] io::Error);

    fn failure() -> Outer {
        Outer(io::Error::other("disk full"))
    }

    #[test]
    fn a_failure_shows_its_causes_until_delivery_works_again() {
        let live = LiveDelivery::default();
        assert_eq!(live.status(), json!({ "state": "starting" }));
        assert_eq!(live.notice(), None);
        live.unbound();
        assert_eq!(live.status(), json!({ "state": "unbound" }));
        assert!(!live.running());

        assert!(live.failed(&failure()));
        assert!(!live.failed(&failure()), "the same outage is not new");
        let status = live.status();
        assert_eq!(status["state"], "retrying");
        assert_eq!(status["reason"], "cannot save the inbox: disk full");
        assert!(status["since"].is_string());
        assert!(live.notice().unwrap().contains("disk full"));

        assert!(live.running());
        assert_eq!(live.status(), json!({ "state": "running" }));
        assert_eq!(live.notice(), None);
    }

    #[test]
    fn a_crash_stays_until_a_restart() {
        let live = LiveDelivery::default();
        live.crashed();
        assert!(!live.running());
        assert!(!live.failed(&failure()));
        assert_eq!(live.status()["state"], "stopped");
        assert!(live.notice().unwrap().contains("needs a restart"));
    }

    #[tokio::test(start_paused = true)]
    async fn retries_slow_down_and_start_over_after_a_long_attempt() {
        let live = LiveDelivery::default();
        let mut retry = Retry::new(live.clone());
        let stop = CancellationToken::new();
        let mut waits = Vec::new();
        for _ in 0..7 {
            live.running();
            retry.failed(&failure());
            let start = Instant::now();
            assert!(retry.wait(&stop).await);
            waits.push(start.elapsed().as_secs());
        }
        assert_eq!(waits, [1, 2, 4, 8, 16, 30, 30]);

        tokio::time::sleep(LONGEST_DELAY * 2).await;
        retry.failed(&failure());
        let start = Instant::now();
        assert!(retry.wait(&stop).await);
        assert_eq!(start.elapsed().as_secs(), 1);

        stop.cancel();
        assert!(!retry.wait(&stop).await);
    }
}
