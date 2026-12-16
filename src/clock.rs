//! Wall clock shared by the mute store and Rook, so tests can drive time.

use chrono::{DateTime, Utc};

/// Current wall time, supplied by the embedding application.
pub trait Clock: Send + Sync + 'static {
    /// Read current wall time.
    fn now(&self) -> DateTime<Utc>;
}

/// Production clock: `chrono::Utc::now()`.
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> DateTime<Utc> {
        Utc::now()
    }
}
