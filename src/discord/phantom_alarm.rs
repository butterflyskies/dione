//! Phantom canary alarms, sent once for each blocked target within a window.
//!
//! Every blocked call still gets its error; only the operator's alarm is held
//! back. Repeats are counted, and the next alarm for the same target says how
//! many there were. The state is in memory, so a restart starts again with an
//! alarm.

use crate::{discord::messaging::TargetOperation, recent_map::RecentMap};
use serenity::model::id::{ChannelId, MessageId};
use std::{
    fmt,
    sync::{Mutex, MutexGuard, PoisonError},
    time::{Duration, Instant},
};

/// How many targets are remembered. Above it the oldest is forgotten, so its
/// next blocked call raises an alarm again.
const REMEMBERED_ALARMS: usize = 256;

/// Why a target was blocked.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum AlarmReason {
    /// Discord says the message doesn't exist.
    UnknownMessage,
    /// The message isn't in the ledger, and the operation needs it there.
    NotInLedger,
}

/// One alarm. Two that are equal are repeats of each other.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct Alarm {
    pub(crate) reason: AlarmReason,
    pub(crate) operation: TargetOperation,
    pub(crate) message: MessageId,
    pub(crate) channel: ChannelId,
    /// The channel the alarm is posted to.
    pub(crate) destination: ChannelId,
}

impl fmt::Display for Alarm {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            operation,
            message,
            channel,
            ..
        } = self;
        write!(
            f,
            "⚠️ PHANTOM CANARY: {operation} target message {message} in channel {channel} "
        )?;
        f.write_str(match self.reason {
            AlarmReason::UnknownMessage => "returned Discord Unknown Message (10008)",
            AlarmReason::NotInLedger => "absent from ingress ledger; management blocked",
        })
    }
}

/// Blocked calls that no alarm has told the operator about.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Untold {
    count: u32,
    first: Instant,
    last: Instant,
}

impl Untold {
    fn one(at: Instant) -> Self {
        Self {
            count: 1,
            first: at,
            last: at,
        }
    }

    fn and(self, other: Self) -> Self {
        Self {
            count: self.count.saturating_add(other.count),
            first: self.first.min(other.first),
            last: self.last.max(other.last),
        }
    }
}

#[derive(Clone, Copy)]
struct Raised {
    /// When the last alarm was sent. `None` after one that Discord refused.
    sent_at: Option<Instant>,
    untold: Option<Untold>,
}

/// An alarm to post now.
#[derive(Debug)]
pub(crate) struct Page {
    pub(crate) text: String,
    pub(crate) sent: Sent,
}

/// What to give back about an alarm that can't be posted.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Sent {
    /// Tells this alarm from a later one, whose window must stay.
    at: Instant,
    /// The calls it tells about.
    tells: Untold,
}

pub(crate) struct PhantomAlarms(Mutex<RecentMap<Alarm, Raised>>);

impl Default for PhantomAlarms {
    fn default() -> Self {
        Self(Mutex::new(RecentMap::new(Some(REMEMBERED_ALARMS), None)))
    }
}

impl PhantomAlarms {
    /// The alarm to post for a blocked call, or `None` when the same one was
    /// sent less than `window` ago. That call is then counted.
    pub(crate) fn raise(&self, alarm: Alarm, window: Duration, now: Instant) -> Option<Page> {
        let mut raised = self.lock();
        let before = raised.get(&alarm, now).copied();
        let this = Untold::one(now);
        let untold = before.and_then(|before| before.untold);
        let tells = untold.map_or(this, |untold| untold.and(this));
        let recent = before
            .and_then(|before| before.sent_at)
            .filter(|sent_at| now.saturating_duration_since(*sent_at) < window);
        if recent.is_some() {
            let counted = Raised {
                sent_at: recent,
                untold: Some(tells),
            };
            raised.insert(alarm, counted, now);
            return None;
        }
        let sent = Raised {
            sent_at: Some(now),
            untold: None,
        };
        raised.insert(alarm, sent, now);
        let text = match untold {
            None => alarm.to_string(),
            Some(Untold { count, first, last }) => format!(
                "{alarm}\nBlocked before this without an alarm: {count} (first {} s ago, last {} s ago)",
                now.saturating_duration_since(first).as_secs(),
                now.saturating_duration_since(last).as_secs(),
            ),
        };
        Some(Page {
            text,
            sent: Sent { at: now, tells },
        })
    }

    /// Takes back an alarm that couldn't be posted: the next blocked call
    /// raises it again, and tells about these calls too. If a later alarm went
    /// out meanwhile, its window goes on and these calls wait for the next one.
    pub(crate) fn not_posted(&self, alarm: Alarm, sent: Sent, now: Instant) {
        let mut raised = self.lock();
        let since = raised.get(&alarm, now).copied();
        let untold = since
            .and_then(|since| since.untold)
            .map_or(sent.tells, |untold| sent.tells.and(untold));
        let refused = Raised {
            sent_at: since
                .and_then(|since| since.sent_at)
                .filter(|sent_at| *sent_at != sent.at),
            untold: Some(untold),
        };
        raised.insert(alarm, refused, now);
    }

    fn lock(&self) -> MutexGuard<'_, RecentMap<Alarm, Raised>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const WINDOW: Duration = Duration::from_secs(300);

    fn alarm() -> Alarm {
        Alarm {
            reason: AlarmReason::UnknownMessage,
            operation: TargetOperation::ReplyTo,
            message: MessageId::new(8),
            channel: ChannelId::new(42),
            destination: ChannelId::new(99),
        }
    }

    #[test]
    fn repeats_are_held_back_and_counted_in_the_next_alarm() {
        let alarms = PhantomAlarms::default();
        let start = Instant::now();
        let raise = |seconds| {
            alarms
                .raise(alarm(), WINDOW, start + Duration::from_secs(seconds))
                .map(|page| page.text)
        };
        let plain = "⚠️ PHANTOM CANARY: reply_to target message 8 in channel 42 returned Discord Unknown Message (10008)";

        assert_eq!(raise(0).as_deref(), Some(plain));
        assert_eq!(raise(10), None);
        assert_eq!(raise(299), None);
        assert_eq!(
            raise(300),
            Some(format!(
                "{plain}\nBlocked before this without an alarm: 2 (first 290 s ago, last 1 s ago)"
            ))
        );
        // The window starts again at that alarm, and so does the count.
        assert_eq!(raise(599), None);
        assert!(raise(600).unwrap().contains("without an alarm: 1 ("));
        assert_eq!(raise(1200).as_deref(), Some(plain));
    }

    #[test]
    fn an_alarm_that_differs_in_anything_is_not_a_repeat() {
        let alarms = PhantomAlarms::default();
        let now = Instant::now();
        assert!(alarms.raise(alarm(), WINDOW, now).is_some());
        for other in [
            Alarm {
                reason: AlarmReason::NotInLedger,
                ..alarm()
            },
            Alarm {
                operation: TargetOperation::React,
                ..alarm()
            },
            Alarm {
                message: MessageId::new(9),
                ..alarm()
            },
            Alarm {
                channel: ChannelId::new(43),
                ..alarm()
            },
            Alarm {
                destination: ChannelId::new(98),
                ..alarm()
            },
        ] {
            assert!(alarms.raise(other, WINDOW, now).is_some(), "{other:?}");
        }
    }

    #[test]
    fn a_window_of_zero_sends_every_alarm() {
        let alarms = PhantomAlarms::default();
        let now = Instant::now();
        for _ in 0..3 {
            assert!(alarms.raise(alarm(), Duration::ZERO, now).is_some());
        }
    }

    #[test]
    fn an_alarm_that_could_not_be_posted_is_raised_again_with_its_count() {
        let alarms = PhantomAlarms::default();
        let start = Instant::now();
        let at = |seconds| start + Duration::from_secs(seconds);

        let refused = alarms.raise(alarm(), WINDOW, at(0)).unwrap();
        // Blocked again while the first alarm was still on its way.
        assert!(alarms.raise(alarm(), WINDOW, at(1)).is_none());
        alarms.not_posted(alarm(), refused.sent, at(2));

        let page = alarms.raise(alarm(), WINDOW, at(5)).unwrap();
        assert!(
            page.text
                .ends_with("without an alarm: 2 (first 5 s ago, last 4 s ago)"),
            "{}",
            page.text
        );
        assert!(alarms.raise(alarm(), WINDOW, at(6)).is_none());
    }

    #[test]
    fn an_older_alarm_that_fails_late_leaves_the_window_of_a_newer_one() {
        let alarms = PhantomAlarms::default();
        let start = Instant::now();
        let at = |seconds| start + Duration::from_secs(seconds);

        let older = alarms.raise(alarm(), WINDOW, at(0)).unwrap();
        assert!(alarms.raise(alarm(), WINDOW, at(300)).is_some());
        alarms.not_posted(alarm(), older.sent, at(301));

        assert!(alarms.raise(alarm(), WINDOW, at(302)).is_none());
        let page = alarms.raise(alarm(), WINDOW, at(600)).unwrap();
        assert!(
            page.text
                .ends_with("without an alarm: 2 (first 600 s ago, last 298 s ago)"),
            "{}",
            page.text
        );
    }

    #[test]
    fn the_oldest_alarm_is_forgotten_above_the_limit() {
        let alarms = PhantomAlarms::default();
        let now = Instant::now();
        let numbered = |id| Alarm {
            message: MessageId::new(id),
            ..alarm()
        };
        let newest = REMEMBERED_ALARMS as u64 + 1;
        for id in 1..=newest {
            assert!(alarms.raise(numbered(id), WINDOW, now).is_some());
        }
        assert!(alarms.raise(numbered(newest), WINDOW, now).is_none());
        assert!(alarms.raise(numbered(1), WINDOW, now).is_some());
    }

    #[test]
    fn calls_at_the_same_moment_send_one_alarm() {
        let alarms = PhantomAlarms::default();
        let now = Instant::now();
        let start = std::sync::Barrier::new(8);
        let sent = std::thread::scope(|scope| {
            let calls: Vec<_> = (0..8)
                .map(|_| {
                    scope.spawn(|| {
                        start.wait();
                        alarms.raise(alarm(), WINDOW, now).is_some()
                    })
                })
                .collect();
            calls
                .into_iter()
                .map(|call| call.join().unwrap())
                .filter(|sent| *sent)
                .count()
        });
        assert_eq!(sent, 1);
    }
}
