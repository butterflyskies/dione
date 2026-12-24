//! Stdin for the MCP request loop, read ahead while a call runs so that a hung
//! call can't hide the client's exit or a stop signal (#46).

use std::{collections::VecDeque, future::Future, time::Duration};
use tokio::{
    io::{AsyncBufRead, AsyncBufReadExt, Lines},
    time::{Instant, sleep_until},
};
use tokio_util::sync::CancellationToken;

/// How long calls already received get to finish once Dione is told to stop or
/// its client closes stdin.
const STOP_GRACE: Duration = Duration::from_secs(5);
/// Lines held while a call runs. Past this, stdin waits for the call.
const READ_AHEAD: usize = 64;

/// How stdin ended.
pub(super) struct Ended {
    /// A clean end of file that arrived before any other stop.
    pub(super) client_closed: bool,
    pub(super) error: Option<std::io::Error>,
    at: Instant,
}

pub(super) struct StdioInput<R> {
    lines: Lines<R>,
    queued: VecDeque<String>,
    ended: Option<Ended>,
    /// Whether the end of stdin stops the process, as opposed to detaching.
    end_stops: bool,
    cancel: CancellationToken,
}

impl<R: AsyncBufRead + Unpin> StdioInput<R> {
    pub(super) fn new(stdin: R, end_stops: bool, cancel: CancellationToken) -> Self {
        Self {
            lines: stdin.lines(),
            queued: VecDeque::new(),
            ended: None,
            end_stops,
            cancel,
        }
    }

    /// The next line, or `None` once stdin has ended and no more of what was
    /// read before that will run. Cancel-safe.
    pub(super) async fn next_line(&mut self) -> Option<String> {
        if self
            .stopping_since()
            .is_some_and(|at| at.elapsed() >= STOP_GRACE)
        {
            return None;
        }
        if self.queued.is_empty() && self.ended.is_none() {
            self.read().await;
        }
        self.queued.pop_front()
    }

    pub(super) fn ended(&self) -> Option<&Ended> {
        self.ended.as_ref()
    }

    /// Runs one call, reading ahead meanwhile. `None` means it was cut off, so
    /// it may or may not have taken effect.
    pub(super) async fn run<T>(&mut self, call: impl Future<Output = T>) -> Option<T> {
        tokio::pin!(call);
        let cancel = self.cancel.clone();
        let mut cancelled_at = None;
        loop {
            let deadline = cancelled_at
                .into_iter()
                .chain(self.stopping_since())
                .min()
                .map(|at| at + STOP_GRACE);
            tokio::select! {
                biased;
                output = &mut call => return Some(output),
                _ = cancel.cancelled(), if cancelled_at.is_none() => {
                    cancelled_at = Some(Instant::now());
                }
                _ = sleep_until(deadline.unwrap_or_else(Instant::now)), if deadline.is_some() => {
                    return None;
                }
                _ = self.read(), if self.ended.is_none() && self.queued.len() < READ_AHEAD => {}
            }
        }
    }

    /// When stdin ended, if that stops the process.
    fn stopping_since(&self) -> Option<Instant> {
        self.ended
            .as_ref()
            .filter(|_| self.end_stops)
            .map(|ended| ended.at)
    }

    /// Takes one line from stdin, or records its end. Cancel-safe.
    async fn read(&mut self) {
        match self.lines.next_line().await {
            Ok(Some(line)) => self.queued.push_back(line),
            ended => {
                let error = ended.err();
                self.ended = Some(Ended {
                    client_closed: error.is_none() && !self.cancel.is_cancelled(),
                    error,
                    at: Instant::now(),
                });
            }
        }
    }
}
