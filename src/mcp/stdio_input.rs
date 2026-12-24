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
/// Lines held while a call runs. Past this, a transport that stops at the end
/// of stdin refuses each further line, so that it still sees the end. A
/// detaching one leaves stdin unread until the call finishes.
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
            let line = self.read().await;
            self.queued.extend(line);
        }
        self.queued.pop_front()
    }

    /// The lines read and never handed out, once the request loop is over.
    pub(super) fn unstarted(&mut self) -> impl Iterator<Item = String> {
        self.queued.drain(..)
    }

    pub(super) fn ended(&self) -> Option<&Ended> {
        self.ended.as_ref()
    }

    /// Runs one call, reading ahead meanwhile. `None` means it was cut off, so
    /// it may or may not have taken effect. A line there is no room for goes to
    /// `refuse`, one at a time. Its write is always finished, since dropping it
    /// halfway would poison the output.
    pub(super) async fn run<T, W: Future<Output = ()>>(
        &mut self,
        call: impl Future<Output = T>,
        refuse: impl Fn(String) -> W,
    ) -> Option<T> {
        let mut call = Box::pin(call);
        let mut refusal = std::pin::pin!(None::<W>);
        let cancel = self.cancel.clone();
        let mut cancelled_at = None;
        let output = loop {
            let deadline = cancelled_at
                .into_iter()
                .chain(self.stopping_since())
                .min()
                .map(|at| at + STOP_GRACE);
            tokio::select! {
                biased;
                output = &mut call => break Some(output),
                _ = cancel.cancelled(), if cancelled_at.is_none() => {
                    cancelled_at = Some(Instant::now());
                }
                _ = sleep_until(deadline.unwrap_or_else(Instant::now)), if deadline.is_some() => {
                    break None;
                }
                () = async {
                    if let Some(write) = refusal.as_mut().as_pin_mut() {
                        write.await;
                    }
                }, if refusal.is_some() => refusal.set(None),
                line = self.read(), if self.ended.is_none()
                    && refusal.is_none()
                    && (self.end_stops || self.queued.len() < READ_AHEAD) =>
                {
                    match line {
                        Some(line) if self.queued.len() < READ_AHEAD => self.queued.push_back(line),
                        Some(line) => refusal.set(Some(refuse(line))),
                        None => {}
                    }
                }
            }
        };
        // The call first: it may be holding the output the refusal waits for.
        drop(call);
        if let Some(write) = refusal.as_pin_mut() {
            write.await;
        }
        output
    }

    /// When stdin ended, if that stops the process.
    fn stopping_since(&self) -> Option<Instant> {
        self.ended
            .as_ref()
            .filter(|_| self.end_stops)
            .map(|ended| ended.at)
    }

    /// Takes one line from stdin, or records its end. Cancel-safe.
    async fn read(&mut self) -> Option<String> {
        match self.lines.next_line().await {
            Ok(Some(line)) => Some(line),
            ended => {
                let error = ended.err();
                self.ended = Some(Ended {
                    client_closed: error.is_none() && !self.cancel.is_cancelled(),
                    error,
                    at: Instant::now(),
                });
                None
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn a_detaching_input_holds_back_instead_of_refusing() {
        let lines = "line\n".repeat(READ_AHEAD + 2);
        let mut input = StdioInput::new(lines.as_bytes(), false, CancellationToken::new());
        let call = tokio::time::sleep(Duration::from_secs(1));
        let done = input
            .run(call, |line| async move { panic!("refused {line}") })
            .await;
        assert_eq!(done, Some(()));
        assert_eq!(input.queued.len(), READ_AHEAD);
        assert!(input.ended().is_none());
    }
}
