//! Stdin for the MCP request loop, read ahead while a call runs so that a hung
//! call can't hide the client's exit or a stop signal (#46).

use serde_json::Value;
use std::{collections::VecDeque, future::Future, time::Duration};
use tokio::{
    io::{AsyncBufRead, AsyncBufReadExt, Lines},
    time::{Instant, sleep_until},
};
use tokio_util::sync::CancellationToken;

/// How long calls already received get to finish once Dione is told to stop,
/// counted from then, or once it sees that stdin ended, counted from when it
/// sees that and not from when the client closed it.
const STOP_GRACE: Duration = Duration::from_secs(5);
/// Lines held while a call runs. Past this, stdin waits for the call. Once the
/// call has run for [`BUSY_AFTER`], a transport that stops at the end of stdin
/// reads on, so that it still sees the end, and refuses each further request.
/// A detaching one goes on waiting.
const READ_AHEAD: usize = 64;
/// How long a call has to have run, with the read ahead full, before requests
/// are refused. Each call starts this clock again. So calls that each finish
/// sooner leave the end of stdin unseen until the lines before it are taken in,
/// and there is no limit counted from the client's close.
const BUSY_AFTER: Duration = Duration::from_secs(5);
/// Room past [`READ_AHEAD`] for notifications. They can't be refused, since
/// nothing answers them, and a permission request is one. One more than this
/// ends the input.
const NOTICE_RESERVE: usize = 64;
/// How long a refusal still being written may hold up a stop.
pub(super) const REFUSAL_FLUSH: Duration = Duration::from_secs(1);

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
    /// it may or may not have taken effect. A request there is no room for goes
    /// to `refuse`, one at a time. A write is dropped only when stopping and
    /// still blocked after [`REFUSAL_FLUSH`]; that poisons the output.
    pub(super) async fn run<T, W: Future<Output = ()>>(
        &mut self,
        call: impl Future<Output = T>,
        refuse: impl Fn(String) -> W,
    ) -> Option<T> {
        let mut call = Box::pin(call);
        let mut refusal = std::pin::pin!(None::<W>);
        let cancel = self.cancel.clone();
        let mut cancelled_at = None;
        let busy_at = Instant::now() + BUSY_AFTER;
        let mut busy = false;
        let mut output = None;
        // A refusal being written is finished before the answer goes back.
        while output.is_none() || refusal.is_some() {
            let deadline = cancelled_at
                .into_iter()
                .chain(self.stopping_since())
                .min()
                .map(|at| at + STOP_GRACE);
            tokio::select! {
                biased;
                done = &mut call, if output.is_none() => output = Some(done),
                _ = cancel.cancelled(), if cancelled_at.is_none() => {
                    cancelled_at = Some(Instant::now());
                }
                _ = sleep_until(deadline.unwrap_or_else(Instant::now)), if deadline.is_some() => {
                    break;
                }
                _ = sleep_until(busy_at), if self.end_stops && !busy => busy = true,
                () = async {
                    if let Some(write) = refusal.as_mut().as_pin_mut() {
                        write.await;
                    }
                }, if refusal.is_some() => refusal.set(None),
                line = self.read(), if self.ended.is_none()
                    && refusal.is_none()
                    && (busy || self.queued.len() < READ_AHEAD) =>
                {
                    if let Some(refused) = line.and_then(|line| self.hold(line)) {
                        refusal.set(Some(refuse(refused)));
                    }
                }
            }
        }
        // The call first: it may be holding the output the refusal waits for.
        drop(call);
        if let Some(write) = refusal.as_pin_mut()
            && tokio::time::timeout(REFUSAL_FLUSH, write).await.is_err()
        {
            tracing::warn!("stopping with a refusal still unwritten");
        }
        output
    }

    /// Queues a line read during a call, or returns a request to refuse.
    fn hold(&mut self, line: String) -> Option<String> {
        if self.queued.len() < READ_AHEAD {
            self.queued.push_back(line);
        } else if !is_notification(&line) {
            return Some(line);
        } else if self.queued.len() < READ_AHEAD + NOTICE_RESERVE {
            self.queued.push_back(line);
        } else {
            tracing::error!("too many notifications are waiting; closing stdin");
            self.ended = Some(Ended {
                client_closed: false,
                error: Some(std::io::Error::other("too many notifications waiting")),
                at: Instant::now(),
            });
        }
        None
    }

    /// When stdin ended, if that stops the process.
    fn stopping_since(&self) -> Option<Instant> {
        self.ended
            .as_ref()
            .filter(|_| self.end_stops)
            .map(|ended| ended.at)
    }

    /// Takes one line that isn't blank from stdin, or records its end.
    /// Cancel-safe.
    async fn read(&mut self) -> Option<String> {
        loop {
            match self.lines.next_line().await {
                Ok(Some(line)) if line.trim().is_empty() => {}
                Ok(Some(line)) => return Some(line),
                ended => {
                    let error = ended.err();
                    self.ended = Some(Ended {
                        client_closed: error.is_none() && !self.cancel.is_cancelled(),
                        error,
                        at: Instant::now(),
                    });
                    return None;
                }
            }
        }
    }
}

/// A message with a method and no id, which gets no answer.
fn is_notification(line: &str) -> bool {
    serde_json::from_str::<Value>(line.trim())
        .is_ok_and(|message| message.get("method").is_some() && message.get("id").is_none())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;

    const REQUEST: &str = r#"{"jsonrpc":"2.0","id":1,"method":"tools/call"}"#;
    const PERMISSION: &str =
        r#"{"jsonrpc":"2.0","method":"notifications/claude/channel/permission_request"}"#;

    fn lines(groups: &[(&str, usize)]) -> String {
        groups
            .iter()
            .map(|(line, count)| format!("{line}\n").repeat(*count))
            .collect()
    }

    /// Runs one slow call over `stdin` in a stopping transport.
    async fn run_over(stdin: &str) -> (StdioInput<&[u8]>, Vec<String>) {
        let refused = RefCell::new(Vec::new());
        let mut input = StdioInput::new(stdin.as_bytes(), true, CancellationToken::new());
        let call = tokio::time::sleep(BUSY_AFTER + Duration::from_secs(1));
        let done = input
            .run(call, |line| {
                refused.borrow_mut().push(line);
                async {}
            })
            .await;
        assert_eq!(done, Some(()));
        (input, refused.into_inner())
    }

    #[tokio::test(start_paused = true)]
    async fn a_permission_request_past_the_limit_is_still_queued() {
        let stdin = lines(&[
            (REQUEST, READ_AHEAD),
            ("", 3),
            (PERMISSION, 1),
            (REQUEST, 1),
        ]);
        let (input, refused) = run_over(&stdin).await;
        assert_eq!(refused, [REQUEST]);
        assert_eq!(input.queued.len(), READ_AHEAD + 1);
        assert_eq!(input.queued.back().unwrap(), PERMISSION);
        assert!(input.ended().unwrap().client_closed);
    }

    #[tokio::test(start_paused = true)]
    async fn more_notifications_than_the_reserve_holds_end_the_input() {
        let count = READ_AHEAD + NOTICE_RESERVE + 1;
        let stdin = lines(&[(PERMISSION, count)]);
        let (input, refused) = run_over(&stdin).await;
        assert!(refused.is_empty());
        assert_eq!(input.queued.len(), READ_AHEAD + NOTICE_RESERVE);
        let ended = input.ended().unwrap();
        assert!(!ended.client_closed);
        assert!(ended.error.is_some());
    }

    #[tokio::test(start_paused = true)]
    async fn quick_calls_behind_a_full_read_ahead_delay_seeing_the_end() {
        let count = READ_AHEAD + 6;
        let stdin: String = (0..count).map(|n| format!("{n}\n")).collect();
        let mut input = StdioInput::new(stdin.as_bytes(), true, CancellationToken::new());
        let each = BUSY_AFTER - Duration::from_millis(100);
        let started = Instant::now();
        let mut served = Vec::new();
        let mut end_seen_during = None;
        let mut cut_off = None;
        while let Some(line) = input.next_line().await {
            let call = tokio::time::sleep(each);
            let done = input
                .run(call, |line| async move { panic!("refused {line}") })
                .await;
            if input.ended().is_some() {
                end_seen_during.get_or_insert_with(|| line.clone());
            }
            match done {
                Some(()) => served.push(line),
                None => cut_off = Some(line),
            }
        }
        // Each finished call let one more line in, so the end was seen only
        // once all of them were in.
        assert_eq!(end_seen_during.as_deref(), Some("6"));
        assert_eq!(served, ["0", "1", "2", "3", "4", "5", "6"]);
        assert_eq!(cut_off.as_deref(), Some("7"));
        let unstarted: Vec<String> = input.unstarted().collect();
        let expected: Vec<String> = (8..count).map(|n| n.to_string()).collect();
        assert_eq!(unstarted, expected);
        assert!(started.elapsed() >= each * 6 + STOP_GRACE);
    }

    #[tokio::test(start_paused = true)]
    async fn a_blocked_refusal_does_not_stall_a_stop() {
        let stdin = lines(&[(REQUEST, READ_AHEAD + 1)]);
        let cancel = CancellationToken::new();
        let mut input = StdioInput::new(stdin.as_bytes(), true, cancel.clone());
        let stop = async {
            tokio::time::sleep(BUSY_AFTER * 2).await;
            cancel.cancel();
        };
        let call = std::future::pending::<()>();
        let run = input.run(call, |_| std::future::pending::<()>());
        let both = async { tokio::join!(run, stop).0 };
        let done = tokio::time::timeout(Duration::from_secs(60), both)
            .await
            .expect("a blocked refusal held up the stop");
        assert_eq!(done, None);
    }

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
