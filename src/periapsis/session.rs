//! The state machine for one bridge connection. It does no I/O: the
//! connection task feeds it inputs with the current instant and carries out
//! the outputs it returns, in order.
//!
//! A turn opens at `heard` and stays open until the bridge closes it with
//! `played` or `interrupt`, which can arrive after Dione's `done`. The turn's
//! reply handle is spent by the first `periapsis_say`, by the deadline, by a
//! refused admission, or by the turn closing, whichever comes first.

use super::{
    ConversationId, PeriapsisSettings, ReplyHandle, TurnNumber,
    event::{ClosingKind, TurnEnding, closing_event, heard_event},
    wire::{Closing, End, ErrorCode, FromEndpoint, Heard, Hello, PROTOCOL, VoiceState},
};
use crate::delivery::InboxEvent;
use chrono::{DateTime, TimeDelta, Utc};
use std::time::{Duration, Instant};
use thiserror::Error;

/// Either side sends `ping` after this long without sending anything.
pub(crate) const PING_AFTER: Duration = Duration::from_secs(10);
/// A side that hears nothing for this long closes the connection.
pub(crate) const CLOSE_AFTER: Duration = Duration::from_secs(30);
const MAX_TURN_TIMEOUT_SECS: u64 = 3600;

/// How long the seat has to answer a turn: 1 to 3600 whole seconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TurnTimeout(u32);

impl TurnTimeout {
    /// The contract-neutral default: one minute.
    pub const DEFAULT: Self = Self(60);

    /// Accepts 1 to 3600 seconds.
    pub fn from_secs(secs: u64) -> Result<Self, TurnTimeoutError> {
        if secs == 0 || secs > MAX_TURN_TIMEOUT_SECS {
            return Err(TurnTimeoutError);
        }
        u32::try_from(secs).map(Self).map_err(|_| TurnTimeoutError)
    }

    /// The timeout in whole seconds, as written in the config.
    pub const fn as_secs(self) -> u64 {
        self.0 as u64
    }

    fn duration(self) -> Duration {
        Duration::from_secs(u64::from(self.0))
    }

    fn delta(self) -> TimeDelta {
        TimeDelta::seconds(i64::from(self.0))
    }
}

/// A turn timeout outside 1 to 3600 seconds.
#[derive(Debug, Error, PartialEq, Eq)]
#[error("periapsis.turn_timeout_secs must be from 1 to 3600")]
pub struct TurnTimeoutError;

/// One thing that happened to the connection.
#[derive(Debug)]
pub(crate) enum Input {
    Hello(Hello),
    /// A `heard`, with the handle minted for it and the wall-clock time it
    /// arrived, from which the handle's `expires_at` is reckoned.
    Heard {
        heard: Heard,
        handle: ReplyHandle,
        received: DateTime<Utc>,
    },
    Played(Closing),
    Interrupt(Closing),
    End(End),
    /// The contract's `ping` frame.
    Ping,
    /// A WebSocket-level ping or pong: traffic, and nothing else.
    Traffic,
    /// A frame that was not a contract frame, with the reason.
    BadFrame(String),
    /// A frame Dione could not take in because of its own failure, with the
    /// reason. It is answered with `internal`.
    Internal(String),
    /// The inbox took the last `heard` event, durably or not.
    Admitted,
    /// The inbox is unavailable: it did not take the last `heard` event.
    AdmitRefused,
    /// The inbox already held the last `heard` event, so it stored no reply
    /// handle the seat could answer with.
    AdmitDuplicate,
    /// A `periapsis_say` call.
    Say {
        handle: ReplyHandle,
        text: String,
    },
    /// Time passed. The task ticks at [`Session::next_wake`].
    Tick,
}

impl Input {
    fn is_traffic(&self) -> bool {
        match self {
            Self::Hello(_)
            | Self::Heard { .. }
            | Self::Played(_)
            | Self::Interrupt(_)
            | Self::End(_)
            | Self::Ping
            | Self::Traffic
            | Self::BadFrame(_)
            | Self::Internal(_) => true,
            Self::Admitted
            | Self::AdmitRefused
            | Self::AdmitDuplicate
            | Self::Say { .. }
            | Self::Tick => false,
        }
    }
}

/// One thing the connection task must do, in order.
#[derive(Debug)]
pub(crate) enum Output {
    Send(FromEndpoint),
    /// Admit a `heard` event and answer with `Admitted`, `AdmitRefused` or
    /// `AdmitDuplicate` before the next input.
    AdmitHeard(InboxEvent),
    /// Admit a closing event. Nothing waits on the result.
    Record(InboxEvent),
    /// The `periapsis_say` call answered its turn.
    SayAccepted {
        conversation: ConversationId,
        turn: TurnNumber,
    },
    SayRefused(SayRefusal),
    /// Close the connection. It is always the last output, and the task
    /// steps the session no further.
    Close,
}

/// Why a `periapsis_say` call did not answer its turn, or could not confirm
/// that it did.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum SayRefusal {
    /// The `say` frame was written, but the connection failed before `done`
    /// and `state idle` went out: the body may or may not have spoken it.
    /// Calling again is refused, since the handle is spent.
    #[error(
        "the answer reached the voice connection, but it failed before the turn finished; it may or may not have been spoken"
    )]
    OutcomeUnknown,
    /// The handle names no turn on the current connection.
    #[error("the reply handle names no turn on the current voice connection")]
    UnknownHandle,
    /// The turn's deadline passed before the call.
    #[error("the turn's reply deadline passed")]
    Expired,
    /// An earlier call already answered the turn.
    #[error("the turn was already answered")]
    AlreadyAnswered,
    /// The turn closed, by `interrupt`, `played`, `end`, an unavailable seat
    /// or a `heard` the inbox already held, before it was answered.
    #[error("the turn closed before it was answered")]
    TurnClosed,
    /// No body is connected.
    #[error("no voice body is connected")]
    NoConnection,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Reply {
    /// The `heard` event is being admitted. The seat has not seen the handle.
    Admitting,
    /// The seat may answer until the deadline.
    Pending,
    Said,
    TimedOut,
    /// The inbox was unavailable; the bridge was told `away`, and the
    /// connection closes.
    Away,
    /// The inbox already held the event; the bridge was told `busy`.
    Duplicate,
}

impl Reply {
    /// Why a say for a turn in this state, open or closed, is refused.
    fn refusal(self) -> SayRefusal {
        match self {
            Self::Said => SayRefusal::AlreadyAnswered,
            Self::TimedOut => SayRefusal::Expired,
            Self::Pending | Self::Away | Self::Duplicate => SayRefusal::TurnClosed,
            Self::Admitting => SayRefusal::UnknownHandle,
        }
    }
}

#[derive(Debug)]
struct OpenTurn {
    conversation: ConversationId,
    turn: TurnNumber,
    handle: ReplyHandle,
    deadline: Instant,
    reply: Reply,
}

impl OpenTurn {
    /// Times out a pending turn whose deadline has passed, and says whether
    /// it did.
    fn expire_if_due(
        &mut self,
        config: &PeriapsisSettings,
        now: Instant,
        out: &mut Vec<Output>,
    ) -> bool {
        let due = self.reply == Reply::Pending && now >= self.deadline;
        if due {
            self.time_out(config, out);
        }
        due
    }

    fn time_out(&mut self, config: &PeriapsisSettings, out: &mut Vec<Output>) {
        self.reply = Reply::TimedOut;
        if let Some(notice) = &config.timeout_notice {
            out.push(Output::Send(FromEndpoint::Say {
                conversation: self.conversation.clone(),
                turn: self.turn,
                text: notice.as_str().to_owned(),
            }));
        }
        self.finish(out);
    }

    fn finish(&self, out: &mut Vec<Output>) {
        out.push(Output::Send(FromEndpoint::Done {
            conversation: self.conversation.clone(),
            turn: self.turn,
        }));
        out.push(self.state(VoiceState::Idle));
    }

    fn state(&self, state: VoiceState) -> Output {
        Output::Send(FromEndpoint::State {
            state,
            conversation: self.conversation.clone(),
            turn: self.turn,
        })
    }
}

#[derive(Debug)]
struct ClosedTurn {
    handle: ReplyHandle,
    reply: Reply,
}

#[derive(Debug)]
struct CurrentConversation {
    conversation: ConversationId,
    last_turn: TurnNumber,
}

#[derive(Debug, Default)]
struct Ready {
    current: Option<CurrentConversation>,
    open: Option<OpenTurn>,
    /// The most recently closed turn, so a late call learns why it failed.
    last_closed: Option<ClosedTurn>,
}

#[derive(Debug)]
enum Phase {
    AwaitingHello,
    Ready(Ready),
}

/// One connection's protocol state.
#[derive(Debug)]
pub(crate) struct Session {
    config: PeriapsisSettings,
    phase: Phase,
    last_received: Instant,
    last_sent: Instant,
}

fn bad_frame(out: &mut Vec<Output>, message: impl Into<String>) {
    out.push(Output::Send(FromEndpoint::error(
        ErrorCode::BadFrame,
        message,
    )));
}

/// The ready state, or a `bad_frame` when `hello` has not been accepted.
fn ready_for_frame<'a>(phase: &'a mut Phase, out: &mut Vec<Output>) -> Option<&'a mut Ready> {
    match phase {
        Phase::Ready(ready) => Some(ready),
        Phase::AwaitingHello => {
            bad_frame(out, "the first frame must be hello");
            None
        }
    }
}

impl Session {
    pub(crate) fn new(config: PeriapsisSettings, now: Instant) -> Self {
        Self {
            config,
            phase: Phase::AwaitingHello,
            last_received: now,
            last_sent: now,
        }
    }

    /// Whether `hello` was accepted and the connection is open.
    pub(crate) fn is_ready(&self) -> bool {
        matches!(self.phase, Phase::Ready(_))
    }

    /// When the task must send [`Input::Tick`].
    pub(crate) fn next_wake(&self) -> Instant {
        let silence = self.last_received + CLOSE_AFTER;
        match &self.phase {
            Phase::AwaitingHello => silence,
            Phase::Ready(ready) => {
                let mut wake = silence.min(self.last_sent + PING_AFTER);
                if let Some(open) = &ready.open
                    && open.reply == Reply::Pending
                {
                    wake = wake.min(open.deadline);
                }
                wake
            }
        }
    }

    /// Applies one input and returns what the task must do, in order.
    pub(crate) fn step(&mut self, input: Input, now: Instant) -> Vec<Output> {
        let mut out = Vec::new();
        if input.is_traffic() {
            self.last_received = now;
        }
        match input {
            Input::Hello(hello) => self.hello(&hello, &mut out),
            Input::BadFrame(reason) => bad_frame(&mut out, reason),
            Input::Internal(reason) => out.push(Output::Send(FromEndpoint::error(
                ErrorCode::Internal,
                reason,
            ))),
            Input::Ping | Input::Traffic => {}
            Input::Tick => self.tick(now, &mut out),
            Input::Say { handle, text } => match &mut self.phase {
                Phase::Ready(ready) => ready.say(&self.config, &handle, text, now, &mut out),
                Phase::AwaitingHello => {
                    out.push(Output::SayRefused(SayRefusal::NoConnection));
                }
            },
            Input::Admitted => {
                if let Phase::Ready(ready) = &mut self.phase {
                    ready.admitted(&mut out);
                }
            }
            Input::AdmitRefused => {
                if let Phase::Ready(ready) = &mut self.phase {
                    ready.admit_refused(&mut out);
                }
            }
            Input::AdmitDuplicate => {
                if let Phase::Ready(ready) = &mut self.phase {
                    ready.admit_duplicate(&mut out);
                }
            }
            Input::Heard {
                heard,
                handle,
                received,
            } => {
                if let Some(ready) = ready_for_frame(&mut self.phase, &mut out) {
                    ready.heard(&self.config, heard, handle, received, now, &mut out);
                }
            }
            Input::Played(closing) => {
                if let Some(ready) = ready_for_frame(&mut self.phase, &mut out) {
                    ready.close_turn(&self.config, closing, ClosingKind::Played, &mut out);
                }
            }
            Input::Interrupt(closing) => {
                if let Some(ready) = ready_for_frame(&mut self.phase, &mut out) {
                    ready.close_turn(&self.config, closing, ClosingKind::Interrupted, &mut out);
                }
            }
            Input::End(end) => {
                if let Some(ready) = ready_for_frame(&mut self.phase, &mut out) {
                    ready.end(&end, &mut out);
                }
            }
        }
        if out.iter().any(|output| matches!(output, Output::Send(_))) {
            self.last_sent = now;
        }
        out
    }

    fn hello(&mut self, hello: &Hello, out: &mut Vec<Output>) {
        match self.phase {
            Phase::AwaitingHello => {}
            Phase::Ready(_) => return bad_frame(out, "hello was already accepted"),
        }
        if hello.protocol != PROTOCOL {
            out.push(Output::Send(FromEndpoint::error(
                ErrorCode::UnsupportedProtocol,
                format!("this endpoint speaks protocol {PROTOCOL}"),
            )));
            out.push(Output::Close);
        } else if hello.body.as_ref() != Some(&self.config.body) {
            out.push(Output::Send(FromEndpoint::error(
                ErrorCode::WrongBody,
                "hello.body is not the body this endpoint speaks for",
            )));
            out.push(Output::Close);
        } else {
            out.push(Output::Send(FromEndpoint::Ready {
                protocol: PROTOCOL,
                construct: self.config.construct.as_str().to_owned(),
            }));
            self.phase = Phase::Ready(Ready::default());
        }
    }

    fn tick(&mut self, now: Instant, out: &mut Vec<Output>) {
        if now.duration_since(self.last_received) >= CLOSE_AFTER {
            out.push(Output::Close);
            return;
        }
        let Phase::Ready(ready) = &mut self.phase else {
            return;
        };
        if let Some(open) = &mut ready.open {
            open.expire_if_due(&self.config, now, out);
        }
        if out.is_empty() && now.duration_since(self.last_sent) >= PING_AFTER {
            out.push(Output::Send(FromEndpoint::Ping));
        }
    }
}

impl Ready {
    /// Moves the open turn, if any, into `last_closed`. The task answers an
    /// admission before its next input, so a turn never closes while
    /// `Admitting`.
    fn close_open(&mut self) {
        if let Some(open) = self.open.take() {
            debug_assert_ne!(open.reply, Reply::Admitting, "a turn closed mid-admission");
            self.last_closed = Some(ClosedTurn {
                handle: open.handle,
                reply: open.reply,
            });
        }
    }

    fn heard(
        &mut self,
        config: &PeriapsisSettings,
        heard: Heard,
        handle: ReplyHandle,
        received: DateTime<Utc>,
        now: Instant,
        out: &mut Vec<Output>,
    ) {
        if let Some(open) = &self.open {
            return bad_frame(
                out,
                format!(
                    "turn {} is still open: close it with played or interrupt first",
                    open.turn
                ),
            );
        }
        if let Some(current) = &self.current
            && current.conversation == heard.conversation
            && heard.turn <= current.last_turn
        {
            return bad_frame(
                out,
                format!(
                    "turn {} does not follow turn {}",
                    heard.turn, current.last_turn
                ),
            );
        }
        let expires_at = received + config.turn_timeout.delta();
        let (conversation, turn) = (heard.conversation.clone(), heard.turn);
        let event = match heard_event(&config.body, heard, &handle, expires_at) {
            Ok(event) => event,
            Err(error) => return bad_frame(out, error.to_string()),
        };
        self.current = Some(CurrentConversation {
            conversation: conversation.clone(),
            last_turn: turn,
        });
        self.open = Some(OpenTurn {
            conversation,
            turn,
            handle,
            deadline: now + config.turn_timeout.duration(),
            reply: Reply::Admitting,
        });
        out.push(Output::AdmitHeard(event));
    }

    fn admitted(&mut self, out: &mut Vec<Output>) {
        if let Some(open) = &mut self.open
            && open.reply == Reply::Admitting
        {
            open.reply = Reply::Pending;
            out.push(open.state(VoiceState::Thinking));
        }
    }

    fn admit_refused(&mut self, out: &mut Vec<Output>) {
        if let Some(open) = &mut self.open
            && open.reply == Reply::Admitting
        {
            open.reply = Reply::Away;
            out.push(open.state(VoiceState::Away));
            out.push(Output::Send(FromEndpoint::Done {
                conversation: open.conversation.clone(),
                turn: open.turn,
            }));
            // The body cannot leave `away` by itself. The bridge reconnects,
            // and the person can try again.
            out.push(Output::Close);
        }
    }

    /// The turn is refused as `busy`, and the person can talk again at once.
    fn admit_duplicate(&mut self, out: &mut Vec<Output>) {
        if let Some(open) = &mut self.open
            && open.reply == Reply::Admitting
        {
            open.reply = Reply::Duplicate;
            out.push(Output::Send(FromEndpoint::error(
                ErrorCode::Busy,
                "this turn was already heard",
            )));
            open.finish(out);
        }
    }

    fn say(
        &mut self,
        config: &PeriapsisSettings,
        handle: &ReplyHandle,
        text: String,
        now: Instant,
        out: &mut Vec<Output>,
    ) {
        if let Some(open) = &mut self.open
            && open.handle == *handle
        {
            if open.expire_if_due(config, now, out) {
                return out.push(Output::SayRefused(SayRefusal::Expired));
            }
            if open.reply != Reply::Pending {
                return out.push(Output::SayRefused(open.reply.refusal()));
            }
            open.reply = Reply::Said;
            if !text.is_empty() {
                out.push(Output::Send(FromEndpoint::Say {
                    conversation: open.conversation.clone(),
                    turn: open.turn,
                    text,
                }));
            }
            open.finish(out);
            out.push(Output::SayAccepted {
                conversation: open.conversation.clone(),
                turn: open.turn,
            });
            return;
        }
        let refusal = match &self.last_closed {
            Some(closed) if closed.handle == *handle => closed.reply.refusal(),
            Some(_) | None => SayRefusal::UnknownHandle,
        };
        out.push(Output::SayRefused(refusal));
    }

    fn close_turn(
        &mut self,
        config: &PeriapsisSettings,
        closing: Closing,
        kind: ClosingKind,
        out: &mut Vec<Output>,
    ) {
        let Some(open) = self
            .open
            .as_ref()
            .filter(|open| open.conversation == closing.conversation && open.turn == closing.turn)
        else {
            return bad_frame(
                out,
                format!("turn {} of that conversation is not open", closing.turn),
            );
        };
        let ending = match open.reply {
            Reply::TimedOut => TurnEnding::TimedOut,
            Reply::Admitting | Reply::Pending | Reply::Said | Reply::Away | Reply::Duplicate => {
                TurnEnding::InTime
            }
        };
        // A closing frame the inbox cannot hold is refused whole, and the
        // turn stays open for a valid one, `end`, or a drop.
        let event = match closing_event(&config.body, closing, kind, ending) {
            Ok(event) => event,
            Err(error) => return bad_frame(out, error.to_string()),
        };
        self.close_open();
        out.push(Output::Record(event));
    }

    fn end(&mut self, end: &End, out: &mut Vec<Output>) {
        if let Some(current) = &self.current
            && current.conversation != end.conversation
        {
            return bad_frame(out, "end names a conversation that is not in progress");
        }
        self.close_open();
        self.current = None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        delivery::MAX_CONTENT_BYTES,
        periapsis::{ConstructName, TimeoutNotice},
    };
    use serde_json::{Value, json};

    const CONVERSATION: &str = "00000000-0000-4000-8000-000000000001";
    const OTHER_CONVERSATION: &str = "00000000-0000-4000-8000-000000000002";

    fn config(notice: Option<&str>) -> PeriapsisSettings {
        PeriapsisSettings {
            body: "test-body".parse().unwrap(),
            construct: ConstructName::new("TestConstruct").unwrap(),
            turn_timeout: TurnTimeout::DEFAULT,
            timeout_notice: notice.map(|notice| TimeoutNotice::new(notice).unwrap()),
        }
    }

    struct Machine {
        session: Session,
        now: Instant,
    }

    impl Machine {
        fn new(notice: Option<&str>) -> Self {
            let now = Instant::now();
            Self {
                session: Session::new(config(notice), now),
                now,
            }
        }

        /// A machine past `hello`.
        fn ready(notice: Option<&str>) -> Self {
            let mut machine = Self::new(notice);
            let out = machine.step(Input::Hello(Hello {
                protocol: 1,
                body: Some("test-body".parse().unwrap()),
            }));
            assert_eq!(
                frames(&out),
                [json!({"type": "ready", "protocol": 1, "construct": "TestConstruct"})]
            );
            machine
        }

        fn step(&mut self, input: Input) -> Vec<Output> {
            self.session.step(input, self.now)
        }

        fn advance(&mut self, by: Duration) {
            self.now += by;
        }

        /// Lets `by` pass while the bridge keeps the connection alive.
        fn wait(&mut self, by: Duration) {
            let step = Duration::from_secs(5);
            let mut left = by;
            while left > Duration::ZERO {
                let chunk = left.min(step);
                self.advance(chunk);
                self.step(Input::Traffic);
                left -= chunk;
            }
        }

        fn heard_in(&mut self, conversation: &str, turn: u32) -> (Vec<Output>, ReplyHandle) {
            let handle = ReplyHandle::generate().unwrap();
            let out = self.step(Input::Heard {
                heard: Heard {
                    conversation: conversation.parse().unwrap(),
                    turn: TurnNumber::new(turn).unwrap(),
                    at: "2026-01-01T00:00:00Z".parse().unwrap(),
                    text: "what are you working on today".into(),
                },
                handle: handle.clone(),
                received: "2026-01-01T00:00:01Z".parse().unwrap(),
            });
            (out, handle)
        }

        /// Opens `turn` and has the inbox commit it.
        fn thinking(&mut self, turn: u32) -> ReplyHandle {
            let (out, handle) = self.heard_in(CONVERSATION, turn);
            assert!(matches!(out.as_slice(), [Output::AdmitHeard(_)]));
            let out = self.step(Input::Admitted);
            assert_eq!(frames(&out), [state("thinking", turn)]);
            handle
        }

        fn say(&mut self, handle: &ReplyHandle, text: &str) -> Vec<Output> {
            self.step(Input::Say {
                handle: handle.clone(),
                text: text.into(),
            })
        }

        fn close(&mut self, kind: &str, turn: u32, spoken: &str) -> Vec<Output> {
            let closing = Closing {
                conversation: CONVERSATION.parse().unwrap(),
                turn: TurnNumber::new(turn).unwrap(),
                at: "2026-01-01T00:00:09Z".parse().unwrap(),
                spoken: spoken.into(),
            };
            self.step(match kind {
                "played" => Input::Played(closing),
                "interrupt" => Input::Interrupt(closing),
                other => panic!("no closing frame {other}"),
            })
        }
    }

    fn frames(out: &[Output]) -> Vec<Value> {
        out.iter()
            .filter_map(|output| match output {
                Output::Send(frame) => {
                    Some(serde_json::from_str(&frame.to_text().unwrap()).unwrap())
                }
                Output::AdmitHeard(_)
                | Output::Record(_)
                | Output::SayAccepted { .. }
                | Output::SayRefused(_)
                | Output::Close => None,
            })
            .collect()
    }

    fn state(state: &str, turn: u32) -> Value {
        json!({"type": "state", "state": state, "conversation": CONVERSATION, "turn": turn})
    }

    fn done(turn: u32) -> Value {
        json!({"type": "done", "conversation": CONVERSATION, "turn": turn})
    }

    fn say_frame(turn: u32, text: &str) -> Value {
        json!({"type": "say", "conversation": CONVERSATION, "turn": turn, "text": text})
    }

    fn error(code: &str) -> Value {
        // Tests compare the code; the message is checked where it matters.
        json!(code)
    }

    fn error_codes(out: &[Output]) -> Vec<Value> {
        frames(out)
            .into_iter()
            .filter(|frame| frame["type"] == "error")
            .map(|frame| frame["code"].clone())
            .collect()
    }

    fn refusal(out: &[Output]) -> Option<SayRefusal> {
        out.iter().find_map(|output| {
            if let Output::SayRefused(refusal) = output {
                Some(*refusal)
            } else {
                None
            }
        })
    }

    fn accepted(out: &[Output]) -> bool {
        out.iter()
            .any(|output| matches!(output, Output::SayAccepted { .. }))
    }

    fn recorded(out: &[Output]) -> Vec<&InboxEvent> {
        out.iter()
            .filter_map(|output| {
                if let Output::Record(event) = output {
                    Some(event)
                } else {
                    None
                }
            })
            .collect()
    }

    fn only_record(out: &[Output]) -> &InboxEvent {
        let records = recorded(out);
        assert_eq!(records.len(), 1, "expected one record, got {out:?}");
        records[0]
    }

    fn meta(event: &InboxEvent) -> Value {
        serde_json::to_value(event.meta()).unwrap()
    }

    fn closes(out: &[Output]) -> bool {
        out.iter().any(|output| matches!(output, Output::Close))
    }

    #[test]
    fn hello_for_this_body_and_protocol_is_answered_with_ready() {
        let machine = Machine::ready(None);
        assert!(machine.session.is_ready());
    }

    #[test]
    fn hello_with_another_protocol_or_body_closes_the_connection() {
        for (hello, code) in [
            (
                Hello {
                    protocol: 2,
                    body: Some("test-body".parse().unwrap()),
                },
                "unsupported_protocol",
            ),
            (
                Hello {
                    protocol: 1,
                    body: Some("other-body".parse().unwrap()),
                },
                "wrong_body",
            ),
            (
                Hello {
                    protocol: 1,
                    body: None,
                },
                "wrong_body",
            ),
        ] {
            let mut machine = Machine::new(None);
            let out = machine.step(Input::Hello(hello));
            assert_eq!(error_codes(&out), [error(code)]);
            assert!(closes(&out));
            assert!(!machine.session.is_ready());
        }
    }

    #[test]
    fn an_internal_failure_is_answered_with_internal_and_counts_as_traffic() {
        let mut machine = Machine::ready(None);
        machine.advance(CLOSE_AFTER - Duration::from_secs(1));
        let out = machine.step(Input::Internal("inbox unavailable".into()));
        assert_eq!(
            frames(&out),
            [json!({"type": "error", "code": "internal", "message": "inbox unavailable"})]
        );
        assert!(!closes(&out));
        machine.advance(Duration::from_secs(2));
        assert!(!closes(&machine.step(Input::Tick)));
        assert!(machine.session.is_ready());
    }

    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "a turn closed mid-admission")]
    fn a_turn_never_closes_before_its_admission_is_answered() {
        let mut machine = Machine::ready(None);
        let (out, _) = machine.heard_in(CONVERSATION, 1);
        assert!(matches!(out.as_slice(), [Output::AdmitHeard(_)]));
        machine.close("played", 1, "");
    }

    #[test]
    fn frames_before_hello_are_bad_frames_and_hello_still_works() {
        let mut machine = Machine::new(None);
        let (out, _) = machine.heard_in(CONVERSATION, 1);
        assert_eq!(error_codes(&out), [error("bad_frame")]);
        assert!(!closes(&out));
        let out = machine.step(Input::BadFrame("missing turn".into()));
        assert_eq!(
            frames(&out),
            [json!({"type": "error", "code": "bad_frame", "message": "missing turn"})]
        );
        let handle = ReplyHandle::generate().unwrap();
        assert_eq!(
            refusal(&machine.say(&handle, "hi")),
            Some(SayRefusal::NoConnection)
        );
        let out = machine.step(Input::Hello(Hello {
            protocol: 1,
            body: Some("test-body".parse().unwrap()),
        }));
        assert_eq!(frames(&out)[0]["type"], "ready");
        let out = machine.step(Input::Hello(Hello {
            protocol: 1,
            body: Some("test-body".parse().unwrap()),
        }));
        assert_eq!(error_codes(&out), [error("bad_frame")]);
        assert!(machine.session.is_ready());
    }

    #[test]
    fn heard_opens_a_turn_whose_event_carries_the_handle_and_expiry() {
        let mut machine = Machine::ready(None);
        let (out, handle) = machine.heard_in(CONVERSATION, 1);
        let [Output::AdmitHeard(event)] = out.as_slice() else {
            panic!("expected one admission, got {out:?}");
        };
        assert_eq!(event.content(), "what are you working on today");
        let meta = meta(event);
        assert_eq!(meta["kind"], "heard");
        assert_eq!(meta["reply_handle"], json!(handle.as_str()));
        assert_eq!(meta["expires_at"], "2026-01-01T00:01:01+00:00");
        assert_eq!(meta["turn"], "1");
        assert_eq!(
            frames(&machine.step(Input::Admitted)),
            [state("thinking", 1)]
        );
    }

    #[test]
    fn a_refused_admission_reports_away_and_done_and_closes_the_handle() {
        let mut machine = Machine::ready(None);
        let (_, handle) = machine.heard_in(CONVERSATION, 1);
        let out = machine.step(Input::AdmitRefused);
        assert_eq!(frames(&out), [state("away", 1), done(1)]);
        assert!(matches!(out.last(), Some(Output::Close)));
        assert_eq!(
            refusal(&machine.say(&handle, "late")),
            Some(SayRefusal::TurnClosed)
        );
        assert!(machine.step(Input::Admitted).is_empty());
    }

    #[test]
    fn a_duplicate_admission_reports_busy_and_leaves_the_connection_open() {
        let mut machine = Machine::ready(None);
        let (_, handle) = machine.heard_in(CONVERSATION, 1);
        let out = machine.step(Input::AdmitDuplicate);
        assert_eq!(error_codes(&out), [error("busy")]);
        assert_eq!(frames(&out)[1..], [done(1), state("idle", 1)]);
        assert!(!out.iter().any(|output| matches!(output, Output::Close)));
        assert_eq!(
            refusal(&machine.say(&handle, "late")),
            Some(SayRefusal::TurnClosed)
        );
        assert!(machine.close("played", 1, "").len() == 1);
        machine.thinking(2);
    }

    #[test]
    fn a_say_in_time_speaks_once_and_the_handle_is_then_spent() {
        let mut machine = Machine::ready(None);
        let handle = machine.thinking(1);
        let out = machine.say(&handle, "Today I am on the forge migration.");
        assert!(accepted(&out));
        assert_eq!(
            frames(&out),
            [
                say_frame(1, "Today I am on the forge migration."),
                done(1),
                state("idle", 1)
            ]
        );
        let out = machine.say(&handle, "again");
        assert_eq!(refusal(&out), Some(SayRefusal::AlreadyAnswered));
        assert!(frames(&out).is_empty());
        machine.close("played", 1, "Today I am on the forge migration.");
        assert_eq!(
            refusal(&machine.say(&handle, "after close")),
            Some(SayRefusal::AlreadyAnswered)
        );
    }

    #[test]
    fn an_empty_say_is_chosen_silence() {
        let mut machine = Machine::ready(None);
        let handle = machine.thinking(1);
        let out = machine.say(&handle, "");
        assert!(accepted(&out));
        assert_eq!(frames(&out), [done(1), state("idle", 1)]);
    }

    #[test]
    fn the_deadline_speaks_the_notice_and_a_later_say_is_expired() {
        let mut machine = Machine::ready(Some("Sorry, I lost my thread."));
        let handle = machine.thinking(1);
        machine.wait(Duration::from_secs(59));
        let out = machine.step(Input::Tick);
        assert!(frames(&out).iter().all(|frame| frame["type"] == "ping"));
        machine.wait(Duration::from_secs(1));
        let out = machine.step(Input::Tick);
        assert_eq!(
            frames(&out),
            [
                say_frame(1, "Sorry, I lost my thread."),
                done(1),
                state("idle", 1)
            ]
        );
        assert_eq!(
            refusal(&machine.say(&handle, "late")),
            Some(SayRefusal::Expired)
        );
        assert!(
            machine
                .step(Input::Tick)
                .iter()
                .all(|output| !matches!(output, Output::Send(FromEndpoint::Done { .. })))
        );
    }

    #[test]
    fn an_empty_notice_times_out_in_silence() {
        let mut machine = Machine::ready(None);
        let handle = machine.thinking(1);
        machine.wait(Duration::from_secs(60));
        let out = machine.step(Input::Tick);
        assert_eq!(frames(&out), [done(1), state("idle", 1)]);
        assert_eq!(
            refusal(&machine.say(&handle, "late")),
            Some(SayRefusal::Expired)
        );
    }

    #[test]
    fn a_say_after_the_deadline_but_before_the_tick_times_the_turn_out() {
        let mut machine = Machine::ready(Some("Sorry."));
        let handle = machine.thinking(1);
        machine.wait(Duration::from_secs(60));
        let out = machine.say(&handle, "too late");
        assert_eq!(refusal(&out), Some(SayRefusal::Expired));
        assert_eq!(
            frames(&out),
            [say_frame(1, "Sorry."), done(1), state("idle", 1)]
        );
        machine.close("played", 1, "Sorry.");
        assert_eq!(
            refusal(&machine.say(&handle, "later still")),
            Some(SayRefusal::Expired)
        );
    }

    #[test]
    fn an_unknown_handle_is_refused_while_the_right_one_is_accepted() {
        let mut machine = Machine::ready(None);
        let handle = machine.thinking(1);
        let stranger = ReplyHandle::generate().unwrap();
        let out = machine.say(&stranger, "no");
        assert_eq!(refusal(&out), Some(SayRefusal::UnknownHandle));
        assert!(frames(&out).is_empty());
        assert!(accepted(&machine.say(&handle, "yes")));
    }

    #[test]
    fn an_interrupt_while_thinking_closes_the_turn_without_done() {
        let mut machine = Machine::ready(None);
        let handle = machine.thinking(1);
        let out = machine.close("interrupt", 1, "");
        assert!(frames(&out).is_empty());
        let event = only_record(&out);
        assert_eq!(event.content(), "");
        assert_eq!(meta(event)["kind"], "interrupted");
        assert_eq!(meta(event).get("timed_out"), None);
        assert_eq!(
            refusal(&machine.say(&handle, "late")),
            Some(SayRefusal::TurnClosed)
        );
        let next = machine.thinking(2);
        assert!(accepted(&machine.say(&next, "answer to both")));
    }

    #[test]
    fn end_closes_the_open_turn_and_records_nothing() {
        let mut machine = Machine::ready(None);
        let handle = machine.thinking(1);
        let out = machine.step(Input::End(End {
            conversation: CONVERSATION.parse().unwrap(),
        }));
        assert!(out.is_empty(), "{out:?}");
        assert_eq!(
            refusal(&machine.say(&handle, "late")),
            Some(SayRefusal::TurnClosed)
        );
        let (out, next) = machine.heard_in(OTHER_CONVERSATION, 1);
        assert!(matches!(out.as_slice(), [Output::AdmitHeard(_)]));
        machine.step(Input::Admitted);
        assert!(accepted(&machine.say(&next, "new conversation")));
    }

    #[test]
    fn end_for_another_conversation_is_a_bad_frame() {
        let mut machine = Machine::ready(None);
        let handle = machine.thinking(1);
        let out = machine.step(Input::End(End {
            conversation: OTHER_CONVERSATION.parse().unwrap(),
        }));
        assert_eq!(error_codes(&out), [error("bad_frame")]);
        assert!(accepted(&machine.say(&handle, "still open")));
    }

    #[test]
    fn a_closing_frame_after_done_is_accepted_and_recorded() {
        for (kind, event_kind) in [("played", "played"), ("interrupt", "interrupted")] {
            let mut machine = Machine::ready(None);
            let handle = machine.thinking(1);
            assert!(accepted(&machine.say(&handle, "Today I am on the forge.")));
            let out = machine.close(kind, 1, "Today I am on the");
            assert!(error_codes(&out).is_empty());
            let event = only_record(&out);
            assert_eq!(event.content(), "Today I am on the");
            assert_eq!(meta(event)["kind"], event_kind);
            assert_eq!(meta(event).get("reply_handle"), None);
        }
    }

    #[test]
    fn heard_before_the_previous_closing_frame_is_a_bad_frame() {
        let mut machine = Machine::ready(None);
        let handle = machine.thinking(1);
        assert!(accepted(&machine.say(&handle, "answer")));
        let (out, _) = machine.heard_in(CONVERSATION, 2);
        assert_eq!(error_codes(&out), [error("bad_frame")]);
        assert!(
            !out.iter()
                .any(|output| matches!(output, Output::AdmitHeard(_)))
        );
        machine.close("played", 1, "answer");
        let (out, _) = machine.heard_in(CONVERSATION, 2);
        assert!(matches!(out.as_slice(), [Output::AdmitHeard(_)]));
    }

    #[test]
    fn a_closing_frame_for_a_turn_that_is_not_open_is_a_bad_frame() {
        let mut machine = Machine::ready(None);
        let handle = machine.thinking(1);
        let out = machine.close("played", 2, "");
        assert_eq!(error_codes(&out), [error("bad_frame")]);
        assert!(recorded(&out).is_empty());
        assert!(accepted(&machine.say(&handle, "turn 1 is still open")));
        let out = machine.close("played", 1, "turn 1 is still open");
        assert_eq!(recorded(&out).len(), 1);
        let out = machine.close("played", 1, "twice");
        assert_eq!(error_codes(&out), [error("bad_frame")]);
    }

    #[test]
    fn a_closing_frame_the_inbox_cannot_hold_leaves_the_turn_open() {
        let mut machine = Machine::ready(None);
        let handle = machine.thinking(1);
        let out = machine.close("interrupt", 1, &"x".repeat(MAX_CONTENT_BYTES + 1));
        assert_eq!(error_codes(&out), [error("bad_frame")]);
        assert!(recorded(&out).is_empty());
        assert!(accepted(&machine.say(&handle, "still open")));
        let out = machine.close("played", 1, &"x".repeat(MAX_CONTENT_BYTES));
        assert_eq!(only_record(&out).content().len(), MAX_CONTENT_BYTES);
    }

    #[test]
    fn turns_must_increase_within_a_conversation() {
        let mut machine = Machine::ready(None);
        machine.thinking(2);
        machine.close("played", 2, "");
        for turn in [1, 2] {
            let (out, _) = machine.heard_in(CONVERSATION, turn);
            assert_eq!(error_codes(&out), [error("bad_frame")], "turn {turn}");
        }
        let (out, _) = machine.heard_in(CONVERSATION, 3);
        assert!(matches!(out.as_slice(), [Output::AdmitHeard(_)]));
    }

    #[test]
    fn the_closing_event_of_a_timed_out_turn_holds_the_notice_apart() {
        for notice in [Some("Sorry, I lost my thread."), None] {
            let mut machine = Machine::ready(notice);
            machine.thinking(1);
            machine.wait(Duration::from_secs(60));
            machine.step(Input::Tick);
            let spoken = notice.unwrap_or("");
            let out = machine.close("played", 1, spoken);
            let event = only_record(&out);
            assert_eq!(event.content(), "");
            assert_eq!(meta(event)["timed_out"], json!(true));
            assert_eq!(meta(event)["notice_spoken"], json!(spoken));
        }
    }

    #[test]
    fn idle_connections_ping_after_ten_seconds_and_close_after_thirty_silent() {
        let mut machine = Machine::ready(None);
        let start = machine.now;
        assert_eq!(machine.session.next_wake(), start + PING_AFTER);
        machine.advance(Duration::from_secs(9));
        assert!(machine.step(Input::Tick).is_empty());
        machine.advance(Duration::from_secs(1));
        assert_eq!(
            frames(&machine.step(Input::Tick)),
            [json!({"type": "ping"})]
        );
        assert_eq!(machine.session.next_wake(), start + Duration::from_secs(20));
        machine.advance(Duration::from_secs(10));
        machine.step(Input::Traffic);
        machine.advance(Duration::from_secs(29));
        let out = machine.step(Input::Tick);
        assert!(!closes(&out));
        machine.advance(Duration::from_secs(1));
        let out = machine.step(Input::Tick);
        assert!(closes(&out));
        assert!(frames(&out).is_empty());
    }

    #[test]
    fn a_silent_connection_closes_before_hello_too() {
        let mut machine = Machine::new(None);
        machine.advance(Duration::from_secs(29));
        assert!(machine.step(Input::Tick).is_empty());
        machine.advance(Duration::from_secs(1));
        assert!(closes(&machine.step(Input::Tick)));
    }

    #[test]
    fn the_next_wake_includes_the_turn_deadline_only_while_it_is_pending() {
        let now = Instant::now();
        let mut machine = Machine {
            session: Session::new(
                PeriapsisSettings {
                    turn_timeout: TurnTimeout::from_secs(5).unwrap(),
                    ..config(None)
                },
                now,
            ),
            now,
        };
        machine.step(Input::Hello(Hello {
            protocol: 1,
            body: Some("test-body".parse().unwrap()),
        }));
        let start = machine.now;
        let handle = machine.thinking(1);
        assert_eq!(machine.session.next_wake(), start + Duration::from_secs(5));
        assert!(accepted(&machine.say(&handle, "answer")));
        assert_eq!(machine.session.next_wake(), start + PING_AFTER);
    }

    #[test]
    fn a_say_one_second_before_the_deadline_is_accepted() {
        let mut machine = Machine::ready(Some("Sorry, I lost my thread."));
        let handle = machine.thinking(1);
        machine.wait(Duration::from_secs(59));
        let out = machine.say(&handle, "just in time");
        assert!(accepted(&out), "{out:?}");
        assert_eq!(refusal(&out), None);
        assert_eq!(
            frames(&out),
            [say_frame(1, "just in time"), done(1), state("idle", 1)]
        );
    }

    #[test]
    fn turn_timeouts_are_bounded() {
        assert_eq!(TurnTimeout::from_secs(60).unwrap(), TurnTimeout::DEFAULT);
        assert_eq!(TurnTimeout::DEFAULT.as_secs(), 60);
        assert!(TurnTimeout::from_secs(1).is_ok());
        assert!(TurnTimeout::from_secs(3600).is_ok());
        assert!(TurnTimeout::from_secs(0).is_err());
        assert!(TurnTimeout::from_secs(3601).is_err());
    }
}
