//! The contract's JSON frames. Raw wire structs stay in this file; the rest
//! of the module sees only validated frames.

use super::{BodyName, ConversationId, TurnNumber};
use crate::delivery::MAX_CONTENT_BYTES;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// The only protocol version this endpoint speaks.
pub(crate) const PROTOCOL: u32 = 1;

/// A frame from the bridge, validated.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum ToEndpoint {
    Hello(Hello),
    Heard(Heard),
    Played(Closing),
    Interrupt(Closing),
    End(End),
    Ping,
}

/// The bridge's first frame.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Hello {
    pub(crate) protocol: u32,
    /// `None` when the claimed body is not a valid body name, so it can
    /// never be this endpoint's body.
    pub(crate) body: Option<BodyName>,
}

/// A person finished saying something.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Heard {
    pub(crate) conversation: ConversationId,
    pub(crate) turn: TurnNumber,
    pub(crate) at: DateTime<Utc>,
    pub(crate) text: String,
}

/// A `played` or `interrupt`: the bridge closed a turn.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Closing {
    pub(crate) conversation: ConversationId,
    pub(crate) turn: TurnNumber,
    pub(crate) at: DateTime<Utc>,
    /// What the body played. Empty when nothing played.
    pub(crate) spoken: String,
}

/// The conversation is over.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct End {
    pub(crate) conversation: ConversationId,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum RawToEndpoint {
    Hello {
        protocol: u32,
        body: String,
    },
    Heard {
        conversation: ConversationId,
        turn: TurnNumber,
        at: DateTime<Utc>,
        text: String,
    },
    Played {
        conversation: ConversationId,
        turn: TurnNumber,
        at: DateTime<Utc>,
        spoken: String,
    },
    Interrupt {
        conversation: ConversationId,
        turn: TurnNumber,
        at: DateTime<Utc>,
        spoken: String,
    },
    End {
        conversation: ConversationId,
        /// Required by the contract; Dione records nothing for `end`.
        #[serde(rename = "at")]
        _at: DateTime<Utc>,
    },
    Ping {},
}

/// A text frame that is not a valid contract frame.
#[derive(Debug, Error)]
pub(crate) enum FrameError {
    #[error("{0}")]
    Malformed(#[source] serde_json::Error),
    /// Text longer than any inbox event may hold. It is refused whole,
    /// never truncated.
    #[error("{field} exceeds {MAX_CONTENT_BYTES} bytes")]
    TooLong { field: &'static str },
}

/// Refuses `value` when it is longer than [`MAX_CONTENT_BYTES`].
fn bounded(field: &'static str, value: String) -> Result<String, FrameError> {
    if value.len() > MAX_CONTENT_BYTES {
        return Err(FrameError::TooLong { field });
    }
    Ok(value)
}

impl ToEndpoint {
    /// Parses one text frame. Unknown fields are ignored, so `confidence`
    /// and `audience` pass through unread. `heard.text` and `spoken` are
    /// bounded by the inbox's [`MAX_CONTENT_BYTES`].
    pub(crate) fn parse(text: &str) -> Result<Self, FrameError> {
        let raw: RawToEndpoint = serde_json::from_str(text).map_err(FrameError::Malformed)?;
        Ok(match raw {
            RawToEndpoint::Hello { protocol, body } => Self::Hello(Hello {
                protocol,
                body: BodyName::parse(body).ok(),
            }),
            RawToEndpoint::Heard {
                conversation,
                turn,
                at,
                text,
            } => Self::Heard(Heard {
                conversation,
                turn,
                at,
                text: bounded("heard.text", text)?,
            }),
            RawToEndpoint::Played {
                conversation,
                turn,
                at,
                spoken,
            } => Self::Played(Closing {
                conversation,
                turn,
                at,
                spoken: bounded("played.spoken", spoken)?,
            }),
            RawToEndpoint::Interrupt {
                conversation,
                turn,
                at,
                spoken,
            } => Self::Interrupt(Closing {
                conversation,
                turn,
                at,
                spoken: bounded("interrupt.spoken", spoken)?,
            }),
            RawToEndpoint::End { conversation, _at } => Self::End(End { conversation }),
            RawToEndpoint::Ping {} => Self::Ping,
        })
    }
}

/// A frame to the bridge.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(crate) enum FromEndpoint {
    Ready {
        protocol: u32,
        construct: String,
    },
    State {
        state: VoiceState,
        conversation: ConversationId,
        turn: TurnNumber,
    },
    Say {
        conversation: ConversationId,
        turn: TurnNumber,
        text: String,
    },
    Done {
        conversation: ConversationId,
        turn: TurnNumber,
    },
    Error {
        code: ErrorCode,
        message: String,
    },
    Ping,
}

impl FromEndpoint {
    pub(crate) fn error(code: ErrorCode, message: impl Into<String>) -> Self {
        Self::Error {
            code,
            message: message.into(),
        }
    }

    /// The frame as the JSON text the bridge reads.
    pub(crate) fn to_text(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string(self)
    }
}

/// The endpoint states this endpoint reports. `handing_off` is never used:
/// Dione does not hand off.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum VoiceState {
    Thinking,
    Away,
    Idle,
}

/// The contract's error codes that this endpoint sends. `busy` answers a
/// `heard` the inbox already holds; a `heard` while a turn is open is
/// `bad_frame`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ErrorCode {
    BadFrame,
    UnsupportedProtocol,
    Unauthorized,
    WrongBody,
    Internal,
    Busy,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    const CONVERSATION: &str = "00000000-0000-4000-8000-000000000001";

    #[test]
    fn bridge_frames_parse_into_validated_frames() {
        let heard = ToEndpoint::parse(
            &json!({
                "type": "heard", "conversation": CONVERSATION, "turn": 3,
                "at": "2026-11-30T02:14:07Z", "text": "what are you working on today",
                "confidence": 0.93, "audience": [{"name": "unknown"}]
            })
            .to_string(),
        )
        .unwrap();
        assert_eq!(
            heard,
            ToEndpoint::Heard(Heard {
                conversation: CONVERSATION.parse().unwrap(),
                turn: TurnNumber::new(3).unwrap(),
                at: "2026-11-30T02:14:07Z".parse().unwrap(),
                text: "what are you working on today".into(),
            })
        );
        assert_eq!(
            ToEndpoint::parse(r#"{"type":"hello","protocol":1,"body":"test-body"}"#).unwrap(),
            ToEndpoint::Hello(Hello {
                protocol: 1,
                body: Some("test-body".parse().unwrap()),
            })
        );
        assert_eq!(
            ToEndpoint::parse(r#"{"type":"hello","protocol":2,"body":"Not A Body"}"#).unwrap(),
            ToEndpoint::Hello(Hello {
                protocol: 2,
                body: None,
            })
        );
        let closing = |kind: &str| {
            ToEndpoint::parse(
                &json!({
                    "type": kind, "conversation": CONVERSATION, "turn": 3,
                    "at": "2026-11-30T02:14:15Z", "spoken": ""
                })
                .to_string(),
            )
            .unwrap()
        };
        assert!(matches!(closing("played"), ToEndpoint::Played(c) if c.spoken.is_empty()));
        assert!(matches!(closing("interrupt"), ToEndpoint::Interrupt(_)));
        assert_eq!(
            ToEndpoint::parse(
                &json!({"type": "end", "conversation": CONVERSATION, "at": "2026-11-30T02:19:40Z"})
                    .to_string()
            )
            .unwrap(),
            ToEndpoint::End(End {
                conversation: CONVERSATION.parse().unwrap()
            })
        );
        assert_eq!(
            ToEndpoint::parse(r#"{"type":"ping"}"#).unwrap(),
            ToEndpoint::Ping
        );
    }

    #[test]
    fn malformed_frames_are_refused() {
        for frame in [
            json!({"type": "heard", "conversation": CONVERSATION, "at": "2026-11-30T02:14:07Z", "text": "x"}),
            json!({"type": "heard", "conversation": "6f1c", "turn": 1, "at": "2026-11-30T02:14:07Z", "text": "x"}),
            json!({"type": "heard", "conversation": "00000000-0000-4000-8000-00000000000A", "turn": 1, "at": "2026-11-30T02:14:07Z", "text": "x"}),
            json!({"type": "heard", "conversation": CONVERSATION, "turn": 0, "at": "2026-11-30T02:14:07Z", "text": "x"}),
            json!({"type": "heard", "conversation": CONVERSATION, "turn": 1, "at": "yesterday", "text": "x"}),
            json!({"type": "played", "conversation": CONVERSATION, "turn": 1, "at": "2026-11-30T02:14:07Z"}),
            json!({"type": "end", "conversation": CONVERSATION}),
            json!({"type": "hello", "protocol": -1, "body": "test-body"}),
            json!({"type": "dance"}),
            json!({"conversation": CONVERSATION}),
        ] {
            assert!(ToEndpoint::parse(&frame.to_string()).is_err(), "{frame}");
        }
        assert!(ToEndpoint::parse("not json").is_err());
    }

    #[test]
    fn heard_text_and_spoken_are_bounded_by_the_inbox_content_limit() {
        let frame = |kind: &str, field: &str, bytes: usize| {
            let mut frame = json!({
                "type": kind, "conversation": CONVERSATION, "turn": 1,
                "at": "2026-11-30T02:14:07Z"
            });
            frame[field] = json!("x".repeat(bytes));
            ToEndpoint::parse(&frame.to_string())
        };
        for (kind, field) in [
            ("heard", "text"),
            ("played", "spoken"),
            ("interrupt", "spoken"),
        ] {
            let accepted = frame(kind, field, MAX_CONTENT_BYTES).unwrap();
            let kept = match accepted {
                ToEndpoint::Heard(heard) => heard.text,
                ToEndpoint::Played(closing) | ToEndpoint::Interrupt(closing) => closing.spoken,
                other => panic!("{kind} parsed as {other:?}"),
            };
            assert_eq!(kept.len(), MAX_CONTENT_BYTES, "{kind}");
            let refused = frame(kind, field, MAX_CONTENT_BYTES + 1).unwrap_err();
            assert!(matches!(refused, FrameError::TooLong { .. }), "{kind}");
            assert_eq!(
                refused.to_string(),
                format!("{kind}.{field} exceeds 262144 bytes")
            );
        }
    }

    #[test]
    fn endpoint_frames_serialize_as_the_contract_shows() {
        let conversation: ConversationId = CONVERSATION.parse().unwrap();
        let turn = TurnNumber::new(3).unwrap();
        let cases = [
            (
                FromEndpoint::Ready {
                    protocol: 1,
                    construct: "TestConstruct".into(),
                },
                json!({"type": "ready", "protocol": 1, "construct": "TestConstruct"}),
            ),
            (
                FromEndpoint::State {
                    state: VoiceState::Thinking,
                    conversation: conversation.clone(),
                    turn,
                },
                json!({"type": "state", "state": "thinking", "conversation": CONVERSATION, "turn": 3}),
            ),
            (
                FromEndpoint::Say {
                    conversation: conversation.clone(),
                    turn,
                    text: "Hello.".into(),
                },
                json!({"type": "say", "conversation": CONVERSATION, "turn": 3, "text": "Hello."}),
            ),
            (
                FromEndpoint::Done { conversation, turn },
                json!({"type": "done", "conversation": CONVERSATION, "turn": 3}),
            ),
            (
                FromEndpoint::error(ErrorCode::BadFrame, "missing turn"),
                json!({"type": "error", "code": "bad_frame", "message": "missing turn"}),
            ),
            (FromEndpoint::Ping, json!({"type": "ping"})),
        ];
        for (frame, expected) in cases {
            let text = frame.to_text().unwrap();
            assert_eq!(serde_json::from_str::<Value>(&text).unwrap(), expected);
        }
    }
}
