//! The resident inbox events a voice turn produces.
//!
//! Every event says it is private voice speech: meta `source` is `voice` and
//! `private` is `true`. `turn` is a decimal string, because inbox meta holds
//! text or flags only, and times are RFC 3339.

use super::{
    BodyName, ReplyHandle,
    wire::{Closing, Heard},
};
use crate::delivery::{InboxEvent, InboxEventError, InboxMeta, MetaValue, ProviderEventKey};
use chrono::{DateTime, Utc};
use serde_json::{Map, Value};

/// How the bridge closed a turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ClosingKind {
    Played,
    Interrupted,
}

impl ClosingKind {
    fn name(self) -> &'static str {
        match self {
            Self::Played => "played",
            Self::Interrupted => "interrupted",
        }
    }
}

/// Whether Dione timed out the turn before the bridge closed it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TurnEnding {
    /// The seat answered, or the bridge closed the turn first.
    InTime,
    /// The deadline passed; anything played was Dione's timeout notice.
    /// Such an event never carries content: `closing_event` builds it on a
    /// path that has no content to give.
    TimedOut,
}

fn base_meta(
    body: &BodyName,
    kind: &str,
    conversation: &super::ConversationId,
    turn: super::TurnNumber,
    at: DateTime<Utc>,
    reply_handle: Option<&ReplyHandle>,
) -> Result<InboxMeta, InboxEventError> {
    let mut meta = InboxMeta::platform(
        "periapsis",
        at.to_rfc3339(),
        reply_handle.map(ReplyHandle::as_str),
    )?;
    meta.extend([
        ("kind", MetaValue::from(kind)),
        ("body", body.as_str().into()),
        ("conversation_id", conversation.as_str().into()),
        ("turn", turn.to_string().into()),
        ("source", "voice".into()),
        ("private", true.into()),
    ])?;
    Ok(meta)
}

/// The identity one frame of one turn is stored under. Core compares it without
/// reading it, so these argument types are the check on it.
fn event_key(
    body: &BodyName,
    conversation: &super::ConversationId,
    turn: super::TurnNumber,
    kind: &str,
) -> ProviderEventKey {
    let id = [
        ("body", Value::from(body.as_str())),
        ("conversation", conversation.as_str().into()),
        ("turn", turn.get().into()),
        ("kind", kind.into()),
    ];
    ProviderEventKey::Plugin {
        provider: "periapsis".to_owned(),
        id: Map::from_iter(id.map(|(name, value)| (name.to_owned(), value))),
    }
}

/// The event that opens a turn. It carries the turn's reply handle and the
/// time the handle expires.
pub(crate) fn heard_event(
    body: &BodyName,
    heard: Heard,
    handle: &ReplyHandle,
    expires_at: DateTime<Utc>,
) -> Result<InboxEvent, InboxEventError> {
    let mut meta = base_meta(
        body,
        "heard",
        &heard.conversation,
        heard.turn,
        heard.at,
        Some(handle),
    )?;
    meta.insert("expires_at", expires_at.to_rfc3339())?;
    InboxEvent::new(
        event_key(body, &heard.conversation, heard.turn, "heard"),
        heard.text,
        meta,
    )
}

/// The event that records how a turn closed.
///
/// For a turn Dione timed out, `spoken` is the timeout notice, not the
/// construct's words, so the content is empty and the notice as played goes
/// to `notice_spoken`, kept even when it is empty.
pub(crate) fn closing_event(
    body: &BodyName,
    closing: Closing,
    kind: ClosingKind,
    ending: TurnEnding,
) -> Result<InboxEvent, InboxEventError> {
    let mut meta = base_meta(
        body,
        kind.name(),
        &closing.conversation,
        closing.turn,
        closing.at,
        None,
    )?;
    let content = match ending {
        TurnEnding::InTime => closing.spoken,
        TurnEnding::TimedOut => {
            meta.insert("timed_out", true)?;
            meta.insert("notice_spoken", closing.spoken.as_str())?;
            String::new()
        }
    };
    InboxEvent::new(
        event_key(body, &closing.conversation, closing.turn, kind.name()),
        content,
        meta,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{delivery::MAX_CONTENT_BYTES, periapsis::TurnNumber};
    use serde_json::{Value, json};
    use std::collections::HashSet;

    fn body() -> BodyName {
        "test-body".parse().unwrap()
    }

    fn heard() -> Heard {
        Heard {
            conversation: "00000000-0000-4000-8000-000000000001".parse().unwrap(),
            turn: TurnNumber::new(3).unwrap(),
            at: "2026-01-01T00:00:00Z".parse().unwrap(),
            text: "what are you working on today".into(),
        }
    }

    fn closing(spoken: &str) -> Closing {
        Closing {
            conversation: "00000000-0000-4000-8000-000000000001".parse().unwrap(),
            turn: TurnNumber::new(3).unwrap(),
            at: "2026-01-01T00:00:08Z".parse().unwrap(),
            spoken: spoken.into(),
        }
    }

    fn fixture(name: &str) -> Value {
        let path = format!(
            "{}/tests/fixtures/resident-inbox/{name}.json",
            env!("CARGO_MANIFEST_DIR")
        );
        serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
    }

    #[test]
    fn heard_event_matches_the_pinned_periapsis_fixture() {
        let handle = ReplyHandle::parse(format!("periapsis-{}", "ab".repeat(32))).unwrap();
        let event = heard_event(
            &body(),
            heard(),
            &handle,
            "2026-01-01T00:01:00Z".parse().unwrap(),
        )
        .unwrap();
        assert_eq!(
            serde_json::to_value(&event).unwrap(),
            fixture("periapsis-event")
        );
        let restored: InboxEvent = serde_json::from_value(fixture("periapsis-event")).unwrap();
        assert_eq!(restored, event);
    }

    #[test]
    fn closing_events_match_the_pinned_periapsis_fixtures() {
        let spoken = "Today I am mostly on the forge migration.";
        for (name, spoken, kind, ending) in [
            (
                "periapsis-played-event",
                spoken,
                ClosingKind::Played,
                TurnEnding::InTime,
            ),
            (
                "periapsis-interrupted-event",
                "Today I am mostly on the",
                ClosingKind::Interrupted,
                TurnEnding::InTime,
            ),
            (
                "periapsis-played-timed-out-event",
                "Sorry, I lost my thread.",
                ClosingKind::Played,
                TurnEnding::TimedOut,
            ),
            (
                "periapsis-played-timed-out-empty-notice-event",
                "",
                ClosingKind::Played,
                TurnEnding::TimedOut,
            ),
            (
                "periapsis-interrupted-timed-out-event",
                "Sorry, I lost",
                ClosingKind::Interrupted,
                TurnEnding::TimedOut,
            ),
        ] {
            let event = closing_event(&body(), closing(spoken), kind, ending).unwrap();
            assert_eq!(
                serde_json::to_value(&event).unwrap(),
                fixture(name),
                "{name}"
            );
            let restored: InboxEvent = serde_json::from_value(fixture(name)).unwrap();
            assert_eq!(restored, event, "{name}");
        }
    }

    #[test]
    fn a_timed_out_closing_keeps_its_notice_out_of_the_content() {
        let in_time = closing_event(
            &body(),
            closing("the construct's words"),
            ClosingKind::Interrupted,
            TurnEnding::InTime,
        )
        .unwrap();
        assert_eq!(in_time.content(), "the construct's words");
        let meta = serde_json::to_value(in_time.meta()).unwrap();
        assert_eq!(meta.get("timed_out"), None);
        assert_eq!(meta.get("notice_spoken"), None);
        assert_eq!(meta["kind"], "interrupted");

        let timed_out = closing_event(
            &body(),
            closing("the notice"),
            ClosingKind::Interrupted,
            TurnEnding::TimedOut,
        )
        .unwrap();
        assert_eq!(timed_out.content(), "");
        let meta = serde_json::to_value(timed_out.meta()).unwrap();
        assert_eq!(meta["timed_out"], json!(true));
        assert_eq!(meta["notice_spoken"], json!("the notice"));
    }

    #[test]
    fn a_timed_out_closing_never_carries_content() {
        for kind in [ClosingKind::Played, ClosingKind::Interrupted] {
            for spoken in [
                "",
                "Sorry.",
                "the construct's words",
                &"x".repeat(MAX_CONTENT_BYTES),
            ] {
                let event =
                    closing_event(&body(), closing(spoken), kind, TurnEnding::TimedOut).unwrap();
                assert_eq!(event.content(), "", "{kind:?}");
                let meta = serde_json::to_value(event.meta()).unwrap();
                assert_eq!(meta["notice_spoken"], json!(spoken));
                assert_eq!(meta["timed_out"], json!(true));
                let in_time =
                    closing_event(&body(), closing(spoken), kind, TurnEnding::InTime).unwrap();
                assert_eq!(in_time.content(), spoken, "{kind:?}");
            }
        }
    }

    #[test]
    fn every_event_is_marked_private_voice_and_heard_alone_carries_a_handle() {
        let handle = ReplyHandle::generate().unwrap();
        let opened = heard_event(&body(), heard(), &handle, Utc::now()).unwrap();
        let played = closing_event(
            &body(),
            closing(""),
            ClosingKind::Played,
            TurnEnding::InTime,
        )
        .unwrap();
        for event in [&opened, &played] {
            let meta = serde_json::to_value(event.meta()).unwrap();
            assert_eq!(meta["source"], json!("voice"));
            assert_eq!(meta["private"], json!(true));
            assert_eq!(meta["turn"], json!("3"));
        }
        let played_meta = serde_json::to_value(played.meta()).unwrap();
        assert_eq!(played_meta.get("reply_handle"), None);
        assert_eq!(played_meta.get("expires_at"), None);
        let heard_meta = serde_json::to_value(opened.meta()).unwrap();
        assert_eq!(heard_meta["reply_handle"], json!(handle.as_str()));
    }

    /// The inbox drops an event whose key it already holds, so no two frames
    /// of a conversation may share one.
    #[test]
    fn each_frame_of_each_turn_has_its_own_key() {
        let handle = ReplyHandle::generate().unwrap();
        let mut keys = HashSet::new();
        for number in [3, 4] {
            let turn = TurnNumber::new(number).unwrap();
            let frame = Heard { turn, ..heard() };
            let opened = heard_event(&body(), frame, &handle, Utc::now()).unwrap();
            assert!(keys.insert(opened.key().clone()));
            for kind in [ClosingKind::Played, ClosingKind::Interrupted] {
                let frame = Closing {
                    turn,
                    ..closing("")
                };
                let closed = closing_event(&body(), frame, kind, TurnEnding::InTime).unwrap();
                assert!(keys.insert(closed.key().clone()), "{kind:?}");
            }
        }
    }

    #[test]
    fn heard_text_beyond_the_inbox_bound_builds_no_event() {
        let handle = ReplyHandle::generate().unwrap();
        let mut long = heard();
        long.text = "x".repeat(MAX_CONTENT_BYTES);
        assert!(heard_event(&body(), long.clone(), &handle, Utc::now()).is_ok());
        long.text.push('x');
        assert!(matches!(
            heard_event(&body(), long, &handle, Utc::now()),
            Err(InboxEventError::ContentTooLong)
        ));
    }
}
