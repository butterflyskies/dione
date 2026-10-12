use super::*;
use crate::{
    discord::events::{MessageEvent, MessageTargeting, NotificationEvent},
    mcp::notifications::IntoNotification,
    timestamp::Timestamp,
};
use serenity::model::id::{ChannelId, MessageId, UserId};
use tokio::io::{AsyncBufReadExt, BufReader};

#[test]
fn validates_envelope_and_preserves_nested_metadata() {
    let valid = json!({"jsonrpc":"2.0","method":"notifications/claude/channel","params":{"content":"hello","meta":{"evidence":[{"locator":{"message_id":"20"},"valid":true}],"optional":null}}});
    assert_eq!(
        ChannelEvent::parse(&valid).unwrap().notification(),
        json!({"jsonrpc":"2.0","method":"notifications/dione/event","params":{"version":1,"content":"hello","meta":{"evidence":[{"locator":{"message_id":"20"},"valid":true}],"optional":null}}})
    );
    for invalid in [
        Value::Null,
        json!({"jsonrpc":"1.0","method":"notifications/claude/channel","params":{"content":"hello","meta":{}}}),
        json!({"jsonrpc":"2.0","id":null,"method":"notifications/claude/channel","params":{"content":"hello","meta":{}}}),
        json!({"jsonrpc":"2.0","method":"other","params":{"content":"hello","meta":{}}}),
        json!({"jsonrpc":"2.0","method":"notifications/claude/channel","params":{"content":1,"meta":{}}}),
        json!({"jsonrpc":"2.0","method":"notifications/claude/channel","params":{"content":"hello","meta":[]}}),
        json!({"jsonrpc":"2.0","method":"notifications/claude/channel","params":{"content":"hello"}}),
    ] {
        assert!(ChannelEvent::parse(&invalid).is_err(), "{invalid}");
    }
    let permission = NotificationEvent::PermissionResponse {
        request_id: "request".into(),
        granted: true,
    }
    .into_notification();
    assert!(matches!(
        ChannelEvent::parse(&permission),
        Err(ProjectionError {
            kind: ProjectionErrorKind::Permission
        })
    ));
}

#[test]
fn projects_real_rendered_message_reaction_config_and_trace() {
    let message = NotificationEvent::Message(MessageEvent {
        chat_id: ChannelId::new(10),
        message_id: MessageId::new(20),
        user: "author".into(),
        user_id: UserId::new(30),
        author_kind: Default::default(),
        content: "hello".into(),
        targeting: MessageTargeting::DirectMessage,
        timestamp: Timestamp::parse("2026-01-01T00:00:00Z").unwrap(),
        attachments: vec![],
        is_voice_message: false,
        thread_parent_id: None,
        reply_to_message_id: Some(MessageId::new(19)),
        reply_to_user_id: None,
        reply_to_user: None,
        reply_to_content_preview: None,
        bells: None,
        bells_status: None,
    });
    let cases = [
        (
            message,
            json!({"version":1,"content":"hello","meta":{"chat_id":"10","message_id":"20","user":"author","user_id":"30","ts":"2026-01-01T00:00:00+00:00","reply_to_message_id":"19"}}),
        ),
        (
            NotificationEvent::Reaction {
                chat_id: ChannelId::new(10),
                message_id: MessageId::new(20),
                user: "author".into(),
                user_id: UserId::new(30),
                emoji: "ok".into(),
                self_react: false,
            },
            json!({"version":1,"content":"reacted with ok","meta":{"chat_id":"10","message_id":"20","user":"author","user_id":"30","type":"reaction","emoji":"ok"}}),
        ),
        (
            NotificationEvent::ConfigError {
                error: "invalid key".into(),
            },
            json!({"version":1,"content":"config.toml parse error — running on last valid config. Error: invalid key","meta":{"type":"config_error"}}),
        ),
        (
            NotificationEvent::Trace {
                level: "info".into(),
                target: "test".into(),
                message: "ready".into(),
                fields: vec![],
            },
            json!({"version":1,"content":"ready","meta":{"type":"trace","level":"info","target":"test"}}),
        ),
    ];
    for (event, expected) in cases {
        let rendered = event.into_notification();
        assert_eq!(
            ChannelEvent::parse(&rendered).unwrap().notification(),
            json!({"jsonrpc":"2.0","method":"notifications/dione/event","params":expected})
        );
    }
}

#[tokio::test]
async fn concurrent_response_and_event_are_complete_lines_and_rejection_writes_nothing() {
    let (writer, reader) = tokio::io::duplex(32);
    let connection = HarnessConnection::oh_my_pi_with_output(ProtocolOutput::new(writer));
    let permission = NotificationEvent::PermissionResponse {
        request_id: "no".into(),
        granted: true,
    }
    .into_notification();
    assert!(connection.deliver(&permission).await.is_err());
    let response = json!({"jsonrpc":"2.0","id":7,"result":{"content":[]}});
    let event = json!({"jsonrpc":"2.0","method":"notifications/claude/channel","params":{"content":"hello","meta":{"reply_to_message_id":"19"}}});
    let read = async {
        let mut lines = BufReader::new(reader).lines();
        let mut values = Vec::new();
        for _ in 0..2 {
            values.push(
                serde_json::from_str::<Value>(&lines.next_line().await.unwrap().unwrap()).unwrap(),
            );
        }
        values
    };
    let (_, delivered, values) = tokio::join!(
        connection.output().write(&response),
        connection.deliver(&event),
        read
    );
    delivered.unwrap();
    assert!(values.contains(&json!({"jsonrpc":"2.0","id":7,"result":{"content":[]}})));
    assert!(values.contains(&json!({"jsonrpc":"2.0","method":"notifications/dione/event","params":{"version":1,"content":"hello","meta":{"reply_to_message_id":"19"}}})));
}

#[test]
fn projects_real_coalesced_metadata() {
    let events = [20, 21].map(|id| NotificationEvent::MessageDelete {
        chat_id: ChannelId::new(10),
        message_id: MessageId::new(id),
        thread_parent_id: None,
    });
    let Some(crate::coalesce::CoalesceResult::Coalesced(rendered)) =
        crate::coalesce::coalesce(events.into(), None)
    else {
        panic!("two deletes must coalesce");
    };
    assert_eq!(
        ChannelEvent::parse(&rendered).unwrap().notification(),
        json!({
            "jsonrpc":"2.0","method":"notifications/dione/event",
            "params":{"version":1,"content":"[events ch=10 n=2]\n\n!delete|20\n\n!delete|21\n","meta":{"chat_id":"10","type":"batch","format":"events_v1"}}
        })
    );
}

#[test]
fn projects_real_evidence_metadata() {
    let rendered = NotificationEvent::MessageEdit {
        chat_id: ChannelId::new(10),
        message_id: MessageId::new(20),
        user: "author".into(),
        user_id: UserId::new(30),
        new_content: "claim [🔍=v2:claim:AAAAAAAAAAw]".into(),
        timestamp: Timestamp::parse("2026-01-01T00:00:00Z").unwrap(),
        thread_parent_id: None,
        reply_to_message_id: None,
    }
    .into_notification();
    assert_eq!(
        ChannelEvent::parse(&rendered).unwrap().notification(),
        json!({
            "jsonrpc":"2.0","method":"notifications/dione/event",
            "params":{"version":1,"content":"claim [🔍=v2:claim:AAAAAAAAAAw]","meta":{
                "chat_id":"10","message_id":"20","user":"author","user_id":"30","type":"message_edit","ts":"2026-01-01T00:00:00+00:00",
                "claim_locators":[{"locator":"v2:claim:AAAAAAAAAAw","author_id":"30"}]
            }}
        })
    );
}
