//! `periapsis_say` through the MCP request route, against a live voice
//! endpoint on loopback: what is listed, who may call it, and what reaches
//! the wire.
use super::*;
use crate::{
    delivery::{Admission, Inbox, InboxError, InboxEvent, ResidentInbox},
    periapsis::{ConstructName, PeriapsisSettings, PeriapsisVoice, TurnTimeout, runtime::serve},
};
use chrono::{DateTime, Utc};
use futures_util::{SinkExt, StreamExt};
use secrecy::SecretString;
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::{
    WebSocketStream, client_async,
    tungstenite::{
        Message,
        client::IntoClientRequest,
        http::{HeaderValue, header::AUTHORIZATION},
    },
};
use tokio_util::sync::CancellationToken;

const TOKEN: &str = "test-body-token";
const CONVERSATION: &str = "00000000-0000-4000-8000-000000000001";

struct Sink(mpsc::UnboundedSender<InboxEvent>);

impl ResidentInbox for Sink {
    fn admit(
        &self,
        event: InboxEvent,
        _deliver_after: Option<DateTime<Utc>>,
    ) -> BoxFuture<'_, Result<Admission, InboxError>> {
        let _ = self.0.send(event);
        Box::pin(async { Ok(Admission::Committed) })
    }
}

async fn send_frame(socket: &mut WebSocketStream<TcpStream>, frame: Value) {
    socket.send(Message::Text(frame.to_string())).await.unwrap();
}

async fn next_frame(socket: &mut WebSocketStream<TcpStream>) -> Value {
    loop {
        match tokio::time::timeout(Duration::from_secs(15), socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
        {
            Message::Text(text) => return serde_json::from_str(&text).unwrap(),
            Message::Ping(_) | Message::Pong(_) => {}
            other => panic!("unexpected message {other:?}"),
        }
    }
}

fn tools_listed(response: &Value) -> bool {
    response["result"]["tools"]
        .as_array()
        .expect("tools")
        .iter()
        .any(|tool| tool["name"] == "periapsis_say")
}

#[tokio::test]
async fn periapsis_say_is_resident_refuses_bad_arguments_and_speaks_once() {
    let (_dir, server) = server(HarnessConnection::claude()).await;
    let list_request = json!({"id":1,"method":"tools/list"});
    let before = handle_request(&server, list_request.clone())
        .await
        .expect("response");
    assert!(!tools_listed(&before));

    let (events, mut received) = mpsc::unbounded_channel();
    let voice = Arc::new(PeriapsisVoice::new(
        PeriapsisSettings {
            body: "test-body".parse().unwrap(),
            construct: ConstructName::new("TestConstruct").unwrap(),
            turn_timeout: TurnTimeout::DEFAULT,
            timeout_notice: None,
        },
        &SecretString::from(TOKEN.to_owned()),
        Inbox::new(Sink(events)),
    ));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let cancel = CancellationToken::new();
    let serving = tokio::spawn(serve(voice.clone(), listener, cancel.clone()));
    let server = server
        .with_module_tools(crate::periapsis::mcp_tools(Some(voice)).expect("definition"))
        .expect("registration");
    let after = handle_request(&server, list_request)
        .await
        .expect("response");
    assert!(tools_listed(&after));

    let mut upgrade = format!("ws://{address}/").into_client_request().unwrap();
    upgrade.headers_mut().insert(
        AUTHORIZATION,
        HeaderValue::from_str(&format!("Bearer {TOKEN}")).unwrap(),
    );
    let stream = TcpStream::connect(address).await.unwrap();
    let (mut socket, _) = client_async(upgrade, stream).await.unwrap();
    send_frame(
        &mut socket,
        json!({"type": "hello", "protocol": 1, "body": "test-body"}),
    )
    .await;
    assert_eq!(next_frame(&mut socket).await["type"], "ready");
    send_frame(
        &mut socket,
        json!({"type": "heard", "conversation": CONVERSATION, "turn": 1,
               "at": "2026-01-01T00:00:00Z", "text": "what are you working on today"}),
    )
    .await;
    let event = tokio::time::timeout(Duration::from_secs(15), received.recv())
        .await
        .unwrap()
        .unwrap();
    let handle = serde_json::to_value(event.meta()).unwrap()["reply_handle"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(
        next_frame(&mut socket).await,
        json!({"type": "state", "state": "thinking", "conversation": CONVERSATION, "turn": 1})
    );

    let valid = request(
        "periapsis_say",
        json!({"reply_handle": handle, "content": "Today I am on the forge."}),
    );
    assert!(resident_request_allowed(&server.module_tools, &valid));

    for arguments in [
        json!("not an object"),
        json!({"reply_handle": "periapsis-invalid", "content": "hello"}),
        json!({"reply_handle": "", "content": "hello"}),
        json!({"reply_handle": handle}),
        json!({"content": "hello"}),
        json!({"reply_handle": 1, "content": "hello"}),
        json!({"reply_handle": handle, "content": false}),
        json!({"reply_handle": handle, "content": "hello", "extra": true}),
    ] {
        let response = handle_request(&server, request("periapsis_say", arguments.clone()))
            .await
            .expect("response");
        assert!(
            response["error"]["message"]
                .as_str()
                .expect("error")
                .contains("invalid arguments"),
            "{arguments}: {response}"
        );
    }

    let response = handle_request(&server, valid.clone())
        .await
        .expect("response");
    assert_eq!(
        result_value(&response),
        json!({"conversation_id": CONVERSATION, "turn": "1"})
    );
    // The first frame after the refused calls is the valid call's say, so
    // none of them put anything on the wire.
    assert_eq!(
        next_frame(&mut socket).await,
        json!({"type": "say", "conversation": CONVERSATION, "turn": 1,
               "text": "Today I am on the forge."})
    );
    assert_eq!(
        next_frame(&mut socket).await,
        json!({"type": "done", "conversation": CONVERSATION, "turn": 1})
    );
    assert_eq!(
        next_frame(&mut socket).await,
        json!({"type": "state", "state": "idle", "conversation": CONVERSATION, "turn": 1})
    );

    let again = handle_request(
        &server,
        request(
            "periapsis_say",
            json!({"reply_handle": handle, "content": "a second answer"}),
        ),
    )
    .await
    .expect("response");
    assert!(again.get("error").is_some(), "{again}");
    assert!(again.get("result").is_none(), "{again}");

    cancel.cancel();
    tokio::time::timeout(Duration::from_secs(15), serving)
        .await
        .unwrap()
        .unwrap();
}
