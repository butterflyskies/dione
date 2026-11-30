//! Local fake Slack Web API and Socket Mode peers. Tests never reach real Slack.

use super::{SlackApi, SlackEndpoints, SlackPolicy, SlackPolicySource};
use axum::{Json, Router, extract::State, http::HeaderMap, routing::post};
use futures_util::StreamExt;
use secrecy::SecretString;
use serde_json::{Value, json};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::{TcpListener, TcpStream},
    time::timeout,
};
use tokio_tungstenite::{WebSocketStream, accept_async, tungstenite::Message};
use url::Url;

/// A fake Slack workspace `T1` whose bot user is `UBOT`.
#[derive(Clone)]
pub(crate) struct FakeSlack {
    pub(crate) api_base: Url,
    socket_url: Arc<Mutex<String>>,
    posts: Arc<Mutex<Vec<(String, Value)>>>,
    calls: Arc<Mutex<Vec<String>>>,
}

fn authorization(headers: &HeaderMap) -> String {
    headers
        .get("authorization")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .to_owned()
}

impl FakeSlack {
    pub(crate) async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let slack = Self {
            api_base: Url::parse(&format!("http://{address}/api/")).unwrap(),
            socket_url: Arc::default(),
            posts: Arc::default(),
            calls: Arc::default(),
        };
        let app = Router::new()
            .route(
                "/api/auth.test",
                post(|State(slack): State<FakeSlack>, headers: HeaderMap| async move {
                    slack.record(format!("auth.test {}", authorization(&headers)));
                    Json(json!({"ok": true, "team_id": "T1", "user_id": "UBOT", "bot_id": "B1"}))
                }),
            )
            .route(
                "/api/apps.connections.open",
                post(|State(slack): State<FakeSlack>, headers: HeaderMap| async move {
                    slack.record(format!("apps.connections.open {}", authorization(&headers)));
                    let url = slack.socket_url.lock().unwrap().clone();
                    Json(json!({"ok": true, "url": url}))
                }),
            )
            .route(
                "/api/chat.postMessage",
                post(
                    |State(slack): State<FakeSlack>,
                     headers: HeaderMap,
                     Json(body): Json<Value>| async move {
                        slack
                            .posts
                            .lock()
                            .unwrap()
                            .push((authorization(&headers), body));
                        Json(json!({"ok": true, "channel": "C1", "ts": "1700000099.000900"}))
                    },
                ),
            )
            .route(
                "/api/conversations.replies",
                post(
                    |State(slack): State<FakeSlack>, headers: HeaderMap, body: String| async move {
                        slack.record(format!(
                            "conversations.replies {body} {}",
                            authorization(&headers)
                        ));
                        Json(json!({"ok": true, "messages": [
                            {"user": "UALLOWED", "text": "<@UBOT> hello", "ts": "1700000000.000100"},
                            {"bot_id": "B1", "user": "UBOT", "text": "hi", "ts": "1700000099.000900"}
                        ]}))
                    },
                ),
            )
            .with_state(slack.clone());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        slack
    }

    fn record(&self, call: String) {
        self.calls.lock().unwrap().push(call);
    }

    /// Opens a Socket Mode listener and points `apps.connections.open` at it.
    pub(crate) async fn socket_listener(&self) -> TcpListener {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        *self.socket_url.lock().unwrap() = format!("ws://{}/link", listener.local_addr().unwrap());
        listener
    }

    pub(crate) fn posts(&self) -> Vec<(String, Value)> {
        self.posts.lock().unwrap().clone()
    }

    pub(crate) fn calls(&self) -> Vec<String> {
        self.calls.lock().unwrap().clone()
    }

    pub(crate) fn api(&self) -> SlackApi {
        SlackApi::new(
            SlackEndpoints {
                api_base: self.api_base.clone(),
                allow_plaintext: true,
            },
            SecretString::from("xapp-test".to_owned()),
            SecretString::from("xoxb-test".to_owned()),
        )
        .unwrap()
    }
}

/// Allows mentions in `C1` from `UALLOWED`.
pub(crate) fn policy() -> SlackPolicy {
    SlackPolicy {
        allowed_channels: ["C1".parse().unwrap()].into(),
        free_response_channels: Default::default(),
        allowed_users: ["UALLOWED".parse().unwrap()].into(),
        admins: Default::default(),
        direct_message_user: Some("UALLOWED".parse().unwrap()),
        ..SlackPolicy::default()
    }
}

/// [`policy`] as a source that never reloads.
pub(crate) fn fixed_policy() -> SlackPolicySource {
    SlackPolicySource::fixed(policy())
}

pub(crate) async fn accept(listener: &TcpListener) -> WebSocketStream<TcpStream> {
    let (stream, _) = timeout(Duration::from_secs(15), listener.accept())
        .await
        .unwrap()
        .unwrap();
    accept_async(stream).await.unwrap()
}

pub(crate) fn hello() -> Message {
    Message::Text(json!({"type":"hello","num_connections":1}).to_string())
}

pub(crate) fn envelope(id: &str, event: Value) -> Message {
    Message::Text(
        json!({
            "type": "events_api",
            "envelope_id": id,
            "accepts_response_payload": false,
            "retry_attempt": 0,
            "payload": {"type": "event_callback", "team_id": "T1", "event_id": format!("Ev{id}"), "event": event},
        })
        .to_string(),
    )
}

pub(crate) fn mention(user: &str) -> Value {
    json!({"type":"app_mention","user":user,"text":"<@UBOT> hello","ts":"1700000000.000100","channel":"C1"})
}

pub(crate) fn direct(user: &str) -> Value {
    json!({"type":"message","channel_type":"im","user":user,"text":"hi there","ts":"1700000001.000200","channel":"D1"})
}

/// Waits for the next envelope acknowledgement and returns its ID.
pub(crate) async fn next_ack<S: AsyncRead + AsyncWrite + Unpin>(
    socket: &mut WebSocketStream<S>,
) -> String {
    loop {
        match timeout(Duration::from_secs(15), socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
        {
            Message::Text(text) => {
                let ack: Value = serde_json::from_str(&text).unwrap();
                return ack["envelope_id"].as_str().unwrap().to_owned();
            }
            Message::Ping(_) | Message::Pong(_) => continue,
            other => panic!("unexpected frame {other:?}"),
        }
    }
}
