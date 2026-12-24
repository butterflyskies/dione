//! Integration tests for the MCP JSON-RPC protocol layer.
//!
//! These tests exercise `handle_request` (via `test_helpers::dispatch_request`)
//! and `event_to_notification` (via `test_helpers::make_notification`) without
//! a real Discord connection. Tool calls that require Discord HTTP are tested
//! either up to the gate-rejection path or against a local mock HTTP server.

use dione::{
    core::{AttachmentSummary, Availability},
    discord::events::{MessageEvent, NotificationEvent},
    harness::HarnessConnection,
    mcp::server::{DioneServer, test_helpers},
    no_rly::consent::ConsentGate,
    queue::AccessQueue,
    state::new_state,
    teams::{
        ReplyHandle,
        edge::LiveReplyReceipt,
        runtime::{TeamsReplyAuthority, TeamsRuntimeError},
    },
    timestamp::Timestamp,
    tracing_channel::TraceLevelController,
};
use serde_json::{Value, json};
use serenity::{
    http::{Http, HttpBuilder},
    model::id::{ChannelId, MessageId, UserId},
};
use std::{future::Future, pin::Pin, sync::Arc};
use tempfile::TempDir;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::Mutex,
    task::JoinHandle,
};

fn temp_state_dir() -> (TempDir, camino::Utf8PathBuf) {
    let dir = TempDir::new().unwrap();
    let path = camino::Utf8PathBuf::from_path_buf(dir.path().to_path_buf()).unwrap();
    (dir, path)
}

static CONFIG_FIXTURE_LOCK: Mutex<()> = Mutex::const_new(());

#[tokio::test]
async fn can_view_channel_is_discovered_with_main_schema_in_every_harness() {
    let (_directory, state_dir) = temp_state_dir();
    for harness in [
        HarnessConnection::claude(),
        HarnessConnection::oh_my_pi(),
        codex_connection(&state_dir),
    ] {
        let server = make_server_with_harness(&state_dir, harness).await;
        let list = test_helpers::dispatch_request(
            &server,
            json!({
                "jsonrpc":"2.0", "id":1, "method":"tools/list"
            }),
        )
        .await
        .unwrap();
        let tools = list["result"]["tools"].as_array().unwrap();
        let matches: Vec<_> = tools
            .iter()
            .filter(|tool| tool["name"] == "can_view_channel")
            .collect();
        assert_eq!(matches.len(), 1);
        assert_eq!(
            matches[0]["inputSchema"],
            json!({
                "type":"object", "required":["channel_id","user_ids"],
                "properties":{
                    "channel_id":{"type":"string"},
                    "user_ids":{"type":"array","items":{"type":"string"},"minItems":1,"maxItems":25}
                }
            })
        );
    }
}

#[tokio::test]
async fn channel_audience_is_discovered_without_requiring_candidate_users() {
    let (_directory, state_dir) = temp_state_dir();
    for harness in [
        HarnessConnection::claude(),
        HarnessConnection::oh_my_pi(),
        codex_connection(&state_dir),
    ] {
        let server = make_server_with_harness(&state_dir, harness).await;
        let list = test_helpers::dispatch_request(
            &server,
            json!({"jsonrpc":"2.0", "id":1, "method":"tools/list"}),
        )
        .await
        .unwrap();
        let tools = list["result"]["tools"].as_array().unwrap();
        let definitions: Vec<_> = tools
            .iter()
            .filter(|tool| tool["name"] == "channel_effective_audience")
            .collect();
        assert_eq!(definitions.len(), 1);
        assert_eq!(
            definitions[0]["inputSchema"],
            json!({
                "type":"object", "required":["channel_id"],
                "properties":{"channel_id":{"type":"string"}}
            })
        );
    }
}

struct ConfigFixtureGuard {
    state_dir: camino::Utf8PathBuf,
    #[allow(dead_code)]
    lease: tokio::sync::MutexGuard<'static, ()>,
}

impl Drop for ConfigFixtureGuard {
    fn drop(&mut self) {
        std::fs::write(self.state_dir.join("config.toml"), "").expect("reset test config on disk");
        let state_dir = self.state_dir.clone();
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("config reset runtime");
            let (_, error) = runtime.block_on(dione::config::reload_config(&state_dir));
            assert!(error.is_none(), "reset config fixture: {error:?}");
        })
        .join()
        .expect("config reset thread");
    }
}

async fn load_config_fixture(state_dir: &camino::Utf8PathBuf, toml: &str) -> ConfigFixtureGuard {
    let lease = CONFIG_FIXTURE_LOCK.lock().await;
    std::fs::write(state_dir.join("config.toml"), toml).expect("write test config");
    let (_, error) = dione::config::reload_config(state_dir).await;
    assert!(error.is_none(), "load config fixture: {error:?}");
    ConfigFixtureGuard {
        state_dir: state_dir.clone(),
        lease,
    }
}

/// The `tools/list` result a host receives from a server over `state_dir`.
async fn served_tools_list(state_dir: &camino::Utf8PathBuf) -> serde_json::Value {
    let server = make_server(state_dir).await;
    let response = test_helpers::dispatch_request(
        &server,
        json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list" }),
    )
    .await
    .expect("tools/list response");
    response["result"].clone()
}

async fn make_server(state_dir: &camino::Utf8PathBuf) -> DioneServer {
    make_server_with_http(
        state_dir,
        Arc::new(serenity::http::Http::new("fake-token-for-tests")),
    )
    .await
}

async fn make_server_with_http(state_dir: &camino::Utf8PathBuf, http: Arc<Http>) -> DioneServer {
    make_server_with_connection(state_dir, http, HarnessConnection::claude()).await
}

async fn make_server_with_harness(
    state_dir: &camino::Utf8PathBuf,
    harness: HarnessConnection,
) -> DioneServer {
    make_server_with_connection(
        state_dir,
        Arc::new(serenity::http::Http::new("fake-token-for-tests")),
        harness,
    )
    .await
}

async fn make_server_with_connection(
    state_dir: &camino::Utf8PathBuf,
    http: Arc<Http>,
    harness: HarnessConnection,
) -> DioneServer {
    let state = new_state();
    // The tests' refused channel is known not to be a thread, so refusing it
    // asks Discord nothing.
    state.write().await.record_thread_parent(999_999, None);
    let queue = Arc::new(Mutex::new(AccessQueue::load(state_dir)));
    DioneServer::new(
        state,
        queue,
        http,
        state_dir.clone(),
        TraceLevelController::noop(),
        harness,
        Arc::new(ConsentGate::new(state_dir)),
        Arc::new(dione::ingress_ledger::IngressLedger::new()),
        dione::core::ModuleInstanceId::new(
            dione::core::ProviderId::new("discord").unwrap(),
            dione::core::ModuleSlotId::new("primary").unwrap(),
        ),
        None,
    )
    .await
    .expect("Discord reply registration")
}

#[derive(Default)]
struct CapturingTeamsReply {
    calls: std::sync::Mutex<Vec<(String, String)>>,
    reject_unknown_handle: bool,
}

impl TeamsReplyAuthority for CapturingTeamsReply {
    fn reply<'a>(
        &'a self,
        handle: &'a ReplyHandle,
        text: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<LiveReplyReceipt, TeamsRuntimeError>> + Send + 'a>>
    {
        Box::pin(async move {
            self.calls
                .lock()
                .expect("capture Teams reply")
                .push((handle.as_str().to_owned(), text.to_owned()));
            if self.reject_unknown_handle {
                return Err(TeamsRuntimeError {
                    kind: dione::teams::TeamsRuntimeErrorKind::UnknownReplyHandle,
                });
            }
            Ok(LiveReplyReceipt {
                incoming_activity_id: "incoming".parse().unwrap(),
                outgoing_activity_id: "outgoing".parse().unwrap(),
                conversation_id: "conversation".parse().unwrap(),
            })
        })
    }
}

async fn missing_access_http() -> (Arc<Http>, Arc<Mutex<Vec<String>>>, JoinHandle<()>) {
    permission_http(false).await
}

async fn permission_http(
    open_admin_dm: bool,
) -> (Arc<Http>, Arc<Mutex<Vec<String>>>, JoinHandle<()>) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let address = listener.local_addr().unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let captured_requests = Arc::clone(&requests);
    let server = tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut bytes = Vec::new();
            let mut buffer = [0_u8; 1024];
            loop {
                let read = stream.read(&mut buffer).await.unwrap();
                if read == 0 {
                    break;
                }
                bytes.extend_from_slice(&buffer[..read]);
                if bytes.windows(4).any(|window| window == b"\r\n\r\n") {
                    break;
                }
            }
            let header_end = bytes
                .windows(4)
                .position(|window| window == b"\r\n\r\n")
                .map(|position| position + 4)
                .unwrap();
            let headers = String::from_utf8_lossy(&bytes[..header_end]);
            let content_length = headers.lines().find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("content-length")
                    .then(|| value.trim().parse::<usize>().unwrap())
            });
            let chunked = headers.lines().any(|line| {
                let Some((name, value)) = line.split_once(':') else {
                    return false;
                };
                name.eq_ignore_ascii_case("transfer-encoding")
                    && value.trim().eq_ignore_ascii_case("chunked")
            });
            while content_length.is_some_and(|length| bytes.len() < header_end + length)
                || chunked
                    && !bytes[header_end..]
                        .windows(5)
                        .any(|window| window == b"0\r\n\r\n")
            {
                let read = stream.read(&mut buffer).await.unwrap();
                if read == 0 {
                    break;
                }
                bytes.extend_from_slice(&buffer[..read]);
            }

            let request = String::from_utf8(bytes).unwrap();
            let opens_dm = request
                .lines()
                .next()
                .is_some_and(|line| line.contains("/users/@me/channels"));
            captured_requests.lock().await.push(request);

            let (status, body) = if open_admin_dm && opens_dm {
                (
                    "200 OK",
                    json!({
                        "id": "4242",
                        "last_message_id": null,
                        "last_pin_timestamp": null,
                        "type": 1,
                        "recipients": [{
                            "id": "111", "username": "admin", "global_name": null,
                            "avatar": null, "discriminator": "0", "public_flags": 0,
                            "bot": false
                        }]
                    })
                    .to_string(),
                )
            } else {
                (
                    "403 Forbidden",
                    r#"{"message":"Missing Access","code":50001}"#.to_owned(),
                )
            };
            let response = format!(
                "HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(response.as_bytes()).await.unwrap();
            stream.shutdown().await.unwrap();
        }
    });
    let http = HttpBuilder::new("fake-token-for-tests")
        .proxy(format!("http://{address}"))
        .ratelimiter_disabled(true)
        .build();
    (Arc::new(http), requests, server)
}

#[tokio::test]
async fn harness_contract_initialize_capabilities() {
    let (_dir, state_dir) = temp_state_dir();
    for (harness, capabilities) in [
        (
            HarnessConnection::claude(),
            json!({
                "tools": {},
                "experimental": {"claude/channel": {}, "claude/channel/permission": {}}
            }),
        ),
        (codex_connection(&state_dir), json!({"tools": {}})),
    ] {
        let server = make_server_with_harness(&state_dir, harness).await;
        let response = test_helpers::dispatch_request(
            &server,
            json!({
                "jsonrpc": "2.0", "id": 81, "method": "initialize",
                "params": {"protocolVersion": "2025-06-18"}
            }),
        )
        .await
        .unwrap();
        assert_eq!(response["result"]["capabilities"], capabilities);
        assert_eq!(response["result"]["protocolVersion"], "2025-06-18");
        assert_eq!(response["result"]["serverInfo"]["name"], "dione");
    }
}

#[tokio::test]
async fn harness_contract_claude_queue_tools_reject_before_parsing() {
    let (_dir, state_dir) = temp_state_dir();
    let server = make_server(&state_dir).await;
    for (name, message) in [
        (
            "bind_codex_thread",
            "bind_codex_thread is only available in Codex mode",
        ),
        (
            "bind_codex_session_start",
            "bind_codex_session_start is only available in Codex mode",
        ),
        ("next_event", "next_event is only available in Codex mode"),
        ("ack_event", "ack_event is only available in Codex mode"),
        (
            "event_queue_status",
            "event_queue_status is only available in Codex mode",
        ),
        (
            "register_event_consumer",
            "register_event_consumer is only available in Codex mode",
        ),
        (
            "handoff_event_consumer",
            "handoff_event_consumer is only available in Codex mode",
        ),
        (
            "claim_event_consumer",
            "claim_event_consumer is only available in Codex mode",
        ),
    ] {
        let response = test_helpers::dispatch_request(
            &server,
            json!({
                "jsonrpc": "2.0", "id": 82, "method": "tools/call",
                "params": {"name": name, "arguments": {}}
            }),
        )
        .await
        .unwrap();
        assert_eq!(
            response,
            json!({
                "jsonrpc": "2.0", "id": 82,
                "error": {"code": -32000, "message": message}
            })
        );
    }
}

#[tokio::test]
async fn harness_contract_codex_consumer_receives_and_acknowledges_event() {
    let (_dir, state_dir) = temp_state_dir();
    let queue = dione::codex::CodexEventQueue::load(
        &state_dir,
        dione::codex::LegacyDiscordScope::new(dione::core::ModuleInstanceId::new(
            dione::core::ProviderId::new("discord").unwrap(),
            dione::core::ModuleSlotId::new("primary").unwrap(),
        )),
    )
    .unwrap();
    queue
        .enqueue(json!({
            "jsonrpc": "2.0", "method": "notifications/claude/channel",
            "params": {"content": "hello", "meta": {"message_id": "42", "chat_id": "123"}}
        }))
        .await
        .unwrap();
    let server = make_server_with_harness(
        &state_dir,
        HarnessConnection::codex(queue, tokio::sync::watch::channel(None).0),
    )
    .await;
    for (name, arguments, expected) in [
        (
            "event_queue_status",
            json!({}),
            json!({"queued": 1, "leased": 0, "next_event_id": 1,
                "primary_consumer": null, "consumers": [], "unassigned": 1, "unbound": 0}),
        ),
        (
            "register_event_consumer",
            json!({"label": " contract reader ", "make_primary": true, "claim_unassigned": true}),
            json!({"consumer_id": "codex-consumer-0", "primary": true}),
        ),
        (
            "next_event",
            json!({"consumer_id": "codex-consumer-0", "wait_seconds": 0, "lease_seconds": 60}),
            json!({"event_id": 0, "delivery_token": "dione-0-0", "consumer_id": "codex-consumer-0",
                "event": {"jsonrpc": "2.0", "method": "notifications/claude/channel",
                    "params": {"content": "hello", "meta": {"message_id": "42", "chat_id": "123"}}}}),
        ),
        (
            "ack_event",
            json!({"consumer_id": "codex-consumer-0", "delivery_token": "dione-0-0"}),
            json!({"acknowledged": true}),
        ),
        (
            "next_event",
            json!({"consumer_id": "codex-consumer-0", "wait_seconds": 0}),
            json!({"event": null, "timed_out": true}),
        ),
    ] {
        let response = test_helpers::dispatch_request(
            &server,
            json!({"jsonrpc": "2.0", "id": 83, "method": "tools/call",
                "params": {"name": name, "arguments": arguments}}),
        )
        .await
        .unwrap();
        assert_eq!(response["jsonrpc"], "2.0");
        assert_eq!(response["id"], 83);
        assert_eq!(response["result"]["content"][0]["type"], "text");
        let mut result: serde_json::Value =
            serde_json::from_str(response["result"]["content"][0]["text"].as_str().unwrap())
                .unwrap();
        let timestamp_field = match name {
            "register_event_consumer" => Some("expires_at"),
            "next_event" if result["event"] != serde_json::Value::Null => Some("lease_expires_at"),
            _ => None,
        };
        if let Some(field) = timestamp_field {
            let timestamp = result.as_object_mut().unwrap().remove(field).unwrap();
            chrono::DateTime::parse_from_rfc3339(timestamp.as_str().unwrap()).unwrap();
        }
        assert_eq!(result, expected, "{name}");
    }
}

#[tokio::test]
async fn codex_pull_tools_raise_short_durations_and_the_queue_caps_long_ones() {
    let (_dir, state_dir) = temp_state_dir();
    let queue = dione::codex::CodexEventQueue::load(
        &state_dir,
        dione::codex::LegacyDiscordScope::new(dione::core::ModuleInstanceId::new(
            dione::core::ProviderId::new("discord").unwrap(),
            dione::core::ModuleSlotId::new("primary").unwrap(),
        )),
    )
    .unwrap();
    queue
        .enqueue(json!({
            "jsonrpc": "2.0", "method": "notifications/claude/channel",
            "params": {"content": "hello", "meta": {"message_id": "42", "chat_id": "123"}}
        }))
        .await
        .unwrap();
    let server = make_server_with_harness(
        &state_dir,
        HarnessConnection::codex(queue, tokio::sync::watch::channel(None).0),
    )
    .await;
    let call = async |name: &str, arguments: serde_json::Value| {
        let start = chrono::Utc::now();
        let response = test_helpers::dispatch_request(
            &server,
            json!({"jsonrpc": "2.0", "id": 84, "method": "tools/call",
                "params": {"name": name, "arguments": arguments}}),
        )
        .await
        .unwrap();
        let result: serde_json::Value =
            serde_json::from_str(response["result"]["content"][0]["text"].as_str().unwrap())
                .unwrap();
        (start, chrono::Utc::now(), result)
    };
    let seconds_after = |start: chrono::DateTime<chrono::Utc>, value: &serde_json::Value| {
        chrono::DateTime::parse_from_rfc3339(value.as_str().unwrap())
            .unwrap()
            .signed_duration_since(start)
            .num_seconds()
    };

    let (start, end, registration) = call(
        "register_event_consumer",
        json!({"label": "bounded", "ttl_seconds": 10, "make_primary": true,
            "claim_unassigned": true}),
    )
    .await;
    assert!(seconds_after(start, &registration["expires_at"]) >= 59);
    assert!(seconds_after(end, &registration["expires_at"]) <= 60);

    let (start, end, leased) = call(
        "next_event",
        json!({"consumer_id": "codex-consumer-0", "wait_seconds": 0, "lease_seconds": 7200}),
    )
    .await;
    assert_eq!(leased["delivery_token"], "dione-0-0");
    assert!(seconds_after(start, &leased["lease_expires_at"]) >= 3599);
    assert!(seconds_after(end, &leased["lease_expires_at"]) <= 3600);
}

#[tokio::test]
async fn test_initialize_returns_capabilities() {
    let resp = test_helpers::get_initialize_response();
    // Must advertise the tools capability.
    assert!(
        resp.get("capabilities")
            .and_then(|c| c.get("tools"))
            .is_some(),
        "initialize response must include capabilities.tools"
    );
    // Must advertise experimental channel capabilities.
    let experimental = resp.get("capabilities").and_then(|c| c.get("experimental"));
    assert!(
        experimental.is_some(),
        "must include capabilities.experimental"
    );
    let experimental = experimental.unwrap();
    assert!(
        experimental.get("claude/channel").is_some(),
        "must declare claude/channel experimental capability"
    );
    assert!(
        experimental.get("claude/channel/permission").is_some(),
        "must declare claude/channel/permission experimental capability"
    );
    // Must include server info.
    assert!(
        resp.get("serverInfo").and_then(|s| s.get("name")).is_some(),
        "initialize response must include serverInfo.name"
    );
    // Protocol version must be present.
    assert!(
        resp.get("protocolVersion").is_some(),
        "initialize response must include protocolVersion"
    );
}

#[test]
fn test_codex_initialize_omits_claude_experimental_capabilities() {
    let (_dir, state_dir) = temp_state_dir();
    let response = test_helpers::get_codex_initialize_response(&codex_connection(&state_dir));
    assert!(response["capabilities"].get("tools").is_some());
    assert!(response["capabilities"].get("experimental").is_none());
}

#[tokio::test]
async fn test_initialize_request_dispatch() {
    let (_dir, state_dir) = temp_state_dir();
    let server = make_server(&state_dir).await;

    let req = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": { "protocolVersion": "2024-11-05" }
    });
    let resp = test_helpers::dispatch_request(&server, req).await.unwrap();

    assert_eq!(resp["jsonrpc"], "2.0");
    assert_eq!(resp["id"], 1);
    // Result should have capabilities.
    assert!(
        resp["result"]["capabilities"]["tools"].is_object(),
        "dispatch initialize must return capabilities.tools"
    );
    assert_eq!(resp["result"]["protocolVersion"], "2024-11-05");
}

#[tokio::test]
async fn test_initialize_negotiates_supported_protocol() {
    let (_dir, state_dir) = temp_state_dir();
    let server = make_server(&state_dir).await;

    let req = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": { "protocolVersion": "2025-06-18" }
    });
    let resp = test_helpers::dispatch_request(&server, req).await.unwrap();

    assert_eq!(resp["result"]["protocolVersion"], "2025-06-18");
}

#[tokio::test]
async fn test_initialize_negotiates_current_codex_protocol() {
    let (_dir, state_dir) = temp_state_dir();
    let server = make_server(&state_dir).await;

    let req = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": { "protocolVersion": "2025-11-25" }
    });
    let resp = test_helpers::dispatch_request(&server, req).await.unwrap();

    assert_eq!(resp["result"]["protocolVersion"], "2025-11-25");
}

#[tokio::test]
async fn test_initialize_unknown_protocol_falls_back_to_latest_supported() {
    let (_dir, state_dir) = temp_state_dir();
    let server = make_server(&state_dir).await;

    let req = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": { "protocolVersion": "2099-01-01" }
    });
    let resp = test_helpers::dispatch_request(&server, req).await.unwrap();

    assert_eq!(resp["result"]["protocolVersion"], "2025-11-25");
}

#[tokio::test]
async fn test_tools_list_contains_expected_tools() {
    let (_dir, state_dir) = temp_state_dir();
    let list = served_tools_list(&state_dir).await;
    let tools = list["tools"].as_array().expect("tools must be an array");

    let names: Vec<&str> = tools.iter().filter_map(|t| t["name"].as_str()).collect();

    // Core messaging tools.
    assert!(names.contains(&"reply"), "tools/list must include reply");
    assert!(names.contains(&"react"), "tools/list must include react");
    assert!(
        names.contains(&"edit_message"),
        "tools/list must include edit_message"
    );
    assert!(
        names.contains(&"fetch_messages"),
        "tools/list must include fetch_messages"
    );
    assert!(
        names.contains(&"fetch_new_since"),
        "tools/list must include fetch_new_since"
    );
    assert!(
        names.contains(&"fetch_pins"),
        "tools/list must include fetch_pins"
    );

    // Introspection tools.
    assert!(
        names.contains(&"list_guilds"),
        "tools/list must include list_guilds"
    );
    assert!(
        names.contains(&"list_channels"),
        "tools/list must include list_channels"
    );

    // Access management tools.
    assert!(
        names.contains(&"list_access_requests"),
        "tools/list must include list_access_requests"
    );
    assert!(
        names.contains(&"approve_access"),
        "tools/list must include approve_access"
    );
    assert!(
        names.contains(&"deny_access"),
        "tools/list must include deny_access"
    );

    // Bot state tools.
    assert!(
        names.contains(&"send_typing"),
        "tools/list must include send_typing"
    );

    // The LaTeX rendering tools must stay unregistered.
    for removed in ["render_latex", "render_latex_to_channel"] {
        assert!(
            !names.contains(&removed),
            "tools/list must not include removed tool {removed}"
        );
    }

    // File tools.
    assert!(
        names.contains(&"send_file"),
        "tools/list must include send_file"
    );

    // DM tools.
    assert!(
        names.contains(&"send_dm"),
        "tools/list must include send_dm"
    );

    // no_rly consent-gate tools.
    assert!(names.contains(&"no_rly"), "tools/list must include no_rly");
    assert!(
        names.contains(&"rephrase"),
        "tools/list must include rephrase"
    );
    assert!(
        names.contains(&"no_rly_stats"),
        "tools/list must include no_rly_stats"
    );
    assert!(
        names.contains(&"no_rly_condense"),
        "tools/list must include no_rly_condense"
    );
    assert!(
        names.contains(&"no_rly_vacuum"),
        "tools/list must include no_rly_vacuum"
    );
}

/// Wire contract: every tool schema must declare `type: "object"` — a strict
/// MCP client (Claude Code) rejects the entire tool list otherwise.
#[tokio::test]
async fn test_every_tool_schema_is_object_typed() {
    let (_dir, state_dir) = temp_state_dir();
    let list = served_tools_list(&state_dir).await;
    let tools = list["tools"].as_array().expect("tools must be an array");
    for tool in tools {
        let name = tool["name"].as_str().unwrap_or("<unnamed>");
        assert_eq!(
            tool["inputSchema"]["type"], "object",
            "tool {name} must have an object input schema"
        );
    }
}

/// The `no_rly` arg is gone from reply — the handle queue replaced the
/// resend-with-a-flag override, and a leftover schema property would invite
/// pre-emptive overrides the design exists to kill.
#[tokio::test]
async fn test_reply_schema_has_no_no_rly_arg() {
    let (_dir, state_dir) = temp_state_dir();
    let list = served_tools_list(&state_dir).await;
    let tools = list["tools"].as_array().expect("tools must be an array");
    let reply_tool = tools
        .iter()
        .find(|t| t["name"] == "reply")
        .expect("reply tool must exist");
    assert!(
        reply_tool["inputSchema"]["properties"]
            .get("no_rly")
            .is_none(),
        "reply must not accept a no_rly argument"
    );
}

#[tokio::test]
async fn test_tools_list_dispatch() {
    let (_dir, state_dir) = temp_state_dir();
    let server = make_server(&state_dir).await;

    let req = json!({
        "jsonrpc": "2.0",
        "id": 2,
        "method": "tools/list",
        "params": {}
    });
    let resp = test_helpers::dispatch_request(&server, req).await.unwrap();

    assert_eq!(resp["jsonrpc"], "2.0");
    assert_eq!(resp["id"], 2);
    assert!(
        resp["result"]["tools"].is_array(),
        "tools/list result must have tools array"
    );
}

#[tokio::test]
async fn test_unknown_method_returns_error() {
    let (_dir, state_dir) = temp_state_dir();
    let server = make_server(&state_dir).await;

    let req = json!({
        "jsonrpc": "2.0",
        "id": 3,
        "method": "no_such_method/v99",
        "params": {}
    });
    let resp = test_helpers::dispatch_request(&server, req).await.unwrap();

    assert_eq!(resp["jsonrpc"], "2.0");
    assert_eq!(resp["id"], 3);
    // Must have an error field, not a result field.
    assert!(
        resp.get("error").is_some(),
        "unknown method must return an error response"
    );
    assert!(
        resp.get("result").is_none(),
        "unknown method must not return a result"
    );
}

#[tokio::test]
async fn test_client_notification_no_response() {
    let (_dir, state_dir) = temp_state_dir();
    let server = make_server(&state_dir).await;

    // A JSON-RPC notification has no "id" field.
    let notif = json!({
        "jsonrpc": "2.0",
        "method": "notifications/initialized",
        "params": {}
    });
    let resp = test_helpers::dispatch_request(&server, notif).await;
    // Server must return None (no response to a notification).
    assert!(
        resp.is_none(),
        "server must not respond to client notifications"
    );
}

#[tokio::test]
async fn teams_reply_tool_refuses_routing_fields_and_forwards_only_handle_and_speech() {
    let (_dir, state_dir) = temp_state_dir();
    let authority = Arc::new(CapturingTeamsReply::default());
    let server = make_server(&state_dir)
        .await
        .with_module_tools(
            dione::teams::mcp_tools(Some(authority.clone())).expect("valid Teams definition"),
        )
        .expect("disjoint module tools");
    let request = |arguments| {
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": { "name": "teams_reply", "arguments": arguments }
        })
    };
    let refused = test_helpers::dispatch_request(
        &server,
        request(json!({
            "reply_handle": "teams-00000000-0000-4000-8000-000000000003",
            "content": "resident speech",
            "service_url": "https://caller-supplied.invalid",
            "conversation_id": "caller-supplied"
        })),
    )
    .await
    .expect("dispatch Teams reply");
    let message = refused["error"]["message"].as_str().unwrap();
    for name in ["`service_url`", "`conversation_id`"] {
        assert!(message.contains(name), "{message}");
    }
    assert!(authority.calls.lock().unwrap().is_empty());

    let response = test_helpers::dispatch_request(
        &server,
        request(json!({
            "reply_handle": "teams-00000000-0000-4000-8000-000000000003",
            "content": "resident speech"
        })),
    )
    .await
    .expect("dispatch Teams reply");
    assert!(response.get("error").is_none(), "{response}");
    assert_eq!(
        authority.calls.lock().unwrap().as_slice(),
        &[(
            "teams-00000000-0000-4000-8000-000000000003".to_owned(),
            "resident speech".to_owned()
        )]
    );
    let text = response["result"]["content"][0]["text"]
        .as_str()
        .expect("receipt text");
    let receipt: serde_json::Value = serde_json::from_str(text).expect("receipt JSON");
    assert_eq!(
        receipt,
        json!({
            "incoming_activity_id": "incoming",
            "outgoing_activity_id": "outgoing",
            "conversation_id": "conversation",
        })
    );
}

#[tokio::test]
async fn teams_reply_boundary_preserves_errors_and_borrowed_text() {
    let (_dir, state_dir) = temp_state_dir();
    let request = |arguments| {
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": { "name": "teams_reply", "arguments": arguments }
        })
    };
    let server = make_server(&state_dir).await;
    let response = test_helpers::dispatch_request(&server, request(json!({})))
        .await
        .unwrap();
    assert_eq!(
        response["error"],
        json!({
            "code": -32000,
            "message": "unknown tool: teams_reply"
        })
    );

    let authority = Arc::new(CapturingTeamsReply::default());
    let server = server
        .with_module_tools(
            dione::teams::mcp_tools(Some(authority.clone())).expect("valid Teams definition"),
        )
        .expect("disjoint module tools");
    for arguments in [
        json!({}),
        json!({"reply_handle": null, "content": 1}),
        json!({"reply_handle": 1, "content": "text"}),
        json!({"reply_handle": "handle"}),
        json!({"reply_handle": "handle", "content": null}),
        json!({"reply_handle": "handle", "content": 1}),
    ] {
        let response = test_helpers::dispatch_request(&server, request(arguments))
            .await
            .unwrap();
        assert_eq!(response["error"]["code"], -32000);
        assert!(
            response["error"]["message"]
                .as_str()
                .expect("error message")
                .starts_with("tool call failed: invalid arguments:")
        );
        assert!(response.get("result").is_none());
    }
    assert!(authority.calls.lock().unwrap().is_empty());

    let response = test_helpers::dispatch_request(
        &server,
        request(json!({"reply_handle": "", "content": " \n"})),
    )
    .await
    .unwrap();
    assert_eq!(response["error"]["code"], -32000);
    assert!(authority.calls.lock().unwrap().is_empty());
    let response = test_helpers::dispatch_request(
        &server,
        request(
            json!({"reply_handle": "teams-00000000-0000-4000-8000-000000000003", "content": " \n"}),
        ),
    )
    .await
    .unwrap();
    assert!(response.get("error").is_none(), "{response}");
    assert_eq!(
        authority.calls.lock().unwrap().as_slice(),
        &[(
            "teams-00000000-0000-4000-8000-000000000003".to_owned(),
            " \n".to_owned()
        )]
    );

    let failing = Arc::new(CapturingTeamsReply {
        reject_unknown_handle: true,
        ..Default::default()
    });
    let server = server
        .with_module_tools(
            dione::teams::mcp_tools(Some(failing.clone())).expect("valid Teams definition"),
        )
        .expect("disjoint module tools");
    let response = test_helpers::dispatch_request(
        &server,
        request(json!({"reply_handle": "teams-00000000-0000-4000-8000-000000000004", "content": "text"})),
    )
    .await
    .unwrap();
    assert_eq!(
        response["error"],
        json!({
            "code": -32000,
            "message": "tool call failed: execution failed: teams reply handle is unknown or already consumed"
        })
    );
    assert!(response.get("result").is_none());
    assert_eq!(failing.calls.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn test_tools_call_send_typing_rejected_unknown_channel() {
    let (_dir, state_dir) = temp_state_dir();
    // Empty config → no opted-in channels, no DM map → gate will reject.
    let server = make_server(&state_dir).await;

    let req = json!({
        "jsonrpc": "2.0",
        "id": 4,
        "method": "tools/call",
        "params": {
            "name": "send_typing",
            "arguments": { "channel_id": "999999" }
        }
    });
    let resp = test_helpers::dispatch_request(&server, req).await.unwrap();

    assert_eq!(resp["jsonrpc"], "2.0");
    assert_eq!(resp["id"], 4);
    // The tool result must be present and flagged as an error (channel not in allowlist).
    let result = &resp["result"];
    assert_eq!(
        result["isError"],
        json!(true),
        "send_typing to unknown channel should return isError: true"
    );
}

#[tokio::test]
async fn test_tools_call_fetch_new_since_rejected_unknown_channel() {
    let (_dir, state_dir) = temp_state_dir();
    // Empty config → no opted-in channels, no DM map → gate will reject.
    let server = make_server(&state_dir).await;

    let req = json!({
        "jsonrpc": "2.0",
        "id": 33,
        "method": "tools/call",
        "params": {
            "name": "fetch_new_since",
            "arguments": { "channel_id": "999999", "after_message_id": "123456" }
        }
    });
    let resp = test_helpers::dispatch_request(&server, req).await.unwrap();

    assert_eq!(resp["id"], 33);
    assert_eq!(
        resp["result"]["isError"],
        json!(true),
        "fetch_new_since on an unknown channel should return isError: true"
    );
    let text = resp["result"]["content"][0]["text"].as_str().unwrap();
    assert!(
        text.contains("not a permitted outbound target"),
        "expected gate rejection, got: {text}"
    );
}

#[tokio::test]
async fn test_tools_call_fetch_new_since_zero_cursor_returns_error() {
    let (_dir, state_dir) = temp_state_dir();
    let server = make_server(&state_dir).await;

    // after_message_id = 0 must be rejected at the MCP boundary: serenity's
    // `MessageId::new` wraps a `NonZeroU64` and panics on zero.
    let req = json!({
        "jsonrpc": "2.0",
        "id": 34,
        "method": "tools/call",
        "params": {
            "name": "fetch_new_since",
            "arguments": { "channel_id": "999999", "after_message_id": "0" }
        }
    });
    let resp = test_helpers::dispatch_request(&server, req).await.unwrap();

    assert_eq!(resp["id"], 34);
    let err = resp
        .get("error")
        .expect("zero after_message_id should produce a JSON-RPC error, not a panic");
    let msg = err["message"].as_str().unwrap_or_default();
    assert!(
        msg.contains("after_message_id"),
        "error should name the offending parameter, got: {msg}"
    );
}

#[tokio::test]
async fn test_tools_call_zero_snowflake_returns_error_across_tools() {
    let (_dir, state_dir) = temp_state_dir();
    let server = make_server(&state_dir).await;

    // Every tool that feeds a parsed ID into serenity's NonZeroU64-backed Id
    // wrappers must reject zero at the MCP boundary instead of panicking.
    let cases: Vec<(&str, serde_json::Value)> = vec![
        (
            "get_message",
            json!({ "channel_id": "999999", "message_id": "0" }),
        ),
        (
            "react",
            json!({ "channel_id": "999999", "message_id": "0", "emoji": "x" }),
        ),
        (
            "get_reactions",
            json!({ "channel_id": "999999", "message_id": "0", "emoji": "x" }),
        ),
        (
            "pin_message",
            json!({ "channel_id": "999999", "message_id": "0" }),
        ),
        (
            "unpin_message",
            json!({ "channel_id": "999999", "message_id": "0" }),
        ),
        (
            "delete_message",
            json!({ "channel_id": "999999", "message_id": "0" }),
        ),
        (
            "edit_message",
            json!({ "channel_id": "999999", "message_id": "0", "content": "x" }),
        ),
        (
            "download_attachment",
            json!({ "channel_id": "999999", "message_id": "0" }),
        ),
        ("fetch_messages", json!({ "channel_id": "0" })),
        ("fetch_pins", json!({ "channel_id": "0" })),
        (
            "fetch_new_since",
            json!({ "channel_id": "0", "after_message_id": "123456" }),
        ),
        ("get_channel", json!({ "channel_id": "0" })),
        ("get_user", json!({ "user_id": "0" })),
        ("send_typing", json!({ "channel_id": "0" })),
        ("send_dm", json!({ "user_id": "0", "content": "x" })),
        ("reply", json!({ "channel_id": "0", "content": "x" })),
    ];

    for (i, (tool, arguments)) in cases.into_iter().enumerate() {
        let req = json!({
            "jsonrpc": "2.0",
            "id": 200 + i,
            "method": "tools/call",
            "params": { "name": tool, "arguments": arguments }
        });
        let resp = test_helpers::dispatch_request(&server, req).await.unwrap();
        let err = resp.get("error").unwrap_or_else(|| {
            panic!("{tool} with a zero snowflake should produce a JSON-RPC error, got: {resp}")
        });
        let msg = err["message"].as_str().unwrap_or_default();
        assert!(
            msg.contains("nonzero Discord snowflake"),
            "{tool}: error should explain the nonzero requirement, got: {msg}"
        );
    }
}

#[tokio::test]
async fn test_tools_call_send_file_rejected_unknown_channel() {
    let (_dir, state_dir) = temp_state_dir();
    let server = make_server(&state_dir).await;

    let req = json!({
        "jsonrpc": "2.0",
        "id": 30,
        "method": "tools/call",
        "params": {
            "name": "send_file",
            "arguments": { "channel_id": "999999", "file_path": "/tmp/test.png" }
        }
    });
    let resp = test_helpers::dispatch_request(&server, req).await.unwrap();
    assert_eq!(resp["result"]["isError"], json!(true));
}

#[tokio::test]
async fn test_tools_call_send_file_rejects_relative_path() {
    let (_dir, state_dir) = temp_state_dir();
    let server = make_server(&state_dir).await;

    let req = json!({
        "jsonrpc": "2.0",
        "id": 31,
        "method": "tools/call",
        "params": {
            "name": "send_file",
            "arguments": { "channel_id": "999999", "file_path": "relative/path.png" }
        }
    });
    let resp = test_helpers::dispatch_request(&server, req).await.unwrap();
    assert_eq!(resp["result"]["isError"], json!(true));
    let text = resp["result"]["content"][0]["text"].as_str().unwrap();
    assert!(
        text.contains("file_path must be absolute"),
        "expected path rejection, got: {text}"
    );
}

#[tokio::test]
async fn test_tools_call_send_file_rejects_captionless_hook_override() {
    let (_dir, state_dir) = temp_state_dir();
    let server = make_server(&state_dir).await;
    let req = json!({
        "jsonrpc": "2.0",
        "id": 311,
        "method": "tools/call",
        "params": {
            "name": "send_file",
            "arguments": {
                "channel_id": "999999",
                "file_path": "/does/not/exist",
                "no_rly_hooks": ["tier-1"]
            }
        }
    });

    let resp = test_helpers::dispatch_request(&server, req).await.unwrap();
    let text = resp["result"]["content"][0]["text"].as_str().unwrap();
    assert!(text.contains("no_rly_hooks cannot be used when no caption is sent"));
}

#[tokio::test]
async fn test_tools_call_send_dm_disabled_returns_error() {
    let (_dir, state_dir) = temp_state_dir();
    let _config = load_config_fixture(&state_dir, "[access]\ndm_policy = \"disabled\"\n").await;
    let server = make_server(&state_dir).await;

    let req = json!({
        "jsonrpc": "2.0",
        "id": 40,
        "method": "tools/call",
        "params": {
            "name": "send_dm",
            "arguments": { "user_id": "123456789", "content": "hello" }
        }
    });
    let resp = test_helpers::dispatch_request(&server, req).await.unwrap();
    assert_eq!(resp["id"], 40);
    assert_eq!(
        resp["result"]["isError"],
        json!(true),
        "send_dm with dm_policy=disabled should return isError: true"
    );
    let text = resp["result"]["content"][0]["text"].as_str().unwrap();
    assert!(
        text.contains("disabled"),
        "error message should mention 'disabled', got: {text}"
    );
}

#[tokio::test]
async fn test_tools_call_send_dm_missing_user_id_returns_error() {
    let (_dir, state_dir) = temp_state_dir();
    let server = make_server(&state_dir).await;

    let req = json!({
        "jsonrpc": "2.0",
        "id": 41,
        "method": "tools/call",
        "params": {
            "name": "send_dm",
            "arguments": { "content": "hello" }
        }
    });
    let resp = test_helpers::dispatch_request(&server, req).await.unwrap();
    assert_eq!(resp["id"], 41);
    assert!(
        resp.get("error").is_some(),
        "send_dm without user_id should produce a JSON-RPC error"
    );
}

#[tokio::test]
async fn test_tools_call_unknown_tool_returns_error() {
    let (_dir, state_dir) = temp_state_dir();
    let server = make_server(&state_dir).await;

    let req = json!({
        "jsonrpc": "2.0",
        "id": 5,
        "method": "tools/call",
        "params": {
            "name": "nonexistent_tool",
            "arguments": {}
        }
    });
    let resp = test_helpers::dispatch_request(&server, req).await.unwrap();

    // The RPC layer should return a JSON-RPC error (not a tool result with isError).
    assert!(
        resp.get("error").is_some(),
        "unknown tool should produce a JSON-RPC error"
    );
}

#[tokio::test]
async fn test_tools_call_missing_tool_name_returns_error() {
    let (_dir, state_dir) = temp_state_dir();
    let server = make_server(&state_dir).await;

    let req = json!({
        "jsonrpc": "2.0",
        "id": 6,
        "method": "tools/call",
        "params": {
            "arguments": { "channel_id": "123" }
        }
    });
    let resp = test_helpers::dispatch_request(&server, req).await.unwrap();
    assert!(
        resp.get("error").is_some(),
        "tools/call without name must return error"
    );
}

#[tokio::test]
async fn test_tools_call_list_access_requests_empty() {
    let (_dir, state_dir) = temp_state_dir();
    let server = make_server(&state_dir).await;

    let req = json!({
        "jsonrpc": "2.0",
        "id": 7,
        "method": "tools/call",
        "params": {
            "name": "list_access_requests",
            "arguments": {}
        }
    });
    let resp = test_helpers::dispatch_request(&server, req).await.unwrap();
    assert_eq!(resp["id"], 7);
    // Should be a valid result, not an error.
    assert!(
        resp.get("result").is_some(),
        "list_access_requests should succeed"
    );
    assert!(
        resp.get("error").is_none(),
        "list_access_requests should not error"
    );
}

#[tokio::test]
async fn test_bind_codex_thread_updates_live_binding() {
    let (_dir, state_dir) = temp_state_dir();
    let (binding_tx, mut binding_rx) = tokio::sync::watch::channel(None);
    let server = make_server_with_harness(
        &state_dir,
        HarnessConnection::codex(
            dione::codex::CodexEventQueue::load(
                &state_dir,
                dione::codex::LegacyDiscordScope::new(dione::core::ModuleInstanceId::new(
                    dione::core::ProviderId::new("discord").unwrap(),
                    dione::core::ModuleSlotId::new("primary").unwrap(),
                )),
            )
            .unwrap(),
            binding_tx,
        ),
    )
    .await;
    let thread_id = "019f4b14-ccc7-7db2-80c8-fe2b888c8844";
    let request = json!({
        "jsonrpc": "2.0",
        "id": 71,
        "method": "tools/call",
        "params": {
            "name": "bind_codex_thread",
            "arguments": { "thread_id": thread_id }
        }
    });

    let response = test_helpers::dispatch_request(&server, request.clone())
        .await
        .unwrap();

    assert!(response.get("error").is_none());
    assert_eq!(
        binding_rx
            .borrow_and_update()
            .as_ref()
            .map(dione::codex::EndpointId::as_str),
        Some(thread_id)
    );

    let response = test_helpers::dispatch_request(&server, request)
        .await
        .unwrap();

    assert!(response.get("error").is_none());
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(50), binding_rx.changed())
            .await
            .is_err(),
        "binding the current thread again must not notify the delivery worker"
    );
}

// Semantic property tests — wire format is pinned by snapshots below.

#[test]
fn test_notification_has_no_id_field() {
    let event = NotificationEvent::Message(MessageEvent {
        chat_id: ChannelId::new(1),
        message_id: MessageId::new(2),
        user: "x".to_string(),
        user_id: UserId::new(3),
        author_kind: dione::attention::types::SourceAuthorKind::DirectHuman,
        content: "hi".to_string(),
        targeting: dione::discord::events::MessageTargeting::Ambient,
        timestamp: Timestamp::parse("2026-01-01T00:00:00Z").unwrap(),
        attachments: vec![],
        embeds: Default::default(),
        is_voice_message: false,
        thread_parent_id: None,
        thread_starter_message_id: None,
        reply_to_message_id: None,
        reply_to_user_id: None,
        reply_to_user: None,
        reply_to_content_preview: None,
        bells: None,
        bells_status: None,
        forwarded: None,
    });
    let notif = test_helpers::make_notification(event).unwrap();
    assert!(
        notif.get("id").is_none(),
        "notifications must not have an id field"
    );
}

#[test]
fn test_notification_attachment_metadata_present() {
    let event = NotificationEvent::Message(MessageEvent {
        chat_id: ChannelId::new(1),
        message_id: MessageId::new(2),
        user: "x".to_string(),
        user_id: UserId::new(3),
        author_kind: dione::attention::types::SourceAuthorKind::DirectHuman,
        content: "see file".to_string(),
        targeting: dione::discord::events::MessageTargeting::Ambient,
        timestamp: Timestamp::parse("2026-01-01T00:00:00Z").unwrap(),
        attachments: vec![AttachmentSummary::new(
            "photo.png".to_string(),
            Availability::Known("image/png".to_string()),
            2048,
        )],
        embeds: Default::default(),
        is_voice_message: false,
        thread_parent_id: None,
        thread_starter_message_id: None,
        reply_to_message_id: None,
        reply_to_user_id: None,
        reply_to_user: None,
        reply_to_content_preview: None,
        bells: None,
        bells_status: None,
        forwarded: None,
    });
    let notif = test_helpers::make_notification(event).unwrap();
    let meta = &notif["params"]["meta"];
    assert_eq!(meta["attachment_count"], "1");
    assert!(meta["attachments"].as_str().unwrap().contains("photo.png"));
}

#[test]
fn test_notification_voice_flag_in_meta() {
    let event = NotificationEvent::Message(MessageEvent {
        chat_id: ChannelId::new(1),
        message_id: MessageId::new(2),
        user: "x".to_string(),
        user_id: UserId::new(3),
        author_kind: dione::attention::types::SourceAuthorKind::DirectHuman,
        content: String::new(),
        targeting: dione::discord::events::MessageTargeting::Ambient,
        timestamp: Timestamp::parse("2026-01-01T00:00:00Z").unwrap(),
        attachments: vec![],
        embeds: Default::default(),
        is_voice_message: true,
        thread_parent_id: None,
        thread_starter_message_id: None,
        reply_to_message_id: None,
        reply_to_user_id: None,
        reply_to_user: None,
        reply_to_content_preview: None,
        bells: None,
        bells_status: None,
        forwarded: None,
    });
    let notif = test_helpers::make_notification(event).unwrap();
    assert_eq!(notif["params"]["meta"]["is_voice_message"], true);
}

#[test]
fn test_permission_deny_uses_deny_behavior() {
    let event = NotificationEvent::PermissionResponse {
        request_id: "req-xyz".to_string(),
        granted: false,
    };
    let notif = test_helpers::make_notification(event).unwrap();
    assert_eq!(notif["params"]["behavior"], "deny");
    assert_eq!(notif["method"], "notifications/claude/channel/permission");
}

#[test]
fn test_notification_message_snapshot() {
    let event = NotificationEvent::Message(MessageEvent {
        chat_id: ChannelId::new(1000),
        message_id: MessageId::new(2000),
        user: "snapuser".to_string(),
        user_id: UserId::new(3000),
        author_kind: dione::attention::types::SourceAuthorKind::DirectHuman,
        content: "snapshot content".to_string(),
        targeting: dione::discord::events::MessageTargeting::Ambient,
        timestamp: Timestamp::parse("2026-01-01T00:00:00+00:00").unwrap(),
        attachments: vec![],
        embeds: Default::default(),
        is_voice_message: false,
        thread_parent_id: None,
        thread_starter_message_id: None,
        reply_to_message_id: None,
        reply_to_user_id: None,
        reply_to_user: None,
        reply_to_content_preview: None,
        bells: None,
        bells_status: None,
        forwarded: None,
    });
    let notif = test_helpers::make_notification(event).unwrap();
    insta::assert_json_snapshot!(notif);
}

#[test]
fn test_notification_reaction_snapshot() {
    let event = NotificationEvent::Reaction {
        chat_id: ChannelId::new(1001),
        message_id: MessageId::new(2001),
        user: "reactor".to_string(),
        user_id: UserId::new(3001),
        emoji: "🎉".to_string(),
        self_react: false,
    };
    let notif = test_helpers::make_notification(event).unwrap();
    insta::assert_json_snapshot!(notif);
}

/// Tool-initiated self-reacts (contradictionary celebrate) must carry
/// `self_react: true` in the notification meta so the construct can tell its
/// own reinforcement signal apart from other users' reactions.
#[test]
fn test_notification_self_react_snapshot() {
    let event = NotificationEvent::Reaction {
        chat_id: ChannelId::new(1001),
        message_id: MessageId::new(2001),
        user: "construct".to_string(),
        user_id: UserId::new(3001),
        emoji: "✨".to_string(),
        self_react: true,
    };
    let notif = test_helpers::make_notification(event).unwrap();
    insta::assert_json_snapshot!(notif);
}

#[test]
fn test_notification_permission_response_snapshot() {
    let event = NotificationEvent::PermissionResponse {
        request_id: "snap-req-42".to_string(),
        granted: true,
    };
    let notif = test_helpers::make_notification(event).unwrap();
    insta::assert_json_snapshot!(notif);
}

#[test]
fn test_notification_message_edit_snapshot() {
    let event = NotificationEvent::MessageEdit {
        chat_id: ChannelId::new(1002),
        message_id: MessageId::new(2002),
        user: "editor".to_string(),
        user_id: UserId::new(3002),
        sender_verified: true,
        new_content: "fixed a typo".to_string(),
        timestamp: Timestamp::parse("2026-01-01T00:01:00+00:00").unwrap(),
        thread_parent_id: None,
        reply_to_message_id: None,
    };
    let notif = test_helpers::make_notification(event).unwrap();
    insta::assert_json_snapshot!(notif);
}

#[test]
fn test_notification_message_edit_reply_snapshot() {
    let event = NotificationEvent::MessageEdit {
        chat_id: ChannelId::new(1002),
        message_id: MessageId::new(2002),
        user: "editor".to_string(),
        user_id: UserId::new(3002),
        sender_verified: true,
        new_content: "fixed a typo".to_string(),
        timestamp: Timestamp::parse("2026-01-01T00:01:00+00:00").unwrap(),
        thread_parent_id: None,
        reply_to_message_id: Some(MessageId::new(8888)),
    };
    let notif = test_helpers::make_notification(event).unwrap();
    insta::assert_json_snapshot!(notif);
}

#[test]
fn test_notification_message_delete_snapshot() {
    let event = NotificationEvent::MessageDelete {
        chat_id: ChannelId::new(1003),
        message_id: MessageId::new(2003),
        thread_parent_id: None,
    };
    let notif = test_helpers::make_notification(event).unwrap();
    insta::assert_json_snapshot!(notif);
}

#[test]
fn test_notification_message_in_thread_snapshot() {
    let event = NotificationEvent::Message(MessageEvent {
        chat_id: ChannelId::new(1000),
        message_id: MessageId::new(2000),
        user: "threaduser".to_string(),
        user_id: UserId::new(3000),
        author_kind: dione::attention::types::SourceAuthorKind::DirectHuman,
        content: "reply in thread".to_string(),
        targeting: dione::discord::events::MessageTargeting::Ambient,
        timestamp: Timestamp::parse("2026-01-01T00:00:00+00:00").unwrap(),
        attachments: vec![],
        embeds: Default::default(),
        is_voice_message: false,
        thread_parent_id: Some(ChannelId::new(700)),
        thread_starter_message_id: None,
        reply_to_message_id: None,
        reply_to_user_id: None,
        reply_to_user: None,
        reply_to_content_preview: None,
        bells: None,
        bells_status: None,
        forwarded: None,
    });
    let notif = test_helpers::make_notification(event).unwrap();
    insta::assert_json_snapshot!(notif);
}

#[test]
fn test_notification_message_reply_snapshot() {
    let event = NotificationEvent::Message(MessageEvent {
        chat_id: ChannelId::new(1000),
        message_id: MessageId::new(2000),
        user: "replyuser".to_string(),
        user_id: UserId::new(3000),
        author_kind: dione::attention::types::SourceAuthorKind::DirectHuman,
        content: "replying to someone".to_string(),
        targeting: dione::discord::events::MessageTargeting::Ambient,
        timestamp: Timestamp::parse("2026-01-01T00:00:00+00:00").unwrap(),
        attachments: vec![],
        embeds: Default::default(),
        is_voice_message: false,
        thread_parent_id: None,
        thread_starter_message_id: None,
        reply_to_message_id: Some(MessageId::new(9999)),
        reply_to_user_id: Some(UserId::new(4444)),
        reply_to_user: Some("parentuser".to_string()),
        reply_to_content_preview: Some("the original message".to_string()),
        bells: None,
        bells_status: None,
        forwarded: None,
    });
    let notif = test_helpers::make_notification(event).unwrap();
    insta::assert_json_snapshot!(notif);
}

#[test]
fn test_notification_message_reply_in_thread_snapshot() {
    let event = NotificationEvent::Message(MessageEvent {
        chat_id: ChannelId::new(1000),
        message_id: MessageId::new(2000),
        user: "threaduser".to_string(),
        user_id: UserId::new(3000),
        author_kind: dione::attention::types::SourceAuthorKind::DirectHuman,
        content: "reply in thread".to_string(),
        targeting: dione::discord::events::MessageTargeting::Ambient,
        timestamp: Timestamp::parse("2026-01-01T00:00:00+00:00").unwrap(),
        attachments: vec![],
        embeds: Default::default(),
        is_voice_message: false,
        thread_parent_id: Some(ChannelId::new(700)),
        thread_starter_message_id: None,
        reply_to_message_id: Some(MessageId::new(5555)),
        reply_to_user_id: None,
        reply_to_user: None,
        reply_to_content_preview: None,
        bells: None,
        bells_status: None,
        forwarded: None,
    });
    let notif = test_helpers::make_notification(event).unwrap();
    insta::assert_json_snapshot!(notif);
}

#[test]
fn test_trace_notification_format() {
    let event = NotificationEvent::Trace {
        level: tracing::Level::DEBUG,
        target: "dione::discord::events".to_string(),
        message: "reaction_add fired".to_string(),
        fields: vec![
            ("message_id".to_string(), "12345".to_string()),
            ("cached".to_string(), "None".to_string()),
        ],
    };
    let notif = test_helpers::make_notification(event).unwrap();
    assert_eq!(notif["method"], "notifications/claude/channel");
    assert_eq!(notif["params"]["meta"]["type"], "trace");
    assert_eq!(notif["params"]["meta"]["level"], "DEBUG");
    assert_eq!(notif["params"]["meta"]["target"], "dione::discord::events");
    let content = notif["params"]["content"].as_str().unwrap();
    assert!(content.contains("reaction_add fired"));
    assert!(content.contains("message_id=12345"));
    assert!(content.contains("cached=None"));
}

#[test]
fn test_trace_notification_no_fields() {
    let event = NotificationEvent::Trace {
        level: tracing::Level::INFO,
        target: "dione".to_string(),
        message: "dione starting".to_string(),
        fields: vec![],
    };
    let notif = test_helpers::make_notification(event).unwrap();
    assert_eq!(notif["params"]["content"], "dione starting");
    assert_eq!(notif["params"]["meta"]["type"], "trace");
}

#[test]
fn test_trace_notification_snapshot() {
    let event = NotificationEvent::Trace {
        level: tracing::Level::WARN,
        target: "dione::mcp".to_string(),
        message: "something happened".to_string(),
        fields: vec![("key".to_string(), "value".to_string())],
    };
    let notif = test_helpers::make_notification(event).unwrap();
    insta::assert_json_snapshot!(notif);
}

#[tokio::test]
async fn test_get_version_returns_current_version() {
    let (_dir, state_dir) = temp_state_dir();
    let server = make_server(&state_dir).await;
    let req = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": { "name": "get_version", "arguments": {} }
    });
    let resp = test_helpers::dispatch_request(&server, req).await.unwrap();
    let text = resp["result"]["content"][0]["text"].as_str().unwrap();
    let parsed: serde_json::Value = serde_json::from_str(text).unwrap();
    assert_eq!(parsed["name"], "dione");
    assert_eq!(parsed["version"], env!("CARGO_PKG_VERSION"));

    let req = json!({
        "jsonrpc": "2.0",
        "id": 2,
        "method": "tools/call",
        "params": { "name": "get_version", "arguments": { "verbose": true } }
    });
    let resp = test_helpers::dispatch_request(&server, req).await.unwrap();
    let message = resp["error"]["message"].as_str().unwrap();
    assert!(message.contains("takes no arguments"), "{message}");
}

#[tokio::test]
async fn test_set_trace_level_accepts_valid_filter() {
    let (_dir, state_dir) = temp_state_dir();
    let server = make_server(&state_dir).await;
    let req = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": { "name": "set_trace_level", "arguments": { "filter": "dione=debug" } }
    });
    let resp = test_helpers::dispatch_request(&server, req).await.unwrap();
    let text = resp["result"]["content"][0]["text"].as_str().unwrap();
    let parsed: serde_json::Value = serde_json::from_str(text).unwrap();
    assert_eq!(parsed["ok"], true);
    assert_eq!(parsed["channel_filter"], "dione=debug");
}

#[tokio::test]
async fn test_set_trace_level_rejects_invalid_filter() {
    let (_dir, state_dir) = temp_state_dir();
    let server = make_server(&state_dir).await;
    let req = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": { "name": "set_trace_level", "arguments": { "filter": "not a valid:::filter[[[" } }
    });
    let resp = test_helpers::dispatch_request(&server, req).await.unwrap();
    let text = resp["result"]["content"][0]["text"].as_str().unwrap();
    let parsed: serde_json::Value = serde_json::from_str(text).unwrap();
    assert!(parsed.get("error").is_some());
}

#[tokio::test]
async fn test_set_stderr_level_accepts_valid_filter() {
    let (_dir, state_dir) = temp_state_dir();
    let server = make_server(&state_dir).await;
    let req = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": { "name": "set_stderr_level", "arguments": { "filter": "dione=warn" } }
    });
    let resp = test_helpers::dispatch_request(&server, req).await.unwrap();
    let text = resp["result"]["content"][0]["text"].as_str().unwrap();
    let parsed: serde_json::Value = serde_json::from_str(text).unwrap();
    assert_eq!(parsed["ok"], true);
    assert_eq!(parsed["stderr_filter"], "dione=warn");
}

#[tokio::test]
async fn test_set_trace_level_missing_filter_param() {
    let (_dir, state_dir) = temp_state_dir();
    let server = make_server(&state_dir).await;
    let req = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": { "name": "set_trace_level", "arguments": {} }
    });
    let resp = test_helpers::dispatch_request(&server, req).await.unwrap();
    assert!(resp["error"].is_object());
}

#[tokio::test]
async fn test_permission_request_ignores_missing_ids_but_relays_valid_id() {
    let (_dir, state_dir) = temp_state_dir();
    let _config = load_config_fixture(&state_dir, "[access]\nadmins = [\"111\"]\n").await;
    let (http, requests, mock_server) = permission_http(true).await;
    let server = make_server_with_http(&state_dir, http).await;

    for request_id in [None, Some("")] {
        let mut params = json!({
            "tool_name": "Bash",
            "description": "run ls",
            "input_preview": "{\"command\":\"ls\"}"
        });
        if let Some(request_id) = request_id {
            params["request_id"] = json!(request_id);
        }
        let req = json!({
            "jsonrpc": "2.0",
            "method": "notifications/claude/channel/permission_request",
            "params": params
        });
        assert!(test_helpers::dispatch_request(&server, req).await.is_none());
    }
    assert!(
        requests.lock().await.is_empty(),
        "missing request IDs must not send a Discord request"
    );

    let valid = json!({
        "jsonrpc": "2.0",
        "method": "notifications/claude/channel/permission_request",
        "params": {
            "request_id": "perm-123",
            "tool_name": "Bash",
            "description": "run ls",
            "input_preview": "{\"command\":\"ls\"}"
        }
    });
    assert!(
        test_helpers::dispatch_request(&server, valid)
            .await
            .is_none()
    );
    let captured = requests.lock().await.clone();
    mock_server.abort();
    assert_eq!(captured.len(), 2, "valid request must reach the admin DM");
    assert!(captured[0].starts_with("POST "));
    assert!(captured[0].contains("/users/@me/channels"));
    let body = captured[0]
        .split_once("\r\n\r\n")
        .expect("Discord request must contain a body")
        .1;
    let payload: serde_json::Value = serde_json::from_str(body).unwrap();
    assert_eq!(payload["recipient_id"], "111");
    assert!(captured[1].starts_with("POST "));
    assert!(captured[1].contains("/channels/4242/messages"));
    let message_body = captured[1]
        .split_once("\r\n\r\n")
        .expect("permission message request must contain a body")
        .1;
    let message: serde_json::Value = serde_json::from_str(message_body).unwrap();
    assert!(message["content"].as_str().unwrap().contains("perm-123"));
    let button = |index: usize| {
        message["components"][0]["components"][index]["custom_id"]
            .as_str()
            .unwrap()
    };
    let relay_id = button(0)
        .strip_prefix("perm:allow:")
        .and_then(|rest| rest.strip_suffix(":perm-123"))
        .expect("the button names the relay and the request");
    assert!(!relay_id.is_empty());
    assert_eq!(button(1), format!("perm:deny:{relay_id}:perm-123"));
}

#[tokio::test]
async fn test_no_rly_unknown_handle_errors() {
    let (_dir, state_dir) = temp_state_dir();
    let server = make_server(&state_dir).await;
    let req = json!({
        "jsonrpc": "2.0",
        "id": 60,
        "method": "tools/call",
        "params": { "name": "no_rly", "arguments": { "handle": "nr-dead-1" } }
    });
    let resp = test_helpers::dispatch_request(&server, req).await.unwrap();
    let text = resp["result"]["content"][0]["text"].as_str().unwrap();
    let parsed: serde_json::Value = serde_json::from_str(text).unwrap();
    let error = parsed["error"].as_str().expect("must be an error");
    assert!(
        error.contains("unknown or already-used handle"),
        "unknown handle must be named: {error}"
    );
    assert_eq!(resp["result"]["isError"], true);
}

#[tokio::test]
async fn test_rephrase_unknown_handle_errors() {
    let (_dir, state_dir) = temp_state_dir();
    let server = make_server(&state_dir).await;
    let req = json!({
        "jsonrpc": "2.0",
        "id": 61,
        "method": "tools/call",
        "params": { "name": "rephrase", "arguments": { "handle": "nr-dead-2", "content": "new text" } }
    });
    let resp = test_helpers::dispatch_request(&server, req).await.unwrap();
    let text = resp["result"]["content"][0]["text"].as_str().unwrap();
    let parsed: serde_json::Value = serde_json::from_str(text).unwrap();
    assert!(
        parsed["error"]
            .as_str()
            .unwrap()
            .contains("unknown or already-used handle")
    );
}

#[tokio::test]
async fn test_rephrase_missing_content_is_protocol_error() {
    let (_dir, state_dir) = temp_state_dir();
    let server = make_server(&state_dir).await;
    let req = json!({
        "jsonrpc": "2.0",
        "id": 62,
        "method": "tools/call",
        "params": { "name": "rephrase", "arguments": { "handle": "nr-dead-3" } }
    });
    let resp = test_helpers::dispatch_request(&server, req).await.unwrap();
    assert!(resp["error"].is_object(), "missing content must error");
}

#[tokio::test]
async fn test_no_rly_stats_empty_journal_reports_zeros() {
    let (_dir, state_dir) = temp_state_dir();
    let server = make_server(&state_dir).await;
    let req = json!({
        "jsonrpc": "2.0",
        "id": 63,
        "method": "tools/call",
        "params": { "name": "no_rly_stats", "arguments": {} }
    });
    let resp = test_helpers::dispatch_request(&server, req).await.unwrap();
    let text = resp["result"]["content"][0]["text"].as_str().unwrap();
    let parsed: serde_json::Value = serde_json::from_str(text).unwrap();
    assert_eq!(parsed["bounces"], 0);
    assert_eq!(parsed["pending"], 0);
    assert_eq!(parsed["malformed_lines"], 0);
    assert!(parsed.get("error").is_none());
}

#[tokio::test]
async fn test_no_rly_stats_rejects_invalid_outcome() {
    let (_dir, state_dir) = temp_state_dir();
    let server = make_server(&state_dir).await;
    let req = json!({
        "jsonrpc": "2.0",
        "id": 64,
        "method": "tools/call",
        "params": { "name": "no_rly_stats", "arguments": { "outcome": "vibed" } }
    });
    let resp = test_helpers::dispatch_request(&server, req).await.unwrap();
    let text = resp["result"]["content"][0]["text"].as_str().unwrap();
    let parsed: serde_json::Value = serde_json::from_str(text).unwrap();
    assert!(
        parsed["error"]
            .as_str()
            .unwrap()
            .contains("invalid outcome")
    );
}

#[tokio::test]
async fn test_no_rly_condense_and_vacuum_empty_journal() {
    let (_dir, state_dir) = temp_state_dir();
    let server = make_server(&state_dir).await;

    let req = json!({
        "jsonrpc": "2.0",
        "id": 65,
        "method": "tools/call",
        "params": { "name": "no_rly_condense", "arguments": {} }
    });
    let resp = test_helpers::dispatch_request(&server, req).await.unwrap();
    let text = resp["result"]["content"][0]["text"].as_str().unwrap();
    let parsed: serde_json::Value = serde_json::from_str(text).unwrap();
    assert_eq!(parsed["condensed_bounces"], 0);

    let req = json!({
        "jsonrpc": "2.0",
        "id": 66,
        "method": "tools/call",
        "params": { "name": "no_rly_vacuum", "arguments": {} }
    });
    let resp = test_helpers::dispatch_request(&server, req).await.unwrap();
    let text = resp["result"]["content"][0]["text"].as_str().unwrap();
    let parsed: serde_json::Value = serde_json::from_str(text).unwrap();
    assert_eq!(parsed["dropped_summaries"], 0);
    assert_eq!(parsed["kept"], 0);
}

#[tokio::test]
async fn test_no_rly_cleanup_refuses_a_bad_cutoff_and_deletes_nothing() {
    let (_dir, state_dir) = temp_state_dir();
    let server = make_server(&state_dir).await;
    // Each line is one that a default cutoff removes or rewrites.
    let journal = state_dir.join("no_rly_journal.jsonl");
    let seeded = concat!(
        r#"{"kind":"bounce","handle":"nr-0001-1","message":"text","reason":{"matches":[]},"#,
        r#""outcome":"released","bounced_at":"2000-01-01T00:00:00+00:00","#,
        r#""resolved_at":"2000-01-01T00:00:01+00:00","latency_ms":1000}"#,
        "\n",
        r#"{"kind":"summary","date":"2000-01-01","patterns":"","outcome":"expired","count":1,"#,
        r#""latency_ms_total":1,"latency_ms_max":1,"condensed_at":"2000-01-02T00:00:00+00:00"}"#,
        "\nnot json\n",
    );
    std::fs::write(&journal, seeded).unwrap();
    let call = |name: &'static str, arguments: serde_json::Value| {
        let server = &server;
        async move {
            let req = json!({
                "jsonrpc": "2.0",
                "id": 67,
                "method": "tools/call",
                "params": { "name": name, "arguments": arguments }
            });
            test_helpers::dispatch_request(server, req).await.unwrap()
        }
    };

    for tool in ["no_rly_condense", "no_rly_vacuum"] {
        for (arguments, named) in [
            (json!({ "older_than_day": 100_000 }), "`older_than_day`"),
            (json!({ "older_than_days": "100000" }), "older_than_days"),
            (json!({ "older_than_days": -1 }), "older_than_days"),
            (json!({ "older_than_days": 1.5 }), "older_than_days"),
            (json!(r#"{"older_than_days":100000}"#), "arguments"),
            (json!([100_000]), "arguments"),
        ] {
            let resp = call(tool, arguments.clone()).await;
            let message = resp["error"]["message"].as_str().unwrap_or_default();
            assert!(message.contains(named), "{tool} {arguments}: {resp}");
            assert_eq!(
                std::fs::read_to_string(&journal).unwrap(),
                seeded,
                "{tool} {arguments}"
            );
        }
    }

    // The same journal loses records once the call is well formed.
    for (tool, count) in [
        ("no_rly_condense", "condensed_bounces"),
        ("no_rly_vacuum", "dropped_summaries"),
    ] {
        let resp = call(tool, json!({ "older_than_days": 30 })).await;
        let text = resp["result"]["content"][0]["text"].as_str().unwrap();
        let report: serde_json::Value = serde_json::from_str(text).unwrap();
        assert_ne!(report[count], 0, "{tool}: {report}");
    }
}

#[tokio::test]
async fn test_reply_tool_schema_includes_suppress_ping() {
    let (_dir, state_dir) = temp_state_dir();
    let list = served_tools_list(&state_dir).await;
    let tools = list["tools"].as_array().expect("tools must be an array");

    let reply_tool = tools
        .iter()
        .find(|t| t["name"] == "reply")
        .expect("reply tool must exist in tools/list");

    let props = &reply_tool["inputSchema"]["properties"];
    assert!(
        props.get("suppress_ping").is_some(),
        "reply tool schema must include suppress_ping property"
    );
    insta::assert_json_snapshot!(props["suppress_ping"]);
}

#[tokio::test]
async fn evidence_handle_schema_is_role_separated_and_bounded_on_send_surfaces_only() {
    let (_dir, state_dir) = temp_state_dir();
    let _config =
        load_config_fixture(&state_dir, "[delivery]\nevidence_markers_enabled = true\n").await;
    let list = served_tools_list(&state_dir).await;
    let tools = list["tools"].as_array().expect("tools array");
    let send_surfaces = ["reply", "send_dm"];
    for name in send_surfaces {
        let tool = tools
            .iter()
            .find(|tool| tool["name"] == name)
            .expect("send tool");
        let properties = &tool["inputSchema"]["properties"];
        for field in ["claim_handles", "citation_handles"] {
            let schema = &properties[field];
            assert_eq!(schema["type"], "array");
            assert_eq!(schema["maxItems"], 4);
            assert_eq!(schema["items"]["type"], "string");
            assert_eq!(schema["items"]["pattern"], "^[1-9][0-9]*$");
            assert_eq!(schema["items"]["maxLength"], 20);
            assert!(
                schema["description"]
                    .as_str()
                    .unwrap()
                    .contains("not verification")
            );
        }
        assert!(properties.get("evidence_keys").is_none());
    }

    for tool in tools {
        let name = tool["name"].as_str().expect("tool name");
        let properties = &tool["inputSchema"]["properties"];
        assert!(
            properties.get("evidence_keys").is_none(),
            "{name} must not advertise the removed evidence_keys field"
        );
        if !send_surfaces.contains(&name) {
            assert!(
                properties.get("claim_handles").is_none()
                    && properties.get("citation_handles").is_none(),
                "{name} must not advertise sentex handles"
            );
        }
    }
}

#[tokio::test]
async fn evidence_handle_dispatch_rejects_legacy_noncanonical_and_over_limit_inputs() {
    let (_dir, state_dir) = temp_state_dir();
    let _config =
        load_config_fixture(&state_dir, "[delivery]\nevidence_markers_enabled = true\n").await;
    let server = make_server(&state_dir).await;
    let cases = [
        ("evidence_keys", json!(["1"])),
        ("claim_handles", json!([1])),
        ("claim_handles", json!([9_007_199_254_740_993u64])),
        ("claim_handles", json!(["0"])),
        ("claim_handles", json!(["01"])),
        ("claim_handles", json!(["-1"])),
        ("claim_handles", json!(["18446744073709551616"])),
        ("claim_handles", json!(["1", "2", "3", "4", "5"])),
        ("citation_handles", json!("1")),
    ];

    for (index, (field, handles)) in cases.into_iter().enumerate() {
        let mut arguments = json!({
            "channel_id": "999999",
            "content": "claim"
        });
        arguments[field] = handles;
        let request = json!({
            "jsonrpc": "2.0",
            "id": 900 + index,
            "method": "tools/call",
            "params": {
                "name": "reply",
                "arguments": arguments
            }
        });
        let response = test_helpers::dispatch_request(&server, request)
            .await
            .expect("JSON-RPC response");
        let message = response["error"]["message"].as_str().unwrap_or_default();
        assert!(
            message.contains(field)
                || message.contains("claim_handles and citation_handles support at most"),
            "case {index} must fail at {field} parsing, got: {response}"
        );
    }

    let combined_over_limit = json!({
        "jsonrpc": "2.0",
        "id": 950,
        "method": "tools/call",
        "params": {
            "name": "reply",
            "arguments": {
                "channel_id": "999999",
                "content": "claim",
                "claim_handles": ["1", "2"],
                "citation_handles": ["3", "4", "5"]
            }
        }
    });
    let response = test_helpers::dispatch_request(&server, combined_over_limit)
        .await
        .expect("JSON-RPC response");
    assert!(
        response["error"]["message"]
            .as_str()
            .unwrap_or_default()
            .contains("at most 4 total references")
    );
}

#[tokio::test]
async fn disabled_evidence_markers_reject_present_handle_fields_even_when_empty() {
    let (_dir, state_dir) = temp_state_dir();
    // Without its own fixture it reads whatever another test last published.
    let _config =
        load_config_fixture(&state_dir, "[delivery]\nevidence_markers_enabled = false\n").await;
    let server = make_server(&state_dir).await;

    for (index, (tool, destination_field, destination, handle_field)) in [
        ("reply", "channel_id", "999999", "claim_handles"),
        ("reply", "channel_id", "999999", "citation_handles"),
        ("send_dm", "user_id", "999999", "claim_handles"),
        ("send_dm", "user_id", "999999", "citation_handles"),
    ]
    .into_iter()
    .enumerate()
    {
        let mut arguments = json!({
            "content": "claim",
        });
        arguments[destination_field] = json!(destination);
        arguments[handle_field] = json!([]);
        let request = json!({
            "jsonrpc": "2.0",
            "id": 960 + index,
            "method": "tools/call",
            "params": {
                "name": tool,
                "arguments": arguments,
            }
        });

        let response = test_helpers::dispatch_request(&server, request)
            .await
            .expect("JSON-RPC response");
        assert_eq!(
            response["error"]["message"],
            "claim_handles and citation_handles require evidence_markers_enabled",
            "{tool} must reject present {handle_field} while evidence markers are disabled"
        );
    }
}

#[tokio::test]
async fn test_reply_suppress_ping_defaults_to_false_gate_rejection() {
    let (_dir, state_dir) = temp_state_dir();
    let server = make_server(&state_dir).await;

    // Call reply without suppress_ping — should still reach the gate (and be
    // rejected because no channel is configured).
    let req = json!({
        "jsonrpc": "2.0",
        "id": 50,
        "method": "tools/call",
        "params": {
            "name": "reply",
            "arguments": {
                "channel_id": "999999",
                "content": "hello"
            }
        }
    });
    let resp = test_helpers::dispatch_request(&server, req).await.unwrap();
    insta::assert_json_snapshot!(resp["result"]);
}

#[tokio::test]
async fn test_reply_suppress_ping_true_gate_rejection() {
    let (_dir, state_dir) = temp_state_dir();
    let server = make_server(&state_dir).await;

    // Call reply with suppress_ping=true — should still reach the gate (and be
    // rejected because no channel is configured). This exercises the arg parsing
    // path for suppress_ping.
    let req = json!({
        "jsonrpc": "2.0",
        "id": 51,
        "method": "tools/call",
        "params": {
            "name": "reply",
            "arguments": {
                "channel_id": "999999",
                "content": "hello",
                "suppress_ping": true
            }
        }
    });
    let resp = test_helpers::dispatch_request(&server, req).await.unwrap();
    insta::assert_json_snapshot!(resp["result"]);
}

#[tokio::test]
async fn test_reply_suppress_ping_false_explicit_gate_rejection() {
    let (_dir, state_dir) = temp_state_dir();
    let server = make_server(&state_dir).await;

    let req = json!({
        "jsonrpc": "2.0",
        "id": 52,
        "method": "tools/call",
        "params": {
            "name": "reply",
            "arguments": {
                "channel_id": "999999",
                "content": "hello",
                "suppress_ping": false
            }
        }
    });
    let resp = test_helpers::dispatch_request(&server, req).await.unwrap();
    insta::assert_json_snapshot!(resp["result"]);
}

#[tokio::test]
async fn test_reply_suppress_ping_true_passes_gate_with_configured_channel() {
    let (_dir, state_dir) = temp_state_dir();

    // Configure a channel so the outbound gate allows it.
    let _config = load_config_fixture(
        &state_dir,
        "[[channels]]\nid = \"100100\"\nrequire_mention = false\n",
    )
    .await;
    let (http, requests, mock_server) = missing_access_http().await;
    let server = make_server_with_http(&state_dir, http).await;

    // The local HTTP fixture distinguishes a passed gate from gate rejection.
    let req = json!({
        "jsonrpc": "2.0",
        "id": 53,
        "method": "tools/call",
        "params": {
            "name": "reply",
            "arguments": {
                "channel_id": "100100",
                "content": "test message",
                "suppress_ping": true
            }
        }
    });
    let resp = test_helpers::dispatch_request(&server, req).await.unwrap();
    // The error should be a Discord HTTP error, not a gate rejection.
    let text = resp["result"]["content"][0]["text"].as_str().unwrap();
    assert!(
        !text.contains("not a permitted outbound target"),
        "reply should have passed the outbound gate, got: {text}"
    );
    mock_server.abort();
    let requests = requests.lock().await.clone();
    let posts: Vec<_> = requests
        .iter()
        .filter(|request| {
            let first_line = request.lines().next().unwrap();
            first_line.starts_with("POST ") && first_line.contains("/channels/100100/messages")
        })
        .collect();
    assert_eq!(
        posts.len(),
        1,
        "exactly one allowed target POST is required"
    );
    assert_eq!(resp["result"]["isError"], json!(true));
    assert!(text.contains("Missing Access"));
    let body: Value = serde_json::from_str(posts[0].split_once("\r\n\r\n").unwrap().1).unwrap();
    assert_eq!(body["allowed_mentions"]["replied_user"], json!(false));
    insta::assert_json_snapshot!(resp["result"]);
}

#[tokio::test]
async fn test_reply_suppress_ping_false_passes_gate_with_configured_channel() {
    let (_dir, state_dir) = temp_state_dir();

    // Configure a channel so the outbound gate allows it.
    let _config = load_config_fixture(
        &state_dir,
        "[[channels]]\nid = \"100101\"\nrequire_mention = false\n",
    )
    .await;
    let (http, requests, mock_server) = missing_access_http().await;
    let server = make_server_with_http(&state_dir, http).await;

    // The local HTTP fixture also observes the unsuppressed payload.
    let req = json!({
        "jsonrpc": "2.0",
        "id": 54,
        "method": "tools/call",
        "params": {
            "name": "reply",
            "arguments": {
                "channel_id": "100101",
                "content": "test message",
                "suppress_ping": false
            }
        }
    });
    let resp = test_helpers::dispatch_request(&server, req).await.unwrap();
    // The error should be a Discord HTTP error, not a gate rejection.
    let text = resp["result"]["content"][0]["text"].as_str().unwrap();
    assert!(
        !text.contains("not a permitted outbound target"),
        "reply should have passed the outbound gate, got: {text}"
    );
    mock_server.abort();
    let requests = requests.lock().await.clone();
    let posts: Vec<_> = requests
        .iter()
        .filter(|request| {
            let first_line = request.lines().next().unwrap();
            first_line.starts_with("POST ") && first_line.contains("/channels/100101/messages")
        })
        .collect();
    assert_eq!(
        posts.len(),
        1,
        "exactly one allowed target POST is required"
    );
    assert_eq!(resp["result"]["isError"], json!(true));
    assert!(text.contains("Missing Access"));
    let body: Value = serde_json::from_str(posts[0].split_once("\r\n\r\n").unwrap().1).unwrap();
    assert!(body.get("allowed_mentions").is_none());
    insta::assert_json_snapshot!(resp["result"]);
}

/// A blocking config with channel 42 permitted and "straightforward" as a
/// block-tier tell.
const BLOCKING_CONFIG: &str = r#"
[[channels]]
id = "42"

[contradictionary]
enabled = true

[[contradictionary.entries]]
pattern = "straightforward"
action = "block"
match_mode = "word"
reason = "nothing is ever straightforward"
"#;

/// A blocked `reply` through the real dispatch path returns the `held` bounce
/// contract — a parseable `held.handle` and the structured reason — not a wall.
/// This is the surface a client parses to act on a bounce; nothing else
/// exercises it end to end.
#[tokio::test]
async fn test_reply_blocked_returns_parseable_held_handle() {
    let (_dir, state_dir) = temp_state_dir();
    let _cfg = load_config_fixture(&state_dir, BLOCKING_CONFIG).await;
    let server = make_server(&state_dir).await;

    let req = json!({
        "jsonrpc": "2.0",
        "id": 80,
        "method": "tools/call",
        "params": {
            "name": "reply",
            "arguments": { "channel_id": "42", "content": "this is a straightforward plan" }
        }
    });
    let resp = test_helpers::dispatch_request(&server, req).await.unwrap();
    assert_eq!(
        resp["result"]["isError"],
        json!(true),
        "a bounce is an error result"
    );

    let text = resp["result"]["content"][0]["text"].as_str().unwrap();
    let parsed: serde_json::Value = serde_json::from_str(text).unwrap();
    let handle = parsed["held"]["handle"]
        .as_str()
        .expect("a bounced reply must carry held.handle");
    assert!(handle.starts_with("nr-"), "handle format: {handle}");
    assert_eq!(
        parsed["held"]["reason"]["matches"][0]["pattern"], "straightforward",
        "the structured reason must name the blocked pattern"
    );
    assert_eq!(parsed["held"]["expires_in_secs"], 180);
}

/// A stale client that still sends `no_rly: true` must not get a pre-emptive
/// override: the whole call is refused, so blocked content is neither sent nor
/// held (fail-closed). The old resend-with-a-flag path is dead.
#[tokio::test]
async fn test_reply_no_rly_flag_is_refused_and_nothing_is_sent_or_held() {
    let (_dir, state_dir) = temp_state_dir();
    let _cfg = load_config_fixture(&state_dir, BLOCKING_CONFIG).await;
    let server = make_server(&state_dir).await;

    let req = json!({
        "jsonrpc": "2.0",
        "id": 81,
        "method": "tools/call",
        "params": {
            "name": "reply",
            "arguments": {
                "channel_id": "42",
                "content": "a straightforward plan",
                "no_rly": true
            }
        }
    });
    let resp = test_helpers::dispatch_request(&server, req).await.unwrap();
    assert!(resp.get("result").is_none(), "{resp}");
    let message = resp["error"]["message"].as_str().unwrap();
    assert!(message.contains("unknown argument `no_rly`"), "{message}");

    let req = json!({
        "jsonrpc": "2.0",
        "id": 82,
        "method": "tools/call",
        "params": { "name": "no_rly_stats", "arguments": {} }
    });
    let resp = test_helpers::dispatch_request(&server, req).await.unwrap();
    let text = resp["result"]["content"][0]["text"].as_str().unwrap();
    let stats: serde_json::Value = serde_json::from_str(text).unwrap();
    assert_eq!(stats["pending"], 0, "a refused call must not hold anything");
}

#[tokio::test]
async fn test_no_rly_with_content_is_refused_and_the_handle_stays_usable() {
    let (_dir, state_dir) = temp_state_dir();
    let _cfg = load_config_fixture(&state_dir, BLOCKING_CONFIG).await;
    let server = make_server(&state_dir).await;
    let request = |name: &str, arguments: serde_json::Value| {
        json!({
            "jsonrpc": "2.0",
            "id": 83,
            "method": "tools/call",
            "params": { "name": name, "arguments": arguments }
        })
    };
    let held = test_helpers::dispatch_request(
        &server,
        request(
            "reply",
            json!({ "channel_id": "42", "content": "a straightforward plan" }),
        ),
    )
    .await
    .unwrap();
    let text = held["result"]["content"][0]["text"].as_str().unwrap();
    let held: serde_json::Value = serde_json::from_str(text).unwrap();
    let handle = held["held"]["handle"].as_str().unwrap();

    let refused = test_helpers::dispatch_request(
        &server,
        request(
            "no_rly",
            json!({ "handle": handle, "content": "a better plan" }),
        ),
    )
    .await
    .unwrap();
    assert!(refused.get("result").is_none(), "{refused}");
    let message = refused["error"]["message"].as_str().unwrap();
    assert!(message.contains("`content`"), "{message}");
    assert!(message.contains("`handle`"), "{message}");

    // A released or dead handle could not be rephrased: a blocked replacement
    // chaining to a new hold shows the original is still live, without a send.
    let rebounced = test_helpers::dispatch_request(
        &server,
        request(
            "rephrase",
            json!({ "handle": handle, "content": "still straightforward" }),
        ),
    )
    .await
    .unwrap();
    let text = rebounced["result"]["content"][0]["text"].as_str().unwrap();
    let rebounced: serde_json::Value = serde_json::from_str(text).unwrap();
    assert!(rebounced["held"]["handle"].is_string(), "{rebounced}");
}

/// A present-but-wrong-type stats filter is a caller error, not a silently
/// dropped filter: `since_days: "7"` must not return all-time stats dressed up
/// as filtered.
#[tokio::test]
async fn test_no_rly_stats_rejects_wrong_type_filter() {
    let (_dir, state_dir) = temp_state_dir();
    let server = make_server(&state_dir).await;

    let req = json!({
        "jsonrpc": "2.0",
        "id": 82,
        "method": "tools/call",
        "params": { "name": "no_rly_stats", "arguments": { "since_days": "7" } }
    });
    let resp = test_helpers::dispatch_request(&server, req).await.unwrap();
    let msg = resp["error"]["message"]
        .as_str()
        .expect("a wrong-type filter must be a JSON-RPC error, not a silent no-op");
    assert!(
        msg.contains("since_days"),
        "the error must name the offending argument, got: {msg}"
    );
}

#[tokio::test]
async fn test_fetch_messages_preserves_discord_missing_access_after_gate() {
    let (_dir, state_dir) = temp_state_dir();
    let channel_id = "100102";
    let _config = load_config_fixture(
        &state_dir,
        &format!("[[channels]]\nid = \"{channel_id}\"\nrequire_mention = false\n"),
    )
    .await;
    let (http, requests, mock_server) = missing_access_http().await;
    let server = make_server_with_http(&state_dir, http).await;

    let req = json!({
        "jsonrpc": "2.0",
        "id": 55,
        "method": "tools/call",
        "params": {
            "name": "fetch_messages",
            "arguments": {
                "channel_id": channel_id,
                "limit": 1
            }
        }
    });
    let resp = test_helpers::dispatch_request(&server, req).await.unwrap();
    let text = resp["result"]["content"][0]["text"].as_str().unwrap();
    mock_server.abort();
    let requests = requests.lock().await.clone();

    assert_eq!(resp["result"]["isError"], json!(true));
    assert!(
        text.contains("Missing Access"),
        "Discord's permission error must survive the MCP boundary, got: {text}\nrequests:\n{requests:#?}"
    );
    assert!(
        !text.contains("not a permitted outbound target"),
        "configured channel should pass Dione's outbound gate, got: {text}"
    );
    assert!(
        requests.iter().any(|request| {
            request.starts_with("GET ")
                && request.contains(&format!("/channels/{channel_id}/messages"))
        }),
        "expected a Discord history request, got: {requests:#?}"
    );
}

#[tokio::test]
async fn test_reply_preserves_discord_missing_access_after_gate() {
    let (_dir, state_dir) = temp_state_dir();
    let channel_id = "100103";
    let _config = load_config_fixture(
        &state_dir,
        &format!("[[channels]]\nid = \"{channel_id}\"\nrequire_mention = false\n"),
    )
    .await;
    let (http, requests, mock_server) = missing_access_http().await;
    let server = make_server_with_http(&state_dir, http).await;

    let req = json!({
        "jsonrpc": "2.0",
        "id": 56,
        "method": "tools/call",
        "params": {
            "name": "reply",
            "arguments": {
                "channel_id": channel_id,
                "content": "boundary test",
                "suppress_ping": true
            }
        }
    });
    let resp = test_helpers::dispatch_request(&server, req).await.unwrap();
    let text = resp["result"]["content"][0]["text"].as_str().unwrap();
    mock_server.abort();
    let requests = requests.lock().await.clone();

    assert_eq!(resp["result"]["isError"], json!(true));
    assert!(
        text.contains("Missing Access"),
        "Discord's permission error must survive the MCP boundary, got: {text}\nrequests:\n{requests:#?}"
    );
    assert!(
        !text.contains("not a permitted outbound target"),
        "configured channel should pass Dione's outbound gate, got: {text}"
    );
    assert!(
        requests.iter().any(|request| {
            request.starts_with("POST ")
                && request.contains(&format!("/channels/{channel_id}/messages"))
        }),
        "expected a Discord send request, got: {requests:#?}"
    );
}

fn codex_connection(state_dir: &camino::Utf8Path) -> HarnessConnection {
    HarnessConnection::codex(
        dione::codex::CodexEventQueue::load(
            state_dir,
            dione::codex::LegacyDiscordScope::new(dione::core::ModuleInstanceId::new(
                dione::core::ProviderId::new("discord").unwrap(),
                dione::core::ModuleSlotId::new("primary").unwrap(),
            )),
        )
        .unwrap(),
        tokio::sync::watch::channel(None).0,
    )
}
