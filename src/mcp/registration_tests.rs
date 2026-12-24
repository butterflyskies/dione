//! Registration behavior through MCP requests and the resident socket.

use super::*;
use crate::{
    core::{MessageRef, delivery::Delivery},
    discord::messaging::tests::fake_discord_http,
    mcp::{
        harness_wire::HarnessProtocol,
        tool_registry::{
            McpTool, RegisteredTool, RegistrationErrorKind, ToolCallError, ToolDefinition, ToolName,
        },
    },
    plugins::contain::{
        self, Limits,
        test_support::{looping, no_environment, no_inbox, serving, tool},
    },
    teams::{
        ReplyHandle,
        edge::LiveReplyReceipt,
        runtime::{TeamsReplyAuthority, TeamsRuntimeError},
    },
};
use futures_util::future::BoxFuture;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use tokio::io::AsyncWriteExt;

/// Holds the lock on the process-wide config, which these tests change.
fn scenario<F: std::future::Future<Output = ()>>(run: impl FnOnce() -> F) {
    let _configuration = crate::config::config_cache_guard();
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(run());
}

struct FakeTool;
impl McpTool for FakeTool {
    fn call<'a>(&'a self, arguments: &'a Value) -> BoxFuture<'a, Result<Value, ToolCallError>> {
        Box::pin(async move { Ok(json!({"echo": arguments["message"]})) })
    }
}
/// Panics after its first suspension, as a tool does midway through its work.
struct PanickingTool;
impl McpTool for PanickingTool {
    fn call<'a>(&'a self, arguments: &'a Value) -> BoxFuture<'a, Result<Value, ToolCallError>> {
        Box::pin(async move {
            tokio::task::yield_now().await;
            let absent = arguments["absent"].as_str().expect("tool panic sentinel");
            Ok(json!({"absent": absent}))
        })
    }
}
fn fake(name: &str, resident: bool) -> RegisteredTool {
    let definition = ToolDefinition::new(
        ToolName::new(name).expect("valid name"),
        "Test tool",
        json!({"type":"object"}),
    );
    let definition = if resident {
        definition.with_resident_access()
    } else {
        definition
    };
    RegisteredTool::new(definition, Arc::new(FakeTool))
}
async fn server(harness: HarnessConnection) -> (tempfile::TempDir, DioneServer) {
    server_with_http(harness, Arc::new(serenity::http::Http::new("fake"))).await
}
async fn server_with_http(
    harness: HarnessConnection,
    http: Arc<serenity::http::Http>,
) -> (tempfile::TempDir, DioneServer) {
    let dir = tempfile::TempDir::new().expect("state directory");
    let path = Utf8PathBuf::from_path_buf(dir.path().to_path_buf()).expect("UTF-8 path");
    let server = DioneServer::new(
        crate::state::new_state(),
        Arc::new(Mutex::new(crate::queue::AccessQueue::load(&path))),
        http,
        path.clone(),
        TraceLevelController::noop(),
        harness,
        Arc::new(ConsentGate::new(&path)),
        Arc::new(crate::ingress_ledger::IngressLedger::new()),
        ModuleInstanceId::new(
            crate::core::ProviderId::new("discord").unwrap(),
            crate::core::ModuleSlotId::new("primary").unwrap(),
        ),
        None,
    )
    .await
    .expect("Discord reply registration");
    (dir, server)
}
fn request(name: &str, arguments: Value) -> Value {
    json!({"jsonrpc":"2.0", "id":1, "method":"tools/call", "params":{"name":name,"arguments":arguments}})
}
fn result_value(response: &Value) -> Value {
    serde_json::from_str(
        response["result"]["content"][0]["text"]
            .as_str()
            .expect("text result"),
    )
    .expect("JSON result")
}
struct ReplyAuthority {
    calls: AtomicUsize,
    consumed: AtomicBool,
}
impl TeamsReplyAuthority for ReplyAuthority {
    fn reply<'a>(
        &'a self,
        handle: &'a ReplyHandle,
        text: &'a str,
    ) -> BoxFuture<'a, Result<LiveReplyReceipt, TeamsRuntimeError>> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if handle.as_str() != "teams-00000000-0000-4000-8000-000000000001"
                || self.consumed.swap(true, Ordering::SeqCst)
            {
                return Err(TeamsRuntimeError {
                    kind: crate::teams::TeamsRuntimeErrorKind::UnknownReplyHandle,
                });
            }
            assert_eq!(text, "hello");
            Ok(LiveReplyReceipt {
                incoming_activity_id: "incoming".parse().unwrap(),
                outgoing_activity_id: "outgoing".parse().unwrap(),
                conversation_id: "conversation".parse().unwrap(),
            })
        })
    }
}
#[test]
fn names_and_collisions_are_rejected_before_serving() {
    for invalid in ["", "white space", "slash/name"] {
        assert!(ToolName::new(invalid).is_err());
    }
    assert!(ToolName::new("extension.valid-name_1").is_ok());
    assert!(ToolName::new(&"a".repeat(128)).is_ok());
    assert!(ToolName::new(&"a".repeat(129)).is_err());
    let (_dir, codex) = test_codex_connection();
    for harness in [HarnessConnection::claude(), codex] {
        for name in ["next_event", "set_presence"]
            .into_iter()
            .chain(PRIVATE_CONTROL_TOOLS.iter().copied())
        {
            let error = ToolRegistry::new(&harness, vec![fake(name, true)])
                .err()
                .expect("reserved name");
            assert_eq!(error.name.to_string(), name);
            assert!(matches!(error.kind, RegistrationErrorKind::Reserved));
        }
        let error = ToolRegistry::new(
            &harness,
            vec![fake("extension", false), fake("extension", true)],
        )
        .err()
        .expect("duplicate name");
        assert!(matches!(error.kind, RegistrationErrorKind::Duplicate));
    }
}
#[tokio::test]
async fn teams_discovery_and_authority_cross_the_request_route() {
    let (_queue_dir, codex) = test_codex_connection();
    for harness in [HarnessConnection::claude(), codex] {
        let (_dir, server) = server(harness).await;
        let list_request = json!({"id":1,"method":"tools/list"});
        let before = handle_request(&server, list_request.clone())
            .await
            .expect("response");
        assert!(
            !before["result"]["tools"]
                .as_array()
                .expect("tools")
                .iter()
                .any(|tool| tool["name"] == "teams_reply")
        );
        let unavailable = handle_request(&server, request("teams_reply", json!({})))
            .await
            .expect("response");
        assert!(unavailable.get("error").is_some());
        let authority = Arc::new(ReplyAuthority {
            calls: AtomicUsize::new(0),
            consumed: AtomicBool::new(false),
        });
        let server = server
            .with_module_tools(
                crate::teams::mcp_tools(Some(authority.clone())).expect("definition"),
            )
            .expect("registration");
        let after = handle_request(&server, list_request)
            .await
            .expect("response");
        assert!(
            after["result"]["tools"]
                .as_array()
                .expect("tools")
                .iter()
                .any(|tool| tool["name"] == "teams_reply")
        );
        for arguments in [
            json!({"reply_handle":"teams-invalid","content":"hello"}),
            json!({"reply_handle":"","content":"hello"}),
            json!({"reply_handle":"teams-00000000-0000-4000-8000-000000000001"}),
            json!({"reply_handle":1,"content":"hello"}),
            json!({"reply_handle":"teams-00000000-0000-4000-8000-000000000001","content":false}),
        ] {
            let response = handle_request(&server, request("teams_reply", arguments))
                .await
                .expect("response");
            assert!(
                response["error"]["message"]
                    .as_str()
                    .expect("error")
                    .contains("invalid arguments")
            );
        }
        assert_eq!(authority.calls.load(Ordering::SeqCst), 0);
        let unknown = handle_request(
            &server,
            request(
                "teams_reply",
                json!({"reply_handle":"teams-00000000-0000-4000-8000-000000000002","content":"hello"}),
            ),
        )
        .await
        .expect("response");
        assert!(unknown.get("error").is_some());
        let allowed = request(
            "teams_reply",
            json!({"reply_handle":"teams-00000000-0000-4000-8000-000000000001","content":"hello"}),
        );
        assert!(resident_request_allowed(&server.module_tools, &allowed));
        let response = handle_request(&server, allowed.clone())
            .await
            .expect("response");
        assert_eq!(
            result_value(&response),
            json!({"incoming_activity_id":"incoming","outgoing_activity_id":"outgoing","conversation_id":"conversation"})
        );
        let consumed = handle_request(&server, allowed).await.expect("response");
        assert!(consumed.get("error").is_some());
    }
}
#[tokio::test]
async fn teams_reply_rejects_non_object_arguments_before_consuming_authority() {
    let (_dir, server) = server(HarnessConnection::claude()).await;
    let authority = Arc::new(ReplyAuthority {
        calls: AtomicUsize::new(0),
        consumed: AtomicBool::new(false),
    });
    let server = server
        .with_module_tools(crate::teams::mcp_tools(Some(authority.clone())).expect("definition"))
        .expect("registration");
    for arguments in [
        json!(["teams-00000000-0000-4000-8000-000000000001", "hello"]),
        Value::Null,
        json!("private supplied text"),
        json!(42),
        json!(true),
    ] {
        let rejected = handle_request(&server, request("teams_reply", arguments))
            .await
            .expect("response");
        assert_eq!(authority.calls.load(Ordering::SeqCst), 0);
        assert_eq!(
            rejected["error"],
            json!({
                "code": -32000,
                "message": "tool call failed: invalid arguments: expected an object"
            })
        );
    }
    let accepted = handle_request(
        &server,
        request(
            "teams_reply",
            json!({"reply_handle":"teams-00000000-0000-4000-8000-000000000001","content":"hello"}),
        ),
    )
    .await
    .expect("response");
    assert_eq!(
        result_value(&accepted),
        json!({"incoming_activity_id":"incoming","outgoing_activity_id":"outgoing","conversation_id":"conversation"})
    );
    assert_eq!(authority.calls.load(Ordering::SeqCst), 1);
}
#[tokio::test]
async fn fake_registration_uses_seat_and_resident_request_routes() {
    let (_dir, server) = server(HarnessConnection::claude()).await;
    let mut tools = crate::teams::mcp_tools(Some(Arc::new(ReplyAuthority {
        calls: AtomicUsize::new(0),
        consumed: AtomicBool::new(false),
    })))
    .expect("Teams definition");
    tools.extend([
        fake("seat_extension", false),
        fake("resident_extension", true),
    ]);
    let server = Arc::new(server.with_module_tools(tools).expect("registration"));
    let seat = handle_request(
        &server,
        request("seat_extension", json!({"message":"seat"})),
    )
    .await
    .expect("response");
    assert_eq!(result_value(&seat), json!({"echo":"seat"}));
    let (client, connection) = UnixStream::pair().expect("socket pair");
    let task = tokio::spawn(serve_resident_connection(
        server,
        connection,
        CancellationToken::new(),
    ));
    let (read, mut write) = client.into_split();
    let mut reader = BufReader::new(read);
    for (call, expected) in [
        (request("seat_extension", json!({})), None),
        (request("unknown_extension", json!({})), None),
        (json!({"id":1,"method":"tools/list"}), None),
        (
            request("resident_extension", json!({"message":"resident"})),
            Some(json!({"echo":"resident"})),
        ),
        (
            request(
                "teams_reply",
                json!({"reply_handle":"teams-00000000-0000-4000-8000-000000000001","content":"hello"}),
            ),
            Some(
                json!({"incoming_activity_id":"incoming","outgoing_activity_id":"outgoing","conversation_id":"conversation"}),
            ),
        ),
    ] {
        write
            .write_all(format!("{call}\n").as_bytes())
            .await
            .expect("request");
        let mut line = String::new();
        reader.read_line(&mut line).await.expect("response");
        let response: Value = serde_json::from_str(&line).expect("JSON response");
        if let Some(expected) = expected {
            assert_eq!(result_value(&response), expected);
        } else {
            assert_eq!(response["error"]["code"], -32601);
        }
    }
    drop(write);
    drop(reader);
    task.await.expect("task joins").expect("connection closes");
}

#[tokio::test]
async fn discord_reply_default_is_registered_resident_and_cannot_be_shadowed() {
    let (_dir, server) = server(HarnessConnection::claude()).await;
    assert!(server.module_tools.find("reply").is_some());
    assert!(resident_request_allowed(
        &server.module_tools,
        &request("reply", json!({}))
    ));
    assert!(!resident_request_allowed(
        &server.module_tools,
        &json!({"method":"tools/list"})
    ));
    let error = server
        .clone()
        .with_module_tools(vec![fake("reply", false)])
        .err()
        .expect("default reply cannot be shadowed");
    assert!(matches!(error.kind, RegistrationErrorKind::Duplicate));
    assert_eq!(error.name.to_string(), "reply");
    let (mut client, connection) = UnixStream::pair().unwrap();
    let task = tokio::spawn(serve_resident_connection(
        Arc::new(server),
        connection,
        CancellationToken::new(),
    ));
    client
        .write_all(format!("{}\n", request("reply", json!({}))).as_bytes())
        .await
        .unwrap();
    let mut reader = BufReader::new(client);
    let mut line = String::new();
    reader.read_line(&mut line).await.unwrap();
    let response: Value = serde_json::from_str(&line).unwrap();
    assert_eq!(response["error"]["message"], "missing channel_id");
    drop(reader);
    task.await.unwrap().unwrap();
}

struct CausalReplyAuthority;
impl TeamsReplyAuthority for CausalReplyAuthority {
    fn reply<'a>(
        &'a self,
        _handle: &'a ReplyHandle,
        text: &'a str,
    ) -> BoxFuture<'a, Result<LiveReplyReceipt, TeamsRuntimeError>> {
        Box::pin(async move {
            if text == "fail" {
                return Err(crate::teams::ReplyStoreError { kind: crate::teams::reply_store::ReplyStoreErrorKind::Io(std::io::Error::new(std::io::ErrorKind::PermissionDenied, "private-token message tenant actor https://service.example/private teams-00000000-0000-4000-8000-000000000099")) }.into());
            }
            Ok(LiveReplyReceipt {
                incoming_activity_id: "in".parse().unwrap(),
                outgoing_activity_id: "out".parse().unwrap(),
                conversation_id: "room".parse().unwrap(),
            })
        })
    }
}

#[tokio::test]
async fn teams_public_mcp_error_does_not_render_retained_internal_causes() {
    let (_dir, server) = server(HarnessConnection::claude()).await;
    let server = server
        .with_module_tools(crate::teams::mcp_tools(Some(Arc::new(CausalReplyAuthority))).unwrap())
        .unwrap();
    let failure = handle_request(
        &server,
        request(
            "teams_reply",
            json!({"reply_handle":"teams-00000000-0000-4000-8000-000000000001", "content":"fail"}),
        ),
    )
    .await
    .unwrap();
    assert_eq!(
        failure["error"]["message"],
        "tool call failed: execution failed: teams reply authority failed"
    );
    let success = handle_request(&server, request("teams_reply", json!({"reply_handle":"teams-00000000-0000-4000-8000-000000000001", "content":"allowed"}))).await.unwrap();
    assert_eq!(
        result_value(&success),
        json!({"incoming_activity_id":"in", "outgoing_activity_id":"out", "conversation_id":"room"})
    );
}

struct PrivateControlFixture {
    initialized: Arc<AtomicBool>,
    calls: Arc<AtomicUsize>,
    /// Makes `stdio_disconnected` fail, as a readiness revoke that can't run.
    revoke_fails: bool,
}

impl HarnessProtocol for PrivateControlFixture {
    fn attention_policy(&self) -> AttentionPolicy {
        AttentionPolicy::Direct
    }
    fn deliver<'a>(&'a self, _: &'a Delivery) -> BoxFuture<'a, Result<(), HarnessError>> {
        Box::pin(async { Ok(()) })
    }
    fn invalidate_attention(&self, _: MessageRef) -> BoxFuture<'_, Result<(), HarnessError>> {
        Box::pin(async { Ok(()) })
    }
    fn capabilities(&self) -> Value {
        json!({"tools": {}})
    }
    fn tools(&self) -> Vec<crate::mcp::tool_registry::ToolDefinition> {
        Vec::new()
    }
    fn resident_control(&self) -> bool {
        true
    }
    fn permission_relay(&self) -> bool {
        false
    }
    fn call<'a>(
        &'a self,
        _: &'a str,
        _: &'a Value,
    ) -> BoxFuture<'a, Option<Result<Value, HarnessError>>> {
        Box::pin(async { None })
    }
    fn stdio_initialized(&self) -> BoxFuture<'_, Result<(), HarnessError>> {
        Box::pin(async {
            self.initialized.store(true, Ordering::SeqCst);
            Ok(())
        })
    }
    fn stdio_disconnected(&self) -> BoxFuture<'_, Result<(), HarnessError>> {
        Box::pin(async {
            if self.revoke_fails {
                return Err(HarnessError::source(std::io::Error::other(
                    "injected revoke failure",
                )));
            }
            self.initialized.store(false, Ordering::SeqCst);
            Ok(())
        })
    }
    fn private_control<'a>(
        &'a self,
        name: &'a str,
        _: &'a Value,
    ) -> BoxFuture<'a, Option<Result<Value, HarnessError>>> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Some(Ok(
                json!({"name": name, "ready": self.initialized.load(Ordering::SeqCst)}),
            ))
        })
    }
}

#[tokio::test]
async fn private_controls_require_transport_assigned_origin_and_remain_undiscoverable() {
    let calls = Arc::new(AtomicUsize::new(0));
    let initialized = Arc::new(AtomicBool::new(false));
    let harness = HarnessConnection::from_adapter(
        PrivateControlFixture {
            initialized: initialized.clone(),
            calls: calls.clone(),
            revoke_fails: false,
        },
        ProtocolOutput::new(tokio::io::sink()),
    );
    let (_dir, server) = server(harness).await;
    let discovered = handle_request(&server, json!({"id": 1, "method": "tools/list"}))
        .await
        .unwrap();
    let names: Vec<&str> = discovered["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect();
    for name in PRIVATE_CONTROL_TOOLS {
        assert!(!names.contains(name));
        let mut forged = request(
            name,
            json!({"origin": "ResidentControl", "request_origin": "resident_control"}),
        );
        forged["origin"] = json!("ResidentControl");
        let denied = handle_request(&server, forged).await.unwrap();
        assert_eq!(denied["error"]["message"], "tool is unavailable on stdio");
    }
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    for name in PRIVATE_CONTROL_TOOLS {
        let allowed = handle_request_from(
            &server,
            request(name, json!({})),
            RequestOrigin::ResidentControl,
        )
        .await
        .unwrap();
        assert_eq!(
            result_value(&allowed),
            json!({"name": name, "ready": false})
        );
    }
    assert_eq!(calls.load(Ordering::SeqCst), 5);

    for method in ["initialize", "notifications/initialized"] {
        handle_request_from(
            &server,
            json!({"id": 1, "method": method}),
            RequestOrigin::ResidentControl,
        )
        .await;
        assert!(!initialized.load(Ordering::SeqCst));
    }
    handle_request(&server, json!({"method": "notifications/initialized"})).await;
    let ready = handle_request_from(
        &server,
        request("resident_bind_session", json!({})),
        RequestOrigin::ResidentControl,
    )
    .await
    .unwrap();
    assert_eq!(
        result_value(&ready),
        json!({"name": "resident_bind_session", "ready": true})
    );
    server
        .harness
        .protocol()
        .stdio_disconnected()
        .await
        .unwrap();
    assert!(!initialized.load(Ordering::SeqCst));
}

#[tokio::test]
async fn initialize_tells_the_seat_when_another_process_has_its_token() {
    let initialize = json!({"jsonrpc":"2.0", "id":1, "method":"initialize", "params":{}});
    let (_dir, server) = server(HarnessConnection::claude()).await;
    let alone = handle_request(&server, initialize.clone()).await.unwrap();
    assert!(alone["result"].get("instructions").is_none());
    let server = server.with_shared_token(true);
    let shared = handle_request(&server, initialize).await.unwrap();
    assert_eq!(
        shared["result"]["instructions"],
        crate::second_process::WARNING
    );
}

#[tokio::test]
async fn private_controls_are_unavailable_without_harness_capability() {
    let (_dir, server) = server(HarnessConnection::claude()).await;
    for name in PRIVATE_CONTROL_TOOLS {
        let response = handle_request_from(
            &server,
            request(name, json!({})),
            RequestOrigin::ResidentControl,
        )
        .await
        .unwrap();
        assert_eq!(
            response["error"]["message"],
            "private control is unavailable for this harness"
        );
    }
}

#[tokio::test]
async fn stdio_eof_revokes_readiness_before_the_server_returns() {
    let initialized = Arc::new(AtomicBool::new(true));
    let harness = HarnessConnection::from_adapter(
        PrivateControlFixture {
            initialized: initialized.clone(),
            calls: Arc::new(AtomicUsize::new(0)),
            revoke_fails: false,
        },
        ProtocolOutput::new(tokio::io::sink()),
    );
    let (_dir, server) = server(harness).await;
    let (_events, receiver) = mpsc::channel(1);
    let cancel = CancellationToken::new();
    let end = tokio::time::timeout(
        Duration::from_secs(2),
        run_with_input(
            Arc::new(server),
            receiver,
            cancel.clone(),
            StdioExitPolicy::ShutdownProcess,
            std::io::Cursor::new(Vec::<u8>::new()),
        ),
    )
    .await
    .expect("stdio EOF must finish");
    assert!(cancel.is_cancelled());
    assert!(!initialized.load(Ordering::SeqCst));
    assert_eq!(end, StdioEnd::ClientClosed);
}

/// Stdin that cancels the process inside the same poll that reports EOF, so
/// the biased arm order can't catch the cancellation first.
struct CancelAtEof(CancellationToken);

impl tokio::io::AsyncRead for CancelAtEof {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
        _: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        self.0.cancel();
        std::task::Poll::Ready(Ok(()))
    }
}

impl tokio::io::AsyncBufRead for CancelAtEof {
    fn poll_fill_buf(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<&[u8]>> {
        self.0.cancel();
        std::task::Poll::Ready(Ok(&[]))
    }

    fn consume(self: std::pin::Pin<&mut Self>, _: usize) {}
}

#[tokio::test]
async fn an_eof_that_arrives_with_another_stop_is_not_a_client_close() {
    let harness = HarnessConnection::from_adapter(
        PrivateControlFixture {
            initialized: Arc::new(AtomicBool::new(true)),
            calls: Arc::new(AtomicUsize::new(0)),
            revoke_fails: false,
        },
        ProtocolOutput::new(tokio::io::sink()),
    );
    let (_dir, server) = server(harness).await;
    let (_events, receiver) = mpsc::channel(1);
    let cancel = CancellationToken::new();
    let end = tokio::time::timeout(
        Duration::from_secs(2),
        run_with_input(
            Arc::new(server),
            receiver,
            cancel.clone(),
            StdioExitPolicy::ShutdownProcess,
            CancelAtEof(cancel.clone()),
        ),
    )
    .await
    .expect("stdio EOF must finish");
    assert_eq!(end, StdioEnd::Stopped);
}

#[tokio::test]
async fn a_clean_eof_whose_readiness_revoke_fails_is_not_a_client_close() {
    let harness = HarnessConnection::from_adapter(
        PrivateControlFixture {
            initialized: Arc::new(AtomicBool::new(true)),
            calls: Arc::new(AtomicUsize::new(0)),
            revoke_fails: true,
        },
        ProtocolOutput::new(tokio::io::sink()),
    );
    let (_dir, server) = server(harness).await;
    let (_events, receiver) = mpsc::channel(1);
    let cancel = CancellationToken::new();
    let end = tokio::time::timeout(
        Duration::from_secs(2),
        run_with_input(
            Arc::new(server),
            receiver,
            cancel.clone(),
            StdioExitPolicy::ShutdownProcess,
            std::io::Cursor::new(Vec::<u8>::new()),
        ),
    )
    .await
    .expect("stdio EOF must finish");
    assert!(cancel.is_cancelled());
    assert_eq!(end, StdioEnd::Stopped);
}

#[tokio::test]
async fn a_stdin_read_error_stops_the_process_without_claiming_a_client_close() {
    let harness = HarnessConnection::from_adapter(
        PrivateControlFixture {
            initialized: Arc::new(AtomicBool::new(true)),
            calls: Arc::new(AtomicUsize::new(0)),
            revoke_fails: false,
        },
        ProtocolOutput::new(tokio::io::sink()),
    );
    let (_dir, server) = server(harness).await;
    let (_events, receiver) = mpsc::channel(1);
    let cancel = CancellationToken::new();
    // Invalid UTF-8 makes the line reader fail rather than reach EOF.
    let end = tokio::time::timeout(
        Duration::from_secs(2),
        run_with_input(
            Arc::new(server),
            receiver,
            cancel.clone(),
            StdioExitPolicy::ShutdownProcess,
            std::io::Cursor::new(vec![0xff, b'\n']),
        ),
    )
    .await
    .expect("a stdin read error must finish");
    assert!(cancel.is_cancelled());
    assert_eq!(end, StdioEnd::Stopped);
}

#[tokio::test]
async fn a_failed_response_write_ends_the_server_and_stops_the_process() {
    use tokio::io::AsyncWriteExt;

    let (stdout, closed_host) = tokio::io::duplex(64);
    drop(closed_host);
    let harness = HarnessConnection::from_adapter(
        PrivateControlFixture {
            initialized: Arc::new(AtomicBool::new(true)),
            calls: Arc::new(AtomicUsize::new(0)),
            revoke_fails: false,
        },
        ProtocolOutput::new(stdout),
    );
    let (_dir, server) = server(harness).await;
    let (_events, receiver) = mpsc::channel(1);
    let cancel = CancellationToken::new();
    // Stdin stays open and the policy detaches, so only the failed write can
    // end the loop and cancel the process.
    let (mut host, stdin) = tokio::io::duplex(1024);
    host.write_all(b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/list\"}\n")
        .await
        .unwrap();
    let end = tokio::time::timeout(
        Duration::from_secs(2),
        run_with_input(
            Arc::new(server),
            receiver,
            cancel.clone(),
            StdioExitPolicy::DetachUntilCancellation,
            BufReader::new(stdin),
        ),
    )
    .await
    .expect("a failed response write must end the server");
    assert!(cancel.is_cancelled());
    assert_eq!(end, StdioEnd::Stopped);
    drop(host);
}

#[path = "teams_omp_tests.rs"]
mod teams_omp_tests;

#[path = "slack_omp_tests.rs"]
mod slack_omp_tests;

#[path = "slack_claude_tests.rs"]
mod slack_claude_tests;

#[path = "slack_codex_tests.rs"]
mod slack_codex_tests;

#[path = "slack_consent_tests.rs"]
mod slack_consent_tests;

#[cfg(feature = "periapsis")]
#[path = "periapsis_say_tests.rs"]
mod periapsis_say_tests;

#[tokio::test]
async fn discord_introspection_registration_preserves_discovery_and_resident_authority() {
    let (_dir, server) = server(HarnessConnection::claude()).await;
    let server = server
        .with_module_tools(vec![fake("extension", false)])
        .unwrap();
    let response = handle_request(&server, json!({"id":1,"method":"tools/list"}))
        .await
        .unwrap();
    let definitions = response["result"]["tools"].as_array().unwrap();
    for (name, required) in [
        ("list_guilds", json!(null)),
        ("list_channels", json!(["guild_id"])),
        ("get_channel", json!(["channel_id"])),
        ("get_user", json!(["user_id"])),
        ("get_member", json!(["guild_id", "user_id"])),
        ("list_roles", json!(["guild_id"])),
        ("list_emojis", json!(["guild_id"])),
        ("can_view_channel", json!(["channel_id", "user_ids"])),
    ] {
        let found: Vec<_> = definitions
            .iter()
            .filter(|definition| definition["name"] == name)
            .collect();
        assert_eq!(found.len(), 1, "{name} has exactly one definition");
        assert_eq!(found[0]["inputSchema"]["type"], "object");
        assert_eq!(found[0]["inputSchema"]["required"], required);
        assert!(
            server.module_tools.find(name).is_some(),
            "{name} is registered"
        );
        assert!(resident_request_allowed(
            &server.module_tools,
            &request(name, json!({}))
        ));
        assert!(!resident_request_allowed(
            &ToolRegistry::default(),
            &request(name, json!({}))
        ));
        let error = server
            .clone()
            .with_module_tools(vec![fake(name, false)])
            .err()
            .unwrap();
        assert_eq!(error.name.to_string(), name);
        assert!(matches!(error.kind, RegistrationErrorKind::Duplicate));
    }
    assert!(server.module_tools.find("extension").is_some());
    for name in ["send_dm", "get_presence", "approve_access"] {
        assert!(!resident_request_allowed(
            &server.module_tools,
            &request(name, json!({}))
        ));
    }
    assert!(!resident_request_allowed(
        &server.module_tools,
        &json!({"method":"tools/list"})
    ));
}

#[tokio::test]
async fn discord_introspection_resident_call_uses_registered_owner_without_discovery_access() {
    let (ctx, requests) = crate::discord::introspection_wire::tests::fixture(vec![(
        "200 OK",
        json!({"id":"91","username":"observed","discriminator":"0","bot":false}),
    )])
    .await;
    let (_dir, server) = server_with_http(HarnessConnection::claude(), ctx.http).await;
    let (client, connection) = UnixStream::pair().unwrap();
    let task = tokio::spawn(serve_resident_connection(
        Arc::new(server),
        connection,
        CancellationToken::new(),
    ));
    let mut reader = BufReader::new(client);
    for (request, expected) in [
        (
            request("get_user", json!({"user_id":"bad"})),
            json!({"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"invalid user_id: not a valid u64"}}),
        ),
        (
            request("get_user", json!({"user_id":"80"})),
            json!({"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"{\"bot\":false,\"discriminator\":null,\"id\":\"91\",\"name\":\"observed\"}"}]}}),
        ),
    ] {
        reader
            .get_mut()
            .write_all(format!("{request}\n").as_bytes())
            .await
            .unwrap();
        let mut line = String::new();
        reader.read_line(&mut line).await.unwrap();
        assert_eq!(serde_json::from_str::<Value>(&line).unwrap(), expected);
    }
    reader
        .get_mut()
        .write_all(b"{\"id\":2,\"method\":\"tools/list\"}\n")
        .await
        .unwrap();
    let mut line = String::new();
    reader.read_line(&mut line).await.unwrap();
    let denied: Value = serde_json::from_str(&line).unwrap();
    assert_eq!(denied["error"]["code"], -32601);
    assert!(denied.get("result").is_none());
    drop(reader);
    task.await.unwrap().unwrap();
    assert_eq!(requests.await.unwrap(), ["GET /api/v10/users/80 HTTP/1.1"]);
}

#[tokio::test]
async fn discord_query_registration_preserves_discovery_and_resident_authority() {
    let (_dir, server) = server(HarnessConnection::claude()).await;
    let server = server
        .with_module_tools(vec![fake("extension", false)])
        .unwrap();
    let response = handle_request(&server, json!({"id":1,"method":"tools/list"}))
        .await
        .unwrap();
    let definitions = response["result"]["tools"].as_array().unwrap();
    for (name, required) in [
        ("fetch_messages", json!(["channel_id"])),
        ("fetch_new_since", json!(["channel_id", "after_message_id"])),
        ("fetch_pins", json!(["channel_id"])),
        ("download_attachment", json!(["channel_id", "message_id"])),
        ("get_message", json!(["channel_id", "message_id"])),
        (
            "get_reactions",
            json!(["channel_id", "message_id", "emoji"]),
        ),
        ("search_messages", json!(["guild_id"])),
    ] {
        let found: Vec<_> = definitions
            .iter()
            .filter(|definition| definition["name"] == name)
            .collect();
        assert_eq!(found.len(), 1, "{name} has exactly one definition");
        assert_eq!(found[0]["inputSchema"]["type"], "object");
        assert_eq!(found[0]["inputSchema"]["required"], required);
        assert!(
            server.module_tools.find(name).is_some(),
            "{name} is registered"
        );
        assert!(resident_request_allowed(
            &server.module_tools,
            &request(name, json!({}))
        ));
        assert!(!resident_request_allowed(
            &ToolRegistry::default(),
            &request(name, json!({}))
        ));
        let error = server
            .clone()
            .with_module_tools(vec![fake(name, false)])
            .err()
            .unwrap();
        assert_eq!(error.name.to_string(), name);
        assert!(matches!(error.kind, RegistrationErrorKind::Duplicate));
    }
    assert!(server.module_tools.find("extension").is_some());
    for name in ["send_dm", "get_presence", "approve_access"] {
        assert!(!resident_request_allowed(
            &server.module_tools,
            &request(name, json!({}))
        ));
    }
    assert!(!resident_request_allowed(
        &server.module_tools,
        &json!({"method":"tools/list"})
    ));
}

#[tokio::test]
async fn discord_management_registration_preserves_discovery_and_resident_authority() {
    let (_dir, server) = server(HarnessConnection::claude()).await;
    let server = server
        .with_module_tools(vec![fake("extension", false)])
        .unwrap();
    let response = handle_request(&server, json!({"id":1,"method":"tools/list"}))
        .await
        .unwrap();
    let definitions = response["result"]["tools"].as_array().unwrap();
    for (name, required) in [
        ("pin_message", json!(["channel_id", "message_id"])),
        ("unpin_message", json!(["channel_id", "message_id"])),
        ("delete_message", json!(["channel_id", "message_id"])),
        ("create_thread", json!(["channel_id", "name"])),
    ] {
        let found: Vec<_> = definitions
            .iter()
            .filter(|definition| definition["name"] == name)
            .collect();
        assert_eq!(found.len(), 1, "{name} has exactly one definition");
        assert_eq!(found[0]["inputSchema"]["type"], "object");
        assert_eq!(found[0]["inputSchema"]["required"], required);
        assert!(
            server.module_tools.find(name).is_some(),
            "{name} is registered"
        );
        assert!(resident_request_allowed(
            &server.module_tools,
            &request(name, json!({}))
        ));
        assert!(!resident_request_allowed(
            &ToolRegistry::default(),
            &request(name, json!({}))
        ));
        let error = server
            .clone()
            .with_module_tools(vec![fake(name, false)])
            .err()
            .unwrap();
        assert_eq!(error.name.to_string(), name);
        assert!(matches!(error.kind, RegistrationErrorKind::Duplicate));
    }
    assert!(server.module_tools.find("extension").is_some());
    for name in ["send_dm", "get_presence", "approve_access"] {
        assert!(!resident_request_allowed(
            &server.module_tools,
            &request(name, json!({}))
        ));
    }
    assert!(!resident_request_allowed(
        &server.module_tools,
        &json!({"method":"tools/list"})
    ));
}

#[tokio::test]
async fn a_panicking_tool_returns_an_error_and_the_stdio_loop_serves_the_next_call() {
    let (writer, reader) = tokio::io::duplex(64 * 1024);
    let harness = HarnessConnection::claude_with_output(ProtocolOutput::new(writer));
    let (_dir, server) = server(harness).await;
    let panicking = RegisteredTool::new(
        ToolDefinition::new(
            const { ToolName::fixed("panicking") },
            "Test tool",
            json!({"type":"object"}),
        ),
        Arc::new(PanickingTool),
    );
    let server = server
        .with_module_tools(vec![fake("extension", false), panicking])
        .unwrap();
    let mut input = String::new();
    for (id, name, message) in [
        (1, "extension", "before"),
        (2, "panicking", "during"),
        (3, "extension", "after"),
    ] {
        let mut call = request(name, json!({"message": message}));
        call["id"] = json!(id);
        input.push_str(&format!("{call}\n"));
    }
    let (_events, receiver) = mpsc::channel(1);

    let end = tokio::time::timeout(
        Duration::from_secs(5),
        run_with_input(
            Arc::new(server),
            receiver,
            CancellationToken::new(),
            StdioExitPolicy::ShutdownProcess,
            input.as_bytes(),
        ),
    )
    .await
    .expect("the loop reads to the end of its input");
    assert_eq!(end, StdioEnd::ClientClosed);

    let mut lines = BufReader::new(reader).lines();
    let mut responses = Vec::new();
    for _ in 0..3 {
        let line = lines.next_line().await.unwrap().unwrap();
        responses.push(serde_json::from_str::<Value>(&line).unwrap());
    }
    assert_eq!(
        responses[0],
        json!({"jsonrpc":"2.0", "id":1, "result":{"content":[{"type":"text","text":"{\"echo\":\"before\"}"}]}})
    );
    assert_eq!(responses[1]["id"], json!(2));
    assert_eq!(responses[1]["error"]["code"], json!(-32000));
    let message = responses[1]["error"]["message"].as_str().unwrap();
    assert!(!message.contains("tool panic sentinel"), "{message}");
    assert_eq!(
        responses[2],
        json!({"jsonrpc":"2.0", "id":3, "result":{"content":[{"type":"text","text":"{\"echo\":\"after\"}"}]}})
    );
}

/// Holds its thread without yielding, as a looping bug does.
struct LoopingTool<F>(F);
impl<F: Fn() + Send + Sync + 'static> McpTool for LoopingTool<F> {
    fn call<'a>(&'a self, _: &'a Value) -> BoxFuture<'a, Result<Value, ToolCallError>> {
        Box::pin(async move {
            (self.0)();
            Ok(json!({}))
        })
    }
}

/// The tools of a plugin that has only `handler`, loaded as startup loads it.
async fn plugin_tools(
    name: &str,
    handler: impl McpTool + 'static,
    call: Duration,
) -> Vec<RegisteredTool> {
    let limits = Limits {
        call,
        ..Limits::DEFAULT
    };
    let plugin = serving("test", vec![tool(name, handler)]);
    contain::load(plugin, no_inbox(), no_environment, limits)
        .await
        .unwrap()
        .unwrap()
        .tools
}

#[test]
fn a_plugin_tool_that_never_returns_leaves_the_next_reply_working() {
    scenario(|| async {
        let (writer, reader) = tokio::io::duplex(64 * 1024);
        let harness = HarnessConnection::claude_with_output(ProtocolOutput::new(writer));
        let (http, _requests, discord) = fake_discord_http().await;
        let (_dir, server) = server_with_http(harness, http).await;
        std::fs::write(
            server.state_dir().join("config.toml"),
            "[[channels]]\nid = \"42\"\nrequire_mention = false\n[delivery]\nevidence_markers_enabled = false\n",
        )
        .unwrap();
        assert!(
            crate::config::reload_config(server.state_dir())
                .await
                .1
                .is_none()
        );
        let (_release, spin) = looping();
        let tools = plugin_tools("stuck", LoopingTool(spin), Duration::from_millis(500)).await;
        let server = server.with_module_tools(tools).unwrap();
        let mut input = String::new();
        for (id, name, arguments) in [
            (1, "stuck", json!({})),
            (2, "reply", json!({"channel_id": "42", "content": "hello"})),
        ] {
            let mut call = request(name, arguments);
            call["id"] = json!(id);
            input.push_str(&format!("{call}\n"));
        }
        let (_events, receiver) = mpsc::channel(1);

        let end = tokio::time::timeout(
            Duration::from_secs(10),
            run_with_input(
                Arc::new(server),
                receiver,
                CancellationToken::new(),
                StdioExitPolicy::ShutdownProcess,
                input.as_bytes(),
            ),
        )
        .await
        .expect("the stuck call does not hold the loop");
        assert_eq!(end, StdioEnd::ClientClosed);

        let mut lines = BufReader::new(reader).lines();
        let mut responses = Vec::new();
        for _ in 0..2 {
            let line = lines.next_line().await.unwrap().unwrap();
            responses.push(serde_json::from_str::<Value>(&line).unwrap());
        }
        let message = responses[0]["error"]["message"].as_str().unwrap();
        assert!(message.contains("outcome unknown"), "{message}");
        assert_eq!(
            result_value(&responses[1])["message_ids"],
            json!(["9001"]),
            "{}",
            responses[1]
        );
        discord.abort();
    });
}

#[tokio::test]
async fn a_panic_in_a_plugin_tool_returns_an_error_and_its_thread_serves_the_next_call() {
    let (_dir, server) = server(HarnessConnection::claude()).await;
    let tools = plugin_tools("crashing", PanickingTool, Duration::from_secs(5)).await;
    let server = server.with_module_tools(tools).unwrap();
    let failed = handle_request(&server, request("crashing", json!({})))
        .await
        .unwrap();
    assert_eq!(failed["error"]["code"], json!(-32000));
    let message = failed["error"]["message"].as_str().unwrap();
    assert!(message.contains("internal panic"), "{message}");
    assert!(!message.contains("tool panic sentinel"), "{message}");
    let served = handle_request(&server, request("crashing", json!({"absent": "no"})))
        .await
        .unwrap();
    assert_eq!(result_value(&served), json!({"absent": "no"}));
}

/// Answers after a delay, as a tool waiting on a slow or silent service does.
struct SlowTool(Duration);
impl McpTool for SlowTool {
    fn call<'a>(&'a self, _: &'a Value) -> BoxFuture<'a, Result<Value, ToolCallError>> {
        Box::pin(async move {
            tokio::time::sleep(self.0).await;
            Ok(json!({"slept": true}))
        })
    }
}

/// Runs `slow` then `extension` through the stdio loop and returns how it ended
/// and what it wrote. Stdin closes unless `stop_after` says to stop instead.
async fn stop_during_a_call(
    delay: Duration,
    stop_after: Option<Duration>,
) -> (StdioEnd, Vec<Value>) {
    stop_with_waiting(delay, stop_after, &[2]).await
}

/// A server with a `slow` tool and a quick one called `extension`.
async fn slow_server(
    delay: Duration,
    writer: tokio::io::DuplexStream,
) -> (tempfile::TempDir, DioneServer) {
    let harness = HarnessConnection::claude_with_output(ProtocolOutput::new(writer));
    let (dir, server) = server(harness).await;
    let slow = RegisteredTool::new(
        ToolDefinition::new(
            const { ToolName::fixed("slow") },
            "Test tool",
            json!({"type":"object"}),
        ),
        Arc::new(SlowTool(delay)),
    );
    let server = server
        .with_module_tools(vec![fake("extension", false), slow])
        .unwrap();
    (dir, server)
}

/// A client that has sent `slow` and an `extension` request for each id in
/// `waiting`, and the stdin they arrive on.
async fn client_with_waiting(
    waiting: &[u64],
) -> (tokio::io::DuplexStream, tokio::io::DuplexStream) {
    let (mut client, stdin) = tokio::io::duplex(64 * 1024);
    let behind = waiting.iter().map(|id| (*id, "extension"));
    for (id, name) in std::iter::once((1, "slow")).chain(behind) {
        let mut call = request(name, json!({"message": "next"}));
        call["id"] = json!(id);
        client
            .write_all(format!("{call}\n").as_bytes())
            .await
            .unwrap();
    }
    (client, stdin)
}

/// [`stop_during_a_call`] with an `extension` request for each id in `waiting`
/// behind the slow one.
async fn stop_with_waiting(
    delay: Duration,
    stop_after: Option<Duration>,
    waiting: &[u64],
) -> (StdioEnd, Vec<Value>) {
    let (writer, reader) = tokio::io::duplex(64 * 1024);
    let (_dir, server) = slow_server(delay, writer).await;
    let (client, stdin) = client_with_waiting(waiting).await;
    let cancel = CancellationToken::new();
    let client = match stop_after {
        Some(after) => {
            let cancel = cancel.clone();
            tokio::spawn(async move {
                tokio::time::sleep(after).await;
                cancel.cancel();
            });
            Some(client)
        }
        None => {
            drop(client);
            None
        }
    };
    let (_events, receiver) = mpsc::channel(1);
    let end = tokio::time::timeout(
        Duration::from_secs(60),
        run_with_input(
            Arc::new(server),
            receiver,
            cancel,
            StdioExitPolicy::ShutdownProcess,
            BufReader::new(stdin),
        ),
    )
    .await
    .expect("a hung call must not keep the loop running");
    drop(client);

    let mut lines = BufReader::new(reader).lines();
    let mut responses = Vec::new();
    // A task left running may still hold the output, so don't wait for its end.
    while let Ok(line) = tokio::time::timeout(Duration::from_secs(1), lines.next_line()).await {
        let Some(line) = line.unwrap() else { break };
        responses.push(serde_json::from_str::<Value>(&line).unwrap());
    }
    (end, responses)
}

#[test_case::test_case(None, StdioEnd::ClientClosed; "client closes stdin")]
#[test_case::test_case(Some(Duration::from_secs(1)), StdioEnd::Stopped; "told to stop")]
#[tokio::test(start_paused = true)]
async fn a_hung_call_is_cut_off_with_an_unknown_outcome(
    stop_after: Option<Duration>,
    expected: StdioEnd,
) {
    let (end, responses) = stop_during_a_call(Duration::from_secs(3600), stop_after).await;
    assert_eq!(end, expected);
    assert_eq!(responses.len(), 2, "{responses:?}");
    assert_eq!(responses[0]["id"], json!(1));
    let message = responses[0]["error"]["message"].as_str().unwrap();
    assert!(message.contains("unknown"), "{message}");
    assert_eq!(responses[1]["id"], json!(2));
    let message = responses[1]["error"]["message"].as_str().unwrap();
    assert!(message.contains("not run"), "{message}");
}

/// A call that finishes soon never has a request refused behind it, however
/// many are waiting.
#[tokio::test(start_paused = true)]
async fn a_burst_past_the_read_ahead_limit_is_all_served_in_order() {
    let extra: Vec<u64> = (2..102).collect();
    let (end, responses) = stop_with_waiting(Duration::from_secs(1), None, &extra).await;
    assert_eq!(end, StdioEnd::ClientClosed);
    let ids: Vec<u64> = responses
        .iter()
        .map(|response| response["id"].as_u64().unwrap())
        .collect();
    assert_eq!(ids, (1..102).collect::<Vec<_>>());
    assert!(responses.iter().all(|response| response["error"].is_null()));
}

/// The loop holds 64 lines behind a call. One fewer, exactly that many and one
/// more must all see the end of stdin and answer every request once.
#[test_case::test_case(63, 0; "below the read ahead limit")]
#[test_case::test_case(64, 0; "at the limit")]
#[test_case::test_case(65, 1; "past the limit")]
#[tokio::test(start_paused = true)]
async fn a_hung_call_with_a_full_read_ahead_still_sees_stdin_close(waiting: u64, busy: usize) {
    let extra: Vec<u64> = (2..2 + waiting).collect();
    let (end, responses) = stop_with_waiting(Duration::from_secs(3600), None, &extra).await;
    assert_eq!(end, StdioEnd::ClientClosed);
    let message = |response: &Value| response["error"]["message"].as_str().unwrap().to_owned();
    let mut ids: Vec<u64> = responses
        .iter()
        .map(|response| response["id"].as_u64().unwrap())
        .collect();
    ids.sort_unstable();
    assert_eq!(ids, (1..2 + waiting).collect::<Vec<_>>());
    let refused = responses
        .iter()
        .filter(|response| message(response).contains("too many requests"))
        .count();
    assert_eq!(refused, busy, "{responses:?}");
    let cut_off = responses
        .iter()
        .find(|response| response["id"] == json!(1))
        .unwrap();
    assert!(message(cut_off).contains("unknown"), "{cut_off}");
}

/// The refusal of the 65th waiting request finds the output broken. Stdin stays
/// open and the call never returns, so nothing else ends the loop.
#[tokio::test(start_paused = true)]
async fn an_output_that_breaks_during_a_hung_call_stops_the_process() {
    let (writer, reader) = tokio::io::duplex(64 * 1024);
    drop(reader);
    let (_dir, server) = slow_server(Duration::from_secs(3600), writer).await;
    let waiting: Vec<u64> = (2..67).collect();
    let (client, stdin) = client_with_waiting(&waiting).await;
    let (_events, receiver) = mpsc::channel(1);
    let cancel = CancellationToken::new();
    let end = tokio::time::timeout(
        // 5 seconds until the refusal, 5 more for the call, and some room.
        Duration::from_secs(15),
        run_with_input(
            Arc::new(server),
            receiver,
            cancel.clone(),
            StdioExitPolicy::ShutdownProcess,
            BufReader::new(stdin),
        ),
    )
    .await
    .expect("a broken output must end a hung call");
    assert_eq!(end, StdioEnd::Stopped);
    assert!(cancel.is_cancelled());
    drop(client);
}

#[tokio::test(start_paused = true)]
async fn calls_that_finish_in_time_are_answered_after_stdin_closes() {
    let (end, responses) = stop_during_a_call(Duration::from_secs(1), None).await;
    assert_eq!(end, StdioEnd::ClientClosed);
    let ids: Vec<&Value> = responses.iter().map(|response| &response["id"]).collect();
    assert_eq!(ids, [&json!(1), &json!(2)]);
    assert!(responses.iter().all(|response| response["error"].is_null()));
}
