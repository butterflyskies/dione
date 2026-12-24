//! Slack Socket Mode reaches Claude Code through the durable inbox, and the
//! model replies through the registered tool.
use super::*;
use crate::{
    harness::claude_inbox::ClaudeInbox,
    slack::{
        SlackBridge,
        runtime::run_socket_mode,
        test_support::{FakeSlack, accept, direct, envelope, fixed_policy, hello, next_ack},
    },
};
use futures_util::SinkExt;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio_util::sync::CancellationToken;

#[tokio::test]
async fn slack_dm_reaches_claude_after_initialized_and_a_retry_writes_nothing() {
    let slack = FakeSlack::start().await;
    let ws = slack.socket_listener().await;
    let directory = tempfile::TempDir::new().unwrap();
    let path = Utf8PathBuf::from_path_buf(directory.path().to_owned()).unwrap();
    let inbox = ClaudeInbox::open(&path).await.unwrap();
    let (writer, reader) = tokio::io::duplex(64 * 1024);
    let output = ProtocolOutput::new(writer);
    let harness =
        HarnessConnection::claude_with_inbox_and_output(Some(inbox.link()), output.clone());
    let bridge = Arc::new(
        SlackBridge::connect(
            slack.api(),
            fixed_policy(),
            &path,
            crate::delivery::Inbox::new(inbox.admission()),
            crate::slack::test_support::access_queue(&path),
        )
        .await
        .unwrap(),
    );
    let process_shutdown = CancellationToken::new();
    let running = inbox.start(output, process_shutdown.clone());
    let (_server_dir, assembled) = server(harness).await;
    let gate = assembled.no_rly().clone();
    let assembled = assembled
        .without_discord_tools()
        .with_module_tools(crate::slack::mcp_tools(Some(bridge.clone()), gate, &path).unwrap())
        .unwrap();

    let cancel = CancellationToken::new();
    let socket_mode = tokio::spawn(run_socket_mode(bridge.clone(), cancel.clone()));
    let mut socket = accept(&ws).await;
    socket.send(hello()).await.unwrap();
    socket
        .send(envelope("dm", direct("UALLOWED")))
        .await
        .unwrap();
    assert_eq!(next_ack(&mut socket).await, "dm");

    // Slack has its acknowledgement, and Claude Code has not initialized yet.
    let mut lines = BufReader::new(reader).lines();
    let early = tokio::time::timeout(Duration::from_millis(300), lines.next_line()).await;
    assert!(early.is_err(), "frame before initialized: {early:?}");

    handle_request(&assembled, json!({"method":"notifications/initialized"})).await;
    let line = tokio::time::timeout(Duration::from_secs(15), lines.next_line())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let frame: Value = serde_json::from_str(&line).unwrap();
    assert_eq!(frame["method"], "notifications/claude/channel");
    let event = &frame["params"];
    assert_eq!(event["content"], "hi there");
    let meta = event["meta"].as_object().unwrap();
    assert!(meta.values().all(Value::is_string), "{meta:?}");
    assert_eq!(meta["provider"], "slack");
    assert_eq!(meta["user_id"], "UALLOWED");
    assert_eq!(meta["surface"], "direct_message");
    assert_eq!(meta["is_admin"], "false");
    assert!(!meta.contains_key("delivery_token"), "{meta:?}");

    // Slack redelivers the same message under a new envelope.
    socket
        .send(envelope("retry", direct("UALLOWED")))
        .await
        .unwrap();
    assert_eq!(next_ack(&mut socket).await, "retry");
    let repeat = tokio::time::timeout(Duration::from_millis(300), lines.next_line()).await;
    assert!(repeat.is_err(), "duplicate reached Claude: {repeat:?}");

    let reply = handle_request(
        &assembled,
        request(
            "slack_reply",
            json!({"reply_handle": meta["reply_handle"], "text": "hello back"}),
        ),
    )
    .await
    .unwrap();
    assert_ne!(reply["result"]["isError"], true, "{reply}");
    assert_eq!(
        slack.posts(),
        [(
            "Bearer xoxb-test".to_owned(),
            json!({"channel": "D1", "thread_ts": "1700000001.000200", "text": "hello back"})
        )]
    );

    cancel.cancel();
    socket_mode.await.unwrap().unwrap();
    assembled
        .harness
        .protocol()
        .stdio_disconnected()
        .await
        .unwrap();
    running.shutdown().await.unwrap();
    assert!(!process_shutdown.is_cancelled());
}

#[tokio::test]
async fn tool_results_say_when_live_delivery_is_down() {
    let directory = tempfile::TempDir::new().unwrap();
    let path = Utf8PathBuf::from_path_buf(directory.path().to_owned()).unwrap();
    let inbox = ClaudeInbox::open(&path).await.unwrap();
    let live = inbox.live_delivery();
    let (writer, _reader) = tokio::io::duplex(1024);
    let harness = HarnessConnection::claude_with_inbox_and_output(
        Some(inbox.link()),
        ProtocolOutput::new(writer),
    )
    .with_live_delivery(live.clone());
    let (_server_dir, assembled) = server(harness).await;
    let version = async || {
        let response = handle_request(
            &assembled,
            json!({"id": 1, "method": "tools/call", "params": {"name": "get_version", "arguments": {}}}),
        )
        .await
        .unwrap();
        let content = response["result"]["content"].as_array().unwrap().clone();
        let result: Value = serde_json::from_str(content[0]["text"].as_str().unwrap()).unwrap();
        (result["live_delivery"].clone(), content)
    };

    live.running();
    let (status, content) = version().await;
    assert_eq!(status, json!({ "state": "running" }));
    assert_eq!(content.len(), 1);

    live.failed(&std::io::Error::other("disk full"));
    let (status, content) = version().await;
    assert_eq!(status["state"], "retrying");
    assert_eq!(status["reason"], "disk full");
    assert_eq!(content.len(), 2);
    let notice = content[1]["text"].as_str().unwrap();
    assert!(notice.contains("live delivery is down"), "{notice}");

    live.running();
    assert_eq!(version().await.1.len(), 1);
}
