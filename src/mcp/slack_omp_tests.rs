//! Slack Socket Mode reaches a bound OMP session and replies through the registered tool.
use super::*;
use crate::{
    harness::omp_session::OmpSession,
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
async fn slack_dm_reaches_bound_omp_session_and_replies_in_thread() {
    let slack = FakeSlack::start().await;
    let ws = slack.socket_listener().await;
    let directory = tempfile::TempDir::new().unwrap();
    let path = Utf8PathBuf::from_path_buf(directory.path().to_owned()).unwrap();
    let session = OmpSession::open(&path).await.unwrap();
    let (writer, reader) = tokio::io::duplex(64 * 1024);
    let output = ProtocolOutput::new(writer);
    let harness =
        HarnessConnection::oh_my_pi_with_control_and_output(session.control(), output.clone());
    let bridge = Arc::new(
        SlackBridge::connect(
            slack.api(),
            fixed_policy(),
            &path,
            crate::delivery::Inbox::new(session.admission()),
            crate::slack::test_support::access_queue(&path),
        )
        .await
        .unwrap(),
    );
    let stop = CancellationToken::new();
    let running = session.start(output, stop.clone());
    let (_server_dir, assembled) = server(harness).await;
    let gate = assembled.no_rly().clone();
    let assembled = assembled
        .without_discord_tools()
        .with_module_tools(crate::slack::mcp_tools(Some(bridge.clone()), gate, &path).unwrap())
        .unwrap();
    let listed = handle_request(&assembled, json!({"id":1,"method":"tools/list"}))
        .await
        .unwrap();
    let names: Vec<_> = listed["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap().to_owned())
        .collect();
    assert!(names.contains(&"slack_reply".to_owned()), "{names:?}");
    assert!(names.contains(&"slack_read_thread".to_owned()), "{names:?}");
    assert!(!names.contains(&"reply".to_owned()), "{names:?}");

    handle_request(&assembled, json!({"method":"notifications/initialized"})).await;
    let binding = handle_request_from(
        &assembled,
        request(
            "resident_bind_session",
            json!({"session_id":"saved-slack-session"}),
        ),
        RequestOrigin::ResidentControl,
    )
    .await
    .unwrap();
    let binding = result_value(&binding);
    assert_eq!(binding["bound"], true);

    let cancel = CancellationToken::new();
    let socket_mode = tokio::spawn(run_socket_mode(bridge.clone(), cancel.clone()));
    let mut socket = accept(&ws).await;
    socket.send(hello()).await.unwrap();
    socket
        .send(envelope("stranger", direct("USTRANGER")))
        .await
        .unwrap();
    assert_eq!(next_ack(&mut socket).await, "stranger");
    socket
        .send(envelope("dm", direct("UALLOWED")))
        .await
        .unwrap();
    assert_eq!(next_ack(&mut socket).await, "dm");

    let mut reader = BufReader::new(reader);
    let mut line = String::new();
    tokio::time::timeout(Duration::from_secs(15), reader.read_line(&mut line))
        .await
        .unwrap()
        .unwrap();
    let frame: Value = serde_json::from_str(&line).unwrap();
    assert_eq!(frame["method"], "notifications/dione/event");
    let event = &frame["params"];
    assert_eq!(event["content"], "hi there");
    assert_eq!(event["meta"]["provider"], "slack");
    assert_eq!(event["meta"]["user_id"], "UALLOWED");
    assert_eq!(event["meta"]["surface"], "direct_message");
    assert_eq!(event["meta"]["mcp_session_id"], "saved-slack-session");

    let reply = handle_request(
        &assembled,
        request(
            "slack_reply",
            json!({"reply_handle": event["meta"]["reply_handle"], "text": "hello back"}),
        ),
    )
    .await
    .unwrap();
    assert_ne!(reply["result"]["isError"], true, "{reply}");
    assert_eq!(result_value(&reply)["message_ts"], "1700000099.000900");
    assert_eq!(
        slack.posts(),
        [(
            "Bearer xoxb-test".to_owned(),
            json!({"channel": "D1", "thread_ts": "1700000001.000200", "text": "hello back"})
        )]
    );
    let forged = handle_request(
        &assembled,
        request(
            "slack_reply",
            json!({"reply_handle": "slack-e30.AA", "text": "redirected"}),
        ),
    )
    .await
    .unwrap();
    assert!(
        forged.get("error").is_some() || forged["result"]["isError"] == true,
        "{forged}"
    );
    assert_eq!(slack.posts().len(), 1);

    let acknowledged = handle_request_from(
        &assembled,
        request(
            "resident_ack_event",
            json!({"binding_id": binding["binding_id"], "delivery_token": event["meta"]["delivery_token"]}),
        ),
        RequestOrigin::ResidentControl,
    )
    .await
    .unwrap();
    assert_eq!(result_value(&acknowledged)["acknowledged"], true);

    cancel.cancel();
    socket_mode.await.unwrap().unwrap();
    assembled
        .harness
        .protocol()
        .stdio_disconnected()
        .await
        .unwrap();
    running.shutdown().await.unwrap();
}
