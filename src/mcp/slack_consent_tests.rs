//! `slack_reply` runs the configured contradictionary and pre-send hooks
//! before Slack sees anything: held or halted replies post nothing, and a
//! passing or released reply posts once.
use super::*;
use crate::{
    codex::{CodexEventQueue, CodexThreadId, LegacyDiscordScope},
    delivery::Inbox,
    pre_send::{
        AuditTrail, ConstructFeedback, HookContext, HookDecision, HookName, HookOutput,
        PipelineMode, PreSendHook, PreSendPipeline,
    },
    slack::{
        SlackBridge,
        runtime::run_socket_mode,
        test_support::{FakeSlack, accept, envelope, fixed_policy, hello, mention, next_ack},
    },
};
use futures_util::SinkExt;
use tokio_util::sync::CancellationToken;

const CONFIG: &str = "[contradictionary]\nenabled = true\n\
    [[contradictionary.entries]]\npattern = \"degraded\"\naction = \"block\"\n\
    [[contradictionary.entries]]\npattern = \"utilize\"\naction = \"auto\"\nreplace = \"use\"\n\
    [[contradictionary.entries]]\npattern = \"shipped\"\naction = \"log\"\n";

/// A server whose Slack tools reply in the thread of one admitted mention.
struct Thread {
    slack: FakeSlack,
    server: DioneServer,
    reply_handle: Value,
    server_dir: tempfile::TempDir,
    state: tempfile::TempDir,
    _configuration: crate::config::ConfigCacheGuard,
}

async fn thread() -> Thread {
    let _configuration = crate::config::config_cache_guard_async().await;
    let slack = FakeSlack::start().await;
    let ws = slack.socket_listener().await;
    let state = tempfile::TempDir::new().unwrap();
    let path = Utf8PathBuf::from_path_buf(state.path().to_owned()).unwrap();
    std::fs::write(path.join("config.toml"), CONFIG).unwrap();
    assert!(crate::config::reload_config(&path).await.1.is_none());
    let queue = CodexEventQueue::open(
        &path,
        LegacyDiscordScope::new(ModuleInstanceId::new(
            ProviderId::new("discord").unwrap(),
            ModuleSlotId::new("primary").unwrap(),
        )),
    )
    .await
    .unwrap();
    let resident = queue.register_live_consumer().await.unwrap();
    let codex_thread = CodexThreadId::parse("resident").unwrap();
    resident
        .bind_live_thread(Some(codex_thread.clone()))
        .await
        .unwrap();
    let bridge = Arc::new(
        SlackBridge::connect(
            slack.api(),
            fixed_policy(),
            &path,
            Inbox::new(queue.clone()),
            crate::slack::test_support::access_queue(&path),
        )
        .await
        .unwrap(),
    );
    let cancel = CancellationToken::new();
    let socket_mode = tokio::spawn(run_socket_mode(bridge.clone(), cancel.clone()));
    let mut socket = accept(&ws).await;
    socket.send(hello()).await.unwrap();
    socket
        .send(envelope("mention", mention("UALLOWED")))
        .await
        .unwrap();
    assert_eq!(next_ack(&mut socket).await, "mention");
    let leased = resident
        .next_event(&codex_thread, Duration::ZERO, Duration::from_secs(30))
        .await
        .unwrap()
        .unwrap();
    let reply_handle = leased.event["params"]["meta"]["reply_handle"].clone();
    cancel.cancel();
    socket_mode.await.unwrap().unwrap();

    let (server_dir, server) = server(HarnessConnection::claude()).await;
    let gate = server.no_rly().clone();
    let server = server
        .without_discord_tools()
        .with_slack(Some(bridge.clone()))
        .with_module_tools(crate::slack::mcp_tools(Some(bridge), gate, &path).unwrap())
        .unwrap();
    Thread {
        slack,
        server,
        reply_handle,
        server_dir,
        state,
        _configuration,
    }
}

impl Thread {
    async fn call(&self, name: &str, arguments: Value) -> Value {
        let response = handle_request(&self.server, request(name, arguments))
            .await
            .unwrap();
        result_value(&response)
    }

    async fn reply(&self, text: &str) -> Value {
        self.call(
            "slack_reply",
            json!({"reply_handle": self.reply_handle, "text": text}),
        )
        .await
    }

    fn posted_texts(&self) -> Vec<Value> {
        self.slack
            .posts()
            .into_iter()
            .map(|(_, body)| body["text"].clone())
            .collect()
    }
}

#[tokio::test]
async fn a_held_slack_reply_posts_nothing_until_no_rly_releases_it_once() {
    let thread = thread().await;

    let held = thread.reply("the service is degraded").await;
    assert!(
        held["error"]
            .as_str()
            .unwrap()
            .contains("held by contradictionary"),
        "{held}"
    );
    assert!(
        thread.slack.posts().is_empty(),
        "a held reply must not post"
    );

    let handle = held["held"]["handle"].clone();
    let released = thread.call("no_rly", json!({"handle": handle})).await;
    assert_eq!(released["ok"], true, "{released}");
    assert_eq!(released["channel_id"], "C1");
    assert_eq!(released["thread_ts"], "1700000000.000100");
    assert_eq!(
        thread.slack.posts(),
        [(
            "Bearer xoxb-test".to_owned(),
            json!({"channel": "C1", "thread_ts": "1700000000.000100", "text": "the service is degraded"})
        )]
    );

    let replay = thread.call("no_rly", json!({"handle": handle})).await;
    assert!(replay["error"].is_string(), "{replay}");
    assert_eq!(thread.slack.posts().len(), 1, "a handle releases once");
}

#[tokio::test]
async fn a_slack_reply_with_a_literal_backslash_n_is_refused_not_held() {
    let thread = thread().await;
    let refused = handle_request(
        &thread.server,
        request(
            "slack_reply",
            json!({"reply_handle": thread.reply_handle, "text": r"the service is degraded\nstill"}),
        ),
    )
    .await
    .unwrap();
    assert!(
        refused["error"]["message"]
            .as_str()
            .is_some_and(|error| error.contains("outside code, so nothing was sent")),
        "{refused}"
    );
    assert!(thread.slack.posts().is_empty());
}

#[tokio::test]
async fn a_rephrased_slack_reply_is_rechecked_and_posts_only_the_clean_replacement() {
    let thread = thread().await;
    let held = thread.reply("the service is degraded").await;
    let handle = held["held"]["handle"].clone();

    let rebounced = thread
        .call(
            "rephrase",
            json!({"handle": handle, "content": "still degraded"}),
        )
        .await;
    let chained = rebounced["held"]["handle"].clone();
    assert!(chained.is_string(), "{rebounced}");
    assert!(thread.slack.posts().is_empty(), "a re-bounce must not post");

    let sent = thread
        .call(
            "rephrase",
            json!({"handle": chained, "content": "the service is recovering"}),
        )
        .await;
    assert_eq!(sent["ok"], true, "{sent}");
    assert_eq!(thread.posted_texts(), [json!("the service is recovering")]);
}

#[tokio::test]
async fn a_passing_slack_reply_posts_once_with_auto_rewrites_applied() {
    let thread = thread().await;

    let sent = thread.reply("we utilize the cache").await;
    assert_eq!(sent["channel_id"], "C1", "{sent}");
    assert_eq!(sent["auto_rewrites"], json!(["auto: utilize → use"]));
    assert_eq!(thread.posted_texts(), [json!("we use the cache")]);
}

struct HaltingHook;

impl PreSendHook for HaltingHook {
    fn name(&self) -> HookName {
        HookName::parse("halting").unwrap()
    }

    fn execute(&self, context: &HookContext) -> HookOutput {
        assert_eq!(context.metadata("platform"), Some("slack"));
        assert_eq!(context.metadata("slack_channel_id"), Some("C1"));
        assert_eq!(context.channel_id(), None);
        HookOutput::new(
            HookDecision::Halt {
                reason: "not on Slack".to_owned(),
            },
            ConstructFeedback::default(),
            AuditTrail::default(),
        )
    }
}

#[tokio::test]
async fn a_halting_pre_send_hook_keeps_the_slack_reply_from_posting() {
    let thread = thread().await;
    crate::pre_send::install_pipeline(Some(Arc::new(
        PreSendPipeline::new(vec![Box::new(HaltingHook)])
            .unwrap()
            .with_mode(PipelineMode::Enforce),
    )));

    let halted = thread.reply("a clean reply").await;
    crate::pre_send::install_pipeline(None);
    assert_eq!(
        halted,
        json!({"error": "not on Slack", "pre_send_feedback": []})
    );
    assert!(
        thread.slack.posts().is_empty(),
        "a halted reply must not post"
    );
}

/// `(action, override)` for each diary line in `dir`.
fn diary(dir: &tempfile::TempDir) -> Vec<(String, bool)> {
    std::fs::read_to_string(dir.path().join(crate::contradictionary::DIARY_FILE_NAME))
        .unwrap_or_default()
        .lines()
        .map(|line| {
            let record: Value = serde_json::from_str(line).unwrap();
            (
                record["action"].as_str().unwrap().to_owned(),
                record["override"].as_bool().unwrap(),
            )
        })
        .collect()
}

#[tokio::test]
async fn slack_sends_write_the_log_records_and_a_release_its_override() {
    let thread = thread().await;
    let sent = thread.reply("we shipped it").await;
    assert_eq!(sent["channel_id"], "C1", "{sent}");
    assert_eq!(diary(&thread.state), [("log".to_owned(), false)]);

    let held = thread.reply("degraded, but shipped").await;
    let released = thread
        .call("no_rly", json!({"handle": held["held"]["handle"]}))
        .await;
    assert_eq!(released["ok"], true, "{released}");
    let mut owed = diary(&thread.state);
    owed.extend(diary(&thread.server_dir));
    assert_eq!(
        owed,
        [
            ("log".to_owned(), false),
            ("block".to_owned(), false),
            ("block".to_owned(), true),
            ("log".to_owned(), false),
        ]
    );
    assert_eq!(thread.posted_texts().len(), 2);
}

#[tokio::test]
async fn no_rly_hooks_bypass_a_named_pre_send_hook_on_slack() {
    let thread = thread().await;
    let with_hooks = |text: &str, hooks: Value| json!({"reply_handle": thread.reply_handle, "text": text, "no_rly_hooks": hooks});
    let raw = |arguments: Value| async {
        handle_request(&thread.server, request("slack_reply", arguments))
            .await
            .unwrap()
    };
    let unregistered = raw(with_hooks("first", json!(["halting"]))).await;
    crate::pre_send::install_pipeline(Some(Arc::new(
        PreSendPipeline::new(vec![Box::new(HaltingHook)])
            .unwrap()
            .with_mode(PipelineMode::Enforce),
    )));
    let unknown = raw(with_hooks("second", json!(["other"]))).await;
    let bypassed = thread
        .call("slack_reply", with_hooks("third", json!(["halting"])))
        .await;
    crate::pre_send::install_pipeline(None);
    assert!(
        unregistered
            .to_string()
            .contains("no pre-send hooks are registered"),
        "{unregistered}"
    );
    assert!(unknown.to_string().contains("other"), "{unknown}");
    assert_eq!(bypassed["channel_id"], "C1", "{bypassed}");
    assert_eq!(thread.posted_texts(), [json!("third")]);
}

#[tokio::test]
async fn a_partly_posted_release_resumes_the_rest_and_never_reposts_a_chunk() {
    let thread = thread().await;
    let first = format!("degraded {}", "x".repeat(39_990));
    let second = "y".repeat(5_000);
    let held = thread.reply(&format!("{first}{second}")).await;
    let handle = held["held"]["handle"].clone();
    assert!(handle.is_string(), "{held}");

    thread.slack.script_posts([
        crate::slack::test_support::PostReply::Posts,
        crate::slack::test_support::PostReply::Rejected("msg_too_long"),
    ]);
    let partial = thread.call("no_rly", json!({"handle": handle})).await;
    assert_eq!(partial["handle_still_live"], handle, "{partial}");
    assert_eq!(partial["partially_delivered"], true, "{partial}");
    assert_eq!(
        partial["chunk_ts"],
        json!(["1700000099.000900"]),
        "{partial}"
    );
    let posted = thread.posted_texts();
    assert_eq!(posted.len(), 1);
    let first_chunk = posted[0].as_str().unwrap().to_owned();

    let released = thread.call("no_rly", json!({"handle": handle})).await;
    assert_eq!(released["ok"], true, "{released}");
    // Every chunk posted exactly once: the first by the partial release,
    // the rest by the resumed one, and together they are the held text.
    let posted = thread.posted_texts();
    assert!(posted.len() > 1, "{released}");
    let chunk_ts: Vec<Value> = (0..posted.len())
        .map(|index| json!(format!("1700000099.{:06}", 900 + index)))
        .collect();
    assert_eq!(released["chunk_ts"], json!(chunk_ts), "{released}");
    assert_eq!(posted[0], json!(first_chunk));
    let joined: String = posted.iter().map(|text| text.as_str().unwrap()).collect();
    assert_eq!(joined, format!("{first}{second}"));
    let replay = thread.call("no_rly", json!({"handle": handle})).await;
    assert!(replay["error"].is_string(), "{replay}");
    assert_eq!(thread.slack.posts().len(), posted.len());
}

/// Every diary line across the outbound and release state directories.
fn all_diary(thread: &Thread) -> Vec<(String, bool)> {
    let mut lines = diary(&thread.state);
    lines.extend(diary(&thread.server_dir));
    lines
}

/// A clean rewritten replacement that posts only partly owes its records
/// once, when the send that finishes it lands, as on Discord.
#[tokio::test]
async fn a_partly_posted_rephrase_records_its_diary_once_the_rest_lands() {
    let thread = thread().await;
    let held = thread.reply("the service is degraded").await;
    let handle = held["held"]["handle"].clone();
    assert!(handle.is_string(), "{held}");
    assert_eq!(all_diary(&thread), [("block".to_owned(), false)]);

    thread.slack.script_posts([
        crate::slack::test_support::PostReply::Posts,
        crate::slack::test_support::PostReply::Rejected("msg_too_long"),
    ]);
    let replacement = format!(
        "we utilize it and shipped {}{}",
        "x".repeat(39_980),
        "y".repeat(5_000)
    );
    let partial = thread
        .call(
            "rephrase",
            json!({"handle": handle, "content": replacement}),
        )
        .await;
    assert_eq!(partial["partially_delivered"], true, "{partial}");
    assert_eq!(
        all_diary(&thread),
        [("block".to_owned(), false)],
        "a partial send its hold resumes owes nothing yet"
    );

    let released = thread.call("no_rly", json!({"handle": handle})).await;
    assert_eq!(released["ok"], true, "{released}");
    assert_eq!(
        all_diary(&thread),
        [
            ("block".to_owned(), false),
            ("auto".to_owned(), false),
            ("log".to_owned(), false),
        ]
    );
}

#[tokio::test]
async fn a_partly_posted_direct_slack_reply_records_only_its_auto_rewrite() {
    let thread = thread().await;
    thread.slack.script_posts([
        crate::slack::test_support::PostReply::Posts,
        crate::slack::test_support::PostReply::Rejected("msg_too_long"),
    ]);
    let text = format!(
        "we utilize it and shipped {}{}",
        "x".repeat(39_980),
        "y".repeat(5_000)
    );
    let sent = thread.reply(&text).await;
    assert_eq!(sent["partially_delivered"], true, "{sent}");
    assert_eq!(thread.posted_texts().len(), 1);
    assert_eq!(all_diary(&thread), [("auto".to_owned(), false)]);
}
