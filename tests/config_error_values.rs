//! A config error names the place and the kind of mistake. It never shows a
//! config value, the bot token above all, to the agent or in the log (#1017).

use camino::Utf8PathBuf;
use dione::{
    config::{ConfigRuntime, NoLkgPolicy},
    config_watcher,
    discord::events::NotificationEvent,
    harness::HarnessConnection,
    mcp::server::{DioneServer, test_helpers},
    no_rly::consent::ConsentGate,
    queue::{AccessQueue, AccessRequest, AccessRequester},
    state::new_state,
    tracing_channel::TraceLevelController,
};
use serde_json::{Value, json};
use serenity::http::Http;
use std::{
    io,
    sync::{Arc, LazyLock, Mutex},
    time::Duration,
};
use tempfile::TempDir;
use tokio::{sync::mpsc, time::timeout};
use tokio_util::sync::CancellationToken;

/// Made up. All digits, so TOML also accepts it unquoted, as an integer.
const TOKEN: &str = "4815162342108151623";

/// Configs that hold the token in a mistake, each with the place and kind its
/// error must give. Between them, `toml`, `serde`, and Dione's own rules quote
/// what they refuse in every way they have.
fn broken_configs() -> [(String, &'static str); 9] {
    [
        (
            format!("token = {TOKEN}\n"),
            "line 1, column 9: invalid type",
        ),
        (
            format!("token = \"{TOKEN}\ntimezone = \"UTC\"\n"),
            "line 1, column 29: syntax error",
        ),
        (
            format!("[delivery]\ntext_chunk_limit = \"{TOKEN}\"\n"),
            "line 2, column 20: invalid type",
        ),
        (
            format!("[access]\ndm_policy = \"{TOKEN}\"\n"),
            "line 2, column 13: unknown variant",
        ),
        (
            format!("[slack]\n{TOKEN} = 1\n"),
            "line 2, column 1: unknown field",
        ),
        (
            format!("[slack]\nfree_response_channels = [\"C{TOKEN}\"]\n"),
            "line 1, column 1: invalid value",
        ),
        (
            format!(
                "[[bell_rings.channel_overrides]]\nchannel_id = \"x{TOKEN}\"\ntrigger = \"all\"\n"
            ),
            "line 2, column 14: invalid value",
        ),
        // The section of a plugin that is off holds the token in a mistake of
        // its own. It is skipped, so the error is the one after it.
        (
            format!(
                "[plugins]\noff = [\"periapsis\"]\n[periapsis]\nbody = {TOKEN}\n[slack]\n{TOKEN} = 1\n"
            ),
            "line 6, column 1: unknown field",
        ),
        // `[plugins]` is read before the rest.
        (
            format!("[plugins]\noff = \"{TOKEN}\"\n"),
            "line 2, column 7: invalid type",
        ),
    ]
}

/// Everything this process logs. A reload logs from the blocking pool, where a
/// subscriber set for the test's own thread would miss it.
static LOG: LazyLock<Log> = LazyLock::new(|| {
    let log = Log::default();
    let writer = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    tracing::subscriber::set_global_default(subscriber).expect("the only subscriber");
    log
});

#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl io::Write for Log {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn assert_value_free(surface: &str, shown: &str, expected: &str) {
    assert!(
        !shown.contains(TOKEN),
        "{surface} must not show the token: {shown}"
    );
    assert!(
        shown.contains(expected),
        "{surface} must say {expected:?}: {shown}"
    );
}

/// Checks the whole log. `logged` proves that the error did reach it.
fn assert_log_value_free(logged: &str) {
    let log = String::from_utf8(LOG.0.lock().unwrap().clone()).unwrap();
    assert!(log.contains(logged), "{logged:?} was not logged: {log}");
    assert!(!log.contains(TOKEN), "the log shows the token: {log}");
}

fn state_dir_with(config: &str) -> (TempDir, Utf8PathBuf) {
    LazyLock::force(&LOG);
    let dir = TempDir::new().unwrap();
    let state_dir = Utf8PathBuf::try_from(dir.path().to_path_buf()).unwrap();
    std::fs::write(state_dir.join("config.toml"), config).unwrap();
    (dir, state_dir)
}

async fn make_server(state_dir: &Utf8PathBuf) -> DioneServer {
    DioneServer::new(
        new_state(),
        Arc::new(tokio::sync::Mutex::new(AccessQueue::load(state_dir))),
        Arc::new(Http::new("fake-token-for-tests")),
        state_dir.clone(),
        TraceLevelController::noop(),
        HarnessConnection::claude(),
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

/// The whole response the agent receives.
async fn call_tool(server: &DioneServer, name: &str, arguments: Value) -> String {
    test_helpers::dispatch_request(
        server,
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": { "name": name, "arguments": arguments },
        }),
    )
    .await
    .expect("tools/call response")
    .to_string()
}

#[tokio::test]
async fn startup_errors_and_warnings_are_value_free() {
    for (config, expected) in broken_configs() {
        let (_dir, state_dir) = state_dir_with(&config);
        let runtime = ConfigRuntime::new(state_dir);

        let error = runtime
            .startup_load(NoLkgPolicy::FailStartup)
            .await
            .expect_err("a broken config with no backup must stop startup");
        let shown = format!("{error} {error:?}");
        assert_value_free("the startup error", &shown, expected);

        let (_, warning) = runtime
            .startup_load(NoLkgPolicy::RegenerateDefaults)
            .await
            .expect("startup must go on with the default config");
        assert_value_free("the startup warning", &warning.unwrap(), expected);
    }
}

#[tokio::test]
async fn tool_results_and_logs_are_value_free_without_a_backup() {
    for (config, expected) in broken_configs() {
        let (_dir, state_dir) = state_dir_with(&config);
        let request = AccessRequest {
            user_id: AccessRequester::Slack("UADA".parse().unwrap()),
            username: "Ada".to_owned(),
            message_preview: "hello?".to_owned(),
            timestamp: "2026-01-02T12:00:00Z".parse().unwrap(),
        };
        assert!(AccessQueue::load(&state_dir).enqueue(request, 50));
        let server = make_server(&state_dir).await;

        for (tool, arguments) in [
            ("reload_config", json!({})),
            ("add_channel", json!({ "id": "1" })),
            ("approve_access", json!({ "user_id": "UADA" })),
        ] {
            let result = call_tool(&server, tool, arguments).await;
            assert_value_free(tool, &result, expected);
        }
    }
    assert_log_value_free("no last-known-good to restore");
    assert_log_value_free("failed to persist access approval");
}

#[tokio::test]
async fn recovery_notes_and_logs_are_value_free() {
    let (_dir, state_dir) = state_dir_with("timezone = \"UTC\"\n");
    let server = make_server(&state_dir).await;
    let loaded = call_tool(&server, "reload_config", json!({})).await;
    assert!(loaded.contains(r#"\"ok\":true"#), "{loaded}");

    for (config, expected) in broken_configs() {
        std::fs::write(state_dir.join("config.toml"), config).unwrap();
        let note = call_tool(&server, "reload_config", json!({})).await;
        assert!(note.contains("quarantined"), "{note}");
        assert_value_free("the recovery note", &note, expected);
    }
    assert_log_value_free("canonical restored from last-known-good");
}

#[tokio::test]
async fn the_config_error_event_is_value_free() {
    let (config, expected) = &broken_configs()[1];
    let (_dir, state_dir) = state_dir_with(config);
    let (event_tx, mut events) = mpsc::channel(16);
    let cancel = CancellationToken::new();
    config_watcher::spawn(state_dir.clone(), event_tx, cancel.clone());

    // The watcher starts in the background and misses edits made before then.
    let event = timeout(Duration::from_secs(10), async {
        loop {
            std::fs::write(state_dir.join("config.toml"), config).unwrap();
            if let Ok(Some(event)) = timeout(Duration::from_millis(500), events.recv()).await {
                break event;
            }
        }
    })
    .await
    .expect("the watcher must report the broken config");
    cancel.cancel();

    assert!(matches!(event, NotificationEvent::ConfigError { .. }));
    let notification = test_helpers::make_notification(event).unwrap();
    assert_value_free("the event", &notification.to_string(), expected);
    assert_log_value_free("no last-known-good to restore");
}
