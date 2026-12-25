//! Executable startup contracts with isolated state and no external credentials.
#![cfg(unix)]

use camino::Utf8PathBuf;
use dione::{attention::store::AttentionStore, codex::CodexEventQueue};
use serde_json::{Value, json};
use std::{
    fs::{self, File},
    io::ErrorKind,
    os::unix::{fs::PermissionsExt as _, net::UnixListener},
    process::{Command, Output, Stdio},
    thread,
    time::{Duration, Instant},
};
use tempfile::TempDir;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt};

struct CliFixture {
    root: TempDir,
    state: Utf8PathBuf,
}

impl CliFixture {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let state = Utf8PathBuf::from_path_buf(root.path().join("state")).unwrap();
        fs::create_dir_all(&state).unwrap();
        fs::create_dir_all(root.path().join("home")).unwrap();
        fs::write(
            state.join("config.toml"),
            "[access]\nadmin_only_mutations = false\n",
        )
        .unwrap();
        Self { root, state }
    }

    fn run(&self, arguments: &[&str], input: &[u8]) -> Output {
        self.run_with(&[], arguments, input)
    }

    fn run_with(&self, environment: &[(&str, &str)], arguments: &[&str], input: &[u8]) -> Output {
        let stdin = self.root.path().join("stdin");
        let stdout = self.root.path().join("stdout");
        let stderr = self.root.path().join("stderr");
        fs::write(&stdin, input).unwrap();
        let mut child = Command::new(env!("CARGO_BIN_EXE_dione"))
            .env_clear()
            .env("HOME", self.root.path().join("home"))
            .env("XDG_CONFIG_HOME", self.root.path().join("config"))
            .env("XDG_STATE_HOME", self.root.path().join("xdg-state"))
            .env("DIONE_STATE_DIR", &self.state)
            .env("NO_COLOR", "1")
            .env("RUST_BACKTRACE", "0")
            .envs(environment.iter().copied())
            .current_dir(self.root.path())
            .args(["--config", self.state.join("config.toml").as_str()])
            .args(arguments)
            .stdin(Stdio::from(File::open(stdin).unwrap()))
            .stdout(Stdio::from(File::create(&stdout).unwrap()))
            .stderr(Stdio::from(File::create(&stderr).unwrap()))
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        let status = loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status;
            }
            if Instant::now() >= deadline {
                let _ = child.kill();
                child.wait().unwrap();
                panic!(
                    "CLI exceeded ten seconds: {}",
                    fs::read_to_string(stderr).unwrap()
                );
            }
            thread::sleep(Duration::from_millis(10));
        };
        Output {
            status,
            stdout: fs::read(stdout).unwrap(),
            stderr: fs::read(stderr).unwrap(),
        }
    }

    fn attention(&self, mode: &str, input: &[u8]) -> Output {
        self.run(&["--mode", mode, "--attention-command", "-"], input)
    }
}

fn successful_json(output: Output) -> Value {
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

fn rejected(output: Output, message: &str) {
    assert_eq!(
        output.status.code(),
        Some(1),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.stdout.is_empty());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains(message),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn startup_cli_offline_status_preserves_harness_policy_without_opening_inbox() {
    for (mode, supported) in [("claude-code", false), ("codex", true), ("oh-my-pi", false)] {
        let fixture = CliFixture::new();
        let status = successful_json(fixture.attention(mode, br#"{"operation":"status"}"#));
        assert_eq!(status["safe_delivery_supported"], json!(supported));
        assert_eq!(status["settings"]["mode"], json!("off"));
        assert_eq!(status["settings"]["recipient"], json!("default"));
        assert_eq!(status["store"]["records"], json!(0));
        assert_eq!(status["store_error"], Value::Null);
        assert!(!fixture.state.join("codex-inbox.json").exists());
        assert!(!fixture.state.join("codex-inbox.lock").exists());
    }
}

#[test]
fn startup_cli_offline_codex_ignores_occupied_inbox_and_app_server() {
    let fixture = CliFixture::new();
    let queue = CodexEventQueue::load(
        &fixture.state,
        dione::codex::LegacyDiscordScope::new(dione::core::ModuleInstanceId::new(
            dione::core::ProviderId::new("discord").unwrap(),
            dione::core::ModuleSlotId::new("primary").unwrap(),
        )),
    )
    .unwrap();
    let socket = fixture.root.path().join("app.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    listener.set_nonblocking(true).unwrap();
    let before = fs::read(fixture.state.join("codex-inbox.json")).ok();
    let status = successful_json(fixture.run(
        &[
            "--mode",
            "codex",
            "--codex-app-server-socket",
            socket.to_str().unwrap(),
            "--attention-command",
            "-",
        ],
        br#"{"operation":"status"}"#,
    ));
    assert_eq!(status["safe_delivery_supported"], json!(true));
    assert_eq!(status["store"]["records"], json!(0));
    assert_eq!(listener.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
    assert_eq!(
        fs::read(fixture.state.join("codex-inbox.json")).ok(),
        before
    );
    drop(queue);
}

#[test]
fn startup_cli_offline_configure_persists_without_token() {
    let fixture = CliFixture::new();
    let configured = successful_json(fixture.attention(
        "codex",
        br#"{"operation":"configure","settings":{"mode":"log","notices":"off"}}"#,
    ));
    assert_eq!(configured["durable"], json!(true));
    assert_eq!(configured["warning"], Value::Null);
    let status = successful_json(fixture.attention("codex", br#"{"operation":"status"}"#));
    assert_eq!(status["settings"]["mode"], json!("log"));
    assert_eq!(status["settings"]["notices"], json!("off"));
    assert!(!fixture.state.join("codex-inbox.lock").exists());
}

#[test]
fn startup_cli_rejects_invalid_oversized_and_source_validating_commands() {
    let fixture = CliFixture::new();
    rejected(
        fixture.attention("codex", b"{"),
        "invalid attention command",
    );
    rejected(
        fixture.attention("codex", &vec![b' '; 1_048_577]),
        "attention command exceeds one MiB",
    );
    rejected(
        fixture.attention("codex", br#"{"operation":"review","requested":1,"seed":1}"#),
        "source validation requires a Discord bot token",
    );
    assert_eq!(
        successful_json(fixture.attention("codex", br#"{"operation":"status"}"#))["store"]["records"],
        json!(0)
    );
}

#[test]
fn startup_cli_refuses_attention_store_owned_by_another_process() {
    let fixture = CliFixture::new();
    let store = AttentionStore::open(fixture.state.join("attention/records.json")).unwrap();
    rejected(
        fixture.attention("codex", br#"{"operation":"status"}"#),
        "another process owns attention store",
    );
    drop(store);
    assert_eq!(
        successful_json(fixture.attention("codex", br#"{"operation":"status"}"#))["store"]["records"],
        json!(0)
    );
}

#[test]
fn startup_cli_rejects_unknown_mode_and_malformed_thread_before_startup() {
    let fixture = CliFixture::new();
    for (arguments, message) in [
        (
            vec!["--mode", "unknown"],
            "invalid value 'unknown' for '--mode <MODE>'",
        ),
        (
            vec!["--codex-thread-id", "bad/thread"],
            "invalid Codex thread id",
        ),
    ] {
        let output = fixture.run(&arguments, b"");
        assert_eq!(output.status.code(), Some(2));
        assert!(output.stdout.is_empty());
        assert!(
            String::from_utf8_lossy(&output.stderr).contains(message),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    assert_eq!(
        successful_json(fixture.attention("claude-code", br#"{"operation":"status"}"#))["safe_delivery_supported"],
        json!(false)
    );
}
#[test]
fn startup_cli_invalid_log_filter_is_a_reported_error() {
    let fixture = CliFixture::new();
    let output = fixture.run(&["--log-level", "["], b"");
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("invalid log filter"), "{stderr}");
    assert!(!stderr.contains("panicked"), "{stderr}");
    assert_eq!(
        successful_json(fixture.attention("codex", br#"{"operation":"status"}"#))["safe_delivery_supported"],
        json!(true)
    );
}

/// The stored identity of a voice event an earlier Dione left in the queue.
fn queued_voice_key() -> Value {
    let event: Value =
        serde_json::from_str(include_str!("fixtures/resident-inbox/periapsis-event.json")).unwrap();
    event["key"].clone()
}

/// Starts a Codex seat over state from a Dione that ran Periapsis: its
/// settings, its token and a queued voice event. Teams is the resident
/// platform, so the start needs neither Discord nor an app server. Periapsis
/// refuses the listen address, so a start that loads it fails.
fn cold_codex_start(plugins: &str) -> (CliFixture, Output) {
    let fixture = CliFixture::new();
    for directory in [fixture.root.path(), fixture.state.as_std_path()] {
        fs::set_permissions(directory, fs::Permissions::from_mode(0o700)).unwrap();
    }
    fs::write(
        fixture.state.join("config.toml"),
        format!(
            "{plugins}[teams]\nallowed_conversations = ['19:room@thread.v2']\n\
             [periapsis]\nbody = 'test-body'\nconstruct = 'TestConstruct'\n"
        ),
    )
    .unwrap();
    let inbox = json!({
        "next_id": 1,
        "next_lease_generation": 0,
        "next_consumer_generation": 1,
        "primary_consumer": "codex-consumer-0",
        "live_thread_id": "thread-a",
        "consumers": [{
            "id": "codex-consumer-0",
            "kind": "live",
            "label": "dione-live-app-server",
            "expires_at": "2099-01-01T00:00:00Z"
        }],
        "entries": [{
            "id": 0,
            "payload": { "content": "what are you working on today" },
            "provider_event_key": queued_voice_key(),
            "consumer_id": "codex-consumer-0",
            "live_thread_id": "thread-a"
        }]
    });
    let path = fixture.state.join("codex-inbox.json");
    fs::write(&path, serde_json::to_vec(&inbox).unwrap()).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
    let socket = fixture.root.path().join("absent-app-server.sock");
    let requests = [
        json!({"jsonrpc": "2.0", "id": 1, "method": "initialize",
            "params": {"protocolVersion": "2025-11-25"}}),
        json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list"}),
    ]
    .map(|request| format!("{request}\n"))
    .concat();
    let output = fixture.run_with(
        &[
            ("PERIAPSIS_BODY_TOKEN", "old-token"),
            ("PERIAPSIS_LISTEN_ADDR", "refused-by-periapsis"),
            ("TEAMS_APP_ID", "app"),
            ("TEAMS_TENANT_ID", "tenant"),
            ("TEAMS_CLIENT_SECRET", "secret"),
            ("TEAMS_ALLOWED_SERVICE_HOST", "smba.trafficmanager.net"),
            ("TEAMS_LISTEN_ADDR", "127.0.0.1:0"),
        ],
        &[
            "--mode",
            "codex",
            "--codex-app-server-socket",
            socket.to_str().unwrap(),
        ],
        requests.as_bytes(),
    );
    (fixture, output)
}

/// Dione served the MCP client without `periapsis_say`, stopped cleanly and
/// left the voice event in the queue.
fn served_without_periapsis(fixture: &CliFixture, output: &Output) {
    let log = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(0), "{log}");
    let listed = String::from_utf8_lossy(&output.stdout)
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .find(|message| message["id"] == 2)
        .expect("tools/list is answered");
    let tools = listed["result"]["tools"].as_array().unwrap();
    assert!(!tools.is_empty());
    assert!(tools.iter().all(|tool| tool["name"] != "periapsis_say"));
    let inbox: Value =
        serde_json::from_slice(&fs::read(fixture.state.join("codex-inbox.json")).unwrap()).unwrap();
    assert_eq!(
        inbox["entries"][0]["provider_event_key"],
        queued_voice_key()
    );
}

#[cfg(feature = "periapsis")]
#[test]
fn startup_cli_codex_cold_start_loads_periapsis_while_it_is_on() {
    let (_fixture, output) = cold_codex_start("");
    rejected(output, "PERIAPSIS_LISTEN_ADDR is invalid");
}

#[test]
fn startup_cli_codex_cold_start_with_periapsis_turned_off_keeps_old_state() {
    let (fixture, output) = cold_codex_start("[plugins]\noff = ['periapsis']\n");
    served_without_periapsis(&fixture, &output);
}

#[cfg(not(feature = "periapsis"))]
#[test]
fn startup_cli_codex_cold_start_built_without_periapsis_keeps_old_state() {
    let (fixture, output) = cold_codex_start("");
    served_without_periapsis(&fixture, &output);
    let log = String::from_utf8_lossy(&output.stderr);
    assert_eq!(
        log.matches("PERIAPSIS_BODY_TOKEN is set, but this Dione was built without")
            .count(),
        1,
        "{log}"
    );
}

#[test]
fn startup_cli_ci_only_reaches_actual_resident_control_gate_without_discord_token() {
    let fixture = CliFixture::new();
    fs::write(
        fixture.state.join("config.toml"),
        "[ci]\nsource_url='https://forgejo.test/'\nrepository='owner/repo'\n",
    )
    .unwrap();
    rejected(
        fixture.run(&["--mode", "oh-my-pi"], b""),
        "--resident-control-socket is required for Teams, Slack, or CI",
    );
    assert!(!fixture.state.join("ci-selected-waits.lock").exists());
}

#[test]
fn startup_cli_ci_only_prepares_a_resident_inbox_before_secret_validation() {
    let fixture = CliFixture::new();
    fs::write(
        fixture.state.join("config.toml"),
        "[ci]\nsource_url='https://forgejo.test/'\nrepository='owner/repo'\n",
    )
    .unwrap();
    rejected(
        fixture.run(&["--mode", "claude-code"], b""),
        "failed to prepare CI endpoint",
    );
    assert!(!fixture.state.join("ci-selected-waits.lock").exists());
}

#[tokio::test]
async fn startup_cli_ci_registers_tools_and_serves_its_actual_listener() {
    let fixture = CliFixture::new();
    let reserved = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = reserved.local_addr().unwrap();
    fs::write(fixture.state.join("config.toml"), format!(
        "[ci]\nsource_url='https://forgejo.test/'\nrepository='owner/repo'\nlisten_addr='{address}'\n"
    )).unwrap();
    drop(reserved);
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_dione"))
        .env_clear()
        .env("HOME", fixture.root.path().join("home"))
        .env("DIONE_STATE_DIR", &fixture.state)
        .env("DIONE_CI_READ_TOKEN", "synthetic-read-token")
        .env(
            "DIONE_CI_WEBHOOK_SECRET",
            "synthetic-webhook-secret-32-characters",
        )
        .arg("--config")
        .arg(fixture.state.join("config.toml"))
        .args(["--mode", "claude-code"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::from(
            File::create(fixture.root.path().join("live-stderr")).unwrap(),
        ))
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    input
        .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/list\"}\n")
        .await
        .unwrap();
    let mut lines = tokio::io::BufReader::new(child.stdout.take().unwrap()).lines();
    let response = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let line = lines.next_line().await.unwrap().unwrap_or_else(|| {
                panic!(
                    "process response EOF: {}",
                    fs::read_to_string(fixture.root.path().join("live-stderr")).unwrap()
                )
            });
            if let Ok(value) = serde_json::from_str::<Value>(&line)
                && value["id"] == 1
            {
                break value;
            }
        }
    })
    .await
    .unwrap();
    let names: Vec<_> = response["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|tool| tool["name"].as_str())
        .collect();
    assert!(names.contains(&"ci_wait_selected_job"));
    assert!(names.contains(&"ci_withdraw_wait"));
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(1))
        .build()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match client
                .post(format!("http://{address}/forgejo/ci"))
                .body("{}")
                .send()
                .await
            {
                Ok(response) => {
                    assert_eq!(response.status(), reqwest::StatusCode::UNAUTHORIZED);
                    break;
                }
                Err(_) => {
                    assert!(child.try_wait().unwrap().is_none());
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
        }
    })
    .await
    .unwrap();
    drop(input);
    tokio::time::timeout(Duration::from_secs(7), child.wait())
        .await
        .unwrap()
        .unwrap();
}
