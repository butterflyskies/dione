use super::{
    EnabledPlatforms, PlatformIngresses, SecretEnvironmentError, SignalStop, StartupErrorKind,
    StopTrigger, drain_shutdown, prepare_periapsis, prepare_slack, prepare_teams, stop_outcome,
    validate_teams_control,
};
use crate::harness::{
    AttentionPolicy, CodexSessionOptions, HarnessSelection, HarnessSession, HarnessSessionError,
    HarnessSessionErrorKind,
};
use crate::mcp::server::StdioEnd;
use camino::{Utf8Path, Utf8PathBuf};
use clap::Parser;
use secrecy::SecretString;
use std::{
    collections::BTreeMap, env::VarError, ffi::OsString, io, net::SocketAddr, time::Duration,
};
#[cfg(unix)]
use std::{error::Error, os::unix::ffi::OsStringExt};
use tokio::{
    sync::{mpsc, oneshot},
    time::timeout,
};
use tokio_util::sync::CancellationToken;

async fn failed_ingress() -> Result<(), io::Error> {
    Err(io::Error::from(io::ErrorKind::AddrInUse))
}

async fn panicking_ingress() -> Result<(), io::Error> {
    panic!("ingress panic sentinel")
}

#[tokio::test]
async fn the_last_live_platform_ingress_failing_stops_the_process() {
    let process = CancellationToken::new();
    let ingresses = PlatformIngresses::new(1, process.clone());
    ingresses
        .spawn("Discord", failed_ingress())
        .await
        .expect("a failed ingress joins cleanly, so the drain reports no failure");
    assert!(process.is_cancelled());
}

#[tokio::test]
async fn an_ingress_that_already_ended_does_not_count_as_live() {
    let process = CancellationToken::new();
    let ingresses = PlatformIngresses::new(2, process.clone());
    ingresses
        .spawn("Slack", async { Ok::<(), io::Error>(()) })
        .await
        .unwrap();
    assert!(!process.is_cancelled());
    ingresses.spawn("Teams", failed_ingress()).await.unwrap();
    assert!(process.is_cancelled());
}

#[tokio::test]
async fn an_ingress_that_panicked_does_not_count_as_live() {
    let process = CancellationToken::new();
    let ingresses = PlatformIngresses::new(2, process.clone());
    let panicked = ingresses
        .spawn("Periapsis", panicking_ingress())
        .await
        .unwrap_err();
    assert!(panicked.is_panic());
    assert!(!process.is_cancelled());
    ingresses.spawn("Teams", failed_ingress()).await.unwrap();
    assert!(process.is_cancelled());
}

#[tokio::test]
async fn a_platform_ingress_failure_leaves_the_other_platforms_running() {
    let process = CancellationToken::new();
    let ingresses = PlatformIngresses::new(2, process.clone());
    let running_until = process.clone();
    let running = ingresses.spawn("Slack", async move {
        running_until.cancelled().await;
        Ok::<(), io::Error>(())
    });
    ingresses
        .spawn("Teams", failed_ingress())
        .await
        .expect("a failed ingress joins cleanly, so the drain reports no failure");
    tokio::task::yield_now().await;
    assert!(!process.is_cancelled());
    assert!(!running.is_finished());
    process.cancel();
    timeout(Duration::from_secs(5), running)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn shutdown_join_failure_waits_for_all_later_owned_drains() {
    assert_shutdown_drains(true).await;
}

#[tokio::test]
async fn shutdown_success_waits_for_all_owned_drains() {
    assert_shutdown_drains(false).await;
}

async fn assert_shutdown_drains(fail: bool) {
    let teams = tokio::spawn(async move {
        assert!(!fail, "injected Teams join failure");
    });
    let (stage_tx, mut stage_rx) = mpsc::channel(4);
    let (resident_release, resident_gate) = oneshot::channel();
    let (resident_done_tx, resident_done_rx) = oneshot::channel();
    let resident_stage = stage_tx.clone();
    let resident = tokio::spawn(async move {
        resident_stage.send("resident").await.unwrap();
        resident_gate.await.unwrap();
        resident_done_tx.send(()).unwrap();
    });
    let (mcp_release, mcp_gate) = oneshot::channel();
    let mcp_stage = stage_tx.clone();
    let mcp = tokio::spawn(async move {
        resident_done_rx.await.unwrap();
        mcp_stage.send("mcp").await.unwrap();
        mcp_gate.await.unwrap();
        StdioEnd::ClientClosed
    });
    let (replies_release, replies_gate) = oneshot::channel();
    let replies_stage = stage_tx.clone();
    let replies = async move {
        replies_stage.send("replies").await.unwrap();
        replies_gate.await.unwrap();
    };
    let (session_release, session_gate) = oneshot::channel();
    let session = async move {
        stage_tx.send("session").await.unwrap();
        session_gate.await.unwrap();
        if fail {
            Err(HarnessSessionError {
                kind: HarnessSessionErrorKind::ResidentUnavailable,
            })
        } else {
            Ok(())
        }
    };
    let mut drain = tokio::spawn(drain_shutdown(
        Some(teams),
        None,
        None,
        Some(resident),
        mcp,
        replies,
        session,
    ));
    for (expected, release) in [
        ("resident", resident_release),
        ("mcp", mcp_release),
        ("replies", replies_release),
        ("session", session_release),
    ] {
        let stage = timeout(Duration::from_secs(5), async {
            tokio::select! {
                biased;
                result = &mut drain => panic!("shutdown returned before {expected} drained: {result:?}"),
                stage = stage_rx.recv() => stage,
            }
        })
        .await
        .unwrap();
        assert_eq!(stage, Some(expected));
        assert!(!drain.is_finished());
        release.send(()).unwrap();
    }
    let result = timeout(Duration::from_secs(5), drain)
        .await
        .unwrap()
        .unwrap();
    if fail {
        match result.unwrap_err().kind {
            StartupErrorKind::TeamsDrain(source) => assert!(source.is_panic()),
            other => panic!("first typed shutdown failure was lost: {other:?}"),
        }
    } else {
        assert_eq!(result.unwrap(), StdioEnd::ClientClosed);
    }
}

#[test]
fn only_a_failure_stop_exits_non_zero() {
    // A restarting supervisor (Restart=on-failure) acts on this: a signal or
    // the MCP client closing stdin is an orderly stop, anything else is not.
    for (trigger, stdio, failed) in [
        (StopTrigger::Signal, StdioEnd::ClientClosed, false),
        (StopTrigger::Signal, StdioEnd::Stopped, false),
        (StopTrigger::Cancellation, StdioEnd::ClientClosed, false),
        (StopTrigger::Cancellation, StdioEnd::Stopped, true),
    ] {
        match stop_outcome(trigger, stdio) {
            Ok(()) => assert!(!failed, "{trigger:?} with {stdio:?} must exit non-zero"),
            Err(StartupErrorKind::StoppedAfterFailure) => {
                assert!(failed, "{trigger:?} with {stdio:?} must exit 0");
            }
            Err(other) => panic!("unexpected stop error: {other:?}"),
        }
    }
}

#[tokio::test]
async fn a_failure_before_a_signal_keeps_its_cause_even_when_both_are_ready() {
    let process = CancellationToken::new();
    let stop = SignalStop::default();
    let (signal_tx, signal_rx) = oneshot::channel::<()>();
    let watcher = stop.clone().watch(
        async move {
            signal_rx.await.unwrap();
            "SIGTERM"
        },
        process.clone(),
    );
    // Both requests happen before the watcher is first polled.
    process.cancel();
    signal_tx.send(()).unwrap();
    watcher.await;
    assert_eq!(stop.trigger(), StopTrigger::Cancellation);
}

#[tokio::test]
async fn a_signal_before_a_failure_stays_an_orderly_stop() {
    let process = CancellationToken::new();
    let stop = SignalStop::default();
    stop.clone()
        .watch(async { "SIGTERM" }, process.clone())
        .await;
    assert!(process.is_cancelled(), "a signal stops the process");
    // A failure during teardown cancels again; the first request stands.
    process.cancel();
    assert_eq!(stop.trigger(), StopTrigger::Signal);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn settling_waits_for_a_handled_signal_and_aborts_an_idle_watcher() {
    let process = CancellationToken::new();
    let watch = SignalStop::spawn(async { "SIGTERM" }, process.clone());
    process.cancelled().await;
    assert_eq!(watch.settle().await, StopTrigger::Signal);

    let process = CancellationToken::new();
    let watch = SignalStop::spawn(std::future::pending(), process.clone());
    process.cancel();
    let trigger = timeout(Duration::from_secs(5), watch.settle())
        .await
        .expect("an idle watcher must not hold settle");
    assert_eq!(trigger, StopTrigger::Cancellation);
}

#[tokio::test]
async fn a_panicked_mcp_task_is_a_drain_failure() {
    let mcp = tokio::spawn(async { panic!("mcp panic sentinel") });
    let result = drain_shutdown(None, None, None, None, mcp, async {}, async { Ok(()) }).await;
    match result.unwrap_err().kind {
        StartupErrorKind::McpDrain(source) => assert!(source.is_panic()),
        other => panic!("MCP join failure was lost: {other:?}"),
    }
}

fn teams_config() -> crate::config::TeamsConfig {
    crate::config::TeamsConfig {
        allowed_conversations: ["conversation/with space".parse().unwrap()].into(),
    }
}

fn app_id() -> Option<String> {
    Some("app".to_owned())
}

/// An environment the code under test must not read.
fn unread(key: &str) -> Result<String, VarError> {
    panic!("{key} must not be read")
}

fn environment(values: &BTreeMap<&str, &str>, key: &str) -> Result<String, VarError> {
    values
        .get(key)
        .map(|value| (*value).to_owned())
        .ok_or(VarError::NotPresent)
}

#[tokio::test]
async fn startup_teams_absent_and_non_unicode_app_id_skip_configuration() {
    let dir = tempfile::tempdir().unwrap();
    let state = Utf8PathBuf::from_path_buf(dir.path().to_owned()).unwrap();
    let session = HarnessSession::claude();
    for error in [
        VarError::NotPresent,
        VarError::NotUnicode(OsString::from("opaque")),
    ] {
        let app_id = EnabledPlatforms::read(|_| Err(error.clone())).teams_app_id;
        let prepared = prepare_teams(
            &session,
            &state,
            &crate::config::TeamsConfig::default(),
            app_id,
            unread,
        )
        .await
        .unwrap();
        assert!(prepared.is_none());
    }
    assert_eq!(std::fs::read_dir(&state).unwrap().count(), 0);
}

#[tokio::test]
async fn startup_teams_requires_explicit_nonempty_conversation_scope() {
    let dir = tempfile::tempdir().unwrap();
    let state = Utf8PathBuf::from_path_buf(dir.path().to_owned()).unwrap();
    let session = HarnessSession::claude();
    for raw in ["", "[teams]\nallowed_conversations = []"] {
        let config: crate::config::Config = toml::from_str(raw).unwrap();
        let error = prepare_teams(&session, &state, &config.teams, app_id(), unread)
            .await
            .err()
            .unwrap();
        assert!(matches!(
            error.kind,
            StartupErrorKind::TeamsConversationsRequired
        ));
    }
    assert_eq!(std::fs::read_dir(&state).unwrap().count(), 0);
}

#[test]
fn teams_conversation_config_preserves_native_ids_and_rejects_invalid_ids() {
    let config: crate::config::Config =
        toml::from_str("[teams]\nallowed_conversations = ['19:room/with space@thread.v2']")
            .unwrap();
    assert_eq!(
        config
            .teams
            .allowed_conversations
            .iter()
            .next()
            .unwrap()
            .as_str(),
        "19:room/with space@thread.v2"
    );
    for invalid in [
        "[teams]\nallowed_conversations = ['']",
        "[teams]\nallowed_conversations = [42]",
    ] {
        assert!(toml::from_str::<crate::config::Config>(invalid).is_err());
    }
}

#[tokio::test]
async fn startup_teams_capability_precedes_required_environment() {
    let dir = tempfile::tempdir().unwrap();
    let state = Utf8PathBuf::from_path_buf(dir.path().to_owned()).unwrap();
    let session = HarnessSession::claude();
    let error = prepare_teams(&session, &state, &teams_config(), app_id(), unread)
        .await
        .err()
        .unwrap();
    assert!(matches!(error.kind, StartupErrorKind::Harness(_)));
    assert_eq!(
        error.to_string(),
        "resident Teams or Slack ingress requires a prepared Codex or OMP session"
    );
}

#[tokio::test]
async fn startup_teams_required_environment_and_listen_precedence() {
    let dir = tempfile::tempdir().unwrap();
    let state = Utf8PathBuf::from_path_buf(dir.path().to_owned()).unwrap();
    let session = HarnessSession::codex(
        &state,
        CodexSessionOptions::new(
            None,
            None,
            crate::codex::LegacyDiscordScope::new(crate::core::ModuleInstanceId::new(
                crate::core::ProviderId::new("discord").unwrap(),
                crate::core::ModuleSlotId::new("primary").unwrap(),
            )),
        ),
    )
    .await
    .unwrap();
    let mut values = BTreeMap::from([("TEAMS_APP_ID", "app")]);
    for (key, value, message) in [
        (
            "TEAMS_TENANT_ID",
            "tenant",
            "TEAMS_TENANT_ID is required when TEAMS_APP_ID is set",
        ),
        (
            "TEAMS_CLIENT_SECRET",
            "secret",
            "TEAMS_CLIENT_SECRET is required when TEAMS_APP_ID is set",
        ),
        (
            "TEAMS_ALLOWED_SERVICE_HOST",
            "smba.trafficmanager.net",
            "TEAMS_ALLOWED_SERVICE_HOST is required when TEAMS_APP_ID is set",
        ),
    ] {
        let error = prepare_teams(&session, &state, &teams_config(), app_id(), |key| {
            environment(&values, key)
        })
        .await
        .err()
        .unwrap();
        assert_eq!(error.to_string(), message);
        values.insert(key, value);
    }
    values.insert("TEAMS_LISTEN_ADDR", "invalid");
    let error = prepare_teams(&session, &state, &teams_config(), app_id(), |key| {
        environment(&values, key)
    })
    .await
    .err()
    .unwrap();
    assert!(matches!(error.kind, StartupErrorKind::TeamsListen(_)));
    assert_eq!(error.to_string(), "TEAMS_LISTEN_ADDR is invalid");
    values.remove("TEAMS_LISTEN_ADDR");
    let prepared = prepare_teams(&session, &state, &teams_config(), app_id(), |key| {
        environment(&values, key)
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        prepared.listen,
        "127.0.0.1:3978".parse::<SocketAddr>().unwrap()
    );
    prepared.bridge.drain_replies().await;
    drop(prepared);
    let prepared = prepare_teams(&session, &state, &teams_config(), app_id(), |key| {
        if key == "TEAMS_LISTEN_ADDR" {
            Err(VarError::NotUnicode(OsString::from("opaque")))
        } else {
            environment(&values, key)
        }
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        prepared.listen,
        "127.0.0.1:3978".parse::<SocketAddr>().unwrap()
    );
    drop(prepared);
    std::fs::write(state.join("teams-reply-authorities.json"), b"invalid").unwrap();
    let error = prepare_teams(&session, &state, &teams_config(), app_id(), |key| {
        environment(&values, key)
    })
    .await
    .err()
    .unwrap();
    assert!(matches!(error.kind, StartupErrorKind::TeamsRestore(_)));
    assert_eq!(error.to_string(), "failed to restore Teams reply authority");
}

#[tokio::test]
async fn startup_selection_policy_matches_prepared_connections() {
    let dir = tempfile::tempdir().unwrap();
    let state = Utf8PathBuf::from_path_buf(dir.path().to_owned()).unwrap();
    for (selection, expected) in [
        (HarnessSelection::ClaudeCode, AttentionPolicy::Direct),
        (HarnessSelection::OhMyPi, AttentionPolicy::Direct),
        (HarnessSelection::Codex, AttentionPolicy::SafeTurn),
    ] {
        assert_eq!(selection.attention_policy(), expected);
        let session = selection
            .prepare(
                &state,
                CodexSessionOptions::new(
                    None,
                    None,
                    crate::codex::LegacyDiscordScope::new(crate::core::ModuleInstanceId::new(
                        crate::core::ProviderId::new("discord").unwrap(),
                        crate::core::ModuleSlotId::new("primary").unwrap(),
                    )),
                ),
                false,
            )
            .await
            .unwrap();
        assert_eq!(session.connection().attention_policy(), expected);
    }
}

#[cfg(unix)]
#[tokio::test]
async fn startup_teams_secret_errors_never_retain_secret_values() {
    let dir = tempfile::tempdir().unwrap();
    let state = Utf8PathBuf::from_path_buf(dir.path().to_owned()).unwrap();
    let session = HarnessSession::codex(
        &state,
        CodexSessionOptions::new(
            None,
            None,
            crate::codex::LegacyDiscordScope::new(crate::core::ModuleInstanceId::new(
                crate::core::ProviderId::new("discord").unwrap(),
                crate::core::ModuleSlotId::new("primary").unwrap(),
            )),
        ),
    )
    .await
    .unwrap();
    let canary = "secret-canary-7feca479";
    let mut malformed = canary.as_bytes().to_vec();
    malformed.push(0xff);
    for (cause, expected) in [
        (
            VarError::NotUnicode(OsString::from_vec(malformed)),
            SecretEnvironmentError::NonUnicode,
        ),
        (VarError::NotPresent, SecretEnvironmentError::Missing),
    ] {
        let error = prepare_teams(
            &session,
            &state,
            &teams_config(),
            app_id(),
            |key| match key {
                "TEAMS_APP_ID" => Ok("app".to_owned()),
                "TEAMS_TENANT_ID" => Ok("tenant".to_owned()),
                "TEAMS_CLIENT_SECRET" => Err(cause.clone()),
                _ => panic!("secret failure must precede later environment reads"),
            },
        )
        .await
        .err()
        .unwrap();
        let StartupErrorKind::TeamsSecret(_) = &error.kind else {
            panic!("expected a typed Teams secret failure");
        };
        assert_eq!(
            error.to_string(),
            "TEAMS_CLIENT_SECRET is required when TEAMS_APP_ID is set"
        );
        let mut source: Option<&dyn Error> = Some(&error);
        while let Some(current) = source {
            assert!(!current.to_string().contains(canary));
            assert!(!format!("{current:?}").contains(canary));
            source = current.source();
        }
        assert_eq!(
            error
                .source()
                .unwrap()
                .downcast_ref::<SecretEnvironmentError>(),
            Some(&expected)
        );
    }
}

#[test]
fn oh_my_pi_cli_selection_preserves_existing_default() {
    assert_eq!(
        super::Cli::try_parse_from(["dione", "--mode", "oh-my-pi"])
            .unwrap()
            .mode,
        HarnessSelection::OhMyPi
    );
    assert_eq!(
        super::Cli::try_parse_from(["dione"]).unwrap().mode,
        HarnessSelection::ClaudeCode
    );
}
#[test]
fn teams_omp_requires_control_but_direct_omp_and_codex_do_not() {
    let error = validate_teams_control(HarnessSelection::OhMyPi, true, false, None).unwrap_err();
    assert!(matches!(error.kind, StartupErrorKind::OmpControlRequired));
    assert!(validate_teams_control(HarnessSelection::OhMyPi, false, false, None).is_ok());
    assert!(validate_teams_control(HarnessSelection::Codex, true, false, None).is_ok());
    assert!(
        validate_teams_control(
            HarnessSelection::OhMyPi,
            true,
            false,
            Some(Utf8Path::new("/private/control.sock"))
        )
        .is_ok()
    );
}

#[test]
fn startup_refuses_periapsis_under_oh_my_pi_with_or_without_the_control_socket() {
    let socket = Utf8Path::new("/private/control.sock");
    for (teams_or_slack, socket) in [
        (false, None),
        (false, Some(socket)),
        (true, None),
        (true, Some(socket)),
    ] {
        let error = validate_teams_control(HarnessSelection::OhMyPi, teams_or_slack, true, socket)
            .unwrap_err();
        assert!(
            matches!(error.kind, StartupErrorKind::PeriapsisOmpUnsupported),
            "teams_or_slack={teams_or_slack} socket={socket:?}: {error}"
        );
        assert_eq!(
            error.to_string(),
            "PERIAPSIS_BODY_TOKEN is not supported in --mode oh-my-pi yet; use --mode claude-code or --mode codex"
        );
    }
    for mode in [HarnessSelection::ClaudeCode, HarnessSelection::Codex] {
        assert!(validate_teams_control(mode, false, true, None).is_ok());
    }
}

#[tokio::test]
async fn startup_slack_is_off_without_app_token_and_needs_bot_token_and_resident_harness() {
    let dir = tempfile::tempdir().unwrap();
    let state = Utf8PathBuf::from_path_buf(dir.path().to_owned()).unwrap();
    let config = crate::config::LoadedConfig::from_raw(crate::config::Config::default());
    let absent = prepare_slack(
        &HarnessSession::claude(),
        &state,
        &config,
        crate::slack::test_support::access_queue(&state),
        EnabledPlatforms::read(|_| Err(VarError::NotPresent)).slack_app_token,
        unread,
    )
    .await
    .unwrap();
    assert!(absent.is_none());
    let values = BTreeMap::from([("SLACK_APP_TOKEN", "xapp-test")]);
    let missing = prepare_slack(
        &HarnessSession::claude(),
        &state,
        &config,
        crate::slack::test_support::access_queue(&state),
        Some(SecretString::from("xapp-test".to_owned())),
        |key| environment(&values, key),
    )
    .await
    .err()
    .unwrap();
    assert!(matches!(missing.kind, StartupErrorKind::SlackBotToken(_)));
    let values = BTreeMap::from([
        ("SLACK_APP_TOKEN", "xapp-test"),
        ("SLACK_BOT_TOKEN", "xoxb-test"),
    ]);
    let unsupported = prepare_slack(
        &HarnessSession::claude(),
        &state,
        &config,
        crate::slack::test_support::access_queue(&state),
        Some(SecretString::from("xapp-test".to_owned())),
        |key| environment(&values, key),
    )
    .await
    .err()
    .unwrap();
    assert!(matches!(unsupported.kind, StartupErrorKind::Harness(_)));
    assert_eq!(std::fs::read_dir(&state).unwrap().count(), 0);
}

#[test]
fn slack_free_response_channels_must_be_allowed_channels() {
    let config: crate::config::Config =
        toml::from_str("[slack]\nallowed_channels = ['C1', 'C2']\nfree_response_channels = ['C2']")
            .unwrap();
    assert_eq!(
        config.slack.policy().unwrap().free_response_channels,
        ["C2".parse().unwrap()].into()
    );
    let error = toml::from_str::<crate::config::Config>(
        "[slack]\nallowed_channels = ['C1']\nfree_response_channels = ['C9']",
    )
    .unwrap_err()
    .to_string();
    assert!(error.contains("C9"), "{error}");
}

#[tokio::test]
async fn startup_refuses_slack_dms_from_two_users_into_one_host_context() {
    let dir = tempfile::tempdir().unwrap();
    let state = Utf8PathBuf::from_path_buf(dir.path().to_owned()).unwrap();
    let values = BTreeMap::from([
        ("SLACK_APP_TOKEN", "xapp-test"),
        ("SLACK_BOT_TOKEN", "xoxb-test"),
    ]);
    for shared in [
        "[slack]
allowed_users = ['U1']
admins = ['U2']",
        "[slack]
allowed_users = ['U1', 'U2']
direct_message_users = ['U1', 'U2']",
    ] {
        let config = crate::config::LoadedConfig::from_raw(toml::from_str(shared).unwrap());
        let error = prepare_slack(
            &HarnessSession::claude(),
            &state,
            &config,
            crate::slack::test_support::access_queue(&state),
            Some(SecretString::from("xapp-test".to_owned())),
            |key| environment(&values, key),
        )
        .await
        .err()
        .unwrap();
        assert!(
            matches!(error.kind, StartupErrorKind::SlackSharedDirectMessages(_)),
            "{shared}"
        );
        let message = error.to_string();
        assert!(message.contains("U1, U2"), "{message}");
        assert!(message.contains("slack.direct_message_users"), "{message}");
    }
    assert_eq!(std::fs::read_dir(&state).unwrap().count(), 0);
}

#[test]
fn slack_direct_message_users_pick_the_one_dm_user_among_allowed_senders() {
    let policy = |text: &str| {
        toml::from_str::<crate::config::Config>(text)
            .unwrap()
            .slack
            .policy()
            .unwrap()
            .direct_message_user
            .map(|user| user.as_str().to_owned())
    };
    assert_eq!(
        policy(
            "[slack]
admins = ['U2']"
        )
        .as_deref(),
        Some("U2")
    );
    assert_eq!(
        policy(
            "[slack]
allowed_users = ['U1']
admins = ['U2']
direct_message_users = ['U2']"
        )
        .as_deref(),
        Some("U2")
    );
    assert_eq!(
        policy(
            "[slack]
allowed_users = ['U1', 'U2']
direct_message_users = []"
        ),
        None
    );
    let error = toml::from_str::<crate::config::Config>(
        "[slack]
allowed_users = ['U1']
direct_message_users = ['U9']",
    )
    .unwrap_err()
    .to_string();
    assert!(error.contains("U9"), "{error}");
}

#[test]
fn slack_config_keeps_native_ids_and_rejects_other_shapes() {
    let config: crate::config::Config = toml::from_str(
        "[slack]\nallowed_channels = ['C0123ABCD']\nallowed_users = ['U0123ABCD']\nadmins = ['W0456EFGH']\ndirect_message_users = ['W0456EFGH']",
    )
    .unwrap();
    let policy = config.slack.policy().unwrap();
    assert_eq!(
        policy.allowed_channels.iter().next().unwrap().as_str(),
        "C0123ABCD"
    );
    assert_eq!(
        policy.allowed_users.iter().next().unwrap().as_str(),
        "U0123ABCD"
    );
    assert_eq!(policy.admins.iter().next().unwrap().as_str(), "W0456EFGH");
    assert!(
        crate::config::Config::default()
            .slack
            .policy()
            .unwrap()
            .allowed_users
            .is_empty()
    );
    for invalid in [
        "[slack]\nallowed_channels = ['general']",
        "[slack]\nallowed_users = [42]",
        "[slack]\nallowed_user = ['U1']",
        "[slack]\nallowed_channels = ['C1']\nfree_response_channels = ['C2']",
    ] {
        assert!(
            toml::from_str::<crate::config::Config>(invalid).is_err(),
            "{invalid}"
        );
    }
}

#[test]
fn slack_channel_sender_lists_ignore_and_external_users_load_and_validate() {
    let config: crate::config::Config = toml::from_str(
        "[slack]
allowed_channels = ['C1', 'C2']
allowed_users = ['U1']
admins = ['U2']
direct_message_users = ['U1']
ignore_from = ['U9']
external_users = 'allow_listed'
[[slack.channels]]
id = 'C1'
allow_from = ['U2', 'U7']
[[slack.channels]]
id = 'C2'",
    )
    .unwrap();
    let policy = config.slack.policy().unwrap();
    assert_eq!(
        policy.channel_allow_from,
        [(
            "C1".parse().unwrap(),
            ["U2".parse().unwrap(), "U7".parse().unwrap()].into()
        )]
        .into()
    );
    assert_eq!(policy.ignore_from, ["U9".parse().unwrap()].into());
    assert_eq!(
        policy.external_users,
        crate::slack::SlackExternalUsers::AllowListed
    );
    assert_eq!(
        crate::config::Config::default()
            .slack
            .policy()
            .unwrap()
            .external_users,
        crate::slack::SlackExternalUsers::Deny
    );
    for (invalid, named) in [
        ("[[slack.channels]]\nid = 'C9'", "C9"),
        (
            "allowed_channels = ['C1']\n[[slack.channels]]\nid = 'C1'\n[[slack.channels]]\nid = 'C1'",
            "twice",
        ),
        ("external_users = 'everyone'", "everyone"),
        ("allowed_bots = ['B1']", "allowed_bots"),
        (
            "allowed_channels = ['C1']\n[[slack.channels]]\nid = 'C1'\nrequire_mention = false",
            "require_mention",
        ),
    ] {
        let error = toml::from_str::<crate::config::Config>(&format!("[slack]\n{invalid}"))
            .unwrap_err()
            .to_string();
        assert!(error.contains(named), "{invalid}: {error}");
    }
}

fn periapsis_config() -> crate::config::PeriapsisConfig {
    crate::config::PeriapsisConfig {
        body: Some("test-body".parse().unwrap()),
        construct: Some(crate::periapsis::ConstructName::new("TestConstruct").unwrap()),
        ..crate::config::PeriapsisConfig::default()
    }
}

#[tokio::test]
async fn startup_periapsis_is_off_without_its_token_and_refuses_an_unusable_one() {
    let session = HarnessSession::claude();
    for (read, enabled) in [
        (VarError::NotPresent, false),
        (VarError::NotUnicode(OsString::from("opaque")), true),
    ] {
        let token = EnabledPlatforms::read(|_| Err(read.clone())).periapsis_token;
        assert_eq!(token.is_some(), enabled);
        let prepared = prepare_periapsis(&session, &periapsis_config(), token, unread);
        match prepared {
            Ok(prepared) => assert!(!enabled && prepared.is_none()),
            Err(error) => assert!(
                enabled && matches!(error.kind, StartupErrorKind::PeriapsisToken(_)),
                "{error}"
            ),
        }
    }
    let error = prepare_periapsis(
        &session,
        &periapsis_config(),
        Some(Ok(SecretString::from(String::new()))),
        unread,
    )
    .err()
    .unwrap();
    assert_eq!(error.to_string(), "PERIAPSIS_BODY_TOKEN is empty");
}

#[tokio::test]
async fn startup_periapsis_requires_body_construct_and_a_resident_inbox() {
    let dir = tempfile::tempdir().unwrap();
    let state = Utf8PathBuf::from_path_buf(dir.path().to_owned()).unwrap();
    let token = || -> Option<Result<SecretString, SecretEnvironmentError>> {
        Some(Ok(SecretString::from("token".to_owned())))
    };
    let unset = |_: &str| Err(VarError::NotPresent);
    let claude = HarnessSession::claude();
    for (config, message) in [
        (
            crate::config::PeriapsisConfig {
                body: None,
                ..periapsis_config()
            },
            "periapsis.body is required when PERIAPSIS_BODY_TOKEN is set",
        ),
        (
            crate::config::PeriapsisConfig {
                construct: None,
                ..periapsis_config()
            },
            "periapsis.construct is required when PERIAPSIS_BODY_TOKEN is set",
        ),
    ] {
        let error = prepare_periapsis(&claude, &config, token(), unset)
            .err()
            .unwrap();
        assert_eq!(error.to_string(), message);
    }
    let error = prepare_periapsis(&claude, &periapsis_config(), token(), unset)
        .err()
        .unwrap();
    assert!(matches!(error.kind, StartupErrorKind::Harness(_)));

    let codex = HarnessSession::codex(
        &state,
        CodexSessionOptions::new(
            None,
            None,
            crate::codex::LegacyDiscordScope::new(crate::core::ModuleInstanceId::new(
                crate::core::ProviderId::new("discord").unwrap(),
                crate::core::ModuleSlotId::new("primary").unwrap(),
            )),
        ),
    )
    .await
    .unwrap();
    let prepared = prepare_periapsis(&codex, &periapsis_config(), token(), unset)
        .unwrap()
        .unwrap();
    assert_eq!(
        prepared.listen,
        "127.0.0.1:3979".parse::<SocketAddr>().unwrap()
    );
    let error = prepare_periapsis(&codex, &periapsis_config(), token(), |key| {
        assert_eq!(key, "PERIAPSIS_LISTEN_ADDR");
        Ok("invalid".to_owned())
    })
    .err()
    .unwrap();
    assert_eq!(error.to_string(), "PERIAPSIS_LISTEN_ADDR is invalid");
    let prepared = prepare_periapsis(&codex, &periapsis_config(), token(), |key| {
        assert_eq!(key, "PERIAPSIS_LISTEN_ADDR");
        Ok("127.0.0.1:0".to_owned())
    })
    .unwrap()
    .unwrap();
    assert_eq!(
        prepared.listen,
        "127.0.0.1:0".parse::<SocketAddr>().unwrap()
    );
}
