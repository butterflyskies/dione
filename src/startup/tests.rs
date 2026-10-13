#[cfg(unix)]
use super::SecretEnvironmentError;
use super::{StartupErrorKind, prepare_teams};
use crate::harness::{AttentionPolicy, CodexSessionOptions, HarnessSelection, HarnessSession};
use camino::Utf8PathBuf;
use clap::Parser;
use std::{collections::BTreeMap, env::VarError, ffi::OsString, net::SocketAddr};
#[cfg(unix)]
use std::{error::Error, os::unix::ffi::OsStringExt};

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
        let prepared = prepare_teams(&session, &state, |key| {
            assert_eq!(key, "TEAMS_APP_ID");
            Err(error.clone())
        })
        .await
        .unwrap();
        assert!(prepared.is_none());
    }
    assert_eq!(std::fs::read_dir(&state).unwrap().count(), 0);
}

#[tokio::test]
async fn startup_teams_capability_precedes_required_environment() {
    let dir = tempfile::tempdir().unwrap();
    let state = Utf8PathBuf::from_path_buf(dir.path().to_owned()).unwrap();
    let session = HarnessSession::claude();
    let error = prepare_teams(&session, &state, |key| {
        assert_eq!(key, "TEAMS_APP_ID");
        Ok("app".to_owned())
    })
    .await
    .err()
    .unwrap();
    assert!(matches!(error.kind, StartupErrorKind::Harness(_)));
    assert_eq!(
        error.to_string(),
        "Teams resident ingress requires --mode codex"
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
        let error = prepare_teams(&session, &state, |key| environment(&values, key))
            .await
            .err()
            .unwrap();
        assert_eq!(error.to_string(), message);
        values.insert(key, value);
    }
    values.insert("TEAMS_LISTEN_ADDR", "invalid");
    let error = prepare_teams(&session, &state, |key| environment(&values, key))
        .await
        .err()
        .unwrap();
    assert!(matches!(error.kind, StartupErrorKind::TeamsListen(_)));
    assert_eq!(error.to_string(), "TEAMS_LISTEN_ADDR is invalid");
    values.remove("TEAMS_LISTEN_ADDR");
    let prepared = prepare_teams(&session, &state, |key| environment(&values, key))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        prepared.listen,
        "127.0.0.1:3978".parse::<SocketAddr>().unwrap()
    );
    prepared.bridge.drain_replies().await;
    drop(prepared);
    let prepared = prepare_teams(&session, &state, |key| {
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
    let error = prepare_teams(&session, &state, |key| environment(&values, key))
        .await
        .err()
        .unwrap();
    assert!(matches!(error.kind, StartupErrorKind::TeamsRestore(_)));
    assert_eq!(error.to_string(), "failed to restore Teams reply authority");
}

#[test]
fn startup_selection_policy_matches_prepared_connections() {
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
            )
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
        let error = prepare_teams(&session, &state, |key| match key {
            "TEAMS_APP_ID" => Ok("app".to_owned()),
            "TEAMS_TENANT_ID" => Ok("tenant".to_owned()),
            "TEAMS_CLIENT_SECRET" => Err(cause.clone()),
            _ => panic!("secret failure must precede later environment reads"),
        })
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
