//! Periapsis as a plugin. `PERIAPSIS_BODY_TOKEN` turns it on; loading it builds
//! the voice endpoint, `periapsis_say` and the listener.

use super::{PeriapsisConfig, PeriapsisSettings, PeriapsisVoice, mcp_tools, runtime::run_listener};
use crate::{
    delivery::Inbox,
    mcp::ToolNameError,
    plugins::{Enabled, Environment, LoadEnvironment, Loaded, PluginError},
    startup::SecretEnvironmentError,
};
use futures_util::future::BoxFuture;
use secrecy::SecretString;
use std::{
    env::VarError,
    io,
    net::{AddrParseError, SocketAddr},
    sync::Arc,
};
use thiserror::Error;
use tokio_util::sync::CancellationToken;

/// Why Periapsis refused to load.
#[derive(Debug, Error)]
enum PeriapsisStartError {
    /// The Periapsis body token was not Unicode.
    #[error("PERIAPSIS_BODY_TOKEN is unreadable")]
    Token(#[source] SecretEnvironmentError),
    /// The Periapsis body token was empty.
    #[error("PERIAPSIS_BODY_TOKEN is empty")]
    TokenEmpty,
    /// Periapsis was enabled without a body.
    #[error("periapsis.body is required when PERIAPSIS_BODY_TOKEN is set")]
    BodyRequired,
    /// Periapsis was enabled without a construct name.
    #[error("periapsis.construct is required when PERIAPSIS_BODY_TOKEN is set")]
    ConstructRequired,
    /// The Periapsis listener address was invalid.
    #[error("PERIAPSIS_LISTEN_ADDR is invalid")]
    Listen(#[source] AddrParseError),
    /// The Periapsis listener address would put the plain link on a network.
    #[error(
        "PERIAPSIS_LISTEN_ADDR must be a loopback address: the link is not encrypted, so reach it from another machine through an SSH tunnel or a TLS proxy on this one"
    )]
    ListenExposed,
    /// The Periapsis tool definition was invalid.
    #[error("invalid module tool definition")]
    ToolDefinition(#[source] ToolNameError),
}

struct PreparedPeriapsis {
    voice: Arc<PeriapsisVoice>,
    listen: SocketAddr,
}

/// The Periapsis plugin, unless `PERIAPSIS_BODY_TOKEN` is unset. A token that
/// cannot be read or used is refused when the plugin loads.
pub(crate) fn plugin(config: &PeriapsisConfig, environment: Environment<'_>) -> Option<Enabled> {
    let token: Result<SecretString, SecretEnvironmentError> =
        match environment("PERIAPSIS_BODY_TOKEN") {
            Err(VarError::NotPresent) => return None,
            token => token.map(SecretString::from).map_err(Into::into),
        };
    let config = config.clone();
    Some(Enabled {
        id: "periapsis",
        name: "Periapsis",
        switch: "PERIAPSIS_BODY_TOKEN",
        load: Box::new(
            move |inbox: Inbox, environment: LoadEnvironment| -> Result<Loaded, PluginError> {
                let prepared = prepare_periapsis(&config, token, inbox, environment)?;
                let tools = mcp_tools(Some(prepared.voice.clone()))
                    .map_err(PeriapsisStartError::ToolDefinition)?;
                Ok(Loaded {
                    tools,
                    run: Box::new(
                        move |cancel: CancellationToken| -> BoxFuture<'static, io::Result<()>> {
                            Box::pin(run_listener(prepared.voice, prepared.listen, cancel))
                        },
                    ),
                })
            },
        ),
    })
}

/// Builds the voice endpoint from the token that enabled Periapsis.
fn prepare_periapsis(
    periapsis_config: &PeriapsisConfig,
    token: Result<SecretString, SecretEnvironmentError>,
    inbox: Inbox,
    environment: impl Fn(&str) -> Result<String, VarError>,
) -> Result<PreparedPeriapsis, PeriapsisStartError> {
    let token = token.map_err(PeriapsisStartError::Token)?;
    if secrecy::ExposeSecret::expose_secret(&token).is_empty() {
        return Err(PeriapsisStartError::TokenEmpty);
    }
    let body = periapsis_config
        .body
        .clone()
        .ok_or(PeriapsisStartError::BodyRequired)?;
    let construct = periapsis_config
        .construct
        .clone()
        .ok_or(PeriapsisStartError::ConstructRequired)?;
    let listen: SocketAddr = environment("PERIAPSIS_LISTEN_ADDR")
        .unwrap_or_else(|_| "127.0.0.1:3979".to_owned())
        .parse()
        .map_err(PeriapsisStartError::Listen)?;
    // The token and the speech cross this link as plain WebSocket.
    if !listen.ip().is_loopback() {
        return Err(PeriapsisStartError::ListenExposed);
    }
    let settings = PeriapsisSettings {
        body,
        construct,
        turn_timeout: periapsis_config.turn_timeout,
        timeout_notice: periapsis_config.timeout_notice.clone(),
    };
    Ok(PreparedPeriapsis {
        voice: Arc::new(PeriapsisVoice::new(settings, &token, inbox)),
        listen,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::harness::{CodexSessionOptions, HarnessSession};
    use camino::Utf8PathBuf;
    use std::ffi::OsString;

    /// An environment the code under test must not read.
    fn unread(key: &str) -> Result<String, VarError> {
        panic!("{key} must not be read")
    }

    async fn resident_inbox(state: &tempfile::TempDir) -> Inbox {
        let state = Utf8PathBuf::from_path_buf(state.path().to_owned()).unwrap();
        HarnessSession::codex(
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
        .unwrap()
        .resident_inbox()
        .unwrap()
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
        let dir = tempfile::tempdir().unwrap();
        let inbox = resident_inbox(&dir).await;
        for (read, enabled) in [
            (VarError::NotPresent, false),
            (VarError::NotUnicode(OsString::from("opaque")), true),
        ] {
            let found = plugin(&periapsis_config(), &|_| Err(read.clone()));
            assert_eq!(found.is_some(), enabled);
            if let Some(found) = found {
                let error = (found.load)(inbox.clone(), unread).err().unwrap();
                assert!(
                    matches!(
                        error.downcast_ref::<PeriapsisStartError>(),
                        Some(PeriapsisStartError::Token(_))
                    ),
                    "{error}"
                );
            }
        }
        let found = plugin(&periapsis_config(), &|key| {
            assert_eq!(key, "PERIAPSIS_BODY_TOKEN");
            Ok(String::new())
        })
        .unwrap();
        let error = (found.load)(inbox, unread).err().unwrap();
        assert_eq!(error.to_string(), "PERIAPSIS_BODY_TOKEN is empty");
    }

    #[tokio::test]
    async fn startup_periapsis_requires_body_and_construct() {
        let dir = tempfile::tempdir().unwrap();
        let inbox = resident_inbox(&dir).await;
        let token = || -> Result<SecretString, SecretEnvironmentError> {
            Ok(SecretString::from("token".to_owned()))
        };
        let unset = |_: &str| Err(VarError::NotPresent);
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
            let error = prepare_periapsis(&config, token(), inbox.clone(), unset)
                .err()
                .unwrap();
            assert_eq!(error.to_string(), message);
        }

        let prepared =
            prepare_periapsis(&periapsis_config(), token(), inbox.clone(), unset).unwrap();
        assert_eq!(
            prepared.listen,
            "127.0.0.1:3979".parse::<SocketAddr>().unwrap()
        );
        let error = prepare_periapsis(&periapsis_config(), token(), inbox.clone(), |key| {
            assert_eq!(key, "PERIAPSIS_LISTEN_ADDR");
            Ok("invalid".to_owned())
        })
        .err()
        .unwrap();
        assert_eq!(error.to_string(), "PERIAPSIS_LISTEN_ADDR is invalid");
        for exposed in ["0.0.0.0:3979", "192.0.2.7:3979", "[::]:3979"] {
            let error = prepare_periapsis(&periapsis_config(), token(), inbox.clone(), |_| {
                Ok(exposed.to_owned())
            })
            .err()
            .unwrap();
            assert!(
                matches!(error, PeriapsisStartError::ListenExposed),
                "{exposed}: {error}"
            );
        }
        let prepared = prepare_periapsis(&periapsis_config(), token(), inbox.clone(), |_| {
            Ok("[::1]:3979".to_owned())
        })
        .unwrap();
        assert!(prepared.listen.ip().is_loopback());
        let prepared = prepare_periapsis(&periapsis_config(), token(), inbox, |key| {
            assert_eq!(key, "PERIAPSIS_LISTEN_ADDR");
            Ok("127.0.0.1:0".to_owned())
        })
        .unwrap();
        assert_eq!(
            prepared.listen,
            "127.0.0.1:0".parse::<SocketAddr>().unwrap()
        );
    }

    #[tokio::test]
    async fn a_loaded_periapsis_adds_its_tool_and_its_listener_stops_on_cancel() {
        let dir = tempfile::tempdir().unwrap();
        let inbox = resident_inbox(&dir).await;
        let found = plugin(&periapsis_config(), &|_| Ok("token".to_owned())).unwrap();
        let loaded = (found.load)(inbox, |_| Ok("127.0.0.1:0".to_owned())).unwrap();
        assert_eq!(loaded.tools.len(), 1);
        let cancel = CancellationToken::new();
        cancel.cancel();
        (loaded.run)(cancel).await.unwrap();
    }
}
