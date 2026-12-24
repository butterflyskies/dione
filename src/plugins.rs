//! Every plugin this Dione has.
//!
//! A plugin is code inside Dione, trusted like the rest of it. It has an id, a
//! name, the setting that turns it on, and a function that takes the seat's
//! inbox and returns its tools and one background task. [`contain`] keeps its
//! crash or hang from the rest of Dione.

pub(crate) mod contain;

use crate::{config::Config, delivery::Inbox, mcp::RegisteredTool};
use futures_util::future::BoxFuture;
use std::{env::VarError, error::Error, io};
use tokio_util::sync::CancellationToken;

/// Why a plugin refused to load.
pub(crate) type PluginError = Box<dyn Error + Send + Sync>;

/// Reads one environment variable.
pub(crate) type Environment<'a> = &'a dyn Fn(&str) -> Result<String, VarError>;

/// Reads one environment variable from a plugin's own thread.
pub(crate) type LoadEnvironment = fn(&str) -> Result<String, VarError>;

/// Builds a plugin over the seat's inbox. It runs on the plugin's thread.
pub(crate) type Load =
    Box<dyn FnOnce(Inbox, LoadEnvironment) -> Result<Loaded, PluginError> + Send>;

/// A plugin's one background task. It runs until the token is cancelled.
pub(crate) type Run =
    Box<dyn FnOnce(CancellationToken) -> BoxFuture<'static, io::Result<()>> + Send>;

/// A plugin its settings turned on. `load` runs once the seat's inbox exists.
pub(crate) struct Enabled {
    /// Names the plugin's thread, and starts its reply handles.
    pub(crate) id: &'static str,
    /// The name in logs and errors.
    pub(crate) name: &'static str,
    /// The setting that turned the plugin on, named when it is refused.
    pub(crate) switch: &'static str,
    pub(crate) load: Load,
}

/// What a loaded plugin adds to Dione.
pub(crate) struct Loaded {
    pub(crate) tools: Vec<RegisteredTool>,
    pub(crate) run: Run,
}

/// A plugin Dione knows, whether or not this build has it, so that a config
/// and a token written for it still make sense without it.
struct Known {
    /// Its name in `[plugins] off` and the name of its config section.
    id: &'static str,
    /// The environment variable that turns it on.
    switch: &'static str,
    /// `None` when this build leaves the plugin out.
    find: Option<Find>,
}

type Find = fn(&Config, Environment<'_>) -> Option<Enabled>;

static KNOWN: [Known; 1] = [Known {
    id: "periapsis",
    switch: "PERIAPSIS_BODY_TOKEN",
    #[cfg(feature = "periapsis")]
    find: Some(periapsis),
    #[cfg(not(feature = "periapsis"))]
    find: None,
}];

#[cfg(feature = "periapsis")]
fn periapsis(config: &Config, environment: Environment<'_>) -> Option<Enabled> {
    crate::periapsis::plugin(&config.periapsis, environment)
}

/// The ids `[plugins] off` can name.
pub(crate) fn ids() -> impl Iterator<Item = &'static str> {
    KNOWN.iter().map(|plugin| plugin.id)
}

/// The plugins this seat runs: those its settings turned on, less those
/// `[plugins] off` names. Each switch is read once, here.
pub(crate) fn enabled(config: &Config, environment: Environment<'_>) -> Vec<Enabled> {
    let off = &config.plugins.off;
    for name in off {
        if !ids().any(|id| id == name.as_str()) {
            tracing::warn!("[plugins] off names {name:?}, which is not a plugin Dione knows");
        }
    }
    KNOWN
        .iter()
        .filter(|plugin| !off.contains(plugin.id))
        .filter_map(|plugin| match plugin.find {
            Some(find) => find(config, environment),
            None => {
                if !matches!(environment(plugin.switch), Err(VarError::NotPresent)) {
                    tracing::warn!(
                        "{} is set, but this Dione was built without the {} plugin",
                        plugin.switch,
                        plugin.id
                    );
                }
                None
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        io::{self, Write},
        sync::{Arc, Mutex},
    };

    const TOKEN: (&str, &str) = ("PERIAPSIS_BODY_TOKEN", "old-token");

    #[derive(Clone, Default)]
    struct Log(Arc<Mutex<Vec<u8>>>);

    impl Write for Log {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    /// The plugins `enabled` returns for `config`, and what it logs.
    fn enable(config: &str, variables: &[(&str, &str)]) -> (Vec<&'static str>, String) {
        let config: Config = toml::from_str(config).unwrap();
        let log = Log::default();
        let writer = log.clone();
        crate::harness::test_support::ask_every_subscriber();
        let subscriber = tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish();
        let names = tracing::subscriber::with_default(subscriber, || {
            enabled(&config, &|key| {
                variables
                    .iter()
                    .find(|(name, _)| *name == key)
                    .map(|(_, value)| (*value).to_owned())
                    .ok_or(VarError::NotPresent)
            })
            .into_iter()
            .map(|plugin| plugin.name)
            .collect::<Vec<_>>()
        });
        let log = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
        (names, log)
    }

    #[cfg(feature = "periapsis")]
    #[test]
    fn a_plugin_turned_off_stays_off_with_its_token_set() {
        assert_eq!(enable("", &[TOKEN]).0, ["Periapsis"]);
        let (names, log) = enable("[plugins]\noff = ['periapsis']", &[TOKEN]);
        assert!(names.is_empty(), "{names:?}");
        assert!(log.is_empty(), "{log}");
    }

    #[test]
    fn a_name_in_off_that_dione_does_not_know_is_warned_about() {
        let (_, log) = enable("[plugins]\noff = ['periapsiss']", &[]);
        assert!(log.contains("WARN") && log.contains("periapsiss"), "{log}");
        let (_, log) = enable("[plugins]\noff = ['periapsis']", &[]);
        assert!(log.is_empty(), "{log}");
    }

    #[cfg(not(feature = "periapsis"))]
    #[test]
    fn a_token_for_a_plugin_this_build_lacks_is_warned_about_once() {
        let (names, log) = enable("", &[TOKEN]);
        assert!(names.is_empty(), "{names:?}");
        assert_eq!(log.matches("PERIAPSIS_BODY_TOKEN").count(), 1, "{log}");
        assert!(log.contains("built without"), "{log}");
        let (_, log) = enable("", &[]);
        assert!(log.is_empty(), "{log}");
        let (_, log) = enable("[plugins]\noff = ['periapsis']", &[TOKEN]);
        assert!(log.is_empty(), "{log}");
    }

    #[test]
    fn no_plugin_id_holds_a_hyphen_so_no_reply_handle_fits_two() {
        for id in ids() {
            assert!(!id.contains('-'), "{id}");
        }
        // The id that guards reply handles is the one `[plugins] off` names.
        for plugin in enabled(&Config::default(), &|_| Ok("set".to_owned())) {
            assert!(ids().any(|id| id == plugin.id), "{}", plugin.id);
        }
    }
}
