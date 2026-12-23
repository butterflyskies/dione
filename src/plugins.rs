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

/// The plugins this seat's settings turned on. Each switch is read once, here.
pub(crate) fn enabled(config: &Config, environment: Environment<'_>) -> Vec<Enabled> {
    [crate::periapsis::plugin(&config.periapsis, environment)]
        .into_iter()
        .flatten()
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_plugin_id_holds_a_hyphen_so_no_reply_handle_fits_two() {
        let plugins = enabled(&Config::default(), &|_| Ok("set".to_owned()));
        assert!(!plugins.is_empty());
        for plugin in plugins {
            assert!(!plugin.id.contains('-'), "{}", plugin.id);
        }
    }
}
