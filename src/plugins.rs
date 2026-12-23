//! Every plugin this Dione has.
//!
//! A plugin is code inside Dione, trusted like the rest of it. It has a name,
//! the setting that turns it on, and a function that takes the seat's inbox and
//! returns its tools and one background task.

use crate::{config::Config, delivery::Inbox, mcp::RegisteredTool};
use futures_util::future::BoxFuture;
use std::{env::VarError, error::Error, io};
use tokio_util::sync::CancellationToken;

/// Why a plugin refused to load.
pub(crate) type PluginError = Box<dyn Error + Send + Sync>;

/// Reads one environment variable.
pub(crate) type Environment<'a> = &'a dyn Fn(&str) -> Result<String, VarError>;

/// Builds a plugin over the seat's inbox.
pub(crate) type Load =
    Box<dyn FnOnce(Inbox, Environment<'_>) -> Result<Loaded, PluginError> + Send>;

/// A plugin's one background task. It runs until the token is cancelled.
pub(crate) type Run =
    Box<dyn FnOnce(CancellationToken) -> BoxFuture<'static, io::Result<()>> + Send>;

/// A plugin its settings turned on. `load` runs once the seat's inbox exists.
pub(crate) struct Enabled {
    /// The name in logs and errors.
    pub(crate) name: &'static str,
    /// The setting that turned the plugin on, named when it is refused.
    #[allow(dead_code, reason = "read only where a harness refuses plugins")]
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
