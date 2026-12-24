//! A tracing [`Layer`] that forwards events as [`NotificationEvent::Trace`] values.
//!
//! Events captured by this layer are sent over an mpsc channel to the MCP
//! notification pipeline, where they appear as channel notifications with
//! `type="trace"` metadata — differentiated from Discord events.

use crate::discord::events::NotificationEvent;
use std::sync::Arc;
use tokio::sync::mpsc;
use tracing::Subscriber;
use tracing_subscriber::{EnvFilter, Layer, filter::LevelFilter, registry::LookupSpan, reload};

/// Whether log lines from `target` are Dione's own, the only ones the log
/// tools may show (#1157).
fn is_own_target(target: &str) -> bool {
    target
        .strip_prefix("dione")
        .is_some_and(|rest| rest.is_empty() || rest.starts_with("::"))
}

/// Builds the filter a tool asked for, for Dione's own lines only. A level
/// without a module is for all of Dione. Anything but a module of Dione's is
/// refused, spans included.
fn own_filter(filter: &str) -> Result<EnvFilter, String> {
    let mut directives = Vec::new();
    for directive in filter.split(',').map(str::trim) {
        if directive.is_empty() {
            continue;
        }
        if directive.parse::<LevelFilter>().is_ok() {
            directives.push(format!("dione={directive}"));
            continue;
        }
        let module = directive.split('=').next().unwrap_or_default();
        if directive.contains('[') || !is_own_target(module) {
            return Err(format!(
                "invalid filter: `{directive}` isn't a level or one of Dione's own modules, such as dione or dione::discord"
            ));
        }
        directives.push(directive.to_owned());
    }
    if directives.is_empty() {
        directives.push("dione=error".to_owned());
    }
    EnvFilter::try_new(directives.join(",")).map_err(|e| format!("invalid filter: {e}"))
}

// ── TraceLevelController ─────────────────────────────────────────────────────

type ReloadFn = Arc<dyn Fn(&str) -> Result<(), String> + Send + Sync>;

/// Type-erased controller for reloading tracing filters at runtime.
///
/// Wraps reload handles behind closures so the concrete subscriber type
/// doesn't leak into the server struct.
#[derive(Clone)]
pub struct TraceLevelController {
    reload_stderr: ReloadFn,
    reload_channel: ReloadFn,
}

impl TraceLevelController {
    /// Create a controller from two reload handles (type-erased via closures).
    pub fn new<S1, S2>(
        stderr_handle: reload::Handle<EnvFilter, S1>,
        channel_handle: reload::Handle<EnvFilter, S2>,
    ) -> Self
    where
        S1: Subscriber + 'static,
        S2: Subscriber + 'static,
    {
        Self {
            reload_stderr: reloader(stderr_handle),
            reload_channel: reloader(channel_handle),
        }
    }

    /// Create a no-op controller for tests.
    ///
    /// Still validates the filter string but doesn't apply it to any subscriber.
    pub fn noop() -> Self {
        Self {
            reload_stderr: Arc::new(|filter: &str| {
                own_filter(filter)?;
                Ok(())
            }),
            reload_channel: Arc::new(|filter: &str| {
                own_filter(filter)?;
                Ok(())
            }),
        }
    }

    /// Reload the stderr tracing filter.
    pub fn set_stderr_filter(&self, filter: &str) -> Result<(), String> {
        (self.reload_stderr)(filter)
    }

    /// Reload the channel-forwarding tracing filter.
    pub fn set_channel_filter(&self, filter: &str) -> Result<(), String> {
        (self.reload_channel)(filter)
    }
}

fn reloader<S: Subscriber + 'static>(handle: reload::Handle<EnvFilter, S>) -> ReloadFn {
    Arc::new(move |filter: &str| {
        handle
            .reload(own_filter(filter)?)
            .map_err(|e| format!("reload failed: {e}"))
    })
}

/// A tracing layer that sends Dione's own events onto the notification event
/// bus as [`NotificationEvent::Trace`]. Whatever its filter lets through, a
/// library's events never go to the session.
pub struct TracingChannelLayer {
    tx: mpsc::Sender<NotificationEvent>,
}

impl TracingChannelLayer {
    /// Create the layer over the bus that feeds the MCP notification stream,
    /// where trace events travel alongside Discord events.
    pub fn new(tx: mpsc::Sender<NotificationEvent>) -> Self {
        Self { tx }
    }
}

impl<S> Layer<S> for TracingChannelLayer
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        let metadata = event.metadata();
        if !is_own_target(metadata.target()) {
            return;
        }
        let level = *metadata.level();
        let target = metadata.target().to_string();

        let mut visitor = MessageVisitor::default();
        event.record(&mut visitor);
        let message = visitor.message.unwrap_or_default();

        let trace_event = NotificationEvent::Trace {
            level,
            target,
            message,
            fields: visitor.fields,
        };

        // Best-effort send: a full bus drops the event rather than block logging.
        let _ = self.tx.try_send(trace_event);
    }
}

/// Visitor that extracts the message field and any additional key-value pairs.
#[derive(Default)]
struct MessageVisitor {
    message: Option<String>,
    fields: Vec<(String, String)>,
}

impl tracing::field::Visit for MessageVisitor {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        let formatted = format!("{value:?}");
        if field.name() == "message" {
            self.message = Some(formatted);
        } else {
            self.fields.push((field.name().to_string(), formatted));
        }
    }

    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        if field.name() == "message" {
            self.message = Some(value.to_string());
        } else {
            self.fields
                .push((field.name().to_string(), value.to_string()));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tracing_subscriber::layer::SubscriberExt as _;

    /// The targets of the test events that reach the session under `filter`.
    fn forwarded(filter: EnvFilter) -> Vec<String> {
        let (tx, mut rx) = mpsc::channel(16);
        let layer = TracingChannelLayer::new(tx).with_filter(filter);
        tracing::subscriber::with_default(tracing_subscriber::registry().with(layer), || {
            tracing::trace!(target: "library::protocol", "not ours");
            tracing::trace!(target: "log", "not ours");
            tracing::error!(target: "dione_other", "not ours");
            tracing::trace!(target: "dione::discord::events", "ours");
            tracing::error!(target: "dione", "ours");
        });
        let mut targets = Vec::new();
        while let Ok(event) = rx.try_recv() {
            if let NotificationEvent::Trace { target, .. } = event {
                targets.push(target);
            }
        }
        targets
    }

    #[test]
    fn only_diones_own_lines_reach_the_session() {
        assert_eq!(
            forwarded(EnvFilter::new("trace")),
            ["dione::discord::events", "dione"]
        );
    }

    #[test]
    fn a_tool_filter_covers_only_diones_own_lines() {
        for (asked, built) in [
            ("trace", "dione=trace"),
            ("off", "dione=off"),
            ("", "dione=error"),
            (" dione=debug , ", "dione=debug"),
            (
                "dione::discord::events=trace",
                "dione::discord::events=trace",
            ),
        ] {
            assert_eq!(own_filter(asked).unwrap().to_string(), built, "{asked}");
        }
        assert_eq!(
            forwarded(own_filter("dione::discord=trace").unwrap()),
            ["dione::discord::events"]
        );
    }

    #[test]
    fn a_tool_filter_for_anything_else_is_refused() {
        for asked in [
            "library=trace",
            "dione=debug,library=trace",
            "d=trace",
            "dione_other=trace",
            "[span]=trace",
            "dione[span]=trace",
            "dione=loud",
        ] {
            assert!(own_filter(asked).is_err(), "{asked}");
        }
    }
}
