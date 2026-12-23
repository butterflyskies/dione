//! Keeps one plugin's crash or hang from the rest of Dione.
//!
//! Each plugin has one thread with its own runtime. It loads and runs there, and
//! so do its tool calls, so code that never yields takes one core and stops only
//! that plugin. Its inbox writes run as tasks on Dione's runtime, so a stuck
//! plugin never holds the inbox's lock. Dione waits a limited time for a plugin
//! to load and for each of its tools to answer.

use super::{Enabled, LoadEnvironment, Loaded, PluginError, Run};
use crate::{
    delivery::{Admission, Inbox, InboxError, InboxEvent, ResidentInbox},
    mcp::tool_registry::{
        McpTool, ToolCallError, ToolCallErrorKind, ToolDefinition, ToolDiscoveryContext,
    },
};
use chrono::{DateTime, Utc};
use futures_util::future::BoxFuture;
use serde_json::Value;
use std::{future::Future, io, panic::resume_unwind, sync::Arc, thread, time::Duration};
use thiserror::Error;
use tokio::{
    runtime::{Builder, Handle},
    sync::oneshot,
    task::JoinError,
    time::timeout,
};
use tokio_util::{
    sync::{CancellationToken, DropGuard},
    task::AbortOnDropHandle,
};

/// How long shutdown waits for a plugin's task before giving up on it. Periapsis
/// gives its own connections 15 s.
pub(crate) const STOP_LIMIT: Duration = Duration::from_secs(20);

/// How long Dione waits for a plugin to load and to answer.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Limits {
    /// For `load` to return.
    pub(crate) load: Duration,
    /// For one tool call to answer. Oh My Pi gives up on an MCP call after 30 s
    /// by default, and calls are answered one at a time, so this leaves a reply
    /// queued behind a stuck call 10 s. A healthy Periapsis call takes
    /// milliseconds; one could only pass the limit if several writes each nearly
    /// hit their own 10 s limit, and then the outcome really is unknown and the
    /// handle still cannot be spent twice.
    pub(crate) call: Duration,
}

impl Limits {
    pub(crate) const DEFAULT: Self = Self {
        load: Duration::from_secs(10),
        call: Duration::from_secs(20),
    };
}

/// Loads `plugin` on a thread of its own, guards its tools, and binds its task
/// to that thread.
///
/// `None` means it panicked or did not load in time, and Dione starts without
/// it. An error is the plugin refusing its settings, which stops startup.
pub(crate) async fn load(
    plugin: Enabled,
    inbox: Inbox,
    environment: LoadEnvironment,
    limits: Limits,
) -> Result<Option<Loaded>, PluginError> {
    let Enabled { id, name, load, .. } = plugin;
    let thread = PluginThread::start(id).await?;
    let inbox = Inbox::new(CoreInbox {
        inbox,
        core: Handle::current(),
    });
    let loading = thread.spawn(async move { load(inbox, environment) });
    match timeout(limits.load, loading).await {
        Ok(Ok(loaded)) => Ok(Some(thread.host(id, name, loaded?, limits.call))),
        Ok(Err(_)) => {
            tracing::error!(
                plugin = name,
                "plugin panicked while loading; starting without it"
            );
            Ok(None)
        }
        Err(_) => {
            tracing::error!(
                plugin = name,
                "plugin did not load in time; starting without it"
            );
            Ok(None)
        }
    }
}

/// One plugin's thread and the runtime on it. The thread ends once every clone
/// is dropped. One stuck in a plugin stays until the process exits.
#[derive(Clone)]
struct PluginThread {
    runtime: Handle,
    _stop: Arc<DropGuard>,
}

impl PluginThread {
    async fn start(id: &str) -> io::Result<Self> {
        let stop = CancellationToken::new();
        let stopped = stop.clone();
        let (ready, started) = oneshot::channel();
        // The runtime is built, run and dropped on its own thread: dropping one
        // inside async code panics.
        thread::Builder::new()
            .name(format!("plugin-{id}"))
            .spawn(
                move || match Builder::new_current_thread().enable_all().build() {
                    Ok(runtime) => {
                        if ready.send(Ok(runtime.handle().clone())).is_ok() {
                            runtime.block_on(stopped.cancelled());
                        }
                    }
                    Err(error) => {
                        let _ = ready.send(Err(error));
                    }
                },
            )?;
        let runtime = started.await.map_err(io::Error::other)??;
        Ok(Self {
            runtime,
            _stop: Arc::new(stop.drop_guard()),
        })
    }

    /// Runs `work` on this thread. Dropping the handle aborts it.
    fn spawn<T: Send + 'static>(
        &self,
        work: impl Future<Output = T> + Send + 'static,
    ) -> AbortOnDropHandle<T> {
        AbortOnDropHandle::new(self.runtime.spawn(work))
    }

    /// `loaded`, with every tool guarded and its task run on this thread.
    fn host(self, id: &'static str, name: &'static str, loaded: Loaded, limit: Duration) -> Loaded {
        let Loaded { tools, run } = loaded;
        let tools = tools
            .into_iter()
            .map(|tool| {
                tool.wrapped(|inner| {
                    Arc::new(Guarded {
                        id,
                        inner,
                        thread: self.clone(),
                        limit,
                    })
                })
            })
            .collect();
        let run: Run = Box::new(
            move |cancel: CancellationToken| -> BoxFuture<'static, io::Result<()>> {
                let task = self.spawn(async move { run(cancel).await });
                Box::pin(async move {
                    // The thread lives for as long as its task is waited on.
                    let _thread = self;
                    match task.await {
                        Ok(ended) => ended,
                        Err(lost) => match lost.try_into_panic() {
                            // Passed on, so the supervisor sees a panic.
                            Ok(panic) => {
                                tracing::error!(plugin = name, "plugin task panicked");
                                resume_unwind(panic)
                            }
                            Err(lost) => Err(io::Error::other(lost)),
                        },
                    }
                })
            },
        );
        Loaded { tools, run }
    }
}

/// A plugin's tool: its reply handle is checked, then it runs on the plugin's
/// thread under a time limit.
struct Guarded {
    id: &'static str,
    inner: Arc<dyn McpTool>,
    thread: PluginThread,
    limit: Duration,
}

impl Guarded {
    /// A reply handle names its plugin by its prefix. Checked before the plugin
    /// runs, so a handle sent to the wrong plugin spends nothing.
    fn check_handle(&self, arguments: &Value) -> Result<(), ToolCallError> {
        let own = |handle: &Value| {
            handle
                .as_str()
                .and_then(|handle| handle.strip_prefix(self.id))
                .is_some_and(|rest| rest.starts_with('-'))
        };
        match arguments.get("reply_handle") {
            Some(handle) if !own(handle) => Err(ToolCallError {
                kind: ToolCallErrorKind::Arguments(Box::new(ForeignHandle(self.id))),
            }),
            Some(_) | None => Ok(()),
        }
    }

    async fn answer(&self, arguments: &Value) -> Result<Value, ToolCallError> {
        self.check_handle(arguments)?;
        let inner = Arc::clone(&self.inner);
        let arguments = arguments.clone();
        let call = self
            .thread
            .spawn(async move { inner.call(&arguments).await });
        let failure = match timeout(self.limit, call).await {
            Ok(Ok(answer)) => return answer,
            Ok(Err(lost)) => match lost.try_into_panic() {
                // Passed on to the request handler, which answers every tool
                // panic the same way.
                Ok(panic) => resume_unwind(panic),
                Err(lost) => CallFailure::Stopped(lost),
            },
            Err(_) => CallFailure::Unanswered(self.limit),
        };
        Err(ToolCallError {
            kind: ToolCallErrorKind::Execution(Box::new(failure)),
        })
    }
}

impl McpTool for Guarded {
    fn present_definition(
        &self,
        definition: &ToolDefinition,
        context: ToolDiscoveryContext,
    ) -> Value {
        self.inner.present_definition(definition, context)
    }

    fn call<'a>(&'a self, arguments: &'a Value) -> BoxFuture<'a, Result<Value, ToolCallError>> {
        Box::pin(self.answer(arguments))
    }
}

#[derive(Debug, Error)]
#[error("reply_handle is not for this tool: it does not start with `{0}-`")]
struct ForeignHandle(&'static str);

/// Why a guarded call has no answer from its plugin.
#[derive(Debug, Error)]
enum CallFailure {
    #[error(
        "outcome unknown: the plugin did not answer within {0:?}, so the call may or may not have taken effect"
    )]
    Unanswered(Duration),
    #[error("outcome unknown: the plugin's thread stopped during the call")]
    Stopped(#[source] JoinError),
}

/// The seat's inbox as a plugin sees it. Every write runs as a task on Dione's
/// runtime: the inbox's lock goes to its first waiter before that waiter runs,
/// so a waiter on a stuck plugin's thread would keep it for good.
struct CoreInbox {
    inbox: Inbox,
    core: Handle,
}

impl ResidentInbox for CoreInbox {
    fn admit(
        &self,
        event: InboxEvent,
        deliver_after: Option<DateTime<Utc>>,
    ) -> BoxFuture<'_, Result<Admission, InboxError>> {
        let inbox = self.inbox.clone();
        Box::pin(async move {
            let write = self
                .core
                .spawn(async move { inbox.admit_held(event, deliver_after).await });
            match write.await {
                Ok(admitted) => admitted,
                Err(lost) => Ok(Admission::CompletionUnknown(Box::new(lost))),
            }
        })
    }
}

#[cfg(test)]
pub(crate) mod test_support {
    //! Plugins that misbehave on demand.
    use super::*;
    use crate::mcp::{RegisteredTool, ToolName};
    use serde_json::json;
    use std::{
        env::VarError,
        sync::atomic::{AtomicBool, Ordering},
        time::Instant,
    };

    /// A tool named `name` that `handler` answers.
    pub(crate) fn tool(name: &str, handler: impl McpTool + 'static) -> RegisteredTool {
        let definition = ToolDefinition::new(
            ToolName::new(name).unwrap(),
            "Test tool",
            json!({"type": "object"}),
        );
        RegisteredTool::new(definition, Arc::new(handler))
    }

    /// A plugin named `id` with these tools and an idle task.
    pub(crate) fn serving(id: &'static str, tools: Vec<RegisteredTool>) -> Enabled {
        plugin(id, move |_| Ok(Loaded { tools, ..idle() }))
    }

    /// A plugin named `id` that loads as `load` says.
    pub(crate) fn plugin(
        id: &'static str,
        load: impl FnOnce(Inbox) -> Result<Loaded, PluginError> + Send + 'static,
    ) -> Enabled {
        Enabled {
            id,
            name: id,
            switch: "TEST_PLUGIN",
            load: Box::new(move |inbox: Inbox, _: LoadEnvironment| load(inbox)),
        }
    }

    /// No tools, and a task that ends when cancelled.
    pub(crate) fn idle() -> Loaded {
        Loaded {
            tools: Vec::new(),
            run: Box::new(
                |cancel: CancellationToken| -> BoxFuture<'static, io::Result<()>> {
                    Box::pin(async move {
                        cancel.cancelled().await;
                        Ok(())
                    })
                },
            ),
        }
    }

    /// A plugin's environment with nothing set.
    pub(crate) fn no_environment(_: &str) -> Result<String, VarError> {
        Err(VarError::NotPresent)
    }

    /// An inbox for a plugin that admits nothing.
    pub(crate) fn no_inbox() -> Inbox {
        struct NoInbox;
        impl ResidentInbox for NoInbox {
            fn admit(
                &self,
                _: InboxEvent,
                _: Option<DateTime<Utc>>,
            ) -> BoxFuture<'_, Result<Admission, InboxError>> {
                Box::pin(async { Ok(Admission::Committed) })
            }
        }
        Inbox::new(NoInbox)
    }

    /// Releases its loop when dropped.
    pub(crate) struct Release(Arc<AtomicBool>);

    impl Drop for Release {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    /// A call that holds its thread without yielding, as a looping bug does. It
    /// returns when the `Release` drops, or after 20 s so that a failing test
    /// still ends.
    pub(crate) fn looping() -> (Release, impl Fn() + Send + Sync + 'static) {
        let released = Arc::new(AtomicBool::new(false));
        let release = Release(released.clone());
        let spin = move || {
            let started = Instant::now();
            while !released.load(Ordering::SeqCst) && started.elapsed() < Duration::from_secs(20) {
                thread::sleep(Duration::from_millis(5));
            }
        };
        (release, spin)
    }
}

#[cfg(test)]
#[path = "contain_tests.rs"]
mod tests;
