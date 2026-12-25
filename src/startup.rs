//! Process startup, offline commands, and ordered shutdown.
mod error;
use crate::{
    attention::control::AttentionCommand,
    discord::events::{Handler, NotificationEvent},
    harness::{
        AttentionPolicy, CodexSessionOptions, HarnessSelection, HarnessSession,
        HarnessSessionError, supervise,
    },
    mcp::server::{DioneServer, StdioEnd},
    no_rly::ConsentGate,
    plugins::{Enabled, LoadEnvironment, Loaded, contain},
    slack::{SlackApi, SlackBridge, SlackEndpoints, SlackPolicySource},
    state::SharedState,
    teams::{
        AdmissionPolicy,
        edge::TeamsEdge,
        runtime::{TeamsReplyAuthority, TeamsResidentBridge},
    },
    tracing_channel::{TraceLevelController, TracingChannelLayer},
};
use camino::{Utf8Path, Utf8PathBuf};
use clap::Parser;
pub use error::{SecretEnvironmentError, StartupError, StartupErrorKind};
use secrecy::SecretString;
use std::{
    env,
    fmt::Display,
    future::Future,
    net::{AddrParseError, SocketAddr},
    sync::{
        Arc,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    sync::{RwLock, mpsc},
    task::{JoinError, JoinHandle},
    time::{Instant, interval, timeout_at},
};
use tokio_util::sync::CancellationToken;
use tracing_subscriber::{EnvFilter, prelude::*, reload};

/// Discord MCP channel server for Claude Code, Codex, and Oh My Pi.
#[derive(Parser)]
#[command(version, about)]
struct Cli {
    /// Tracing filter level (e.g. "info", "debug", "dione=debug,serenity=warn")
    #[arg(long, default_value = "dione=info")]
    log_level: String,

    /// Path to config file (overrides default <state_dir>/config.toml)
    #[arg(long)]
    config: Option<Utf8PathBuf>,

    /// Path to a log file for persistent structured logs
    #[arg(long, env = "DIONE_LOG_FILE")]
    log_file: Option<Utf8PathBuf>,

    /// Agent harness transport for inbound Discord events
    #[arg(long, value_enum, default_value_t = HarnessSelection::ClaudeCode)]
    mode: HarnessSelection,

    /// Codex app-server Unix socket (defaults to the managed daemon socket)
    #[arg(long)]
    codex_app_server_socket: Option<Utf8PathBuf>,

    /// Exact Codex thread to receive Discord events (defaults to CODEX_THREAD_ID)
    #[arg(long)]
    codex_thread_id: Option<crate::codex::CodexThreadId>,

    /// Operator-owned Unix socket for the minimum resident queue/publication API
    #[arg(long)]
    resident_control_socket: Option<Utf8PathBuf>,

    /// Execute an attention JSON command file (or - for stdin) without starting the gateway.
    /// Metadata commands require exclusive store ownership; use MCP while the daemon runs.
    #[arg(long)]
    attention_command: Option<Utf8PathBuf>,
}

struct PreparedTeams {
    bridge: Arc<TeamsResidentBridge>,
    listen: SocketAddr,
}

/// Runs the application once after the runtime and error reporter are installed.
///
/// This initializes process globals and is not a reentrant entry point.
pub async fn run() -> Result<(), StartupError> {
    let cli = Cli::parse();

    if let Some(config_path) = cli.config {
        crate::config::set_config_path(config_path);
    }

    let (event_tx, event_rx) = mpsc::channel::<NotificationEvent>(256);

    let stderr_filter = log_filter(&cli.log_level)?;
    let (stderr_filter_layer, stderr_reload_handle) = reload::Layer::new(stderr_filter);

    let stderr_layer = tracing_subscriber::fmt::layer()
        .with_writer(std::io::stderr)
        .with_filter(stderr_filter_layer);

    let file_layer = if let Some(ref log_file_path) = cli.log_file {
        let file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(log_file_path.as_std_path())
            .map_err(|source| StartupErrorKind::LogFile {
                path: log_file_path.clone(),
                source,
            })?;
        let file_filter = log_filter(&cli.log_level)?;
        Some(
            tracing_subscriber::fmt::layer()
                .with_writer(std::sync::Mutex::new(file))
                .with_ansi(false)
                .with_filter(file_filter),
        )
    } else {
        None
    };

    let channel_layer = TracingChannelLayer::new(event_tx.clone());
    let channel_filter = EnvFilter::try_new("off").map_err(StartupErrorKind::ChannelFilter)?;
    let (channel_filter_layer, channel_reload_handle) = reload::Layer::new(channel_filter);

    tracing_subscriber::registry()
        .with(stderr_layer)
        .with(file_layer)
        .with(channel_layer.with_filter(channel_filter_layer))
        .try_init()
        .map_err(StartupErrorKind::Tracing)?;

    let state_dir = crate::config::state_dir();
    let (config, config_warning) = crate::config::ConfigRuntime::new(state_dir.clone())
        .startup_load(crate::config::NoLkgPolicy::default())
        .await
        .map_err(StartupErrorKind::Config)?;
    if let Some(warning) = config_warning {
        tracing::warn!(warning = %warning, "config loaded with a startup warning");
    }
    let pre_send_pipeline =
        crate::pre_send::production_pipeline().map_err(StartupErrorKind::Observe)?;
    crate::pre_send::install_pipeline(Some(pre_send_pipeline));

    let mute_store = crate::mute_store::init_global(
        crate::mute_store::MuteStore::load(&state_dir)
            .await
            .map_err(StartupErrorKind::Mute)?,
    );

    let authority_module = crate::core::ModuleInstanceId::new(
        crate::core::ProviderId::new("discord").map_err(StartupErrorKind::ModuleIdentity)?,
        crate::core::ModuleSlotId::new("primary").map_err(StartupErrorKind::ModuleIdentity)?,
    );

    if let Some(path) = &cli.attention_command {
        return run_attention_command(
            path,
            &state_dir,
            &config,
            cli.mode.attention_policy(),
            authority_module,
        )
        .await;
    }

    let expiry_handle = mute_store.spawn_expiry_task();

    tracing::info!(
        ?state_dir,
        dm_policy = ?config.access.dm_policy,
        "dione starting"
    );

    let platforms = EnabledPlatforms::read(|key| env::var(key));
    let teams_or_slack_enabled =
        platforms.teams_app_id.is_some() || platforms.slack_app_token.is_some();
    let ci_enabled = config.raw.ci.is_some();
    let plugins = crate::plugins::enabled(&config.raw, &|key| env::var(key));
    let resident_enabled = teams_or_slack_enabled || ci_enabled || !plugins.is_empty();
    let token = crate::config::resolve_token(&config);
    if token.is_none() && !resident_enabled {
        return Err(StartupErrorKind::DiscordToken.into());
    }

    let cancel = CancellationToken::new();
    let state = crate::state::restored_state(&state_dir).await;
    let queue = Arc::new(tokio::sync::Mutex::new(crate::queue::AccessQueue::load(
        &state_dir,
    )));

    crate::config_watcher::spawn(state_dir.clone(), event_tx.clone(), cancel.clone());

    validate_teams_control(
        cli.mode,
        teams_or_slack_enabled || ci_enabled,
        plugins.first().map(|plugin| plugin.switch),
        cli.resident_control_socket.as_deref(),
    )?;
    let session = cli
        .mode
        .prepare(
            &state_dir,
            CodexSessionOptions::new(
                cli.codex_app_server_socket,
                cli.codex_thread_id,
                crate::codex::LegacyDiscordScope::new(authority_module.clone()),
            ),
            resident_enabled,
        )
        .await?;
    let ci = prepare_ci(&session, &state_dir, config.raw.ci.as_ref(), |key| {
        env::var(key)
    })
    .await?;
    let teams = prepare_teams(
        &session,
        &state_dir,
        &config.raw.teams,
        platforms.teams_app_id,
        |key| env::var(key),
    )
    .await?;
    let slack = prepare_slack(
        &session,
        &state_dir,
        &config,
        queue.clone(),
        platforms.slack_app_token,
        |key| env::var(key),
    )
    .await?;
    let plugins = load_plugins(
        &session,
        plugins,
        |key| env::var(key),
        contain::Limits::DEFAULT,
    )
    .await?;
    if token.is_none() && ci.is_none() && teams.is_none() && slack.is_none() && plugins.is_empty() {
        return Err(StartupErrorKind::NoPlatformLoaded.into());
    }

    let pronoun_service = if config.raw.pronouns.enabled {
        Some(std::sync::Arc::new(crate::pronouns::PronounService::new(
            config.pronoun_excluded.clone(),
            config.raw.pronouns.deadline_ms,
            std::time::Duration::from_secs(config.raw.pronouns.cache_ttl_seconds),
        )))
    } else {
        None
    };

    let nameplate_service = if let Some(url) = config.raw.nameplates.source() {
        Some(std::sync::Arc::new(
            crate::nameplates::NameplateService::new(
                url,
                config.raw.nameplates.deadline_ms,
                std::time::Duration::from_secs(config.raw.nameplates.cache_ttl_seconds),
                &config.raw.nameplates.exclude_for,
            ),
        ))
    } else {
        if config.raw.nameplates.enabled {
            tracing::info!("nameplates are off: [nameplates] url is not set");
        }
        None
    };

    let ingress_ledger = std::sync::Arc::new(crate::ingress_ledger::IngressLedger::new());
    // Before delivery starts, which takes messages out of the inbox.
    ingress_ledger.note_queued(session.queued_messages().await);

    let pk_resolver = std::sync::Arc::new(crate::pluralkit::PkResolver::with_defaults());

    let (shared_presence, server_presence) = crate::discord::presence::wire_shared_presence();
    let handler = Handler {
        state: state.clone(),
        queue: queue.clone(),
        tx: event_tx.clone(),
        state_dir: state_dir.clone(),
        bot_user_id: AtomicU64::new(0),
        presence: shared_presence,
        pronoun_service,
        nameplate_service,
        ingress_ledger: ingress_ledger.clone(),
        pk_resolver,
        observation: crate::discord::observation::ObservationIngress::disabled(
            authority_module.clone(),
        ),
    };

    let mut discord_client = match &token {
        Some(token) => Some(
            crate::discord::client::build_client(token, handler)
                .await
                .map_err(|source| StartupErrorKind::Discord(Box::new(source)))?,
        ),
        None => {
            tracing::info!("no Discord token configured; running without Discord");
            None
        }
    };
    // Held until this function returns, as the connection is.
    let token_lock = token.as_deref().map(|token| {
        let home = env::var_os("HOME").map(std::path::PathBuf::from);
        crate::second_process::join(home.as_deref(), token)
    });
    let shared_token = token_lock
        .as_ref()
        .is_some_and(|lock| lock.shared_with_another);
    if shared_token {
        tracing::warn!("{}", crate::second_process::WARNING);
    }
    // Without Discord this handle never sends: the Discord tools are removed below.
    let http = discord_client.as_ref().map_or_else(
        || Arc::new(serenity::http::Http::new("")),
        |client| client.http.clone(),
    );

    let trace_controller = TraceLevelController::new(stderr_reload_handle, channel_reload_handle);
    let server = DioneServer::new(
        state.clone(),
        queue.clone(),
        http,
        state_dir.clone(),
        trace_controller,
        session.connection(),
        Arc::new(crate::no_rly::consent::ConsentGate::new(&state_dir)),
        ingress_ledger,
        authority_module,
        Some(event_tx.clone()),
    )
    .await
    .map_err(StartupErrorKind::McpServer)?
    .with_presence(server_presence)
    .with_slack(slack.clone())
    .with_shared_token(shared_token);

    let holds = server.no_rly().clone();
    let running_session = session
        .start(
            crate::config::subscribe_config(),
            server.attention.clone(),
            cancel.clone(),
        )
        .await?;
    let teams_reply = teams.as_ref().map(|prepared| {
        let authority: Arc<dyn TeamsReplyAuthority> = prepared.bridge.clone();
        authority
    });
    let mut tools =
        crate::teams::mcp_tools(teams_reply).map_err(StartupErrorKind::ModuleToolDefinition)?;
    tools.extend(
        crate::slack::mcp_tools(slack.clone(), server.no_rly().clone(), &state_dir)
            .map_err(StartupErrorKind::ModuleToolDefinition)?,
    );
    if let Some(prepared) = &ci {
        tools.extend(
            prepared
                .tools()
                .map_err(StartupErrorKind::ModuleToolDefinition)?,
        );
    }
    let mut plugin_tasks = Vec::new();
    for (name, loaded) in plugins {
        tools.extend(loaded.tools);
        plugin_tasks.push((name, loaded.run));
    }
    let server = if discord_client.is_some() {
        server
    } else {
        server.without_discord_tools()
    };
    let server = Arc::new(
        server
            .with_module_tools(tools)
            .map_err(StartupErrorKind::ModuleToolRegistration)?,
    );

    // CI is an owned worker, not a platform ingress: it only reports jobs a seat
    // asked about, so it doesn't count as a live platform. Its failure or panic
    // stops the process.
    let ci_handle = ci.map(|prepared| {
        let process_shutdown = cancel.clone();
        tokio::spawn(async move {
            let work = prepared.run(process_shutdown.clone());
            if let Err(error) =
                supervise(process_shutdown.child_token(), process_shutdown, work).await
            {
                tracing::error!(%error, "CI listener failed");
            }
        })
    });

    let ingresses = PlatformIngresses::new(
        [teams.is_some(), slack.is_some(), discord_client.is_some()]
            .into_iter()
            .filter(|enabled| *enabled)
            .count()
            + plugin_tasks.len(),
        cancel.clone(),
    );
    let teams_handle = teams.as_ref().map(|prepared| {
        ingresses.spawn(
            "Teams",
            crate::teams::runtime::run_listener(
                prepared.bridge.clone(),
                prepared.listen,
                cancel.clone(),
            ),
        )
    });
    let slack_handle = slack.clone().map(|bridge| {
        ingresses.spawn(
            "Slack",
            crate::slack::runtime::run_socket_mode(bridge, cancel.clone()),
        )
    });
    let plugin_handles = plugin_tasks
        .into_iter()
        .map(|(name, run)| (name, ingresses.spawn(name, run(cancel.clone()))))
        .collect();

    // Resident control is an owned worker, not a platform ingress: its failure
    // or panic stops the process.
    let resident_control_handle = cli.resident_control_socket.map(|socket_path| {
        let control =
            crate::mcp::server::run_resident_control(server.clone(), socket_path, cancel.clone());
        let process_shutdown = cancel.clone();
        tokio::spawn(async move {
            if let Err(error) =
                supervise(process_shutdown.child_token(), process_shutdown, control).await
            {
                tracing::error!(%error, "resident control server failed");
            }
        })
    });
    let stdio_exit_policy = cli
        .mode
        .stdio_exit_policy(resident_control_handle.is_some());

    let mut coordination_rx = crate::coordination::subscribe_shared();
    let coordination_tx = event_tx.clone();
    tokio::spawn(async move {
        loop {
            let event = match coordination_rx.recv().await {
                Ok(event) => event,
                Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped)) => {
                    tracing::warn!(skipped, "claim-once: coordination events dropped (lagged)");
                    continue;
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
            };
            if coordination_tx
                .send(NotificationEvent::Coordination(event))
                .await
                .is_err()
            {
                break;
            }
        }
    });

    let prune_queue = queue.clone();
    let prune_expiry = Duration::from_secs(config.access_requests.expiry_seconds);
    let cancel_prune = cancel.clone();
    tokio::spawn(async move {
        let mut ticker = interval(Duration::from_secs(60));
        loop {
            tokio::select! {
                biased;
                _ = cancel_prune.cancelled() => break,
                _ = ticker.tick() => {
                    prune_queue.lock().await.prune_expired(prune_expiry);
                }
            }
        }
    });

    let discord_handle = discord_client
        .take()
        .map(|mut client| ingresses.spawn("Discord", async move { client.start().await }));

    let mcp_handle = tokio::spawn(crate::mcp::server::run(
        server,
        event_rx,
        cancel.clone(),
        stdio_exit_policy,
    ));

    // SIGTERM (service managers, container stop) must take the same graceful
    // path as SIGINT so the no_rly sweeper drains pending handles into the
    // journal before exit.
    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .map_err(StartupErrorKind::Signal)?;
    let trigger = await_stop(
        async move {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => "SIGINT",
                _ = sigterm.recv() => "SIGTERM",
            }
        },
        &cancel,
    )
    .await;

    expiry_handle.abort();
    if let Some(handle) = discord_handle {
        handle.abort();
    }
    let stdio = drain_shutdown(
        teams_handle,
        slack_handle,
        plugin_handles,
        resident_control_handle,
        mcp_handle,
        async {
            if let Some(handle) = ci_handle
                && let Err(error) = handle.await
            {
                tracing::error!(%error, "CI listener drain failed");
            }
            if let Some(prepared) = teams {
                prepared.bridge.drain_replies().await;
            }
            if let Some(bridge) = slack {
                bridge.drain_replies().await;
            }
        },
        end_session(running_session.shutdown(), &holds),
    )
    .await?;

    stop_outcome(trigger, stdio)?;
    tracing::info!("dione stopped");
    Ok(())
}

/// The first stop request recorded. This is not which event the OS saw first:
/// a signal can be pending before its handler runs.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum StopTrigger {
    /// SIGINT or SIGTERM, handled while the shutdown token was still clear.
    Signal,
    /// A task cancelled the shared process shutdown token.
    Cancellation,
}

/// Waits for the first stop request and stops the process. A signal counts
/// only if the handler sees the shutdown token still clear. The check
/// and the result are in this task, so nothing can read a decision before it
/// is made. When both are ready the cancellation wins, so an ambiguous order
/// exits non-zero.
async fn await_stop(
    signal: impl Future<Output = &'static str>,
    process_shutdown: &CancellationToken,
) -> StopTrigger {
    let trigger = tokio::select! {
        biased;
        () = process_shutdown.cancelled() => StopTrigger::Cancellation,
        name = signal => if process_shutdown.is_cancelled() {
            tracing::info!(signal = name, "signal received while already stopping");
            StopTrigger::Cancellation
        } else {
            tracing::info!(signal = name, "signal received, shutting down");
            StopTrigger::Signal
        },
    };
    if trigger == StopTrigger::Cancellation {
        tracing::info!("shutdown requested by internal cancellation");
    }
    process_shutdown.cancel();
    trigger
}

/// Whether the process stopped by request. A signal, or the MCP client closing
/// stdin, is a request. Every other cancellation comes from a fail-stop path
/// (a failed worker, the last live ingress, the notification loop), so `run`
/// reports it and the process exits non-zero for a restarting supervisor.
fn stop_outcome(trigger: StopTrigger, stdio: StdioEnd) -> Result<(), StartupErrorKind> {
    match (trigger, stdio) {
        (StopTrigger::Signal, _) | (StopTrigger::Cancellation, StdioEnd::ClientClosed) => Ok(()),
        (StopTrigger::Cancellation, StdioEnd::Stopped) => {
            Err(StartupErrorKind::StoppedAfterFailure)
        }
    }
}

/// Ends the harness session, the last thing that can be sending a held message,
/// and then journals what is still held. The sweeper's own drain skipped the
/// messages that were being sent (#1136).
async fn end_session<T>(session: impl Future<Output = T>, holds: &ConsentGate) -> T {
    let ended = session.await;
    match tokio::time::timeout(Duration::from_millis(500), holds.drain_shutdown()).await {
        Ok(0) => {}
        Ok(drained) => tracing::info!(drained, "no_rly: drained the last held messages"),
        Err(_) => tracing::warn!("no_rly: the last drain did not finish in time"),
    }
    ended
}

async fn drain_shutdown(
    teams: Option<JoinHandle<()>>,
    slack: Option<JoinHandle<()>>,
    plugins: Vec<(&'static str, JoinHandle<()>)>,
    resident_control: Option<JoinHandle<()>>,
    mcp: JoinHandle<StdioEnd>,
    replies: impl Future<Output = ()>,
    session: impl Future<Output = Result<(), HarnessSessionError>>,
) -> Result<StdioEnd, StartupError> {
    // Every task was told to stop before this, so plugins have one deadline.
    let plugin_deadline = Instant::now() + contain::STOP_LIMIT;
    let teams_result = join_owned(teams, StartupErrorKind::TeamsDrain).await;
    let slack_result = join_owned(slack, StartupErrorKind::SlackDrain).await;
    let mut plugin_results = Vec::new();
    for (plugin, mut handle) in plugins {
        match timeout_at(plugin_deadline, &mut handle).await {
            Ok(joined) => plugin_results
                .push(joined.map_err(|source| StartupErrorKind::PluginDrain { plugin, source })),
            Err(_) => {
                tracing::warn!(plugin, "plugin did not stop in time; abandoning it");
                handle.abort();
            }
        }
    }
    let resident_result = join_owned(resident_control, StartupErrorKind::ResidentDrain).await;
    let (stdio, mcp_result) = match mcp.await {
        Ok(end) => (end, Ok(())),
        Err(error) => (StdioEnd::Stopped, Err(StartupErrorKind::McpDrain(error))),
    };
    replies.await;
    let session_result = session.await.map_err(StartupErrorKind::Harness);

    let mut outcome = Ok(());
    for result in [teams_result, slack_result]
        .into_iter()
        .chain(plugin_results)
        .chain([resident_result, mcp_result, session_result])
    {
        if let Err(error) = result {
            if outcome.is_ok() {
                outcome = Err(error.into());
            } else {
                tracing::error!(error = ?error, "additional failure during shutdown drain");
            }
        }
    }
    outcome.map(|()| stdio)
}

async fn join_owned(
    handle: Option<JoinHandle<()>>,
    label: fn(JoinError) -> StartupErrorKind,
) -> Result<(), StartupErrorKind> {
    match handle {
        Some(handle) => handle.await.map_err(label),
        None => Ok(()),
    }
}

/// The platform ingresses still running. A failure or panic stays local while
/// another platform is live; in the last live one it stops the process, so the
/// supervisor restarts it.
#[derive(Clone)]
struct PlatformIngresses {
    live: Arc<AtomicUsize>,
    process_shutdown: CancellationToken,
}

impl PlatformIngresses {
    /// `count` is every ingress this process will spawn, fixed before the
    /// first one starts so an early failure cannot see a later one as absent.
    fn new(count: usize, process_shutdown: CancellationToken) -> Self {
        Self {
            live: Arc::new(AtomicUsize::new(count)),
            process_shutdown,
        }
    }

    fn spawn<E: Display + 'static>(
        &self,
        platform: &'static str,
        work: impl Future<Output = Result<(), E>> + Send + 'static,
    ) -> JoinHandle<()> {
        let exit = IngressExit(self.clone());
        tokio::spawn(async move {
            let result = work.await;
            let others_live = exit.leave();
            if let Err(error) = result {
                if others_live {
                    tracing::error!(%error, platform, "platform ingress failed; other platforms keep running");
                } else {
                    tracing::error!(%error, platform, "last platform ingress failed; stopping");
                    exit.0.process_shutdown.cancel();
                }
            }
        })
    }
}

/// Counts an ingress out exactly once, even when its task panics.
struct IngressExit(PlatformIngresses);

impl IngressExit {
    /// Counts this ingress out and reports whether another is still live.
    fn leave(&self) -> bool {
        self.0.live.fetch_sub(1, Ordering::AcqRel) > 1
    }
}

impl Drop for IngressExit {
    fn drop(&mut self) {
        // A panicked last ingress leaves Dione hearing nothing, so it stops
        // for its supervisor to restart, as a failed one does.
        if std::thread::panicking() && !self.leave() {
            tracing::error!("last platform ingress panicked; stopping");
            self.0.process_shutdown.cancel();
        }
    }
}

/// The platforms the environment enables, read once. Teams and Slack treat
/// an unreadable value as absent.
struct EnabledPlatforms {
    teams_app_id: Option<String>,
    slack_app_token: Option<SecretString>,
}
impl EnabledPlatforms {
    fn read(environment: impl Fn(&str) -> Result<String, env::VarError>) -> Self {
        Self {
            teams_app_id: environment("TEAMS_APP_ID").ok(),
            slack_app_token: environment("SLACK_APP_TOKEN").ok().map(SecretString::from),
        }
    }
}

/// Reads a listen address, using `default` when `var` is unset or unreadable.
fn listen_addr(
    environment: impl Fn(&str) -> Result<String, env::VarError>,
    var: &str,
    default: &str,
    invalid: fn(AddrParseError) -> StartupErrorKind,
) -> Result<SocketAddr, StartupError> {
    environment(var)
        .unwrap_or_else(|_| default.to_owned())
        .parse()
        .map_err(|source| invalid(source).into())
}

async fn run_attention_command(
    path: &Utf8PathBuf,
    state_dir: &Utf8PathBuf,
    config: &crate::config::LoadedConfig,
    policy: AttentionPolicy,
    authority_module: crate::core::ModuleInstanceId,
) -> Result<(), StartupError> {
    let input: Box<dyn AsyncRead + Unpin> = if path.as_str() == "-" {
        Box::new(tokio::io::stdin())
    } else {
        Box::new(
            tokio::fs::File::open(path)
                .await
                .map_err(StartupErrorKind::AttentionOpen)?,
        )
    };
    let mut bytes = Vec::new();
    input
        .take(1_048_577)
        .read_to_end(&mut bytes)
        .await
        .map_err(StartupErrorKind::AttentionRead)?;
    if bytes.len() > 1_048_576 {
        return Err(StartupErrorKind::AttentionTooLarge.into());
    }
    let command: AttentionCommand =
        serde_json::from_slice(&bytes).map_err(StartupErrorKind::AttentionParse)?;
    let token = if matches!(
        &command,
        AttentionCommand::Status | AttentionCommand::Configure { .. }
    ) {
        String::new()
    } else {
        crate::config::resolve_token(config).ok_or(StartupErrorKind::ValidationToken)?
    };
    let runtime = Arc::new(
        crate::attention::runtime::AttentionRuntime::new(
            crate::attention::source::SourceResolver {
                http: Arc::new(serenity::http::Http::new(&token)),
                state: Arc::new(RwLock::new(SharedState::new())),
                state_dir: state_dir.clone(),
                ledger: Arc::new(crate::ingress_ledger::IngressLedger::new()),
            },
            policy == AttentionPolicy::SafeTurn,
            authority_module,
        )
        .await,
    );
    runtime
        .with_store(|_| Ok(()))
        .await
        .map_err(StartupErrorKind::AttentionStore)?;
    let result =
        crate::attention::control::execute(runtime, command, !config.access.admin_only_mutations)
            .await
            .map_err(StartupErrorKind::AttentionExecute)?;
    println!(
        "{}",
        serde_json::to_string_pretty(&result).map_err(StartupErrorKind::AttentionSerialize)?
    );
    Ok(())
}

fn log_filter(level: &str) -> Result<EnvFilter, StartupError> {
    EnvFilter::try_from_default_env()
        .or_else(|_| EnvFilter::try_new(level))
        .map_err(|source| StartupErrorKind::LogFilter(source).into())
}

/// Refuses resident modules the selected harness cannot carry.
///
/// A plugin is refused under Oh My Pi whatever the socket: the extension
/// cannot consume voice events yet (lacuna/dione#929). Dione would drop each
/// one once written, with no receipt that the seat got it. Teams, Slack, and
/// CI under Oh My Pi need the control socket.
fn validate_teams_control(
    mode: HarnessSelection,
    teams_or_slack_enabled: bool,
    plugin_switch: Option<&'static str>,
    socket: Option<&Utf8Path>,
) -> Result<(), StartupError> {
    if matches!(mode, HarnessSelection::OhMyPi)
        && let Some(switch) = plugin_switch
    {
        return Err(StartupErrorKind::PluginOmpUnsupported(switch).into());
    }
    if matches!(mode, HarnessSelection::OhMyPi) && teams_or_slack_enabled && socket.is_none() {
        return Err(StartupErrorKind::OmpControlRequired.into());
    }
    Ok(())
}

async fn prepare_ci(
    session: &HarnessSession,
    state_dir: &Utf8Path,
    config: Option<&crate::config::CiConfig>,
    environment: impl Fn(&str) -> Result<String, env::VarError>,
) -> Result<Option<Arc<crate::ci::PreparedCi>>, StartupError> {
    let Some(config) = config else {
        return Ok(None);
    };
    crate::ci::PreparedCi::prepare(state_dir, session.resident_inbox()?, config, environment)
        .await
        .map(|prepared| Some(Arc::new(prepared)))
        .map_err(|source| StartupErrorKind::Ci(source).into())
}

async fn prepare_teams(
    session: &HarnessSession,
    state_dir: &Utf8Path,
    teams_config: &crate::config::TeamsConfig,
    app_id: Option<String>,
    environment: impl Fn(&str) -> Result<String, env::VarError>,
) -> Result<Option<PreparedTeams>, StartupError> {
    let Some(app_id) = app_id else {
        return Ok(None);
    };
    let app_id =
        crate::teams::ApplicationId::parse(app_id).map_err(StartupErrorKind::TeamsIdentity)?;
    if teams_config.allowed_conversations.is_empty() {
        return Err(StartupErrorKind::TeamsConversationsRequired.into());
    }
    let inbox = session.resident_inbox()?;
    let tenant_id = environment("TEAMS_TENANT_ID").map_err(StartupErrorKind::TeamsTenant)?;
    let tenant_id =
        crate::teams::TenantId::parse(tenant_id).map_err(StartupErrorKind::TeamsIdentity)?;
    let client_secret = secrecy::SecretString::from(
        environment("TEAMS_CLIENT_SECRET")
            .map_err(|source| StartupErrorKind::TeamsSecret(source.into()))?,
    );
    let allowed_host =
        environment("TEAMS_ALLOWED_SERVICE_HOST").map_err(StartupErrorKind::TeamsHost)?;
    let listen = listen_addr(
        &environment,
        "TEAMS_LISTEN_ADDR",
        "127.0.0.1:3978",
        StartupErrorKind::TeamsListen,
    )?;
    let edge = TeamsEdge::new(
        client_secret,
        AdmissionPolicy::msteams(
            app_id,
            tenant_id,
            allowed_host,
            teams_config.allowed_conversations.clone(),
        ),
    )
    .map_err(StartupErrorKind::TeamsEdge)?;
    let bridge = Arc::new(
        TeamsResidentBridge::new_durable(edge, inbox, state_dir)
            .await
            .map_err(StartupErrorKind::TeamsRestore)?,
    );
    Ok(Some(PreparedTeams { bridge, listen }))
}

/// Loads each enabled plugin over the seat inbox, paired with its name. One that
/// panics or hangs while loading is left out; one that refuses its settings
/// stops startup.
async fn load_plugins(
    session: &HarnessSession,
    plugins: Vec<Enabled>,
    environment: LoadEnvironment,
    limits: contain::Limits,
) -> Result<Vec<(&'static str, Loaded)>, StartupError> {
    let mut loaded = Vec::new();
    for plugin in plugins {
        let name = plugin.name;
        let inbox = session.resident_inbox()?;
        let contained = contain::load(plugin, inbox, environment, limits)
            .await
            .map_err(StartupErrorKind::Plugin)?;
        loaded.extend(contained.map(|plugin| (name, plugin)));
    }
    Ok(loaded)
}

/// Builds the Slack bridge when `SLACK_APP_TOKEN` enables Slack.
async fn prepare_slack(
    session: &HarnessSession,
    state_dir: &Utf8Path,
    config: &crate::config::LoadedConfig,
    access: Arc<tokio::sync::Mutex<crate::queue::AccessQueue>>,
    app_token: Option<SecretString>,
    environment: impl Fn(&str) -> Result<String, env::VarError>,
) -> Result<Option<Arc<SlackBridge>>, StartupError> {
    let Some(app_token) = app_token else {
        return Ok(None);
    };
    let bot_token = environment("SLACK_BOT_TOKEN").map_err(StartupErrorKind::SlackBotToken)?;
    let policy = config
        .slack_policy()
        .map_err(StartupErrorKind::SlackSharedDirectMessages)?;
    let answers_nothing =
        policy.allowed_channels.is_empty() && policy.direct_message_user.is_none();
    let reload_dir = state_dir.to_owned();
    let policy = SlackPolicySource::live(config, policy, move || {
        crate::config::load_config(&reload_dir)
    });
    let inbox = session.resident_inbox()?;
    if answers_nothing {
        tracing::warn!(
            "slack.allowed_channels is empty and no Slack DM user is configured; Dione answers no Slack messages"
        );
    }
    let api = SlackApi::new(
        SlackEndpoints::production().map_err(StartupErrorKind::SlackEndpoint)?,
        app_token,
        SecretString::from(bot_token),
    )
    .map_err(StartupErrorKind::SlackApi)?;
    let bridge = SlackBridge::connect(api, policy, state_dir, inbox, access)
        .await
        .map_err(StartupErrorKind::Slack)?;
    Ok(Some(Arc::new(bridge)))
}

#[cfg(test)]
mod tests;
