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
    periapsis::{PeriapsisSettings, PeriapsisVoice},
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
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    sync::{RwLock, mpsc},
    task::{JoinError, JoinHandle},
    time::interval,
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

struct PreparedPeriapsis {
    voice: Arc<PeriapsisVoice>,
    listen: SocketAddr,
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
    let periapsis_enabled = platforms.periapsis_token.is_some();
    let resident_enabled = teams_or_slack_enabled || periapsis_enabled;
    let token = crate::config::resolve_token(&config);
    if token.is_none() && !resident_enabled {
        return Err(StartupErrorKind::DiscordToken.into());
    }

    let cancel = CancellationToken::new();
    let state = Arc::new(RwLock::new(SharedState::new()));
    let queue = Arc::new(tokio::sync::Mutex::new(crate::queue::AccessQueue::load(
        &state_dir,
    )));

    crate::config_watcher::spawn(state_dir.clone(), event_tx.clone(), cancel.clone());

    validate_teams_control(
        cli.mode,
        teams_or_slack_enabled,
        periapsis_enabled,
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
    let periapsis = prepare_periapsis(
        &session,
        &config.raw.periapsis,
        platforms.periapsis_token,
        |key| env::var(key),
    )?;

    let pronoun_service = if config.raw.pronouns.enabled {
        Some(std::sync::Arc::new(crate::pronouns::PronounService::new(
            config.pronoun_excluded.clone(),
            config.raw.pronouns.deadline_ms,
            std::time::Duration::from_secs(config.raw.pronouns.cache_ttl_seconds),
        )))
    } else {
        None
    };

    let nameplate_service = if config.raw.nameplates.enabled {
        Some(std::sync::Arc::new(
            crate::nameplates::NameplateService::new(
                &config.raw.nameplates.url,
                config.raw.nameplates.deadline_ms,
                std::time::Duration::from_secs(config.raw.nameplates.cache_ttl_seconds),
                &config.raw.nameplates.exclude_for,
            ),
        ))
    } else {
        None
    };

    let ingress_ledger = std::sync::Arc::new(crate::ingress_ledger::IngressLedger::new());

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
    .with_slack(slack.clone());

    let running_session = session
        .start(&config.delivery, server.attention.clone(), cancel.clone())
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
    tools.extend(
        crate::periapsis::mcp_tools(periapsis.as_ref().map(|prepared| prepared.voice.clone()))
            .map_err(StartupErrorKind::ModuleToolDefinition)?,
    );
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

    let ingresses = PlatformIngresses::new(
        [
            teams.is_some(),
            slack.is_some(),
            periapsis.is_some(),
            discord_client.is_some(),
        ]
        .into_iter()
        .filter(|enabled| *enabled)
        .count(),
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
    let periapsis_handle = periapsis.map(|prepared| {
        ingresses.spawn(
            "Periapsis",
            crate::periapsis::runtime::run_listener(
                prepared.voice,
                prepared.listen,
                cancel.clone(),
            ),
        )
    });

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
    // journal before exit. The signal is recorded where it is handled, so a
    // failure that cancelled first keeps its cause.
    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .map_err(StartupErrorKind::Signal)?;
    let signal_watch = SignalStop::spawn(
        async move {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => "SIGINT",
                _ = sigterm.recv() => "SIGTERM",
            }
        },
        cancel.clone(),
    );
    cancel.cancelled().await;
    let trigger = signal_watch.settle().await;
    if trigger == StopTrigger::Cancellation {
        tracing::info!("shutdown requested by internal cancellation");
    }

    expiry_handle.abort();
    if let Some(handle) = discord_handle {
        handle.abort();
    }
    let stdio = drain_shutdown(
        teams_handle,
        slack_handle,
        periapsis_handle,
        resident_control_handle,
        mcp_handle,
        async {
            if let Some(prepared) = teams {
                prepared.bridge.drain_replies().await;
            }
            if let Some(bridge) = slack {
                bridge.drain_replies().await;
            }
        },
        running_session.shutdown(),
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
    /// SIGINT or SIGTERM, before anything else cancelled the process.
    Signal,
    /// A task cancelled the shared process shutdown token.
    Cancellation,
}

/// Whether a signal was the first stop request recorded, latched where the
/// signal is handled rather than when `run` next wakes.
#[derive(Clone, Default)]
struct SignalStop(Arc<AtomicBool>);

/// A running [`SignalStop::watch`]; [`SignalWatch::settle`] reads its decision.
struct SignalWatch {
    stop: SignalStop,
    task: JoinHandle<()>,
}

impl SignalWatch {
    /// Call once the process token is cancelled. Joins the watcher before
    /// reading it: the watcher checks the token and records the signal in one
    /// poll, possibly on another thread, so a worker's cancel can land between
    /// the two and wake `run` before the record is written. After the join the
    /// decision is final. A watcher that never saw a signal is aborted first.
    async fn settle(self) -> StopTrigger {
        self.task.abort();
        let _ = self.task.await;
        self.stop.trigger()
    }
}

impl SignalStop {
    fn spawn(
        signal: impl Future<Output = &'static str> + Send + 'static,
        process_shutdown: CancellationToken,
    ) -> SignalWatch {
        let stop = Self::default();
        let task = tokio::spawn(stop.clone().watch(signal, process_shutdown));
        SignalWatch { stop, task }
    }

    /// Waits for `signal`, then stops the process. The stop counts as the
    /// signal's only if nothing had cancelled the process yet; when both are
    /// ready the cancellation wins, so an ambiguous order exits non-zero.
    async fn watch(
        self,
        signal: impl Future<Output = &'static str>,
        process_shutdown: CancellationToken,
    ) {
        let name = tokio::select! {
            biased;
            () = process_shutdown.cancelled() => return,
            name = signal => name,
        };
        if process_shutdown.is_cancelled() {
            tracing::info!(signal = name, "signal received while already stopping");
        } else {
            self.0.store(true, Ordering::Release);
            tracing::info!(signal = name, "signal received, shutting down");
        }
        process_shutdown.cancel();
    }

    fn trigger(&self) -> StopTrigger {
        if self.0.load(Ordering::Acquire) {
            StopTrigger::Signal
        } else {
            StopTrigger::Cancellation
        }
    }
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

async fn drain_shutdown(
    teams: Option<JoinHandle<()>>,
    slack: Option<JoinHandle<()>>,
    periapsis: Option<JoinHandle<()>>,
    resident_control: Option<JoinHandle<()>>,
    mcp: JoinHandle<StdioEnd>,
    replies: impl Future<Output = ()>,
    session: impl Future<Output = Result<(), HarnessSessionError>>,
) -> Result<StdioEnd, StartupError> {
    let teams_result = join_owned(teams, StartupErrorKind::TeamsDrain).await;
    let slack_result = join_owned(slack, StartupErrorKind::SlackDrain).await;
    let periapsis_result = join_owned(periapsis, StartupErrorKind::PeriapsisDrain).await;
    let resident_result = join_owned(resident_control, StartupErrorKind::ResidentDrain).await;
    let (stdio, mcp_result) = match mcp.await {
        Ok(end) => (end, Ok(())),
        Err(error) => (StdioEnd::Stopped, Err(StartupErrorKind::McpDrain(error))),
    };
    replies.await;
    let session_result = session.await.map_err(StartupErrorKind::Harness);

    let mut outcome = Ok(());
    for result in [
        teams_result,
        slack_result,
        periapsis_result,
        resident_result,
        mcp_result,
        session_result,
    ] {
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

/// The platform ingresses still running. A failure stays local while another
/// platform is live; the failure of the last live one stops the process, so
/// the supervisor restarts it.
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
        if std::thread::panicking() {
            self.leave();
        }
    }
}

/// The platforms the environment enables, read once. Teams and Slack treat
/// an unreadable value as absent; an unreadable Periapsis token stops startup.
struct EnabledPlatforms {
    teams_app_id: Option<String>,
    slack_app_token: Option<SecretString>,
    periapsis_token: Option<Result<SecretString, SecretEnvironmentError>>,
}
impl EnabledPlatforms {
    fn read(environment: impl Fn(&str) -> Result<String, env::VarError>) -> Self {
        Self {
            teams_app_id: environment("TEAMS_APP_ID").ok(),
            slack_app_token: environment("SLACK_APP_TOKEN").ok().map(SecretString::from),
            periapsis_token: match environment("PERIAPSIS_BODY_TOKEN") {
                Err(env::VarError::NotPresent) => None,
                token => Some(token.map(SecretString::from).map_err(Into::into)),
            },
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
/// Periapsis is refused under Oh My Pi whatever the socket: the extension
/// cannot consume voice events yet (lacuna/dione#929), so every one would be
/// redelivered. Teams and Slack under Oh My Pi need the control socket.
fn validate_teams_control(
    mode: HarnessSelection,
    teams_or_slack_enabled: bool,
    periapsis_enabled: bool,
    socket: Option<&Utf8Path>,
) -> Result<(), StartupError> {
    if matches!(mode, HarnessSelection::OhMyPi) && periapsis_enabled {
        return Err(StartupErrorKind::PeriapsisOmpUnsupported.into());
    }
    if matches!(mode, HarnessSelection::OhMyPi) && teams_or_slack_enabled && socket.is_none() {
        return Err(StartupErrorKind::OmpControlRequired.into());
    }
    Ok(())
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

/// Builds the voice endpoint when `PERIAPSIS_BODY_TOKEN` enables Periapsis.
fn prepare_periapsis(
    session: &HarnessSession,
    periapsis_config: &crate::config::PeriapsisConfig,
    token: Option<Result<SecretString, SecretEnvironmentError>>,
    environment: impl Fn(&str) -> Result<String, env::VarError>,
) -> Result<Option<PreparedPeriapsis>, StartupError> {
    let token = match token {
        None => return Ok(None),
        Some(token) => token.map_err(StartupErrorKind::PeriapsisToken)?,
    };
    if secrecy::ExposeSecret::expose_secret(&token).is_empty() {
        return Err(StartupErrorKind::PeriapsisTokenEmpty.into());
    }
    let body = periapsis_config
        .body
        .clone()
        .ok_or(StartupErrorKind::PeriapsisBodyRequired)?;
    let construct = periapsis_config
        .construct
        .clone()
        .ok_or(StartupErrorKind::PeriapsisConstructRequired)?;
    let inbox = session.resident_inbox()?;
    let listen = listen_addr(
        environment,
        "PERIAPSIS_LISTEN_ADDR",
        "127.0.0.1:3979",
        StartupErrorKind::PeriapsisListen,
    )?;
    let settings = PeriapsisSettings {
        body,
        construct,
        turn_timeout: periapsis_config.turn_timeout,
        timeout_notice: periapsis_config.timeout_notice.clone(),
    };
    Ok(Some(PreparedPeriapsis {
        voice: Arc::new(PeriapsisVoice::new(settings, &token, inbox)),
        listen,
    }))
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
