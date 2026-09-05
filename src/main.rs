use camino::Utf8PathBuf;
use clap::Parser;
use color_eyre::eyre::{Result, WrapErr};
use dione::{
    codex::{CodexDeliveryConfig, CodexEventQueue, TransportMode},
    discord::events::{Handler, NotificationEvent},
    mcp::server::{DioneServer, StdioExitPolicy},
    state::SharedState,
    teams::{AdmissionPolicy, ChannelPolicy},
    teams_credentials::resolve_client_secret,
    teams_edge::{BotTokenProvider, ClientSecretTokenProvider, TeamsEdge},
    teams_runtime::{TeamsReplyAuthority, TeamsResidentBridge},
    tracing_channel::{TraceLevelController, TracingChannelLayer},
};
use std::{
    collections::{BTreeMap, BTreeSet},
    env,
    net::SocketAddr,
    sync::{Arc, atomic::AtomicU64},
    time::Duration,
};
use tokio::{
    sync::{RwLock, mpsc, watch},
    time::interval,
};
use tokio_util::sync::CancellationToken;
use tracing_subscriber::{EnvFilter, prelude::*, reload};

/// Discord MCP channel server for Claude Code and Codex.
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
    #[arg(long, value_enum, default_value_t = TransportMode::ClaudeCode)]
    mode: TransportMode,

    /// Codex app-server Unix socket (defaults to the managed daemon socket)
    #[arg(long)]
    codex_app_server_socket: Option<Utf8PathBuf>,

    /// Exact Codex thread to receive Discord events (defaults to CODEX_THREAD_ID)
    #[arg(long)]
    codex_thread_id: Option<dione::codex::CodexThreadId>,

    /// Operator-owned Unix socket for the minimum resident queue/publication API
    #[arg(long)]
    resident_control_socket: Option<Utf8PathBuf>,
}

const RUNTIME_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(2);
const TEAMS_HTTP_TIMEOUT: Duration = Duration::from_secs(15);

fn teams_http_client_builder() -> reqwest::ClientBuilder {
    reqwest::Client::builder()
        .https_only(true)
        .redirect(reqwest::redirect::Policy::none())
        .timeout(TEAMS_HTTP_TIMEOUT)
}

fn spawn_teams_listener<P: BotTokenProvider + Clone + 'static>(
    bridge: Arc<TeamsResidentBridge<P>>,
    listen: SocketAddr,
    cancel: CancellationToken,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        match dione::teams_runtime::run_listener(bridge, listen, cancel).await {
            Ok(()) => tracing::info!("Teams resident listener task completed normally"),
            Err(error) => {
                // A Teams listener failure must not take Discord down.
                tracing::error!(%error, "Teams resident listener task failed");
            }
        }
    })
}

fn main() -> Result<()> {
    color_eyre::install()?;

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .wrap_err("failed to build Tokio runtime")?;
    let result = runtime.block_on(run());

    // `#[tokio::main]` drops the runtime here and waits indefinitely for any
    // outstanding blocking work. Dione's async shutdown may already be
    // complete (and have logged `dione stopped`) while a third-party blocking
    // worker still prevents the process from exiting. Bound that final runtime
    // teardown so service managers do not need to SIGKILL an otherwise clean
    // shutdown.
    runtime.shutdown_timeout(RUNTIME_SHUTDOWN_TIMEOUT);
    result
}

async fn run() -> Result<()> {
    let cli = Cli::parse();

    if let Some(config_path) = cli.config {
        dione::config::set_config_path(config_path);
    }

    // Build a reloadable EnvFilter so trace level can be changed at runtime via MCP tool.
    // Respect RUST_LOG if set, otherwise use the CLI flag.
    let stderr_filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| {
        EnvFilter::try_new(&cli.log_level).expect("--log-level validated by clap")
    });
    let (stderr_filter_layer, stderr_reload_handle) = reload::Layer::new(stderr_filter);

    // Stderr logging layer — stdout is reserved for MCP transport.
    let stderr_layer = tracing_subscriber::fmt::layer()
        .with_writer(std::io::stderr)
        .with_filter(stderr_filter_layer);

    // File logging layer — persistent structured logs alongside MCP transport.
    let file_layer = if let Some(ref log_file_path) = cli.log_file {
        let file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(log_file_path.as_std_path())
            .wrap_err_with(|| format!("failed to open log file: {log_file_path}"))?;
        let file_filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| {
            EnvFilter::try_new(&cli.log_level).expect("--log-level validated by clap")
        });
        Some(
            tracing_subscriber::fmt::layer()
                .with_writer(std::sync::Mutex::new(file))
                .with_ansi(false)
                .with_filter(file_filter),
        )
    } else {
        None
    };

    // Channel-forwarding layer — starts disabled (off). When set_trace_level is called,
    // events above the threshold are forwarded as channel notifications with type="trace".
    let (channel_layer, channel_event_rx) = TracingChannelLayer::new();
    let channel_filter =
        EnvFilter::try_new("off").wrap_err("failed to build initial channel filter")?;
    let (channel_filter_layer, channel_reload_handle) = reload::Layer::new(channel_filter);

    tracing_subscriber::registry()
        .with(stderr_layer)
        .with(file_layer)
        .with(channel_layer.with_filter(channel_filter_layer))
        .init();

    let state_dir = dione::config::state_dir();
    // Boot-brick-proof startup: an invalid config with an on-disk LKG is
    // quarantined and restored; invalid with NO LKG follows the PROVISIONAL
    // `NoLkgPolicy::FailStartup` default (open decision #1, owner 🦋 — the
    // owner's answer flips this one variant).
    let (config, config_warning) = dione::config::ConfigRuntime::new(state_dir.clone())
        .startup_load(dione::config::NoLkgPolicy::default())
        .await
        .wrap_err("failed to load config at startup")?;
    if let Some(warning) = config_warning {
        tracing::warn!(warning = %warning, "config loaded with a startup warning");
    }
    // Keep the Observe pipeline installed for the process lifetime. Each
    // message's freshly loaded config decides whether it participates, so
    // `pre_send.enabled` hot reloads in both directions without a restart.
    let pre_send_pipeline = dione::pre_send::observe_pipeline(Vec::new())
        .wrap_err("failed to configure Observe pre-send pipeline")?;
    dione::pre_send::install_pipeline(Some(pre_send_pipeline));

    // Initialize the guild mute store (persistent, lock-free reads).
    let mute_store = dione::mute_store::MuteStore::load(&state_dir)
        .await
        .map_err(|e| color_eyre::eyre::eyre!("failed to load guild mute store: {e}"))?;
    dione::mute_store::init_global(mute_store);

    // Spawn the background expiry reconciliation task.
    let expiry_handle = dione::mute_store::global()
        .expect("mute store just initialized")
        .spawn_expiry_task();

    tracing::info!(
        ?state_dir,
        dm_policy = ?config.access.dm_policy,
        "dione starting"
    );

    let token = dione::config::resolve_token(&config).ok_or_else(|| {
        color_eyre::eyre::eyre!(
            "no Discord bot token found; set DISCORD_BOT_TOKEN or token in config.toml"
        )
    })?;

    let cancel = CancellationToken::new();
    let state = Arc::new(RwLock::new(SharedState::new()));
    let queue = Arc::new(tokio::sync::Mutex::new(dione::queue::AccessQueue::load(
        &state_dir,
    )));

    // Discord → MCP event channel.
    let (event_tx, event_rx) = mpsc::channel::<NotificationEvent>(256);

    // Config file watcher — reloads ArcSwap cache on config.toml changes.
    dione::config_watcher::spawn(state_dir.clone(), event_tx.clone(), cancel.clone());

    // MCP notification channel (for server-initiated writes, currently unused beyond event_rx).
    let (notif_tx, _notif_rx) = mpsc::channel::<serde_json::Value>(64);

    // Codex owns one durable pull queue. The lifetime file lock prevents two
    // stdio-spawned Dione processes from corrupting the same inbox.
    let (codex_queue, codex_handle, codex_thread_binding) = if cli.mode == TransportMode::Codex {
        let codex_queue = CodexEventQueue::load_async(&state_dir)
            .await
            .wrap_err("failed to open Codex event queue")?;
        let mut delivery_config = CodexDeliveryConfig::resolve(cli.codex_app_server_socket)
            .wrap_err("failed to configure Codex live delivery")?;
        delivery_config.preamble_mode = config.delivery.preamble_mode;
        delivery_config.preamble_template = config.delivery.preamble_template.clone();
        let initial_thread = match cli.codex_thread_id {
            Some(thread_id) => Some(thread_id),
            None => env::var("CODEX_THREAD_ID")
                .ok()
                .map(|value| value.parse())
                .transpose()
                .wrap_err("invalid CODEX_THREAD_ID")?,
        };
        codex_queue
            .bind_live_thread(initial_thread.clone())
            .await
            .wrap_err("failed to persist initial Codex thread binding")?;
        let (binding_tx, binding_rx) = watch::channel(initial_thread);
        let delivery_queue = codex_queue.clone();
        let delivery_cancel = cancel.clone();
        let handle = tokio::spawn(async move {
            if let Err(error) = dione::codex::run_delivery_worker(
                delivery_queue,
                delivery_config,
                binding_rx,
                delivery_cancel,
            )
            .await
            {
                tracing::error!(error = %error, "Codex live delivery worker exited");
            }
        });
        (Some(codex_queue), Some(handle), Some(binding_tx))
    } else {
        (None, None, None)
    };

    // Optional Teams ingress shares the exact Codex resident queue and thread
    // binding. Discord remains independently owned by its gateway task below.
    let (teams_reply, teams_handle): (
        Option<Arc<dyn TeamsReplyAuthority>>,
        Option<tokio::task::JoinHandle<()>>,
    ) = if let Ok(app_id) = env::var("TEAMS_APP_ID") {
        let codex_queue = codex_queue.clone().ok_or_else(|| {
            color_eyre::eyre::eyre!("Teams resident ingress requires --mode codex")
        })?;
        let tenant_id = env::var("TEAMS_TENANT_ID")
            .wrap_err("TEAMS_TENANT_ID is required when TEAMS_APP_ID is set")?;
        let client_secret = resolve_client_secret(
            env::var_os("TEAMS_CLIENT_SECRET"),
            env::var_os("CREDENTIALS_DIRECTORY"),
        )
        .wrap_err("Teams client credential is required when TEAMS_APP_ID is set")?;
        let allowed_host = env::var("TEAMS_ALLOWED_SERVICE_HOST")
            .wrap_err("TEAMS_ALLOWED_SERVICE_HOST is required when TEAMS_APP_ID is set")?;
        let allowed_conversation_id = env::var("TEAMS_ALLOWED_CONVERSATION_ID")
            .wrap_err("TEAMS_ALLOWED_CONVERSATION_ID is required when TEAMS_APP_ID is set")?;
        if allowed_conversation_id.is_empty()
            || allowed_conversation_id.len() > 512
            || allowed_conversation_id.chars().any(char::is_control)
        {
            return Err(color_eyre::eyre::eyre!(
                "TEAMS_ALLOWED_CONVERSATION_ID is invalid"
            ));
        }
        let listen: SocketAddr = env::var("TEAMS_LISTEN_ADDR")
            .unwrap_or_else(|_| "127.0.0.1:3978".to_owned())
            .parse()
            .wrap_err("TEAMS_LISTEN_ADDR is invalid")?;
        let client = teams_http_client_builder()
            .build()
            .wrap_err("failed to build Teams HTTP client")?;
        let provider = ClientSecretTokenProvider::new(
            client.clone(),
            &tenant_id,
            app_id.clone(),
            client_secret,
        )?;
        let edge = TeamsEdge::new(
            client,
            provider,
            AdmissionPolicy {
                app_id,
                tenant_id,
                allowed_conversation_id,
                allowed_service_hosts: BTreeSet::from([allowed_host]),
                channels: BTreeMap::from([(
                    "msteams".to_owned(),
                    ChannelPolicy {
                        requires_key_endorsement: true,
                    },
                )]),
            },
        )?;
        let bridge = Arc::new(TeamsResidentBridge::load(edge, codex_queue, &state_dir).await?);
        let authority: Arc<dyn TeamsReplyAuthority> = bridge.clone();
        let teams_cancel = cancel.clone();
        let handle = spawn_teams_listener(bridge, listen, teams_cancel);
        (Some(authority), Some(handle))
    } else {
        (None, None)
    };

    // MCP → Discord gateway command channel (for presence updates, etc.).
    let (discord_cmd_tx, discord_cmd_rx) =
        mpsc::channel::<dione::mcp::tools::bot_state::DiscordCommand>(16);

    // Build pronoun service if enabled in this construct's config.
    let pronoun_service = if config.raw.pronouns.enabled {
        Some(std::sync::Arc::new(dione::pronouns::PronounService::new(
            config.pronoun_excluded.clone(),
            config.raw.pronouns.deadline_ms,
            std::time::Duration::from_secs(config.raw.pronouns.cache_ttl_seconds),
        )))
    } else {
        None
    };

    let nameplate_service = if config.raw.nameplates.enabled {
        Some(std::sync::Arc::new(
            dione::nameplates::NameplateService::new(
                &config.raw.nameplates.url,
                config.raw.nameplates.deadline_ms,
                std::time::Duration::from_secs(config.raw.nameplates.cache_ttl_seconds),
                &config.raw.nameplates.exclude_for,
            ),
        ))
    } else {
        None
    };

    // Build ingress ledger (shared between gateway and MCP egress).
    let ingress_ledger = std::sync::Arc::new(dione::ingress_ledger::IngressLedger::new());

    // Build PluralKit identity resolver.
    let pk_resolver = Some(std::sync::Arc::new(
        dione::pluralkit::PkResolver::with_defaults(),
    ));

    // Build Discord event handler.
    // One presence authority: the gateway handler and the MCP server must
    // share the exact same state, so both handles come from the production
    // assembly seam (tested in events::tests + dispatch::tests).
    let (shared_presence, server_presence) = dione::discord::events::wire_shared_presence();
    let handler = Handler {
        state: state.clone(),
        queue: queue.clone(),
        tx: event_tx.clone(),
        state_dir: state_dir.clone(),
        bot_user_id: AtomicU64::new(0),
        discord_cmd_rx: tokio::sync::Mutex::new(Some(discord_cmd_rx)),
        presence: shared_presence.clone(),
        pronoun_service,
        nameplate_service,
        ingress_ledger: ingress_ledger.clone(),
        pk_resolver,
    };

    let mut discord_client = dione::discord::client::build_client(&token, handler)
        .await
        .wrap_err("failed to build Discord client")?;

    let http = discord_client.http.clone();

    // Build MCP server.
    let trace_controller = TraceLevelController::new(stderr_reload_handle, channel_reload_handle);
    let server = Arc::new(
        DioneServer::new(
            state.clone(),
            queue.clone(),
            http,
            state_dir.clone(),
            notif_tx,
            trace_controller,
            cli.mode,
            Arc::new(dione::no_rly::consent::ConsentGate::new(&state_dir)),
            ingress_ledger,
        )
        .with_discord_cmd_tx(Some(discord_cmd_tx))
        .with_presence(server_presence)
        .with_codex_queue(codex_queue)
        .with_codex_thread_binding(codex_thread_binding)
        .with_teams_reply(teams_reply)
        .with_event_tx(Some(event_tx.clone())),
    );

    let resident_control_handle = if let Some(socket_path) = cli.resident_control_socket {
        let control_server = server.clone();
        let control_cancel = cancel.clone();
        Some(tokio::spawn(async move {
            if let Err(error) = dione::mcp::server::run_resident_control(
                control_server,
                socket_path,
                control_cancel.clone(),
            )
            .await
            {
                tracing::error!(error = %error, "resident control server exited");
                control_cancel.cancel();
            }
        }))
    } else {
        None
    };

    let stdio_exit_policy = if resident_control_handle.is_some() {
        StdioExitPolicy::DetachUntilCancellation
    } else {
        StdioExitPolicy::ShutdownProcess
    };

    // Spawn the tracing-channel forwarder: converts tracing events into NotificationEvents.
    let trace_event_tx = event_tx.clone();
    tokio::spawn(async move {
        let mut rx = channel_event_rx;
        while let Some(trace_event) = rx.recv().await {
            if trace_event_tx.send(trace_event).await.is_err() {
                break;
            }
        }
    });

    // Spawn background pruning task.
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

    // Spawn Discord client.
    let cancel_discord = cancel.clone();
    let discord_handle = tokio::spawn(async move {
        if let Err(e) = discord_client.start().await {
            tracing::error!(error = ?e, "discord client exited with error");
            cancel_discord.cancel();
        }
    });

    // Spawn MCP server (owns stdin/stdout).
    let cancel_mcp = cancel.clone();
    let mcp_handle = tokio::spawn(async move {
        if let Err(e) =
            dione::mcp::server::run(server, event_rx, cancel_mcp, stdio_exit_policy).await
        {
            tracing::error!(error = ?e, "MCP server exited with error");
        }
    });

    // Wait for a shutdown signal. SIGTERM (service managers, container stop)
    // must trigger the same graceful path as SIGINT so the no_rly sweeper
    // drains pending handles into the journal before exit.
    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .expect("install SIGTERM handler");
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {
            tracing::info!("SIGINT received, shutting down");
        }
        _ = sigterm.recv() => {
            tracing::info!("SIGTERM received, shutting down");
        }
        _ = cancel.cancelled() => {
            tracing::info!("shutdown requested by internal cancellation");
        }
    }

    cancel.cancel();

    // Allow up to 2 seconds for tasks to wind down.
    let _ = tokio::time::timeout(Duration::from_secs(2), async {
        expiry_handle.abort();
        discord_handle.abort();
        let _ = mcp_handle.await;
        if let Some(codex_handle) = codex_handle {
            let _ = codex_handle.await;
        }
        if let Some(teams_handle) = teams_handle {
            let _ = teams_handle.await;
        }
        if let Some(resident_control_handle) = resident_control_handle {
            let _ = resident_control_handle.await;
        }
    })
    .await;

    tracing::info!("dione stopped");
    Ok(())
}

#[cfg(test)]
mod runtime_shutdown_tests {
    use super::*;
    use std::{sync::mpsc as std_mpsc, time::Instant};

    #[test]
    fn runtime_teardown_does_not_wait_for_blocking_work_forever() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("test runtime");
        let (started_tx, started_rx) = std_mpsc::channel();

        runtime.spawn_blocking(move || {
            started_tx.send(()).expect("report blocking task start");
            std::thread::sleep(Duration::from_secs(1));
        });
        started_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("blocking task started");

        let started = Instant::now();
        runtime.shutdown_timeout(Duration::from_millis(20));

        assert!(
            started.elapsed() < Duration::from_millis(500),
            "runtime teardown waited for blocking work instead of honoring the bound"
        );
    }
}

#[cfg(test)]
mod teams_process_lifecycle_tests {
    use super::*;
    use dione::teams_edge::{BotAccessToken, TeamsEdgeError};
    use tempfile::TempDir;

    #[derive(Clone)]
    struct UnusedTokenProvider;

    impl BotTokenProvider for UnusedTokenProvider {
        async fn access_token(&self) -> Result<BotAccessToken, TeamsEdgeError> {
            panic!("bind-failure test must not acquire a token")
        }
    }

    #[tokio::test]
    async fn teams_bind_failure_leaves_discord_process_lifecycle_running() {
        let occupied = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("occupy Teams listener port");
        let listen = occupied.local_addr().expect("occupied Teams address");
        let state_dir = TempDir::new().expect("create process-lifecycle state directory");
        let state_path = Utf8PathBuf::from_path_buf(state_dir.path().to_owned())
            .expect("UTF-8 process-lifecycle state path");
        let queue = CodexEventQueue::load(&state_path).expect("load process-lifecycle queue");
        let edge = TeamsEdge::new(
            reqwest::Client::new(),
            UnusedTokenProvider,
            AdmissionPolicy {
                app_id: "app".to_owned(),
                tenant_id: "tenant".to_owned(),
                allowed_conversation_id: "conversation/id".to_owned(),
                allowed_service_hosts: BTreeSet::from(["connector.test".to_owned()]),
                channels: BTreeMap::new(),
            },
        )
        .expect("construct process-lifecycle edge");
        let bridge = Arc::new(
            TeamsResidentBridge::load(edge, queue, &state_path)
                .await
                .expect("load process-lifecycle bridge"),
        );
        let process_cancel = CancellationToken::new();
        let discord_cancel = process_cancel.clone();
        let mut discord_sentinel = tokio::spawn(async move {
            discord_cancel.cancelled().await;
        });

        let teams = spawn_teams_listener(bridge, listen, process_cancel.clone());
        tokio::time::timeout(Duration::from_secs(1), teams)
            .await
            .expect("Teams bind failure returns promptly")
            .expect("Teams wrapper task joins");
        assert!(
            !process_cancel.is_cancelled(),
            "Teams bind failure must not cancel the shared process lifecycle"
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(20), &mut discord_sentinel)
                .await
                .is_err(),
            "Discord sentinel must remain alive after the Teams task fails"
        );

        process_cancel.cancel();
        tokio::time::timeout(Duration::from_secs(1), discord_sentinel)
            .await
            .expect("Discord sentinel observes deliberate process cancellation")
            .expect("Discord sentinel joins");
    }
}

#[cfg(test)]
mod teams_http_client_tests {
    use super::*;
    use axum::{
        Router,
        body::Bytes,
        extract::State,
        http::{HeaderValue, StatusCode, header::LOCATION},
        response::{IntoResponse, Response},
        routing::post,
    };
    use axum_server::tls_rustls::RustlsConfig;
    use rcgen::{CertifiedKey, generate_simple_self_signed};
    use serde_json::json;
    use std::{net::TcpListener, sync::Mutex};

    #[derive(Clone)]
    struct RedirectFixture {
        target_url: String,
        received_bodies: Arc<Mutex<Vec<Bytes>>>,
    }

    async fn temporary_redirect(State(fixture): State<RedirectFixture>) -> Response {
        redirect_response(StatusCode::TEMPORARY_REDIRECT, &fixture.target_url)
    }

    async fn permanent_redirect(State(fixture): State<RedirectFixture>) -> Response {
        redirect_response(StatusCode::PERMANENT_REDIRECT, &fixture.target_url)
    }

    fn redirect_response(status: StatusCode, target_url: &str) -> Response {
        let mut response = status.into_response();
        response.headers_mut().insert(
            LOCATION,
            HeaderValue::from_str(target_url).expect("fixture redirect URL is a header value"),
        );
        response
    }

    async fn capture_redirect_target(
        State(fixture): State<RedirectFixture>,
        body: Bytes,
    ) -> StatusCode {
        fixture
            .received_bodies
            .lock()
            .expect("redirect target capture lock")
            .push(body);
        StatusCode::OK
    }

    #[tokio::test]
    async fn production_teams_client_does_not_follow_cross_host_307_or_308() {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let CertifiedKey { cert, key_pair } = generate_simple_self_signed(vec![
            "allowed.test".to_owned(),
            "unapproved.test".to_owned(),
        ])
        .expect("generate redirect fixture certificate");
        let tls = RustlsConfig::from_pem(
            cert.pem().into_bytes(),
            key_pair.serialize_pem().into_bytes(),
        )
        .await
        .expect("load redirect fixture certificate");
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind redirect fixture server");
        let address = listener.local_addr().expect("redirect fixture address");
        let received_bodies = Arc::new(Mutex::new(Vec::new()));
        let fixture = RedirectFixture {
            target_url: "https://unapproved.test/target".to_owned(),
            received_bodies: received_bodies.clone(),
        };
        let app = Router::new()
            .route("/temporary", post(temporary_redirect))
            .route("/permanent", post(permanent_redirect))
            .route("/target", post(capture_redirect_target))
            .with_state(fixture);
        let server = tokio::spawn(async move {
            axum_server::from_tcp_rustls(listener, tls)
                .serve(app.into_make_service())
                .await
        });

        let certificate = reqwest::Certificate::from_pem(cert.pem().as_bytes())
            .expect("parse redirect fixture certificate");
        let client = teams_http_client_builder()
            .add_root_certificate(certificate)
            .resolve("allowed.test", address)
            .resolve("unapproved.test", address)
            .build()
            .expect("build production-policy Teams fixture client");
        let body = json!({"text": "confined reply body"});

        for (path, expected_status) in [
            ("temporary", StatusCode::TEMPORARY_REDIRECT),
            ("permanent", StatusCode::PERMANENT_REDIRECT),
        ] {
            let response = client
                .post(format!("https://allowed.test/{path}"))
                .json(&body)
                .send()
                .await
                .expect("receive the redirect without following it");
            assert_eq!(response.status(), expected_status);
        }

        assert!(
            received_bodies
                .lock()
                .expect("redirect target capture lock")
                .is_empty(),
            "an unapproved redirect target must receive neither request nor body"
        );
        server.abort();
    }
}
