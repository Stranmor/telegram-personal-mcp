use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand};
use rmcp::ServiceExt;
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::fs::File;
use std::io::Read;
use std::io::{self, IsTerminal, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command as ProcessCommand, Stdio};
use std::sync::Arc;
use std::time::Duration;
use telegram_personal_mcp::{
    ApprovalBot, ApprovalPolicy, BotApiApprovalBot, Config, DEFAULT_MAX_DOWNLOAD_BYTES,
    DEFAULT_MAX_UPLOAD_BYTES, DEFAULT_MESSAGE_CACHE_POLL_INTERVAL,
    DEFAULT_MESSAGE_CACHE_RECONCILE_INTERVAL, FakeTelegramBackend, FanoutApprovalBot,
    LoginCodeOutcome, LoginRequestOutcome, MAX_MESSAGE_CACHE_AGE_DAYS, McpServer,
    McpServerSettings, TelegramBackend, TelegramClient,
    daemon::{
        DEFAULT_INIT_HANDSHAKE_TIMEOUT, DEFAULT_LOG_MAX_BYTES, DEFAULT_LOG_MAX_FILES,
        DEFAULT_MAX_CONCURRENT_CONNECTIONS, DaemonConfigIdentity, DaemonConnectionLimits,
        DaemonPaths, MAX_CONCURRENT_CONNECTIONS_LIMIT, MAX_INIT_HANDSHAKE_TIMEOUT_SECS,
        connect_existing_matching, install_proxy_signal_ignores, prepare_mcp_daemon, proxy_stdio,
        run_mcp_daemon_with_limits_and_http, wait_for_matching_socket,
    },
    http_transport::{HttpListenConfig, load_http_auth_token},
};
use tracing::info;
use zeroize::Zeroizing;

#[derive(Parser)]
#[command(author, version, about)]
struct Args {
    #[command(subcommand)]
    command: Option<Command>,
    /// Run the MCP server against a deterministic local fixture without Telegram credentials.
    #[arg(long, env = "TELEGRAM_MCP_DEMO")]
    demo: bool,
    #[arg(long, env = "TELEGRAM_MCP_SESSION_PATH", global = true)]
    session_path: Option<PathBuf>,
    #[arg(long, env = "TELEGRAM_MCP_SESSION_CACHE_DIR", global = true)]
    session_cache_dir: Option<PathBuf>,
    #[arg(long, env = "TELEGRAM_MCP_ATTACHMENT_CACHE_DIR")]
    attachment_cache_dir: Option<PathBuf>,
    #[arg(
        long,
        env = "TELEGRAM_MCP_MAX_DOWNLOAD_BYTES",
        default_value_t = DEFAULT_MAX_DOWNLOAD_BYTES
    )]
    max_download_bytes: u64,
    #[arg(
        long,
        env = "TELEGRAM_MCP_MAX_UPLOAD_BYTES",
        default_value_t = DEFAULT_MAX_UPLOAD_BYTES
    )]
    max_upload_bytes: u64,
    #[arg(long, env = "TELEGRAM_MCP_STATE_DB")]
    state_db_path: Option<PathBuf>,
    #[arg(long, env = "TELEGRAM_MCP_MESSAGE_CACHE_DB")]
    message_cache_db_path: Option<PathBuf>,
    #[arg(
        long,
        env = "TELEGRAM_MCP_MESSAGE_CACHE_MAX_AGE_DAYS",
        value_parser = parse_message_cache_max_age_days
    )]
    message_cache_max_age_days: Option<u32>,
    /// Maximum cached messages retained per channel/supergroup chat (0 disables;
    /// personal DM `user` chats are never capped).
    #[arg(
        long,
        env = "TELEGRAM_MCP_MESSAGE_CACHE_MAX_PER_CHAT",
        default_value_t = telegram_personal_mcp::message_cache::DEFAULT_MESSAGE_CACHE_MAX_PER_CHAT,
        value_parser = parse_message_cache_max_per_chat
    )]
    message_cache_max_per_chat: u32,
    /// Cache-worker poll period between update-difference checks, in seconds.
    #[arg(
        long,
        env = "TELEGRAM_MCP_MESSAGE_CACHE_POLL_INTERVAL_SECS",
        default_value_t = DEFAULT_MESSAGE_CACHE_POLL_INTERVAL.as_secs(),
        value_parser = clap::value_parser!(u64).range(1..=86_400)
    )]
    message_cache_poll_interval_secs: u64,
    /// Dialog-reconciliation period, in seconds; the default is one pass per
    /// 30 minutes so an idle account makes at most two dialog-list calls per
    /// hour, each limited to dialogs whose top message advanced.
    #[arg(
        long,
        env = "TELEGRAM_MCP_MESSAGE_CACHE_RECONCILE_INTERVAL_SECS",
        default_value_t = DEFAULT_MESSAGE_CACHE_RECONCILE_INTERVAL.as_secs(),
        value_parser = clap::value_parser!(u64).range(1..=86_400)
    )]
    message_cache_reconcile_interval_secs: u64,
    #[arg(long, env = "TELEGRAM_API_ID", global = true)]
    api_id: Option<i32>,
    /// Exact compatible daemon executable used by stdio proxy mode.
    ///
    /// This permits a newer transport/frontend generation to keep using one
    /// already-running, byte-identified daemon generation without opening the
    /// same Telegram session from a second process.
    #[arg(long, env = "TELEGRAM_MCP_DAEMON_EXECUTABLE", global = true, hide = true)]
    daemon_executable: Option<PathBuf>,
    /// Maximum number of concurrent MCP client connections accepted by the daemon.
    #[arg(
        long,
        env = "TELEGRAM_MCP_MAX_CONNECTIONS",
        default_value_t = DEFAULT_MAX_CONCURRENT_CONNECTIONS,
        value_parser = parse_daemon_max_connections
    )]
    daemon_max_connections: usize,
    /// Handshake timeout in seconds for a client to complete MCP initialization.
    #[arg(
        long,
        env = "TELEGRAM_MCP_INIT_TIMEOUT_SECS",
        default_value_t = DEFAULT_INIT_HANDSHAKE_TIMEOUT.as_secs(),
        value_parser = clap::value_parser!(u64).range(1..=MAX_INIT_HANDSHAKE_TIMEOUT_SECS)
    )]
    daemon_init_timeout_secs: u64,
    /// Optional path for the secondary read-only Unix socket (default `<daemon_dir>/daemon-ro.sock`;
    /// pass `off`, `none`, or `disabled` to disable it).
    #[arg(long, env = "TELEGRAM_MCP_READ_ONLY_SOCKET", global = true)]
    read_only_socket: Option<String>,
    /// Optional loopback address (`127.0.0.1:<port>` or `[::1]:<port>`) for the built-in direct
    /// HTTP/JSON-RPC 2.0 listener (`/mcp`), eliminating external stdio-supervisor shims.
    #[arg(long, env = "TELEGRAM_MCP_HTTP_LISTEN", global = true)]
    http_listen: Option<std::net::SocketAddr>,
    /// Optional path to an owner-only (`0600`) Bearer token file authenticating requests to
    /// `--http-listen`.
    #[arg(long, env = "TELEGRAM_MCP_HTTP_AUTH_TOKEN_FILE", global = true)]
    http_auth_token_file: Option<PathBuf>,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Connect stdio to the persistent per-user Telegram MCP daemon.
    Serve,
    /// Run the singleton persistent Telegram MCP daemon.
    Daemon,
    /// Run one recovery-only MCP server directly on stdio without daemon persistence.
    #[command(hide = true)]
    Direct,
    /// Validate session selection and Telegram account readiness.
    Doctor,
    /// Inspect configured Telegram sessions without opening them.
    Session {
        #[command(subcommand)]
        command: SessionCommand,
    },
    /// Create or refresh an authenticated Telegram user session.
    Auth {
        #[command(subcommand)]
        command: AuthCommand,
    },
    /// Perform explicitly scoped, offline approval-ledger maintenance.
    Maintenance {
        #[command(subcommand)]
        command: MaintenanceCommand,
    },
}

#[derive(Debug, Subcommand)]
enum MaintenanceCommand {
    /// Confirm supplied delivery receipts and archive/delete dormant drafts.
    ExpireStale {
        /// Print the exact plan but do not write the database or archive.
        #[arg(long)]
        dry_run: bool,
        /// Explicit confirmation for one unknown outcome, as approval and message identifiers joined by '='.
        #[arg(long = "confirm-unknown", value_name = "PAIR")]
        confirm_unknown: Vec<String>,
        /// Explicit confirmation that one unknown outcome had no effect, as an independently verified approval id.
        #[arg(long = "confirm-no-effect", value_name = "APPROVAL_ID")]
        confirm_no_effect: Vec<String>,
        #[arg(long)]
        archive_path: Option<PathBuf>,
    },
    /// Prune expired/over-budget attachments, orphan state.outbox snapshots, and orphan broker-* dirs.
    PruneStorage {
        /// Report what would be removed without deleting files or directories.
        #[arg(long)]
        dry_run: bool,
        /// Override maximum attachment cache size in bytes (0 disables byte cap).
        #[arg(long, env = "TELEGRAM_MCP_ATTACHMENT_CACHE_MAX_BYTES")]
        max_attachment_bytes: Option<u64>,
        /// Override maximum attachment age in days (0 disables age cap).
        #[arg(long, env = "TELEGRAM_MCP_ATTACHMENT_CACHE_MAX_AGE_DAYS")]
        max_attachment_age_days: Option<u64>,
        /// Override maximum orphan broker-* directory age in days (0 disables broker pruning).
        #[arg(long, env = "TELEGRAM_MCP_BROKER_DIR_MAX_AGE_DAYS")]
        max_broker_age_days: Option<u64>,
        /// Override maximum orphan state.outbox/<uuid> age in hours (0 disables orphan pruning).
        #[arg(long, env = "TELEGRAM_MCP_OUTBOX_MAX_AGE_HOURS")]
        max_outbox_age_hours: Option<u64>,
        /// Override maximum age in days for applied delete_messages restore snapshots (0 disables TTL).
        #[arg(long, env = "TELEGRAM_MCP_RESTORE_SNAPSHOT_MAX_AGE_DAYS")]
        max_restore_snapshot_age_days: Option<u64>,
        /// Override maximum total state.outbox size in bytes via LRU eviction of applied restore snapshots (0 disables cap).
        #[arg(long, env = "TELEGRAM_MCP_OUTBOX_MAX_BYTES")]
        max_outbox_bytes: Option<u64>,
        /// Override maximum age in days for stale archive/*.sqlite files and sidecars (0 disables).
        #[arg(long, env = "TELEGRAM_MCP_ARCHIVE_SQLITE_MAX_AGE_DAYS")]
        max_archive_sqlite_age_days: Option<u64>,
        /// Override maximum age in days for stale build/* entries (0 disables).
        #[arg(long, env = "TELEGRAM_MCP_BUILD_DIR_MAX_AGE_DAYS")]
        max_build_age_days: Option<u64>,
        /// Also compact message-cache.sqlite (enables auto_vacuum=INCREMENTAL or compacts fragmented B-trees via VACUUM if needed).
        #[arg(long)]
        vacuum_cache: bool,
    },
    /// Enable auto_vacuum=INCREMENTAL on message-cache.sqlite and reclaim freelist pages.
    VacuumCache {
        /// Report current page/freelist stats and planned compaction mode without modifying the database.
        #[arg(long)]
        dry_run: bool,
    },
}

#[derive(Debug, Subcommand)]
enum SessionCommand {
    /// List session files visible to this configuration.
    List,
}

#[derive(Debug, Subcommand)]
enum AuthCommand {
    /// Interactively request a code, handle optional 2FA, and save one session.
    Login,
}

#[derive(Debug, Serialize)]
struct DoctorReport {
    status: &'static str,
    session_path: String,
    user_id: i64,
    first_name: String,
    username: Option<String>,
}

#[derive(Debug, Serialize)]
struct SessionListReport {
    candidate_count: usize,
    candidates: Vec<String>,
}

#[derive(Debug, Serialize)]
struct AuthLoginReport {
    status: &'static str,
    session_path: String,
    user_id: i64,
    first_name: String,
    username: Option<String>,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let env_filter =
        std::env::var("RUST_LOG").unwrap_or_else(|_| "telegram_personal_mcp=info,warn".to_string());
    if matches!(args.command, Some(Command::Daemon)) {
        let daemon_paths = DaemonPaths::resolve_default();
        match daemon_paths.open_rotating_log_writer(DEFAULT_LOG_MAX_BYTES, DEFAULT_LOG_MAX_FILES) {
            Ok(rotating_writer) => {
                tracing_subscriber::fmt()
                    .with_env_filter(env_filter)
                    .with_writer(rotating_writer)
                    .init();
            },
            Err(_) => {
                tracing_subscriber::fmt()
                    .with_env_filter(env_filter)
                    .with_writer(std::io::stderr)
                    .init();
            },
        }
    } else {
        tracing_subscriber::fmt().with_env_filter(env_filter).with_writer(std::io::stderr).init();
    }
    if args.demo
        && matches!(
            args.command,
            Some(Command::Doctor | Command::Session { .. } | Command::Auth { .. })
        )
    {
        bail!("--demo can be combined only with serve, daemon, or direct MCP modes");
    }
    match &args.command {
        Some(Command::Doctor) => return doctor(telegram_config(&args)?).await,
        Some(Command::Session { command: SessionCommand::List }) => {
            return list_sessions(&session_selection_config(&args));
        },
        Some(Command::Auth { command: AuthCommand::Login }) => {
            return auth_login(telegram_config(&args)?).await;
        },
        Some(Command::Daemon) => return daemon(&args).await,
        Some(Command::Direct) => return direct(&args).await,
        Some(Command::Maintenance {
            command:
                MaintenanceCommand::ExpireStale {
                    dry_run,
                    confirm_unknown,
                    confirm_no_effect,
                    archive_path,
                },
        }) => {
            let state_db_path = effective_server_settings(&args).state_db_path;
            let report = telegram_personal_mcp::maintenance::expire_stale(
                &state_db_path,
                &telegram_personal_mcp::maintenance::ExpireStaleOptions {
                    dry_run: *dry_run,
                    archive_path: archive_path.clone(),
                    confirm_unknown: confirm_unknown.clone(),
                    confirm_no_effect: confirm_no_effect.clone(),
                },
            )?;
            println!("{}", serde_json::to_string_pretty(&report)?);
            return Ok(());
        },
        Some(Command::Maintenance {
            command:
                MaintenanceCommand::PruneStorage {
                    dry_run,
                    max_attachment_bytes,
                    max_attachment_age_days,
                    max_broker_age_days,
                    max_outbox_age_hours,
                    max_restore_snapshot_age_days,
                    max_outbox_bytes,
                    max_archive_sqlite_age_days,
                    max_build_age_days,
                    vacuum_cache,
                },
        }) => {
            let settings = effective_server_settings(&args);
            let mut policy = telegram_personal_mcp::storage_prune::StoragePrunePolicy::from_env();
            if let Some(v) = max_attachment_bytes {
                policy.max_attachment_bytes = *v;
            }
            if let Some(v) = max_attachment_age_days {
                policy.max_attachment_age_days = *v;
            }
            if let Some(v) = max_broker_age_days {
                policy.max_broker_age_days = *v;
            }
            if let Some(v) = max_outbox_age_hours {
                policy.max_outbox_age_hours = *v;
            }
            if let Some(v) = max_restore_snapshot_age_days {
                policy.max_restore_snapshot_age_days = *v;
            }
            if let Some(v) = max_outbox_bytes {
                policy.max_outbox_bytes = *v;
            }
            if let Some(v) = max_archive_sqlite_age_days {
                policy.max_archive_sqlite_age_days = *v;
            }
            if let Some(v) = max_build_age_days {
                policy.max_build_age_days = *v;
            }
            let now_unix = telegram_personal_mcp::storage_prune::now_unix_secs();
            let state_dir =
                settings.state_db_path.parent().unwrap_or_else(|| std::path::Path::new("."));
            let mut errors: Vec<String> = Vec::new();
            let attachments = match telegram_personal_mcp::storage_prune::prune_attachment_cache(
                &settings.attachment_cache_dir,
                &policy,
                now_unix,
                *dry_run,
                &std::collections::HashSet::new(),
            ) {
                Ok(report) => Some(report),
                Err(err) => {
                    errors.push(format!("attachments: {err:#}"));
                    None
                },
            };
            let broker_dirs = match telegram_personal_mcp::storage_prune::prune_orphan_broker_dirs(
                state_dir,
                policy.max_broker_age_days,
                now_unix,
                *dry_run,
            ) {
                Ok(report) => Some(report),
                Err(err) => {
                    errors.push(format!("broker_dirs: {err:#}"));
                    None
                },
            };
            let outbox =
                match telegram_personal_mcp::storage_prune::prune_orphan_outbox_dirs_with_policy(
                    &settings.state_db_path,
                    &policy,
                    now_unix,
                    *dry_run,
                ) {
                    Ok(report) => {
                        if report.failed_dirs > 0 {
                            errors.push(format!(
                                "outbox: failed to remove {} orphan directory(ies)",
                                report.failed_dirs
                            ));
                        }
                        Some(report)
                    },
                    Err(err) => {
                        errors.push(format!("outbox: {err:#}"));
                        None
                    },
                };
            let archive_sqlite =
                match telegram_personal_mcp::storage_prune::prune_stale_archive_sqlite(
                    state_dir,
                    policy.max_archive_sqlite_age_days,
                    now_unix,
                    *dry_run,
                ) {
                    Ok(report) => Some(report),
                    Err(err) => {
                        errors.push(format!("archive_sqlite: {err:#}"));
                        None
                    },
                };
            let build_entries =
                match telegram_personal_mcp::storage_prune::prune_stale_build_entries(
                    state_dir,
                    policy.max_build_age_days,
                    now_unix,
                    *dry_run,
                ) {
                    Ok(report) => Some(report),
                    Err(err) => {
                        errors.push(format!("build_entries: {err:#}"));
                        None
                    },
                };
            let permissions =
                match telegram_personal_mcp::storage_prune::harden_state_tree_permissions(
                    state_dir, *dry_run,
                ) {
                    Ok(report) => {
                        if report.errors > 0 {
                            errors.push(format!(
                                "permissions: failed to harden {} path(s): {}",
                                report.errors,
                                report.error_samples.join("; ")
                            ));
                        }
                        Some(report)
                    },
                    Err(err) => {
                        errors.push(format!("permissions: {err:#}"));
                        None
                    },
                };
            let storage_json = serde_json::json!({
                "dry_run": *dry_run,
                "policy": policy,
                "attachment_cache_dir": settings.attachment_cache_dir.display().to_string(),
                "state_dir": state_dir.display().to_string(),
                "attachments": attachments,
                "broker_dirs": broker_dirs,
                "outbox": outbox,
                "archive_sqlite": archive_sqlite,
                "build_entries": build_entries,
                "permissions": permissions,
            });
            if *vacuum_cache {
                let message_cache_path = effective_message_cache_path(&args, &settings);
                let cache =
                    telegram_personal_mcp::message_cache::MessageCache::new(message_cache_path);
                let vacuum_report = match cache.vacuum_and_enable_incremental(*dry_run) {
                    Ok(report) => Some(report),
                    Err(err) => {
                        errors.push(format!("message_cache_vacuum: {err}"));
                        None
                    },
                };
                let combined = serde_json::json!({
                    "storage": storage_json,
                    "message_cache_vacuum": vacuum_report,
                    "errors": errors,
                });
                println!("{}", serde_json::to_string_pretty(&combined)?);
            } else if errors.is_empty() {
                println!("{}", serde_json::to_string_pretty(&storage_json)?);
            } else {
                let with_errors = serde_json::json!({
                    "storage": storage_json,
                    "errors": errors,
                });
                println!("{}", serde_json::to_string_pretty(&with_errors)?);
            }
            if !errors.is_empty() {
                anyhow::bail!(
                    "storage maintenance failed ({} error(s)): {}",
                    errors.len(),
                    errors.join("; ")
                );
            }
            return Ok(());
        },
        Some(Command::Maintenance { command: MaintenanceCommand::VacuumCache { dry_run } }) => {
            let settings = effective_server_settings(&args);
            let message_cache_path = effective_message_cache_path(&args, &settings);
            let cache = telegram_personal_mcp::message_cache::MessageCache::new(message_cache_path);
            let report =
                cache.vacuum_and_enable_incremental(*dry_run).map_err(anyhow::Error::new)?;
            println!("{}", serde_json::to_string_pretty(&report)?);
            return Ok(());
        },
        Some(Command::Serve) | None => return serve_proxy(&args).await,
    }
}

fn build_server(args: &Args) -> Result<McpServer> {
    let backend: Arc<dyn TelegramBackend> = if args.demo {
        info!("using deterministic demo backend; Telegram will not be contacted");
        Arc::new(FakeTelegramBackend::fixture())
    } else {
        Arc::new(TelegramClient::new(telegram_config(args)?))
    };
    let settings = effective_server_settings(args);
    let message_cache_path = effective_message_cache_path(args, &settings);
    let mut server = if args.demo {
        McpServer::with_settings(backend, settings)
    } else if let Some((policy, bot)) = approval_from_env()? {
        McpServer::with_approval(backend, settings, policy, bot).map_err(anyhow::Error::msg)?
    } else {
        McpServer::with_settings(backend, settings)
    };
    server = server.with_message_cache_path(message_cache_path);
    if let Some(max_age_days) = args.message_cache_max_age_days {
        server =
            server.with_message_cache_max_age_days(max_age_days).map_err(anyhow::Error::new)?;
    }
    server = server
        .with_message_cache_max_per_chat(args.message_cache_max_per_chat)
        .map_err(anyhow::Error::new)?;
    Ok(server.with_compact_tool_discovery(true))
}

async fn daemon(args: &Args) -> Result<()> {
    let http_config = build_http_listen_config(args)?;
    let executable = std::env::current_exe()
        .context("failed to resolve the running daemon executable identity")?;
    let identity = daemon_config_identity(args, &executable)?;
    let paths = resolve_daemon_paths(args)?;
    let prepared = prepare_mcp_daemon(paths.clone(), identity).map_err(anyhow::Error::new)?;
    let settings = effective_server_settings(args);
    harden_daemon_state_trees(args, &settings);
    info!(
        socket = %paths.socket_path.display(),
        read_only_socket = ?paths.read_only_socket_path.as_ref().map(|p| p.display().to_string()),
        http_listen = ?args.http_listen.map(|addr| addr.to_string()),
        "starting persistent MCP daemon"
    );
    let server = build_server(args)?;
    server.enforce_message_cache_retention_now().await.map_err(|error| {
        anyhow::anyhow!(
            "message-cache startup retention failed ({}): {}",
            error.code,
            error.message
        )
    })?;
    let approval_worker = server
        .start_approval_worker()
        .context("failed to start the Telegram approval callback worker")?;
    let cache_worker = server.start_message_cache_worker_with_intervals(
        Duration::from_secs(args.message_cache_poll_interval_secs),
        Duration::from_secs(args.message_cache_reconcile_interval_secs),
    );
    let limits = DaemonConnectionLimits::new(
        args.daemon_max_connections,
        Duration::from_secs(args.daemon_init_timeout_secs),
    );
    let result = run_mcp_daemon_with_limits_and_http(server, prepared, limits, http_config)
        .await
        .map_err(anyhow::Error::new);
    cache_worker.shutdown().await;
    if let Some(worker) = approval_worker {
        worker.abort();
        let _ = worker.await;
    }
    result
}

fn build_http_listen_config(args: &Args) -> Result<Option<HttpListenConfig>> {
    match (args.http_listen, &args.http_auth_token_file) {
        (None, None) => Ok(None),
        (None, Some(_)) => {
            bail!("--http-auth-token-file requires --http-listen to be set");
        },
        (Some(bind_addr), token_path) => {
            let auth_token = match token_path {
                Some(path) => Some(Arc::new(load_http_auth_token(path).with_context(|| {
                    format!("failed to load HTTP auth token from {}", path.display())
                })?)),
                None => None,
            };
            let cfg = HttpListenConfig::new(bind_addr, auth_token)
                .map_err(anyhow::Error::new)?
                .with_max_connections(args.daemon_max_connections);
            Ok(Some(cfg))
        },
    }
}

async fn direct(args: &Args) -> Result<()> {
    let server = build_server(args)?;
    let approval_worker = server
        .start_approval_worker()
        .context("failed to start the Telegram approval callback worker")?;
    info!("starting recovery-only MCP 2025-11-25 server directly on stdio");
    server.serve(rmcp::transport::stdio()).await?.waiting().await?;
    if let Some(worker) = approval_worker {
        worker.abort();
        let _ = worker.await;
    }
    Ok(())
}

async fn serve_proxy(args: &Args) -> Result<()> {
    install_proxy_signal_ignores().context("failed to install stdio proxy signal handling")?;
    let paths = resolve_daemon_paths(args)?;
    let daemon_executable = selected_daemon_executable(args)?;
    let expected_identity = daemon_config_identity(args, &daemon_executable)?;
    let stream = match connect_existing_matching(&paths, &expected_identity).await {
        Ok(stream) => stream,
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
            ) =>
        {
            spawn_daemon(args, &paths, &daemon_executable)?;
            wait_for_matching_socket(&paths, &expected_identity, Duration::from_secs(30))
                .await
                .context("compatible persistent Telegram MCP daemon did not become ready")?
        },
        Err(error) => return Err(error).context("failed to connect to Telegram MCP daemon"),
    };
    proxy_stdio(stream).await.context("Telegram MCP stdio proxy failed")
}

fn effective_server_settings(args: &Args) -> McpServerSettings {
    let defaults = McpServerSettings::default();
    McpServerSettings {
        attachment_cache_dir: args
            .attachment_cache_dir
            .clone()
            .unwrap_or(defaults.attachment_cache_dir),
        max_download_bytes: args.max_download_bytes,
        max_upload_bytes: args.max_upload_bytes,
        state_db_path: args.state_db_path.clone().unwrap_or(defaults.state_db_path),
    }
}

fn effective_message_cache_path(args: &Args, settings: &McpServerSettings) -> PathBuf {
    args.message_cache_db_path.clone().unwrap_or_else(|| {
        settings
            .state_db_path
            .parent()
            .unwrap_or_else(|| std::path::Path::new("."))
            .join("message-cache.sqlite")
    })
}

fn selected_daemon_executable(args: &Args) -> Result<PathBuf> {
    let executable = match &args.daemon_executable {
        Some(path) => {
            if !path.is_absolute() {
                bail!("TELEGRAM_MCP_DAEMON_EXECUTABLE must be an absolute path");
            }
            path.clone()
        },
        None => std::env::current_exe()
            .context("failed to resolve the executable for daemon selection")?,
    };
    let metadata = executable.metadata().with_context(|| {
        format!("failed to inspect selected daemon executable {}", executable.display())
    })?;
    if !metadata.is_file() {
        bail!("selected daemon executable is not a regular file: {}", executable.display());
    }
    Ok(executable)
}

const DAEMON_IDENTITY_ENV_KEYS: &[&str] = &[
    "TELEGRAM_API_HASH",
    "TELEGRAM_MCP_PROXY",
    "TELEGRAM_MCP_REQUIRE_PROXY",
    "TELEGRAM_MCP_FORBID_DOUBLE_PROXY",
    "TELEGRAM_MCP_FORBIDDEN_EGRESS_IPS",
    "TELEGRAM_MCP_EGRESS_CHECK_URLS",
    "TELEGRAM_MCP_EGRESS_CHECK_TIMEOUT_SECS",
    "LD_PRELOAD",
    "PROXYCHAINS_CONF_FILE",
    "TELEGRAM_MCP_APPROVAL_BOT_TOKEN",
    "TELEGRAM_MCP_APPROVAL_CHAT_ID",
    "TELEGRAM_MCP_APPROVAL_USER_ID",
    "TELEGRAM_MCP_APPROVAL_TTL_SECONDS",
    "TELEGRAM_MCP_APPROVAL_POLL_SECONDS",
    "TELEGRAM_MCP_APPROVAL_API_BASE",
    "TELEGRAM_MCP_APPROVAL_FANOUT_DB",
    "TELEGRAM_MCP_REACTION_POLICY_FILE",
];

fn daemon_config_identity(args: &Args, executable: &Path) -> Result<DaemonConfigIdentity> {
    daemon_config_identity_with_env(args, executable, nonempty_env)
}

fn daemon_config_identity_with_env<F>(
    args: &Args,
    executable: &Path,
    mut read_env: F,
) -> Result<DaemonConfigIdentity>
where
    F: FnMut(&str) -> Option<String>,
{
    let settings = effective_server_settings(args);
    let message_cache_path = effective_message_cache_path(args, &settings);
    let session_cache_dir = session_selection_config(args).session_cache_dir();
    let working_directory = std::env::current_dir()
        .context("failed to resolve the working directory for daemon configuration identity")?;
    let mut hasher = Sha256::new();
    hash_daemon_identity_field(
        &mut hasher,
        "format",
        Some(b"telegram-personal-mcp-effective-daemon-config-v2"),
    );
    hash_daemon_identity_file(&mut hasher, "executable_sha256", executable)?;
    hash_daemon_identity_field(
        &mut hasher,
        "package_version",
        Some(env!("CARGO_PKG_VERSION").as_bytes()),
    );
    hash_daemon_identity_field(&mut hasher, "demo", Some(if args.demo { b"1" } else { b"0" }));
    hash_daemon_identity_path(
        &mut hasher,
        "session_path",
        args.session_path.as_deref(),
        &working_directory,
    );
    hash_daemon_identity_path(
        &mut hasher,
        "session_cache_dir",
        Some(session_cache_dir.as_path()),
        &working_directory,
    );
    hash_daemon_identity_path(
        &mut hasher,
        "attachment_cache_dir",
        Some(settings.attachment_cache_dir.as_path()),
        &working_directory,
    );
    hash_daemon_identity_field(
        &mut hasher,
        "max_download_bytes",
        Some(args.max_download_bytes.to_string().as_bytes()),
    );
    hash_daemon_identity_field(
        &mut hasher,
        "max_upload_bytes",
        Some(args.max_upload_bytes.to_string().as_bytes()),
    );
    hash_daemon_identity_path(
        &mut hasher,
        "state_db_path",
        Some(settings.state_db_path.as_path()),
        &working_directory,
    );
    hash_daemon_identity_path(
        &mut hasher,
        "message_cache_db_path",
        Some(message_cache_path.as_path()),
        &working_directory,
    );
    let max_age_days = args.message_cache_max_age_days.map(|value| value.to_string());
    hash_daemon_identity_field(
        &mut hasher,
        "message_cache_max_age_days",
        max_age_days.as_deref().map(str::as_bytes),
    );
    hash_daemon_identity_field(
        &mut hasher,
        "message_cache_max_per_chat",
        Some(args.message_cache_max_per_chat.to_string().as_bytes()),
    );
    hash_daemon_identity_field(
        &mut hasher,
        "message_cache_poll_interval_secs",
        Some(args.message_cache_poll_interval_secs.to_string().as_bytes()),
    );
    hash_daemon_identity_field(
        &mut hasher,
        "message_cache_reconcile_interval_secs",
        Some(args.message_cache_reconcile_interval_secs.to_string().as_bytes()),
    );
    hash_daemon_identity_field(
        &mut hasher,
        "daemon_max_connections",
        Some(args.daemon_max_connections.to_string().as_bytes()),
    );
    hash_daemon_identity_field(
        &mut hasher,
        "daemon_init_timeout_secs",
        Some(args.daemon_init_timeout_secs.to_string().as_bytes()),
    );
    let ro_socket_raw =
        args.read_only_socket.clone().or_else(|| read_env("TELEGRAM_MCP_READ_ONLY_SOCKET"));
    let base_paths = DaemonPaths::resolve_default();
    let normalized_ro_path =
        resolve_read_only_socket_path(&base_paths, ro_socket_raw.as_deref(), &working_directory)?;
    hash_daemon_identity_path(
        &mut hasher,
        "read_only_socket_path",
        normalized_ro_path.as_deref(),
        &working_directory,
    );
    let http_listen_str = args.http_listen.map(|addr| addr.to_string());
    hash_daemon_identity_field(
        &mut hasher,
        "http_listen",
        http_listen_str.as_deref().map(str::as_bytes),
    );
    hash_daemon_identity_path(
        &mut hasher,
        "http_auth_token_file",
        args.http_auth_token_file.as_deref(),
        &working_directory,
    );
    let api_id = args.api_id.map(|value| value.to_string());
    hash_daemon_identity_field(&mut hasher, "api_id", api_id.as_deref().map(str::as_bytes));

    // These values may contain credentials. They are consumed only in memory
    // by this digest and never written to the daemon identity sidecar.
    for name in DAEMON_IDENTITY_ENV_KEYS {
        let value = read_env(name);
        hash_daemon_identity_field(&mut hasher, name, value.as_deref().map(str::as_bytes));
    }

    DaemonConfigIdentity::from_sha256(format!("{:x}", hasher.finalize()))
        .map_err(anyhow::Error::new)
}

fn hash_daemon_identity_path(
    hasher: &mut Sha256,
    name: &str,
    value: Option<&Path>,
    working_directory: &Path,
) {
    let absolute = value.map(|path| {
        if path.is_absolute() { path.to_path_buf() } else { working_directory.join(path) }
    });
    hash_daemon_identity_field(
        hasher,
        name,
        absolute.as_deref().map(|path| path.as_os_str().as_bytes()),
    );
}

fn hash_daemon_identity_field(hasher: &mut Sha256, name: &str, value: Option<&[u8]>) {
    let name = name.as_bytes();
    hasher.update((name.len() as u64).to_le_bytes());
    hasher.update(name);
    match value {
        Some(value) => {
            hasher.update([1]);
            hasher.update((value.len() as u64).to_le_bytes());
            hasher.update(value);
        },
        None => hasher.update([0]),
    }
}

fn hash_daemon_identity_file(hasher: &mut Sha256, name: &str, path: &Path) -> Result<()> {
    let mut file = File::open(path)
        .with_context(|| format!("failed to open daemon identity executable {}", path.display()))?;
    let mut executable_hasher = Sha256::new();
    let mut buffer = [0_u8; 64 * 1024];
    loop {
        let read = file.read(&mut buffer).with_context(|| {
            format!("failed to hash daemon identity executable {}", path.display())
        })?;
        if read == 0 {
            break;
        }
        let chunk = buffer
            .get(..read)
            .ok_or_else(|| anyhow::anyhow!("daemon identity read exceeded the buffer boundary"))?;
        executable_hasher.update(chunk);
    }
    let digest = executable_hasher.finalize();
    hash_daemon_identity_field(hasher, name, Some(digest.as_slice()));
    Ok(())
}

fn spawn_daemon(args: &Args, paths: &DaemonPaths, executable: &Path) -> Result<()> {
    paths.ensure_private_base_dir().context("failed to prepare private daemon directory")?;
    let log = paths.open_log().context("failed to open private daemon log")?;
    let stderr = log.try_clone().context("failed to duplicate daemon log handle")?;
    let mut command = ProcessCommand::new(executable);
    for argument in daemon_child_arguments(args) {
        command.arg(argument);
    }
    command
        .arg("daemon")
        .env("TELEGRAM_MCP_DAEMON_DIR", &paths.base_dir)
        .stdin(Stdio::null())
        .stdout(Stdio::from(log))
        .stderr(Stdio::from(stderr));
    command.process_group(0);
    command.spawn().context("failed to spawn persistent Telegram MCP daemon")?;
    Ok(())
}

fn daemon_child_arguments(args: &Args) -> Vec<std::ffi::OsString> {
    let mut arguments = Vec::new();
    if args.demo {
        arguments.push("--demo".into());
    }
    push_path_argument(&mut arguments, "--session-path", args.session_path.as_ref());
    push_path_argument(&mut arguments, "--session-cache-dir", args.session_cache_dir.as_ref());
    push_path_argument(
        &mut arguments,
        "--attachment-cache-dir",
        args.attachment_cache_dir.as_ref(),
    );
    arguments.push("--max-download-bytes".into());
    arguments.push(args.max_download_bytes.to_string().into());
    arguments.push("--max-upload-bytes".into());
    arguments.push(args.max_upload_bytes.to_string().into());
    push_path_argument(&mut arguments, "--state-db-path", args.state_db_path.as_ref());
    push_path_argument(
        &mut arguments,
        "--message-cache-db-path",
        args.message_cache_db_path.as_ref(),
    );
    if let Some(max_age_days) = args.message_cache_max_age_days {
        arguments.push("--message-cache-max-age-days".into());
        arguments.push(max_age_days.to_string().into());
    }
    arguments.push("--message-cache-max-per-chat".into());
    arguments.push(args.message_cache_max_per_chat.to_string().into());
    arguments.push("--daemon-max-connections".into());
    arguments.push(args.daemon_max_connections.to_string().into());
    arguments.push("--daemon-init-timeout-secs".into());
    arguments.push(args.daemon_init_timeout_secs.to_string().into());
    if let Some(ro_socket) =
        args.read_only_socket.as_deref().map(str::trim).filter(|v| !v.is_empty())
    {
        arguments.push("--read-only-socket".into());
        arguments.push(ro_socket.into());
    }
    if let Some(http_listen) = args.http_listen {
        arguments.push("--http-listen".into());
        arguments.push(http_listen.to_string().into());
    }
    push_path_argument(&mut arguments, "--http-auth-token-file", args.http_auth_token_file.as_ref());
    if let Some(api_id) = args.api_id {
        arguments.push("--api-id".into());
        arguments.push(api_id.to_string().into());
    }
    arguments
}

fn normalize_lexical_path(path: &Path) -> PathBuf {
    let resolved_parent = path.parent().and_then(|parent| {
        if parent.as_os_str().is_empty() { None } else { std::fs::canonicalize(parent).ok() }
    });
    if let (Some(canon_parent), Some(file_name)) = (resolved_parent, path.file_name()) {
        return canon_parent.join(file_name);
    }
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            std::path::Component::CurDir => {},
            std::path::Component::ParentDir => {
                normalized.pop();
            },
            other => normalized.push(other.as_os_str()),
        }
    }
    let mut tail = Vec::new();
    let mut cursor = normalized.as_path();
    while let Some(parent) = cursor.parent() {
        let Some(name) = cursor.file_name() else {
            break;
        };
        tail.push(name.to_os_string());
        if parent.as_os_str().is_empty() {
            break;
        }
        if let Ok(canon_parent) = std::fs::canonicalize(parent) {
            let mut resolved = canon_parent;
            for part in tail.into_iter().rev() {
                resolved.push(part);
            }
            return resolved;
        }
        cursor = parent;
    }
    normalized
}

fn resolve_daemon_paths(args: &Args) -> Result<DaemonPaths> {
    let base = DaemonPaths::resolve_default();
    let working_directory = std::env::current_dir()
        .context("failed to resolve working directory for --read-only-socket")?;
    apply_read_only_socket_override_with_cwd(
        base,
        args.read_only_socket.as_deref(),
        &working_directory,
    )
}

fn resolve_read_only_socket_path(
    base: &DaemonPaths,
    raw_override: Option<&str>,
    working_directory: &Path,
) -> Result<Option<PathBuf>> {
    let Some(raw) = raw_override.map(str::trim).filter(|v| !v.is_empty()) else {
        return Ok(base.read_only_socket_path.as_deref().map(normalize_lexical_path));
    };
    if matches!(raw.to_ascii_lowercase().as_str(), "off" | "none" | "disabled" | "false" | "0") {
        return Ok(None);
    }
    let candidate = PathBuf::from(raw);
    let joined =
        if candidate.is_absolute() { candidate } else { working_directory.join(candidate) };
    let resolved = normalize_lexical_path(&joined);
    let primary = normalize_lexical_path(&base.socket_path);
    if resolved == primary {
        bail!(
            "--read-only-socket must differ from primary daemon socket {}",
            base.socket_path.display()
        );
    }
    Ok(Some(resolved))
}

fn apply_read_only_socket_override_with_cwd(
    paths: DaemonPaths,
    raw_override: Option<&str>,
    working_directory: &Path,
) -> Result<DaemonPaths> {
    let resolved = resolve_read_only_socket_path(&paths, raw_override, working_directory)?;
    Ok(paths.with_read_only_socket_path(resolved))
}

#[cfg(test)]
fn apply_read_only_socket_override(
    paths: DaemonPaths,
    raw_override: Option<&str>,
) -> Result<DaemonPaths> {
    let working_directory = std::env::current_dir()
        .context("failed to resolve working directory for --read-only-socket")?;
    apply_read_only_socket_override_with_cwd(paths, raw_override, &working_directory)
}

fn harden_daemon_state_trees(args: &Args, settings: &McpServerSettings) {
    let mut roots: Vec<PathBuf> = Vec::new();
    if let Some(state_dir) = settings.state_db_path.parent()
        && !state_dir.as_os_str().is_empty()
    {
        roots.push(state_dir.to_path_buf());
    }
    let session_cache_dir = session_selection_config(args).session_cache_dir();
    if !roots.iter().any(|existing| session_cache_dir.starts_with(existing)) {
        roots.push(session_cache_dir);
    }
    for root in roots {
        match telegram_personal_mcp::storage_prune::harden_state_tree_permissions(&root, false) {
            Ok(report) => {
                if report.tightened_dirs > 0 || report.tightened_files > 0 {
                    info!(
                        root = %root.display(),
                        tightened_dirs = report.tightened_dirs,
                        tightened_files = report.tightened_files,
                        scanned_dirs = report.scanned_dirs,
                        scanned_files = report.scanned_files,
                        skipped_foreign_owner = report.skipped_foreign_owner,
                        "tightened Telegram MCP state tree permissions to 0700/0600"
                    );
                }
                if !report.stale_tdata_backup_dirs.is_empty() {
                    tracing::warn!(
                        root = %root.display(),
                        stale_dirs = ?report.stale_tdata_backup_dirs,
                        "detected legacy TData/backup directories inside Telegram MCP state tree (permissions tightened to 0700/0600; review for archival/removal)"
                    );
                }
                if report.errors > 0 {
                    tracing::warn!(
                        root = %root.display(),
                        errors = report.errors,
                        error_samples = ?report.error_samples,
                        "some entries could not be permission-hardened at daemon startup"
                    );
                }
            },
            Err(err) => {
                tracing::warn!(
                    root = %root.display(),
                    error = %err,
                    "startup state tree permission hardening failed"
                );
            },
        }
    }
}

fn push_path_argument(
    arguments: &mut Vec<std::ffi::OsString>,
    name: &str,
    value: Option<&PathBuf>,
) {
    if let Some(value) = value {
        arguments.push(name.into());
        arguments.push(value.as_os_str().to_owned());
    }
}

fn parse_message_cache_max_age_days(value: &str) -> Result<u32, String> {
    let days = value
        .parse::<u32>()
        .map_err(|_| "message-cache max age must be a whole number of days".to_string())?;
    if days == 0 || days > MAX_MESSAGE_CACHE_AGE_DAYS {
        return Err(format!(
            "message-cache max age must be between 1 and {MAX_MESSAGE_CACHE_AGE_DAYS} days"
        ));
    }
    Ok(days)
}

fn parse_message_cache_max_per_chat(value: &str) -> Result<u32, String> {
    let max_per_chat = value
        .parse::<u32>()
        .map_err(|_| "message-cache max per chat must be a non-negative integer".to_string())?;
    if max_per_chat > telegram_personal_mcp::message_cache::MAX_MESSAGE_CACHE_MAX_PER_CHAT {
        return Err(format!(
            "message-cache max per chat must be at most {}",
            telegram_personal_mcp::message_cache::MAX_MESSAGE_CACHE_MAX_PER_CHAT
        ));
    }
    Ok(max_per_chat)
}

fn parse_daemon_max_connections(value: &str) -> Result<usize, String> {
    let max_conns = value
        .parse::<usize>()
        .map_err(|_| "daemon max connections must be a positive integer".to_string())?;
    if max_conns == 0 || max_conns > MAX_CONCURRENT_CONNECTIONS_LIMIT {
        return Err(format!(
            "daemon max connections must be between 1 and {MAX_CONCURRENT_CONNECTIONS_LIMIT}"
        ));
    }
    Ok(max_conns)
}

fn approval_from_env() -> Result<Option<(ApprovalPolicy, Arc<dyn ApprovalBot>)>> {
    let token = nonempty_env("TELEGRAM_MCP_APPROVAL_BOT_TOKEN");
    let chat_id = nonempty_env("TELEGRAM_MCP_APPROVAL_CHAT_ID");
    let user_id = nonempty_env("TELEGRAM_MCP_APPROVAL_USER_ID");
    if token.is_none() && chat_id.is_none() && user_id.is_none() {
        return Ok(None);
    }
    let token = token.context("TELEGRAM_MCP_APPROVAL_BOT_TOKEN is required")?;
    let approval_chat_id = parse_env_i64(
        "TELEGRAM_MCP_APPROVAL_CHAT_ID",
        chat_id.context("TELEGRAM_MCP_APPROVAL_CHAT_ID is required")?,
    )?;
    let approval_user_id = parse_env_i64(
        "TELEGRAM_MCP_APPROVAL_USER_ID",
        user_id.context("TELEGRAM_MCP_APPROVAL_USER_ID is required")?,
    )?;
    let ttl_seconds =
        optional_env_u64("TELEGRAM_MCP_APPROVAL_TTL_SECONDS")?.unwrap_or(24 * 60 * 60);
    let poll_timeout_seconds = optional_env_u64("TELEGRAM_MCP_APPROVAL_POLL_SECONDS")?.unwrap_or(5);
    let api_base = api_base_from_env()?;
    let proxy = proxy_from_env()?;
    let owner_grant_file =
        nonempty_env("TELEGRAM_MCP_OWNER_GRANT_FILE").map(std::path::PathBuf::from);
    let owner_permission_file =
        nonempty_env("TELEGRAM_MCP_OWNER_PERMISSION_FILE").map(std::path::PathBuf::from);
    let reaction_policy_file =
        nonempty_env("TELEGRAM_MCP_REACTION_POLICY_FILE").map(std::path::PathBuf::from);
    if let Some(path) = &owner_permission_file {
        // Absent, unreadable or evidence-less records never open a card path:
        // the consumer refuses them, and this line is the visible trace that
        // the permission mirror is (or is not) in play (#1598).
        match std::fs::read_to_string(path).ok().and_then(|raw| {
            serde_json::from_str::<telegram_personal_mcp::approval::OwnerPermissionsFile>(&raw).ok()
        }) {
            Some(file) => tracing::info!(
                target: "telegram_personal_mcp",
                records = file.permissions.len(),
                generated_at_unix = file.generated_at_unix,
                "owner permission mirror loaded: evidence-backed records cover their listed peers without a card"
            ),
            None => tracing::info!(
                target: "telegram_personal_mcp",
                "owner permission mirror present but unreadable or malformed; approval cards stay mandatory"
            ),
        }
    } else {
        tracing::info!(
            target: "telegram_personal_mcp",
            "owner permission mirror not configured; approval cards stay mandatory"
        );
    }
    if let Some(path) = &owner_grant_file {
        match std::fs::read_to_string(path).ok().and_then(|raw| {
            serde_json::from_str::<telegram_personal_mcp::approval::OwnerGrant>(&raw).ok()
        }) {
            Some(grant)
                if grant.is_live(
                    std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map(|d| d.as_secs() as i64)
                        .unwrap_or(0),
                ) =>
            {
                tracing::info!(
                target: "telegram_personal_mcp",
                remaining_messages = grant.remaining_messages,
                expires_at_unix = grant.expires_at_unix,
                peers = ?grant.allow_peers,
                "owner grant is live: sends to these peers skip the approval card"
                )
            },
            _ => tracing::info!(
                target: "telegram_personal_mcp",
                "owner grant file present but not live; approval cards stay mandatory"
            ),
        }
    }
    if let Some(path) = &reaction_policy_file {
        let now_unix = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs() as i64)
            .unwrap_or(0);
        let status = telegram_personal_mcp::approval::inspect_reaction_policy(
            Some(path.as_path()),
            approval_user_id,
            now_unix,
        );
        if status.active {
            tracing::info!(
                target: "telegram_personal_mcp",
                rules = status.rules_count,
                active_rules = status.active_rules_count,
                granted_by = approval_user_id,
                "reaction policy loaded: allowlisted channel emoji reactions skip approval cards"
            );
        } else if path.exists() {
            tracing::info!(
                target: "telegram_personal_mcp",
                rules = status.rules_count,
                "reaction policy file present but inactive, disabled, malformed, or owner-mismatch; approval cards stay mandatory"
            );
        } else {
            tracing::info!(
                target: "telegram_personal_mcp",
                "reaction policy file absent; approval cards stay mandatory"
            );
        }
    }
    let policy = ApprovalPolicy {
        approval_chat_id,
        approval_user_id,
        ttl_seconds,
        poll_timeout_seconds,
        owner_grant_file,
        owner_permission_file,
        reaction_policy_file,
    };
    policy.validate().map_err(anyhow::Error::msg)?;
    let bot: Arc<dyn ApprovalBot> =
        if let Some(path) = nonempty_env("TELEGRAM_MCP_APPROVAL_FANOUT_DB").map(PathBuf::from) {
            Arc::new(
                FanoutApprovalBot::new(token, api_base, proxy, path)
                    .map_err(|error| anyhow::anyhow!(error.to_string()))?,
            )
        } else {
            Arc::new(
                BotApiApprovalBot::new(token, api_base, proxy)
                    .map_err(|error| anyhow::anyhow!(error.to_string()))?,
            )
        };
    Ok(Some((policy, bot)))
}

fn nonempty_env(name: &str) -> Option<String> {
    std::env::var(name).ok().map(|value| value.trim().to_string()).filter(|value| !value.is_empty())
}

fn parse_env_i64(name: &str, value: String) -> Result<i64> {
    value.parse::<i64>().with_context(|| format!("{name} must be a signed integer"))
}

fn optional_env_u64(name: &str) -> Result<Option<u64>> {
    nonempty_env(name)
        .map(|value| value.parse::<u64>().with_context(|| format!("{name} must be an integer")))
        .transpose()
}

fn telegram_config(args: &Args) -> Result<Config> {
    let api_id = args
        .api_id
        .filter(|value| *value > 0)
        .context("--api-id or TELEGRAM_API_ID must be a positive integer")?;
    let api_hash = std::env::var("TELEGRAM_API_HASH")
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
        .context("TELEGRAM_API_HASH is required")?
        .to_string();
    let require_proxy = parse_bool_env_value(
        "TELEGRAM_MCP_REQUIRE_PROXY",
        read_optional_env_raw("TELEGRAM_MCP_REQUIRE_PROXY"),
    )?;
    let forbid_double_proxy = parse_bool_env_value(
        "TELEGRAM_MCP_FORBID_DOUBLE_PROXY",
        read_optional_env_raw("TELEGRAM_MCP_FORBID_DOUBLE_PROXY"),
    )?;
    let proxy = resolve_proxy_env(read_optional_env_raw("TELEGRAM_MCP_PROXY"), require_proxy)?;
    enforce_double_proxy_env(
        proxy.as_deref(),
        nonempty_env("LD_PRELOAD").as_deref(),
        nonempty_env("PROXYCHAINS_CONF_FILE").as_deref(),
        forbid_double_proxy,
    )?;
    let proxy_egress_guard = resolve_proxy_egress_guard_env(
        nonempty_env("TELEGRAM_MCP_FORBIDDEN_EGRESS_IPS").as_deref(),
        nonempty_env("TELEGRAM_MCP_EGRESS_CHECK_URLS").as_deref(),
        optional_env_u64("TELEGRAM_MCP_EGRESS_CHECK_TIMEOUT_SECS")?,
    )?;
    if proxy_egress_guard.is_some() && proxy.is_none() {
        anyhow::bail!(
            "TELEGRAM_MCP_PROXY is required when proxy egress preflight guard is configured"
        );
    }
    Ok(Config {
        session_path: args.session_path.clone(),
        session_cache_dir: args.session_cache_dir.clone(),
        proxy,
        require_proxy,
        proxy_egress_guard,
        api_id,
        api_hash,
    })
}

fn read_optional_env_raw(name: &str) -> Option<std::result::Result<String, std::ffi::OsString>> {
    match std::env::var(name) {
        Ok(value) => Some(Ok(value)),
        Err(std::env::VarError::NotPresent) => None,
        Err(std::env::VarError::NotUnicode(raw)) => Some(Err(raw)),
    }
}

fn parse_bool_env_value(
    name: &str,
    raw: Option<std::result::Result<String, std::ffi::OsString>>,
) -> Result<bool> {
    let Some(value) = raw else {
        return Ok(false);
    };
    let value = value.map_err(|_| anyhow::anyhow!("{name} must be valid UTF-8"))?;
    match value.trim().to_ascii_lowercase().as_str() {
        "" | "0" | "false" | "no" | "off" => Ok(false),
        "1" | "true" | "yes" | "on" => Ok(true),
        _ => anyhow::bail!("{name} must be a boolean (true/false/1/0)"),
    }
}

fn resolve_proxy_env(
    raw: Option<std::result::Result<String, std::ffi::OsString>>,
    require_proxy: bool,
) -> Result<Option<String>> {
    match raw {
        None => {
            if require_proxy {
                anyhow::bail!(
                    "TELEGRAM_MCP_PROXY is required when TELEGRAM_MCP_REQUIRE_PROXY is enabled"
                );
            }
            Ok(None)
        },
        Some(Err(_)) => anyhow::bail!("TELEGRAM_MCP_PROXY must be valid UTF-8"),
        Some(Ok(value)) => {
            let trimmed = value.trim();
            if trimmed.is_empty() {
                anyhow::bail!(
                    "TELEGRAM_MCP_PROXY is set but empty; refusing fail-open direct connection"
                );
            }
            telegram_personal_mcp::telegram::validate_socks5_proxy(trimmed)
                .map_err(|error| anyhow::anyhow!("TELEGRAM_MCP_PROXY is invalid: {error}"))?;
            Ok(Some(trimmed.to_string()))
        },
    }
}

fn proxy_from_env() -> Result<Option<String>> {
    let require_proxy = parse_bool_env_value(
        "TELEGRAM_MCP_REQUIRE_PROXY",
        read_optional_env_raw("TELEGRAM_MCP_REQUIRE_PROXY"),
    )?;
    resolve_proxy_env(read_optional_env_raw("TELEGRAM_MCP_PROXY"), require_proxy)
}

fn enforce_double_proxy_env(
    proxy: Option<&str>,
    ld_preload: Option<&str>,
    proxychains_conf: Option<&str>,
    forbid_double_proxy: bool,
) -> Result<()> {
    if let Some(conflict) = telegram_personal_mcp::proxy_guard::detect_double_proxy_conflict(
        proxy,
        ld_preload,
        proxychains_conf,
    ) {
        let details = conflict.summary();
        if forbid_double_proxy {
            anyhow::bail!(
                "{}",
                telegram_personal_mcp::proxy_guard::ProxyGuardError::DoubleProxyConflict {
                    details
                }
            );
        }
        tracing::warn!(
            details = %details,
            "double-proxying detected: native TELEGRAM_MCP_PROXY is active alongside proxychains; remove LD_PRELOAD/proxychains wrapper or set TELEGRAM_MCP_FORBID_DOUBLE_PROXY=1 after cutover"
        );
    }
    Ok(())
}

fn resolve_proxy_egress_guard_env(
    forbidden_ips_raw: Option<&str>,
    check_urls_raw: Option<&str>,
    timeout_secs: Option<u64>,
) -> Result<Option<telegram_personal_mcp::proxy_guard::ProxyEgressGuardConfig>> {
    let forbidden_ips = match forbidden_ips_raw {
        Some(raw) => telegram_personal_mcp::proxy_guard::parse_forbidden_egress_entries(raw)?,
        None => Vec::new(),
    };
    let check_urls = match check_urls_raw {
        Some(raw) => telegram_personal_mcp::proxy_guard::parse_egress_check_urls(raw)?,
        None => Vec::new(),
    };
    if forbidden_ips.is_empty() && check_urls.is_empty() {
        return Ok(None);
    }
    let guard = telegram_personal_mcp::proxy_guard::ProxyEgressGuardConfig {
        forbidden_ips,
        check_urls,
        timeout_secs: telegram_personal_mcp::proxy_guard::clamp_egress_timeout_secs(timeout_secs),
    };
    guard.validate()?;
    Ok(Some(guard))
}

fn resolve_api_base_env(
    raw: Option<std::result::Result<String, std::ffi::OsString>>,
) -> Result<String> {
    match raw {
        None => Ok("https://api.telegram.org".to_string()),
        Some(Err(_)) => anyhow::bail!("TELEGRAM_MCP_APPROVAL_API_BASE must be valid UTF-8"),
        Some(Ok(value)) => {
            let trimmed = value.trim();
            if trimmed.is_empty() {
                anyhow::bail!(
                    "TELEGRAM_MCP_APPROVAL_API_BASE is set but empty; unset it to use https://api.telegram.org"
                );
            }
            telegram_personal_mcp::approval::validate_api_base(trimmed).map_err(|error| {
                anyhow::anyhow!("TELEGRAM_MCP_APPROVAL_API_BASE is invalid: {error}")
            })
        },
    }
}

fn api_base_from_env() -> Result<String> {
    resolve_api_base_env(read_optional_env_raw("TELEGRAM_MCP_APPROVAL_API_BASE"))
}

fn session_selection_config(args: &Args) -> Config {
    Config {
        session_path: args.session_path.clone(),
        session_cache_dir: args.session_cache_dir.clone(),
        proxy: None,
        require_proxy: false,
        proxy_egress_guard: None,
        api_id: 0,
        api_hash: String::new(),
    }
}

async fn doctor(config: Config) -> Result<()> {
    let client = TelegramClient::new(config);
    let (account, session_path) = client.get_me(None).await?;
    let report = DoctorReport {
        status: "ready",
        session_path: session_path.display().to_string(),
        user_id: account.user_id,
        first_name: account.first_name,
        username: account.username,
    };
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(())
}

fn list_sessions(config: &Config) -> Result<()> {
    let candidates = config
        .session_candidates()?
        .into_iter()
        .map(|path| path.display().to_string())
        .collect::<Vec<_>>();
    let report = SessionListReport { candidate_count: candidates.len(), candidates };
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(())
}

async fn auth_login(config: Config) -> Result<()> {
    ensure_interactive_terminal()?;
    let client = TelegramClient::new(config);
    let login = client.begin_login().await?;
    let status = if login.is_authorized().await? {
        "already_authorized"
    } else {
        let phone = normalize_phone(&prompt_line(
            "Phone number in international format (for example +14155550132): ",
        )?)
        .map_err(anyhow::Error::msg)?;
        if let LoginRequestOutcome::CodeRequired(challenge) =
            login.request_login_code(&phone).await?
        {
            eprintln!("Telegram sent a login code. The code will not be echoed.");

            let code = Zeroizing::new(prompt_secret("Login code: ")?);
            if code.is_empty() {
                bail!("login code cannot be empty");
            }
            match login.sign_in(&challenge, code.as_str()).await? {
                LoginCodeOutcome::Authorized => {},
                LoginCodeOutcome::PasswordRequired(challenge) => {
                    eprintln!("Two-step verification is enabled. The password will not be echoed.");
                    let password = Zeroizing::new(prompt_secret("2FA password: ")?);
                    if password.is_empty() {
                        bail!("2FA password cannot be empty");
                    }
                    login.check_password(challenge, password.as_bytes()).await?;
                },
            }
        }
        login.save_session_or_revoke().await?;
        "authenticated"
    };

    let account = login.get_me().await?;
    let report = AuthLoginReport {
        status,
        session_path: login.path().display().to_string(),
        user_id: account.user_id,
        first_name: account.first_name,
        username: account.username,
    };
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(())
}

fn ensure_interactive_terminal() -> Result<()> {
    if !io::stdin().is_terminal() || !io::stderr().is_terminal() {
        bail!(
            "auth login requires an interactive terminal; login codes and 2FA passwords are not accepted through pipes or command arguments"
        );
    }
    Ok(())
}

fn prompt_line(prompt: &str) -> Result<String> {
    eprint!("{prompt}");
    io::stderr().flush()?;
    let mut value = String::new();
    let bytes = io::stdin().read_line(&mut value)?;
    if bytes == 0 {
        bail!("interactive input ended before login completed");
    }
    Ok(value.trim().to_string())
}

fn prompt_secret(prompt: &str) -> Result<String> {
    eprint!("{prompt}");
    io::stderr().flush()?;
    rpassword::read_password().context("failed to read hidden terminal input")
}

fn normalize_phone(raw: &str) -> std::result::Result<String, &'static str> {
    let value = raw.trim();
    if !value.starts_with('+') {
        return Err("phone number must start with + and include the country code");
    }

    let mut digits = String::new();
    for character in value.chars().skip(1) {
        match character {
            '0'..='9' => digits.push(character),
            ' ' | '-' | '(' | ')' => {},
            _ => return Err("phone number contains unsupported characters"),
        }
    }
    if !(7..=15).contains(&digits.len()) {
        return Err("phone number must contain between 7 and 15 digits");
    }
    Ok(format!("+{digits}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn phone_parser_normalizes_common_formatting() {
        assert_eq!(normalize_phone(" +1 (415) 555-0132 "), Ok("+14155550132".to_string()));
    }

    #[test]
    fn phone_parser_requires_international_format() {
        assert_eq!(
            normalize_phone("4155550132"),
            Err("phone number must start with + and include the country code")
        );
    }

    #[test]
    fn phone_parser_rejects_letters_and_impossible_lengths() {
        assert_eq!(
            normalize_phone("+1-800-FLOWERS"),
            Err("phone number contains unsupported characters")
        );
        assert_eq!(
            normalize_phone("+123"),
            Err("phone number must contain between 7 and 15 digits")
        );
    }

    #[test]
    fn message_cache_retention_parser_is_bounded_and_forwarded_to_daemon() {
        let args = Args::try_parse_from([
            "telegram-personal-mcp",
            "--demo",
            "--message-cache-max-age-days",
            "30",
            "serve",
        ])
        .expect("valid retention CLI");
        assert_eq!(args.message_cache_max_age_days, Some(30));
        let child = daemon_child_arguments(&args)
            .into_iter()
            .map(|value| value.to_string_lossy().into_owned())
            .collect::<Vec<_>>();
        assert!(
            child.windows(2).any(|pair| pair == ["--message-cache-max-age-days", "30"]),
            "proxy startup must preserve the retention policy for the daemon child"
        );

        for invalid in ["0", "36501", "not-a-number"] {
            assert!(
                Args::try_parse_from([
                    "telegram-personal-mcp",
                    "--message-cache-max-age-days",
                    invalid,
                    "serve",
                ])
                .is_err(),
                "{invalid:?} must be rejected"
            );
        }
    }

    #[test]
    fn daemon_identity_binds_the_exact_executable_bytes() {
        let temporary = tempdir().expect("temporary directory");
        let first = temporary.path().join("first");
        let second = temporary.path().join("second");
        std::fs::write(&first, b"generation-a").expect("first executable fixture");
        std::fs::write(&second, b"generation-b").expect("second executable fixture");

        let mut first_identity = Sha256::new();
        hash_daemon_identity_file(&mut first_identity, "executable_sha256", &first)
            .expect("first identity");
        let mut repeated_identity = Sha256::new();
        hash_daemon_identity_file(&mut repeated_identity, "executable_sha256", &first)
            .expect("repeated identity");
        let mut second_identity = Sha256::new();
        hash_daemon_identity_file(&mut second_identity, "executable_sha256", &second)
            .expect("second identity");

        assert_eq!(first_identity.finalize(), repeated_identity.finalize());
        assert_ne!(Sha256::digest(b"generation-a"), Sha256::digest(b"generation-b"));
        assert_ne!(
            {
                let mut value = Sha256::new();
                hash_daemon_identity_file(&mut value, "executable_sha256", &first)
                    .expect("first comparison identity");
                value.finalize()
            },
            second_identity.finalize()
        );
    }

    #[test]
    fn explicit_daemon_executable_is_absolute_and_byte_identified() {
        let temporary = tempdir().expect("temporary directory");
        let executable = temporary.path().join("compatible-daemon");
        std::fs::write(&executable, b"compatible-generation").expect("daemon executable fixture");
        let args = Args::try_parse_from([
            "telegram-personal-mcp",
            "--demo",
            "--daemon-executable",
            executable.to_str().expect("UTF-8 fixture path"),
            "serve",
        ])
        .expect("explicit daemon executable");

        assert_eq!(selected_daemon_executable(&args).expect("selected daemon"), executable);
        assert!(daemon_config_identity(&args, &executable).is_ok());

        let relative = Args::try_parse_from([
            "telegram-personal-mcp",
            "--daemon-executable",
            "relative-daemon",
            "serve",
        ])
        .expect("relative path is parsed before semantic validation");
        assert!(selected_daemon_executable(&relative).is_err());
    }

    #[test]
    fn proxy_env_fails_closed_when_empty_invalid_or_required() {
        assert_eq!(resolve_proxy_env(None, false).expect("unset optional proxy"), None);
        assert!(
            resolve_proxy_env(None, true).is_err(),
            "missing proxy must fail when TELEGRAM_MCP_REQUIRE_PROXY is enabled"
        );
        assert!(
            resolve_proxy_env(Some(Ok("".to_string())), false).is_err(),
            "empty TELEGRAM_MCP_PROXY must fail closed instead of falling back to direct"
        );
        assert!(
            resolve_proxy_env(Some(Ok("   ".to_string())), false).is_err(),
            "whitespace TELEGRAM_MCP_PROXY must fail closed"
        );
        assert!(
            resolve_proxy_env(Some(Ok("https://proxy.example:443".to_string())), false).is_err(),
            "non-SOCKS5 TELEGRAM_MCP_PROXY must fail closed at startup"
        );
        assert_eq!(
            resolve_proxy_env(Some(Ok("  socks5://127.0.0.1:1080  ".to_string())), true)
                .expect("valid SOCKS5 proxy"),
            Some("socks5://127.0.0.1:1080".to_string())
        );
    }

    #[test]
    fn daemon_config_identity_tracks_require_proxy_double_proxy_and_egress_guard_envs() {
        let args = Args::try_parse_from(["telegram-personal-mcp", "serve"]).expect("parse args");
        let exe = std::env::current_exe().expect("current test executable");
        let hash_for = |pairs: &[(&str, &str)]| {
            let map: std::collections::HashMap<&str, &str> = pairs.iter().copied().collect();
            daemon_config_identity_with_env(&args, &exe, |key| {
                map.get(key).map(|value| (*value).to_string())
            })
            .expect("identity")
            .sha256()
            .to_string()
        };

        let base = hash_for(&[("TELEGRAM_MCP_PROXY", "socks5://127.0.0.1:2080")]);
        let with_require = hash_for(&[
            ("TELEGRAM_MCP_PROXY", "socks5://127.0.0.1:2080"),
            ("TELEGRAM_MCP_REQUIRE_PROXY", "1"),
        ]);
        let with_ld_preload = hash_for(&[
            ("TELEGRAM_MCP_PROXY", "socks5://127.0.0.1:2080"),
            ("LD_PRELOAD", "/usr/lib/libproxychains4.so"),
        ]);
        let with_pc_conf = hash_for(&[
            ("TELEGRAM_MCP_PROXY", "socks5://127.0.0.1:2080"),
            ("PROXYCHAINS_CONF_FILE", "/tmp/proxychains-2080.conf"),
        ]);
        let with_egress = hash_for(&[
            ("TELEGRAM_MCP_PROXY", "socks5://127.0.0.1:2080"),
            ("TELEGRAM_MCP_FORBIDDEN_EGRESS_IPS", "185.10.10.10"),
            ("TELEGRAM_MCP_EGRESS_CHECK_URLS", "https://api4.ipify.org"),
        ]);

        assert_ne!(base, with_require, "TELEGRAM_MCP_REQUIRE_PROXY must alter daemon identity");
        assert_ne!(base, with_ld_preload, "LD_PRELOAD must alter daemon identity");
        assert_ne!(base, with_pc_conf, "PROXYCHAINS_CONF_FILE must alter daemon identity");
        assert_ne!(base, with_egress, "egress guard config must alter daemon identity");
    }

    #[test]
    fn double_proxy_and_egress_guard_env_helpers_enforce_fail_closed_contracts() {
        // Double proxy rejected when strict flag enabled, allowed with warning otherwise
        assert!(
            enforce_double_proxy_env(
                Some("socks5://127.0.0.1:2080"),
                Some("/usr/lib/libproxychains4.so"),
                None,
                true,
            )
            .is_err()
        );
        assert!(
            enforce_double_proxy_env(
                Some("socks5://127.0.0.1:2080"),
                Some("/usr/lib/libproxychains4.so"),
                None,
                false,
            )
            .is_ok()
        );
        assert!(
            enforce_double_proxy_env(Some("socks5://127.0.0.1:2080"), None, None, true).is_ok()
        );

        // Forbidden IPs without check URLs fail closed
        assert!(resolve_proxy_egress_guard_env(Some("185.10.10.10"), None, None).is_err());
        // Malformed IP fails closed
        assert!(
            resolve_proxy_egress_guard_env(
                Some("not-an-ip"),
                Some("https://api4.ipify.org"),
                None,
            )
            .is_err()
        );
        // Valid forbidden CIDR + IPv4/IPv6 check URLs succeed
        let guard = resolve_proxy_egress_guard_env(
            Some("185.10.10.0/24, 2001:db8::1"),
            Some("https://api4.ipify.org, https://api6.ipify.org"),
            Some(99),
        )
        .expect("valid guard")
        .expect("some guard");
        assert_eq!(guard.forbidden_ips.len(), 2);
        assert_eq!(guard.check_urls.len(), 2);
        assert_eq!(guard.timeout_secs, 30);
    }

    #[test]
    fn api_base_env_fails_closed_on_empty_or_untrusted_hosts() {
        assert_eq!(
            resolve_api_base_env(None).expect("default official Bot API"),
            "https://api.telegram.org"
        );
        assert!(resolve_api_base_env(Some(Ok("".to_string()))).is_err());
        assert!(resolve_api_base_env(Some(Ok("https://evil.example".to_string()))).is_err());
        assert!(
            resolve_api_base_env(Some(Ok("http://127.0.0.1.evil.example".to_string()))).is_err()
        );
        assert_eq!(
            resolve_api_base_env(Some(Ok("http://127.0.0.1:18080/".to_string())))
                .expect("loopback test server"),
            "http://127.0.0.1:18080"
        );
    }

    #[test]
    fn daemon_connection_limits_cli_is_bounded_and_forwarded_to_daemon() {
        let args = Args::try_parse_from([
            "telegram-personal-mcp",
            "--demo",
            "--daemon-max-connections",
            "32",
            "--daemon-init-timeout-secs",
            "10",
            "serve",
        ])
        .expect("valid daemon connection limits CLI");
        assert_eq!(args.daemon_max_connections, 32);
        assert_eq!(args.daemon_init_timeout_secs, 10);

        let child = daemon_child_arguments(&args)
            .into_iter()
            .map(|value| value.to_string_lossy().into_owned())
            .collect::<Vec<_>>();
        assert!(
            child.windows(2).any(|pair| pair == ["--daemon-max-connections", "32"]),
            "proxy startup must forward --daemon-max-connections to the daemon child"
        );
        assert!(
            child.windows(2).any(|pair| pair == ["--daemon-init-timeout-secs", "10"]),
            "proxy startup must forward --daemon-init-timeout-secs to the daemon child"
        );

        for invalid in ["0", "4097", "not-a-number"] {
            assert!(
                Args::try_parse_from([
                    "telegram-personal-mcp",
                    "--daemon-max-connections",
                    invalid,
                    "serve",
                ])
                .is_err(),
                "--daemon-max-connections {invalid:?} must be rejected"
            );
        }
        for invalid in ["0", "301", "not-a-number"] {
            assert!(
                Args::try_parse_from([
                    "telegram-personal-mcp",
                    "--daemon-init-timeout-secs",
                    invalid,
                    "serve",
                ])
                .is_err(),
                "--daemon-init-timeout-secs {invalid:?} must be rejected"
            );
        }
    }

    #[test]
    fn read_only_socket_cli_override_parses_disables_and_rejects_collision() {
        let base = DaemonPaths::new("/run/user/1000/tg-test");
        let default_paths = apply_read_only_socket_override(base.clone(), None).expect("default");
        assert_eq!(
            default_paths.read_only_socket_path,
            Some(PathBuf::from("/run/user/1000/tg-test/daemon-ro.sock"))
        );

        for disable in ["off", "NONE", "disabled", "false", "0"] {
            let disabled = apply_read_only_socket_override(base.clone(), Some(disable))
                .expect("disable value");
            assert_eq!(disabled.read_only_socket_path, None);
        }

        let custom = apply_read_only_socket_override(
            base.clone(),
            Some("/run/user/1000/tg-test/custom-ro.sock"),
        )
        .expect("custom path");
        assert_eq!(
            custom.read_only_socket_path,
            Some(PathBuf::from("/run/user/1000/tg-test/custom-ro.sock"))
        );

        for collision in [
            "/run/user/1000/tg-test/daemon.sock",
            "/run/user/1000/tg-test/./daemon.sock",
            "/run/user/1000/tg-test/../tg-test/daemon.sock",
        ] {
            assert!(
                apply_read_only_socket_override(base.clone(), Some(collision)).is_err(),
                "colliding read-only socket path {collision:?} must fail closed"
            );
        }

        // Daemon config identity normalizes disable tokens and explicit default RO path.
        let exe = std::env::current_exe().expect("current test executable");
        let base_args = Args::try_parse_from(["telegram-personal-mcp", "serve"]).expect("parse");
        let default_ro = DaemonPaths::resolve_default()
            .read_only_socket_path
            .expect("default ro path")
            .display()
            .to_string();
        let hash_ro = |raw: Option<&str>| {
            daemon_config_identity_with_env(&base_args, &exe, |key| {
                if key == "TELEGRAM_MCP_READ_ONLY_SOCKET" { raw.map(str::to_string) } else { None }
            })
            .expect("identity")
            .sha256()
            .to_string()
        };
        assert_eq!(
            hash_ro(None),
            hash_ro(Some(&default_ro)),
            "explicit default RO socket path must match omitted flag identity"
        );
        assert_eq!(
            hash_ro(Some("off")),
            hash_ro(Some("NONE")),
            "equivalent disable tokens must produce identical daemon identity"
        );
        assert_ne!(hash_ro(None), hash_ro(Some("off")));

        let args = Args::try_parse_from([
            "telegram-personal-mcp",
            "--demo",
            "--read-only-socket",
            "off",
            "serve",
        ])
        .expect("parse --read-only-socket");
        let child = daemon_child_arguments(&args)
            .into_iter()
            .map(|value| value.to_string_lossy().into_owned())
            .collect::<Vec<_>>();
        assert!(
            child.windows(2).any(|pair| pair == ["--read-only-socket", "off"]),
            "proxy startup must forward --read-only-socket to daemon child"
        );
    }

    #[cfg(unix)]
    #[test]
    fn normalize_lexical_path_canonicalizes_symlinked_ancestor_before_parent_exists() {
        let temp = tempfile::tempdir().expect("tempdir");
        let real_root = temp.path().join("real");
        std::fs::create_dir(&real_root).expect("create real root");
        let symlink_root = temp.path().join("link");
        std::os::unix::fs::symlink(&real_root, &symlink_root).expect("create symlink root");

        let uncreated_via_link = symlink_root.join("daemon").join("daemon-ro.sock");
        let uncreated_via_real = real_root.join("daemon").join("daemon-ro.sock");
        let before = normalize_lexical_path(&uncreated_via_link);
        assert_eq!(before, normalize_lexical_path(&uncreated_via_real));

        std::fs::create_dir(real_root.join("daemon")).expect("create daemon dir");
        let after = normalize_lexical_path(&uncreated_via_link);
        assert_eq!(
            before, after,
            "path normalization must stay identical before and after parent directory creation"
        );
    }

    #[test]
    fn daemon_config_identity_tracks_reaction_policy_file_env() {
        let exe = std::env::current_exe().expect("current test executable");
        let args = Args::try_parse_from(["telegram-personal-mcp", "serve"]).expect("parse");
        let hash_policy = |raw: Option<&str>| {
            daemon_config_identity_with_env(&args, &exe, |key| {
                if key == "TELEGRAM_MCP_REACTION_POLICY_FILE" {
                    raw.map(str::to_string)
                } else {
                    None
                }
            })
            .expect("identity")
            .sha256()
            .to_string()
        };
        let without = hash_policy(None);
        let with_a = hash_policy(Some("/tmp/reaction-policy-a.json"));
        let with_b = hash_policy(Some("/tmp/reaction-policy-b.json"));
        assert_ne!(without, with_a);
        assert_ne!(with_a, with_b);
        assert_eq!(with_a, hash_policy(Some("/tmp/reaction-policy-a.json")));
    }
}
