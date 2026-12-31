//! ActFlow host binary: owns `main`, Tokio Runtime, CLI parsing, tracing subscriber,
//! OS signals, `ComponentSelection`, `daemon.runtime.json`, and checked graceful shutdown.

use std::collections::BTreeMap;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[cfg(windows)]
mod win_service;

use actflow_mods::git::GitPoolService;
use actflow_mods::store::{StateStoreService, now_ms};
use actflow_mods::{AssemblyMode, HostHandles, build_selection, register_all, run_doctor_checks};
use actflow_proto::{
    BackendKind, DaemonRuntimeInfo, EventName, ExecuteOnceAck, ExecuteOnceRequest,
    HealthSnapshotDto, TakeoverConfig, TriggerSource, component_id, topic,
};
use clap::{Args, Parser, Subcommand};
use modorch::prelude::*;
use modorch::{
    Destination, ExecutionResources, HubLimits, MessageOptions, ShutdownOptions, ShutdownReceipt,
};
use rand::Rng;

#[derive(Parser)]
#[command(
    name = "actflow",
    version,
    about = "Zero-intrusion lightweight GitHub Actions failover runner built on modorch-rs"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Start persistent failover daemon with ETag polling, execution, Commit Status reporting & Web UI.
    Daemon {
        /// Path to `takeover.toml` (auto-discovers `./takeover.toml`, user config dir, or `/etc/actflow/takeover.toml` when omitted).
        #[arg(long)]
        config: Option<PathBuf>,
        /// Optional `actflow.env` file with `KEY=VALUE` lines loaded before startup.
        #[arg(long)]
        env_file: Option<PathBuf>,
        #[arg(long)]
        trigger_head_on_init: bool,
        /// Optional local `frontend/` directory for hot-reading Web UI assets during development.
        #[arg(long)]
        ui_dev_dir: Option<PathBuf>,
    },
    /// Manage OS service execution (Windows Service Control Manager).
    Service {
        #[command(subcommand)]
        action: ServiceSubcommand,
    },
    /// Execute a single local or targeted remote workflow run and exit.
    Run(RunArgs),
    /// Inspect live daemon health/metrics or fall back to read-only state.db summary when offline.
    Status {
        #[arg(long)]
        config: Option<PathBuf>,
        #[arg(long, default_value_t = 10)]
        limit: usize,
        /// Print the Web Console URL and `daemon.runtime.json` path (without echoing admin_token).
        #[arg(long)]
        show_url: bool,
        /// Output machine-readable JSON on stdout.
        #[arg(long)]
        json: bool,
    },
    /// View or follow sanitized logs for a run.
    Logs {
        run_id: String,
        #[arg(long)]
        job: Option<String>,
        #[arg(long)]
        follow: bool,
        #[arg(long)]
        config: Option<PathBuf>,
        /// Output machine-readable JSON on stdout.
        #[arg(long)]
        json: bool,
    },
    /// Manage local persisted cache and artifacts.
    Cache {
        #[command(subcommand)]
        action: CacheSubcommand,
    },
    /// Verify Git, Node, Docker, network bridge, PAT and project secret references.
    Doctor {
        #[arg(long)]
        config: Option<PathBuf>,
        /// Output machine-readable JSON on stdout.
        #[arg(long)]
        json: bool,
    },
    /// Trigger a workflow run on a remote or local ActFlow daemon via Bearer API.
    Trigger(TriggerArgs),
    /// Cancel an active workflow run on a remote or local ActFlow daemon.
    Cancel {
        run_id: String,
        #[command(flatten)]
        remote: RemoteArgs,
    },
    /// Toggle maintenance drain mode on a remote or local ActFlow daemon.
    Drain {
        /// Resume normal polling and trigger intake instead of draining.
        #[arg(long)]
        resume: bool,
        /// Poll `/healthz` until `active_jobs == 0 && active_runs == 0`.
        #[arg(long)]
        wait: bool,
        #[arg(long, default_value_t = 600)]
        timeout_secs: u64,
        #[command(flatten)]
        remote: RemoteArgs,
    },
    /// Manage monitored Git projects on a remote or local ActFlow daemon.
    Projects {
        #[command(subcommand)]
        action: ProjectsSubcommand,
    },
    /// Approve a job waiting on a protected Environment approval gate (Phase 2).
    Approve {
        job_run_id: String,
        #[arg(long, default_value = "")]
        note: String,
        #[arg(long)]
        config: Option<PathBuf>,
    },
    /// Reject a job waiting on a protected Environment approval gate (Phase 2).
    Reject {
        job_run_id: String,
        #[arg(long, default_value = "")]
        note: String,
        #[arg(long)]
        config: Option<PathBuf>,
    },
}

#[derive(Args)]
struct RunArgs {
    /// Run against a local working directory (isolated snapshot, zero repo mutation, no GitHub API calls).
    #[arg(long, conflicts_with = "repo")]
    local: bool,
    /// Local repository directory for `--local` (defaults to current working directory).
    #[arg(long)]
    path: Option<PathBuf>,
    /// Target remote GitHub repository (`owner/name`) for targeted re-run.
    #[arg(long)]
    repo: Option<String>,
    #[arg(long)]
    pr: Option<u64>,
    #[arg(long)]
    sha: Option<String>,
    #[arg(long)]
    branch: Option<String>,
    #[arg(long)]
    tag: Option<String>,
    #[arg(long)]
    config: Option<PathBuf>,
    #[arg(long)]
    workflow: Option<String>,
    #[arg(long)]
    job: Option<String>,
    #[arg(long)]
    matrix: Option<String>,
    /// Workflow dispatch input pair (`KEY=VALUE`, repeatable).
    #[arg(long = "input", value_name = "KEY=VALUE")]
    inputs: Vec<String>,
    #[arg(long)]
    backend: Option<String>,
    #[arg(long)]
    report_status: bool,
}

#[derive(Args, Clone, Debug)]
struct RemoteArgs {
    /// Target daemon base URL (overrides ACTFLOW_URL and daemon.runtime.json).
    #[arg(long)]
    url: Option<String>,
    /// Bearer admin token (overrides ACTFLOW_ADMIN_TOKEN and daemon.runtime.json; never echoed).
    #[arg(long)]
    token: Option<String>,
    #[arg(long)]
    config: Option<PathBuf>,
    /// Output machine-readable JSON on stdout.
    #[arg(long)]
    json: bool,
}

#[derive(Args, Clone, Debug)]
struct TriggerArgs {
    #[arg(long)]
    repo: String,
    #[arg(long)]
    branch: Option<String>,
    #[arg(long)]
    tag: Option<String>,
    #[arg(long)]
    sha: Option<String>,
    #[arg(long)]
    pr: Option<u64>,
    #[arg(long)]
    workflow: Option<String>,
    #[arg(long)]
    job: Option<String>,
    #[arg(long = "input", value_name = "KEY=VALUE")]
    inputs: Vec<String>,
    #[arg(long)]
    report_status: bool,
    #[arg(long)]
    idempotency_key: Option<String>,
    #[arg(long)]
    source: Option<String>,
    #[arg(long)]
    workspace_id: Option<String>,
    #[arg(long)]
    task_id: Option<String>,
    #[arg(long)]
    item_id: Option<String>,
    #[arg(long)]
    wait: bool,
    #[arg(long, default_value_t = 3600)]
    timeout_secs: u64,
    #[command(flatten)]
    remote: RemoteArgs,
}

#[derive(Subcommand)]
enum ProjectsSubcommand {
    List {
        #[command(flatten)]
        remote: RemoteArgs,
    },
    Add {
        repo: String,
        #[arg(long = "branch")]
        branches: Vec<String>,
        #[arg(long = "tag")]
        tags: Vec<String>,
        #[arg(long)]
        no_prs: bool,
        #[arg(long)]
        disabled: bool,
        #[command(flatten)]
        remote: RemoteArgs,
    },
    Remove {
        repo: String,
        #[command(flatten)]
        remote: RemoteArgs,
    },
    Toggle {
        repo: String,
        #[arg(long)]
        enabled: bool,
        #[command(flatten)]
        remote: RemoteArgs,
    },
    PollNow {
        repo: String,
        #[command(flatten)]
        remote: RemoteArgs,
    },
}

#[derive(Subcommand)]
enum ServiceSubcommand {
    /// Run ActFlow under the Windows Service Control Manager (SCM).
    Run {
        /// Path to `takeover.toml` (auto-discovers when omitted).
        #[arg(long)]
        config: Option<PathBuf>,
        /// Optional `actflow.env` file with `KEY=VALUE` lines loaded before startup.
        #[arg(long)]
        env_file: Option<PathBuf>,
        /// Registered Windows Service name.
        #[arg(long, default_value = "ActFlow")]
        service_name: String,
        #[arg(long)]
        trigger_head_on_init: bool,
    },
}

#[derive(Subcommand)]
enum CacheSubcommand {
    Prune {
        #[arg(long)]
        config: Option<PathBuf>,
        #[arg(long)]
        all: bool,
        #[arg(long)]
        max_age_days: Option<u64>,
        /// Output machine-readable JSON on stdout.
        #[arg(long)]
        json: bool,
    },
}

fn main() {
    let cli = Cli::parse();

    // Load optional env_file on the single main thread before creating Tokio or SCM threads.
    let env_file = match &cli.command {
        Commands::Daemon { env_file, .. } => env_file.as_deref(),
        Commands::Service {
            action: ServiceSubcommand::Run { env_file, .. },
        } => env_file.as_deref(),
        _ => None,
    };
    if let Some(path) = env_file
        && let Err(err) = load_env_file(path)
    {
        eprintln!("actflow error: {err}");
        std::process::exit(1);
    }

    if let Commands::Service {
        action:
            ServiceSubcommand::Run {
                config,
                service_name,
                trigger_head_on_init,
                ..
            },
    } = cli.command
    {
        let exit_code = {
            #[cfg(windows)]
            {
                match win_service::run_windows_service(service_name, config, trigger_head_on_init) {
                    Ok(code) => code,
                    Err(err) => {
                        eprintln!("actflow error: {err}");
                        1
                    }
                }
            }
            #[cfg(not(windows))]
            {
                let _ = (config, service_name, trigger_head_on_init);
                eprintln!(
                    "actflow error: `actflow service run` is only supported on Windows (use systemd with `actflow daemon` on Linux)"
                );
                1
            }
        };
        if exit_code != 0 {
            std::process::exit(exit_code);
        }
        return;
    }

    init_tracing(None);
    let rt = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(err) => {
            eprintln!("actflow error: failed to initialize Tokio runtime: {err}");
            std::process::exit(1);
        }
    };
    let exit_code = match rt.block_on(dispatch(cli)) {
        Ok(code) => code,
        Err(err) => {
            eprintln!("actflow error: {err}");
            1
        }
    };
    if exit_code != 0 {
        std::process::exit(exit_code);
    }
}

struct SharedFileWriter(Arc<Mutex<std::fs::File>>);

impl Write for SharedFileWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let mut guard = self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.write(buf)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        let mut guard = self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.flush()
    }
}

pub(crate) fn init_tracing(log_file: Option<&Path>) {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    if let Some(path) = log_file {
        if let Some(parent) = path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        match std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
        {
            Ok(file) => {
                let shared = Arc::new(Mutex::new(file));
                let _ = tracing_subscriber::fmt()
                    .with_env_filter(filter)
                    .with_target(false)
                    .with_ansi(false)
                    .with_writer(move || SharedFileWriter(shared.clone()))
                    .try_init();
                return;
            }
            Err(err) => {
                eprintln!(
                    "warning: failed to open service log {}: {err}",
                    path.display()
                );
            }
        }
    }
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .try_init();
}

fn parse_env_line(raw: &str) -> Option<(String, String)> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.starts_with('#') {
        return None;
    }
    let body = trimmed.strip_prefix("export ").unwrap_or(trimmed).trim();
    let (raw_key, raw_val) = body.split_once('=')?;
    let key = raw_key.trim();
    if key.is_empty() {
        return None;
    }
    let val_trimmed = raw_val.trim();
    let value = if val_trimmed.len() >= 2
        && ((val_trimmed.starts_with('"') && val_trimmed.ends_with('"'))
            || (val_trimmed.starts_with('\'') && val_trimmed.ends_with('\'')))
    {
        &val_trimmed[1..val_trimmed.len() - 1]
    } else {
        val_trimmed
    };
    Some((key.to_string(), value.to_string()))
}

fn load_env_file(path: &Path) -> Result<usize, String> {
    let content = match std::fs::read_to_string(path) {
        Ok(c) => c,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(err) => {
            return Err(format!("failed to read env file {}: {err}", path.display()));
        }
    };
    let mut loaded = 0usize;
    for line in content.lines() {
        if let Some((key, value)) = parse_env_line(line) {
            // SAFETY: called on the single main thread before creating the Tokio runtime or SCM threads.
            unsafe {
                std::env::set_var(&key, &value);
            }
            loaded += 1;
        }
    }
    Ok(loaded)
}

fn default_config_candidates() -> Vec<PathBuf> {
    let mut candidates = vec![PathBuf::from("takeover.toml")];
    #[cfg(windows)]
    {
        if let Ok(appdata) = std::env::var("APPDATA")
            && !appdata.trim().is_empty()
        {
            candidates.push(PathBuf::from(appdata).join("ActFlow").join("takeover.toml"));
        }
        if let Ok(progdata) = std::env::var("ProgramData")
            && !progdata.trim().is_empty()
        {
            candidates.push(
                PathBuf::from(progdata)
                    .join("ActFlow")
                    .join("takeover.toml"),
            );
        }
    }
    #[cfg(not(windows))]
    {
        if let Ok(xdg) = std::env::var("XDG_CONFIG_HOME")
            && !xdg.trim().is_empty()
        {
            candidates.push(PathBuf::from(xdg).join("actflow").join("takeover.toml"));
        } else if let Ok(home) = std::env::var("HOME")
            && !home.trim().is_empty()
        {
            candidates.push(
                PathBuf::from(home)
                    .join(".config")
                    .join("actflow")
                    .join("takeover.toml"),
            );
        }
        candidates.push(PathBuf::from("/etc/actflow/takeover.toml"));
    }
    candidates
}

fn discover_config_path(explicit: Option<&Path>) -> Result<Option<PathBuf>, String> {
    if let Some(p) = explicit {
        if p.exists() {
            return Ok(Some(p.to_path_buf()));
        }
        return Err(format!("config file not found: {}", p.display()));
    }
    if let Ok(env_path) = std::env::var("ACTFLOW_CONFIG")
        && !env_path.trim().is_empty()
    {
        let p = PathBuf::from(env_path.trim());
        if p.exists() {
            return Ok(Some(p));
        }
        return Err(format!(
            "config file from ACTFLOW_CONFIG not found: {}",
            p.display()
        ));
    }
    for candidate in default_config_candidates() {
        if candidate.exists() {
            return Ok(Some(candidate));
        }
    }
    Ok(None)
}

fn load_config_or_default(path: Option<&Path>) -> Result<TakeoverConfig, String> {
    match discover_config_path(path)? {
        Some(p) => TakeoverConfig::load_from_path(&p).map_err(|e| e.to_string()),
        None => Ok(TakeoverConfig::default()),
    }
}

fn resolve_admin_token(cfg: &TakeoverConfig) -> String {
    if let Ok(tok) = std::env::var(&cfg.global.admin_token_env)
        && !tok.trim().is_empty()
    {
        return tok.trim().to_string();
    }
    let mut bytes = [0u8; 24];
    rand::rng().fill(&mut bytes);
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn runtime_json_path(cfg: &TakeoverConfig) -> PathBuf {
    cfg.resolved_data_dir().join("daemon.runtime.json")
}

fn write_runtime_json(path: &Path, info: &DaemonRuntimeInfo) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    }
    let tmp = path.with_extension("json.tmp");
    let body = serde_json::to_string_pretty(info).map_err(|e| e.to_string())?;
    std::fs::write(&tmp, body).map_err(|e| e.to_string())?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600));
    }
    std::fs::rename(&tmp, path).map_err(|e| e.to_string())?;
    Ok(())
}

async fn dispatch(cli: Cli) -> Result<i32, String> {
    match cli.command {
        Commands::Daemon {
            config,
            trigger_head_on_init,
            ui_dev_dir,
            ..
        } => cmd_daemon(config.as_deref(), trigger_head_on_init, ui_dev_dir).await,
        Commands::Service { .. } => unreachable!("handled before Tokio runtime initialization"),
        Commands::Run(args) => cmd_run(args).await,
        Commands::Status {
            config,
            limit,
            show_url,
            json,
        } => cmd_status(config.as_deref(), limit, show_url, json),
        Commands::Logs {
            run_id,
            job,
            follow,
            config,
            json,
        } => cmd_logs(&run_id, job.as_deref(), follow, config.as_deref(), json),
        Commands::Cache { action } => match action {
            CacheSubcommand::Prune {
                config,
                all,
                max_age_days,
                json,
            } => cmd_cache_prune(config.as_deref(), all, max_age_days, json),
        },
        Commands::Doctor { config, json } => cmd_doctor(config.as_deref(), json),
        Commands::Trigger(args) => cmd_trigger(args),
        Commands::Cancel { run_id, remote } => cmd_cancel(&run_id, &remote),
        Commands::Drain {
            resume,
            wait,
            timeout_secs,
            remote,
        } => cmd_drain(!resume, wait, timeout_secs, &remote),
        Commands::Projects { action } => cmd_projects(action),
        Commands::Approve {
            job_run_id,
            note,
            config,
        } => cmd_decide_approval(&job_run_id, true, &note, config.as_deref()),
        Commands::Reject {
            job_run_id,
            note,
            config,
        } => cmd_decide_approval(&job_run_id, false, &note, config.as_deref()),
    }
}

pub(crate) fn load_daemon_config(
    config_path: Option<&Path>,
) -> Result<(PathBuf, Arc<TakeoverConfig>), String> {
    let resolved_path = discover_config_path(config_path)?.ok_or_else(|| {
        let searched = default_config_candidates()
            .iter()
            .map(|p| p.display().to_string())
            .collect::<Vec<_>>()
            .join(", ");
        format!("no takeover.toml found (searched: {searched}); pass --config <path>")
    })?;
    let cfg = Arc::new(TakeoverConfig::load_from_path(&resolved_path).map_err(|e| e.to_string())?);
    Ok((resolved_path, cfg))
}

async fn cmd_daemon(
    config_path: Option<&Path>,
    trigger_head_on_init: bool,
    ui_dev_dir: Option<PathBuf>,
) -> Result<i32, String> {
    let (_resolved_path, cfg) = load_daemon_config(config_path)?;
    run_daemon_with_shutdown(
        cfg,
        trigger_head_on_init,
        ui_dev_dir,
        || {},
        wait_shutdown_signal(),
    )
    .await
}

pub(crate) async fn run_daemon_with_shutdown<F, Fut>(
    cfg: Arc<TakeoverConfig>,
    trigger_head_on_init: bool,
    ui_dev_dir: Option<PathBuf>,
    on_ready: F,
    shutdown_future: Fut,
) -> Result<i32, String>
where
    F: FnOnce(),
    Fut: std::future::Future<Output = ()>,
{
    let admin_token = resolve_admin_token(&cfg);
    let host = HostHandles::new(admin_token.clone(), true).with_ui_dev_dir(ui_dev_dir);
    let mode = AssemblyMode::Daemon {
        trigger_head_on_init,
    };

    let mut builder = ApplicationBuilder::new("actflow-daemon")
        .message_limits(HubLimits::default())
        .execution_resources(ExecutionResources::default());
    register_all(&mut builder, cfg.clone(), host.clone(), mode).map_err(|e| e.to_string())?;

    let handle = builder
        .selection(build_selection(mode))
        .build()
        .map_err(|e| e.to_string())?
        .start()
        .await
        .map_err(|e| format!("startup failed: {}", e.source))?;

    host.attach_handle(handle.clone());

    let rt_path = runtime_json_path(&cfg);
    let bound_ui = host
        .bound_ui_addr()
        .map(|a| a.to_string())
        .unwrap_or_else(|| cfg.global.ui_bind.clone());
    let bound_stub = host
        .bound_stub_addr()
        .map(|a| a.to_string())
        .unwrap_or_else(|| cfg.global.stub_bind.clone());
    let info = DaemonRuntimeInfo {
        pid: std::process::id(),
        ui_addr: bound_ui,
        stub_addr: bound_stub,
        admin_token,
        started_at_ms: now_ms(),
    };
    write_runtime_json(&rt_path, &info)?;

    tracing::info!(
        ui_bind = %cfg.global.ui_bind,
        runtime_file = %rt_path.display(),
        "actflow daemon Ready (press Ctrl+C to shut down gracefully)"
    );
    on_ready();

    shutdown_future.await;
    tracing::info!("shutdown signal received; draining in-flight jobs");

    // Clear ApplicationHandle before checked shutdown & remove discovery file
    host.clear_handle();
    let _ = std::fs::remove_file(&rt_path);

    match handle.shutdown_checked(ShutdownOptions::graceful()).await {
        Ok(ShutdownReceipt::GracefullyStopped) => {
            tracing::info!("actflow daemon stopped gracefully");
            Ok(0)
        }
        Ok(ShutdownReceipt::Forced { pending }) => {
            eprintln!("shutdown forced with pending work: {pending:?}");
            Ok(2)
        }
        Err(err) => {
            eprintln!("shutdown incomplete (resources retained): {err}");
            Ok(2)
        }
    }
}

async fn cmd_run(args: RunArgs) -> Result<i32, String> {
    let mut cfg = load_config_or_default(args.config.as_deref())?;
    let backend_override = match args.backend.as_deref() {
        Some("host") => Some(BackendKind::Host),
        Some("docker") => Some(BackendKind::Docker),
        Some(other) => {
            return Err(format!(
                "unsupported --backend '{other}', expected host|docker"
            ));
        }
        None => None,
    };
    let needs_docker = cfg.has_docker_backend() || backend_override == Some(BackendKind::Docker);
    cfg.global.stub_bind = resolve_oneshot_stub_bind(&cfg.global.stub_bind, needs_docker);
    let cfg = Arc::new(cfg);
    let mut matrix_filter = BTreeMap::new();
    if let Some(m) = &args.matrix {
        for pair in m.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            let Some((k, v)) = pair.split_once('=') else {
                return Err(format!(
                    "invalid --matrix pair '{pair}', expected key=value"
                ));
            };
            matrix_filter.insert(k.trim().to_string(), v.trim().to_string());
        }
    }

    let inputs_map = parse_cli_inputs(&args.inputs)?;
    let (mode, req) = if args.local {
        let repo_dir = match args.path {
            Some(p) => p,
            None => std::env::current_dir().map_err(|e| e.to_string())?,
        };
        let git_helper = GitPoolService::new(cfg.resolved_data_dir(), cfg.github.token_env.clone());
        let (head_sha, ref_name) = git_helper.inspect_local_repo(&repo_dir);
        let repo_name = repo_dir
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("local")
            .to_string();
        let event_name = if !inputs_map.is_empty() {
            EventName::WorkflowDispatch
        } else {
            EventName::Push
        };
        let mut payload = serde_json::json!({ "ref": ref_name });
        if !inputs_map.is_empty() {
            payload["inputs"] = serde_json::json!(inputs_map);
        }
        let req = ExecuteOnceRequest {
            repo: format!("local/{repo_name}"),
            trigger_source: TriggerSource::Local,
            event_name,
            ref_name: ref_name.clone(),
            head_sha: head_sha.clone(),
            checkout_sha: head_sha,
            workflow_file: args.workflow,
            job_filter: args.job,
            matrix_filter,
            backend_override,
            report_status: false,
            local_repo_dir: Some(repo_dir),
            event_payload_json: payload.to_string(),
            default_branch: "refs/heads/main".to_string(),
            ..Default::default()
        };
        (AssemblyMode::RunLocal, req)
    } else {
        let raw_repo = args
            .repo
            .ok_or_else(|| "either --local or --repo <owner/name> must be specified".to_string())?;
        let repo = actflow_proto::normalize_repo_slug(&raw_repo).map_err(|e| e.to_string())?;
        let git_helper = GitPoolService::new(cfg.resolved_data_dir(), cfg.github.token_env.clone());
        let (target_kind, target_value, force_push_event) = if let Some(pr_num) = args.pr {
            ("pr", pr_num.to_string(), false)
        } else if let Some(tag) = args.tag {
            ("tag", tag, false)
        } else if let Some(branch) = args.branch {
            ("branch", branch, inputs_map.is_empty())
        } else if let Some(sha) = args.sha.clone() {
            ("sha", sha, false)
        } else {
            return Err("specify one of --pr, --sha, --branch, or --tag with --repo".to_string());
        };
        let mut resolved = git_helper
            .prepare_manual_target(&repo, target_kind, &target_value)
            .map_err(|e| e.to_string())?;
        if !inputs_map.is_empty() && target_kind != "pr" && target_kind != "tag" {
            resolved.event_name = EventName::WorkflowDispatch;
        } else if force_push_event {
            resolved.event_name = EventName::Push;
        }
        if target_kind != "sha"
            && let Some(explicit_sha) = args.sha
        {
            let commit_sha = git_helper
                .resolve_ref_to_commit(&repo, &explicit_sha)
                .map_err(|e| e.to_string())?;
            resolved.head_sha = commit_sha.clone();
            resolved.checkout_sha = commit_sha;
        }
        let mut payload = serde_json::json!({
            "ref": resolved.ref_name,
            "after": resolved.head_sha,
            "repository": { "full_name": repo }
        });
        if !inputs_map.is_empty() {
            payload["inputs"] = serde_json::json!(inputs_map);
        }
        let req = ExecuteOnceRequest {
            repo: repo.clone(),
            trigger_source: TriggerSource::Manual,
            event_name: resolved.event_name,
            ref_name: resolved.ref_name.clone(),
            head_sha: resolved.head_sha.clone(),
            checkout_sha: resolved.checkout_sha,
            workflow_file: args.workflow,
            job_filter: args.job,
            matrix_filter,
            backend_override,
            report_status: args.report_status,
            local_repo_dir: None,
            event_payload_json: payload.to_string(),
            default_branch: resolved.default_branch,
            ..Default::default()
        };
        (
            AssemblyMode::RunRepo {
                report_status: args.report_status,
            },
            req,
        )
    };

    let host = HostHandles::new(resolve_admin_token(&cfg), false);
    let mut log_rx = host.log_hub.subscribe();

    let mut builder = ApplicationBuilder::new("actflow-once")
        .message_limits(HubLimits::default())
        .execution_resources(ExecutionResources::default());
    register_all(&mut builder, cfg, host.clone(), mode).map_err(|e| e.to_string())?;

    let handle = builder
        .selection(build_selection(mode))
        .build()
        .map_err(|e| e.to_string())?
        .start()
        .await
        .map_err(|e| format!("startup failed: {}", e.source))?;

    let lane = format!("manual:{}:cli", req.repo);
    let ack = handle
        .event_hub()
        .external()
        .request_wait::<_, ExecuteOnceAck>(
            topic::RUN_EXECUTE_ONCE,
            Destination::Component(ComponentRef::module(component_id::COORDINATOR)),
            req,
            MessageOptions {
                lane_key: Some(lane),
                ..Default::default()
            },
            Duration::from_secs(5),
        )
        .await
        .map_err(|e| e.to_string())?
        .wait(Duration::from_secs(10))
        .await
        .map_err(|e| e.to_string())?;

    let run_id = ack.run_id.clone();
    let log_printer = tokio::spawn(async move {
        while let Ok(ev) = log_rx.recv().await {
            if ev.run_id == run_id {
                println!(
                    "[{}] {}",
                    &ev.job_run_id[..ev.job_run_id.len().min(8)],
                    ev.line
                );
            }
        }
    });

    let mut outcome_rx = ack.outcome_rx.clone();
    let outcome = loop {
        if let Some(res) = outcome_rx.borrow().clone() {
            break res;
        }
        tokio::select! {
            changed = outcome_rx.changed() => {
                if changed.is_err() {
                    return Err("outcome channel closed unexpectedly".to_string());
                }
            }
            _ = wait_shutdown_signal() => {
                let _ = handle.shutdown_checked(ShutdownOptions::graceful()).await;
                return Ok(130);
            }
        }
    };

    log_printer.abort();
    println!(
        "Run {} completed: {:?} ({})",
        outcome.run_id, outcome.status, outcome.summary
    );

    host.clear_handle();
    if let Err(err) = handle.shutdown_checked(ShutdownOptions::graceful()).await {
        eprintln!("warning: checked shutdown incomplete: {err}");
    }
    Ok(outcome.exit_code)
}

fn daemon_connect_addr(bind_addr: &str) -> String {
    if let Ok(sock) = bind_addr.parse::<std::net::SocketAddr>() {
        if sock.ip().is_unspecified() {
            let loopback = match sock.ip() {
                std::net::IpAddr::V4(_) => std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
                std::net::IpAddr::V6(_) => std::net::IpAddr::V6(std::net::Ipv6Addr::LOCALHOST),
            };
            return std::net::SocketAddr::new(loopback, sock.port()).to_string();
        }
        return sock.to_string();
    }
    if let Some(port) = bind_addr.strip_prefix("0.0.0.0:") {
        return format!("127.0.0.1:{port}");
    }
    if let Some(port) = bind_addr.strip_prefix("[::]:") {
        return format!("[::1]:{port}");
    }
    bind_addr.to_string()
}

fn resolve_oneshot_stub_bind(configured: &str, needs_docker: bool) -> String {
    let parsed = configured
        .parse::<std::net::SocketAddr>()
        .unwrap_or_else(|_| std::net::SocketAddr::from(([127, 0, 0, 1], 0)));
    let ip = if needs_docker && parsed.ip().is_loopback() {
        std::net::IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED)
    } else {
        parsed.ip()
    };
    std::net::SocketAddr::new(ip, 0).to_string()
}

fn format_console_url(cfg: &TakeoverConfig, bind_addr: &str) -> String {
    let connect_addr = daemon_connect_addr(bind_addr);
    let display_url = cfg
        .global
        .public_base_url
        .as_deref()
        .map(str::trim)
        .filter(|u| !u.is_empty())
        .map(|u| {
            if u.ends_with('/') {
                u.to_string()
            } else {
                format!("{u}/")
            }
        })
        .unwrap_or_else(|| format!("http://{connect_addr}/"));
    if connect_addr != bind_addr {
        format!("{display_url} (listening on {bind_addr})")
    } else {
        display_url
    }
}

fn parse_cli_inputs(pairs: &[String]) -> Result<BTreeMap<String, String>, String> {
    let mut map = BTreeMap::new();
    for raw in pairs {
        let Some((k, v)) = raw.split_once('=') else {
            return Err(format!("invalid --input '{raw}', expected KEY=VALUE"));
        };
        let key = k.trim();
        if key.is_empty() {
            return Err(format!("invalid --input '{raw}', key must not be empty"));
        }
        map.insert(key.to_string(), v.to_string());
    }
    Ok(map)
}

struct RemoteCliTarget {
    base_url: String,
    token: Option<String>,
}

impl RemoteCliTarget {
    fn resolve(remote: &RemoteArgs) -> Result<Self, String> {
        let cfg = load_config_or_default(remote.config.as_deref())?;
        let rt_info: Option<DaemonRuntimeInfo> = std::fs::read_to_string(runtime_json_path(&cfg))
            .ok()
            .and_then(|s| serde_json::from_str(&s).ok());

        let base_url = if let Some(u) = remote
            .url
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            u.trim_end_matches('/').to_string()
        } else if let Ok(u) = std::env::var("ACTFLOW_URL")
            && !u.trim().is_empty()
        {
            u.trim().trim_end_matches('/').to_string()
        } else if let Some(info) = &rt_info {
            format!("http://{}", daemon_connect_addr(&info.ui_addr))
        } else if let Some(pub_url) = cfg
            .global
            .public_base_url
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            pub_url.trim_end_matches('/').to_string()
        } else {
            format!("http://{}", daemon_connect_addr(&cfg.global.ui_bind))
        };

        let token = remote
            .token
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
            .or_else(|| {
                std::env::var(&cfg.global.admin_token_env)
                    .ok()
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
            })
            .or_else(|| {
                rt_info
                    .map(|i| i.admin_token.trim().to_string())
                    .filter(|s| !s.is_empty())
            });

        Ok(Self { base_url, token })
    }

    fn agent(timeout_secs: u64) -> ureq::Agent {
        ureq::Agent::config_builder()
            .proxy(None)
            .timeout_global(Some(Duration::from_secs(timeout_secs)))
            .http_status_as_error(false)
            .build()
            .new_agent()
    }

    fn call_json(
        &self,
        method: &str,
        path: &str,
        body: Option<serde_json::Value>,
        require_auth: bool,
    ) -> Result<(u16, String), String> {
        if require_auth && self.token.is_none() {
            return Err(
                "missing admin Bearer token (pass --token, set ACTFLOW_ADMIN_TOKEN, or run on the daemon host)"
                    .to_string(),
            );
        }
        let url = format!("{}{path}", self.base_url);
        let agent = Self::agent(15);
        let mut resp = match method {
            "GET" => {
                let mut req = agent.get(&url);
                if let Some(t) = &self.token {
                    req = req.header("Authorization", &format!("Bearer {t}"));
                }
                req.call().map_err(|e| format!("request failed: {e}"))?
            }
            "DELETE" => {
                let mut req = agent.delete(&url);
                if let Some(t) = &self.token {
                    req = req.header("Authorization", &format!("Bearer {t}"));
                }
                req.call().map_err(|e| format!("request failed: {e}"))?
            }
            "POST" => {
                let mut req = agent.post(&url);
                if let Some(t) = &self.token {
                    req = req.header("Authorization", &format!("Bearer {t}"));
                }
                if let Some(b) = body {
                    req.send_json(b)
                        .map_err(|e| format!("request failed: {e}"))?
                } else {
                    req.send_empty()
                        .map_err(|e| format!("request failed: {e}"))?
                }
            }
            "PATCH" => {
                let mut req = agent.patch(&url);
                if let Some(t) = &self.token {
                    req = req.header("Authorization", &format!("Bearer {t}"));
                }
                req.send_json(body.unwrap_or_else(|| serde_json::json!({})))
                    .map_err(|e| format!("request failed: {e}"))?
            }
            other => return Err(format!("unsupported HTTP method {other}")),
        };
        let status = resp.status().as_u16();
        let text = resp.body_mut().read_to_string().unwrap_or_default();
        Ok((status, text))
    }
}

fn build_remote_trigger_payload(args: &TriggerArgs) -> Result<serde_json::Value, String> {
    let repo = actflow_proto::normalize_repo_slug(&args.repo).map_err(|e| e.to_string())?;
    let (target_kind, target_value) = if let Some(pr) = args.pr {
        ("pr", pr.to_string())
    } else if let Some(tag) = &args.tag {
        ("tag", tag.clone())
    } else if let Some(sha) = &args.sha {
        ("sha", sha.clone())
    } else {
        (
            "branch",
            args.branch.clone().unwrap_or_else(|| "main".to_string()),
        )
    };
    let inputs = parse_cli_inputs(&args.inputs)?;
    let mut payload = serde_json::json!({
        "repo": repo,
        "target_kind": target_kind,
        "target_value": target_value,
        "workflow": args.workflow,
        "job": args.job,
        "inputs": inputs,
        "report_status": args.report_status,
    });
    if let Some(k) = args
        .idempotency_key
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        payload["idempotency_key"] = serde_json::Value::String(k.to_string());
    }
    if args.source.is_some()
        || args.workspace_id.is_some()
        || args.task_id.is_some()
        || args.item_id.is_some()
    {
        payload["external_ref"] = serde_json::json!({
            "source": args.source.clone().unwrap_or_else(|| "cli".to_string()),
            "workspace_id": args.workspace_id,
            "task_id": args.task_id,
            "item_id": args.item_id,
        });
    }
    Ok(payload)
}

fn cmd_trigger(args: TriggerArgs) -> Result<i32, String> {
    let target = RemoteCliTarget::resolve(&args.remote)?;
    let payload = build_remote_trigger_payload(&args)?;
    let (status, text) =
        target.call_json("POST", "/api/v1/admin/runs/trigger", Some(payload), true)?;
    if !(200..300).contains(&status) {
        return Err(format!("daemon returned HTTP {status}: {text}"));
    }
    let val: serde_json::Value = serde_json::from_str(&text).map_err(|e| e.to_string())?;
    let run_id = val["run_id"]
        .as_str()
        .ok_or_else(|| format!("missing run_id in response: {text}"))?
        .to_string();

    if !args.wait {
        if args.remote.json {
            println!("{text}");
        } else {
            let dedup = val["deduplicated"].as_bool().unwrap_or(false);
            println!(
                "Triggered run {run_id}{}",
                if dedup { " (deduplicated)" } else { "" }
            );
        }
        return Ok(0);
    }

    let deadline = std::time::Instant::now() + Duration::from_secs(args.timeout_secs);
    let not_found_grace = std::time::Instant::now() + Duration::from_secs(15);
    loop {
        let (st, body) = target.call_json(
            "GET",
            &format!("/api/v1/readonly/runs/{run_id}"),
            None,
            false,
        )?;
        if st == 404 {
            let now = std::time::Instant::now();
            if now < not_found_grace && now < deadline {
                std::thread::sleep(Duration::from_millis(500));
                continue;
            }
        }
        if !(200..300).contains(&st) {
            return Err(format!("polling run {run_id} returned HTTP {st}: {body}"));
        }
        let detail: serde_json::Value = serde_json::from_str(&body).map_err(|e| e.to_string())?;
        let run_status = detail["run"]["status"].as_str().unwrap_or("Unknown");
        if matches!(run_status, "Succeeded" | "Failed" | "Cancelled" | "Skipped") {
            if args.remote.json {
                println!(
                    "{}",
                    serde_json::json!({
                        "run_id": run_id,
                        "status": run_status,
                        "detail": detail,
                    })
                );
            } else {
                println!("Run {run_id} finished: {run_status}");
            }
            return Ok(if matches!(run_status, "Succeeded" | "Skipped") {
                0
            } else {
                2
            });
        }
        if std::time::Instant::now() >= deadline {
            if args.remote.json {
                println!(
                    "{}",
                    serde_json::json!({
                        "run_id": run_id,
                        "status": run_status,
                        "timeout": true,
                    })
                );
            } else {
                eprintln!("Timed out waiting for run {run_id} (last status: {run_status})");
            }
            return Ok(3);
        }
        std::thread::sleep(Duration::from_secs(2));
    }
}

fn cmd_cancel(run_id: &str, remote: &RemoteArgs) -> Result<i32, String> {
    let target = RemoteCliTarget::resolve(remote)?;
    let (status, text) = target.call_json(
        "POST",
        &format!("/api/v1/admin/runs/{run_id}/cancel"),
        None,
        true,
    )?;
    if !(200..300).contains(&status) {
        return Err(format!("daemon returned HTTP {status}: {text}"));
    }
    if remote.json {
        println!("{text}");
    } else {
        println!("Cancelled run {run_id}: {text}");
    }
    Ok(0)
}

fn cmd_drain(
    draining: bool,
    wait: bool,
    timeout_secs: u64,
    remote: &RemoteArgs,
) -> Result<i32, String> {
    let target = RemoteCliTarget::resolve(remote)?;
    let (status, text) = target.call_json(
        "POST",
        "/api/v1/admin/drain",
        Some(serde_json::json!({ "draining": draining })),
        true,
    )?;
    if !(200..300).contains(&status) {
        return Err(format!("daemon returned HTTP {status}: {text}"));
    }
    if !draining || !wait {
        if remote.json {
            println!("{text}");
        } else {
            println!("Daemon drain mode set to {draining}: {text}");
        }
        return Ok(0);
    }
    let deadline = std::time::Instant::now() + Duration::from_secs(timeout_secs);
    loop {
        let (st, h_text) = target.call_json("GET", "/healthz", None, false)?;
        if !(200..300).contains(&st) {
            return Err(format!("healthz probe returned HTTP {st}: {h_text}"));
        }
        let h: serde_json::Value = serde_json::from_str(&h_text).map_err(|e| e.to_string())?;
        let active_jobs = h["active_jobs"].as_u64().unwrap_or(0);
        let active_runs = h["active_runs"].as_u64().unwrap_or(0);
        if active_jobs == 0 && active_runs == 0 {
            if remote.json {
                println!("{h_text}");
            } else {
                println!("Daemon drained cleanly (active_runs=0, active_jobs=0).");
            }
            return Ok(0);
        }
        if std::time::Instant::now() >= deadline {
            if remote.json {
                println!("{h_text}");
            } else {
                eprintln!(
                    "Timed out waiting for drain (active_runs={active_runs}, active_jobs={active_jobs})"
                );
            }
            return Ok(3);
        }
        std::thread::sleep(Duration::from_secs(1));
    }
}

fn cmd_projects(action: ProjectsSubcommand) -> Result<i32, String> {
    match action {
        ProjectsSubcommand::List { remote } => {
            let target = RemoteCliTarget::resolve(&remote)?;
            let (st, text) = target.call_json("GET", "/api/v1/admin/projects", None, true)?;
            if !(200..300).contains(&st) {
                return Err(format!("daemon returned HTTP {st}: {text}"));
            }
            if remote.json {
                println!("{text}");
            } else {
                let items: Vec<serde_json::Value> =
                    serde_json::from_str(&text).map_err(|e| e.to_string())?;
                for p in items {
                    let repo = p["repo"].as_str().unwrap_or("-");
                    let en = p["enabled"].as_bool().unwrap_or(false);
                    println!("{repo}\tenabled={en}");
                }
            }
            Ok(0)
        }
        ProjectsSubcommand::Add {
            repo,
            branches,
            tags,
            no_prs,
            disabled,
            remote,
        } => {
            let target = RemoteCliTarget::resolve(&remote)?;
            let slug = actflow_proto::normalize_repo_slug(&repo).map_err(|e| e.to_string())?;
            let eff_branches = if branches.is_empty() {
                vec!["main".to_string(), "master".to_string()]
            } else {
                branches
            };
            let body = serde_json::json!({
                "repo": slug,
                "enabled": !disabled,
                "branches": eff_branches,
                "tags": tags,
                "poll_prs": !no_prs,
            });
            let (st, text) =
                target.call_json("POST", "/api/v1/admin/projects", Some(body), true)?;
            if !(200..300).contains(&st) {
                return Err(format!("daemon returned HTTP {st}: {text}"));
            }
            if remote.json {
                println!("{text}");
            } else {
                println!("Added project {slug}");
            }
            Ok(0)
        }
        ProjectsSubcommand::Remove { repo, remote } => {
            let target = RemoteCliTarget::resolve(&remote)?;
            let slug = actflow_proto::normalize_repo_slug(&repo).map_err(|e| e.to_string())?;
            let (st, text) = target.call_json(
                "DELETE",
                &format!("/api/v1/admin/projects/{slug}"),
                None,
                true,
            )?;
            if !(200..300).contains(&st) {
                return Err(format!("daemon returned HTTP {st}: {text}"));
            }
            if remote.json {
                println!("{text}");
            } else {
                println!("Removed project {slug}");
            }
            Ok(0)
        }
        ProjectsSubcommand::Toggle {
            repo,
            enabled,
            remote,
        } => {
            let target = RemoteCliTarget::resolve(&remote)?;
            let slug = actflow_proto::normalize_repo_slug(&repo).map_err(|e| e.to_string())?;
            let (st, text) = target.call_json(
                "PATCH",
                &format!("/api/v1/admin/projects/{slug}/toggle"),
                Some(serde_json::json!({ "enabled": enabled })),
                true,
            )?;
            if !(200..300).contains(&st) {
                return Err(format!("daemon returned HTTP {st}: {text}"));
            }
            if remote.json {
                println!("{text}");
            } else {
                println!("Toggled project {slug}: enabled={enabled}");
            }
            Ok(0)
        }
        ProjectsSubcommand::PollNow { repo, remote } => {
            let target = RemoteCliTarget::resolve(&remote)?;
            let slug = actflow_proto::normalize_repo_slug(&repo).map_err(|e| e.to_string())?;
            let (st, text) = target.call_json(
                "POST",
                &format!("/api/v1/admin/projects/{slug}/poll-now"),
                None,
                true,
            )?;
            if !(200..300).contains(&st) {
                return Err(format!("daemon returned HTTP {st}: {text}"));
            }
            if remote.json {
                println!("{text}");
            } else {
                println!("Triggered poll-now for {slug}");
            }
            Ok(0)
        }
    }
}

fn cmd_status(
    config_path: Option<&Path>,
    limit: usize,
    show_url: bool,
    json: bool,
) -> Result<i32, String> {
    let cfg = load_config_or_default(config_path)?;
    let rt_path = runtime_json_path(&cfg);

    if let Ok(raw) = std::fs::read_to_string(&rt_path)
        && let Ok(info) = serde_json::from_str::<DaemonRuntimeInfo>(&raw)
    {
        let connect_addr = daemon_connect_addr(&info.ui_addr);
        if show_url {
            if json {
                println!(
                    "{}",
                    serde_json::json!({
                        "online": true,
                        "console_url": format_console_url(&cfg, &info.ui_addr),
                        "runtime_file": rt_path.display().to_string(),
                    })
                );
            } else {
                println!("Web Console: {}", format_console_url(&cfg, &info.ui_addr));
                println!("Runtime info (0600): {}", rt_path.display());
            }
            return Ok(0);
        }
        let url = format!("http://{connect_addr}/_health");
        if let Ok(mut resp) = ureq::get(&url)
            .header("Authorization", &format!("Bearer {}", info.admin_token))
            .config()
            .proxy(None)
            .timeout_global(Some(Duration::from_secs(3)))
            .build()
            .call()
            && let Ok(body) = resp.body_mut().read_to_string()
            && let Ok(snap) = serde_json::from_str::<HealthSnapshotDto>(&body)
        {
            if json {
                println!(
                    "{}",
                    serde_json::json!({
                        "online": true,
                        "pid": info.pid,
                        "ui_url": format!("http://{connect_addr}"),
                        "health": snap,
                    })
                );
                return Ok(0);
            }
            println!(
                "Daemon ONLINE (pid={}, ui=http://{})\nApp: {} state={} ready={} draining={} pending_ops={}",
                info.pid,
                connect_addr,
                snap.name,
                snap.state,
                snap.ready,
                snap.draining,
                snap.pending_operations
            );
            println!(
                "EventHub: accepted={} rejected={} queued={} | Storage: cache={}B artifacts={}B bare_repos={}B",
                snap.hub_accepted,
                snap.hub_rejected,
                snap.hub_queued,
                snap.storage.cache_bytes,
                snap.storage.artifact_bytes,
                snap.storage.bare_repo_bytes
            );
            for c in &snap.components {
                println!(
                    "  - {:<16} [{:<9}] {:<8} gen={} restarts={}",
                    c.id, c.kind, c.state, c.generation, c.restarts
                );
            }
            return Ok(0);
        }
    }

    // Offline fallback: open state.db directly
    if show_url {
        if json {
            println!(
                "{}",
                serde_json::json!({
                    "online": false,
                    "console_url": format_console_url(&cfg, &cfg.global.ui_bind),
                    "runtime_file": rt_path.display().to_string(),
                })
            );
        } else {
            println!(
                "Daemon OFFLINE (configured Web Console: {} ; runtime file: {})",
                format_console_url(&cfg, &cfg.global.ui_bind),
                rt_path.display()
            );
        }
        return Ok(0);
    }
    let db_path = cfg.resolved_data_dir().join("state.db");
    if !db_path.exists() {
        if json {
            println!(
                "{}",
                serde_json::json!({ "online": false, "runs": [], "state_db": db_path.display().to_string() })
            );
        } else {
            println!("Daemon OFFLINE (falling back to read-only state.db)");
            println!("No local state.db found at {}", db_path.display());
        }
        return Ok(0);
    }
    let store = StateStoreService::open(&db_path).map_err(|e| e.to_string())?;
    let runs = store
        .list_workflow_runs(None, None, None, limit)
        .map_err(|e| e.to_string())?;
    if json {
        println!("{}", serde_json::json!({ "online": false, "runs": runs }));
        return Ok(0);
    }
    println!("Daemon OFFLINE (falling back to read-only state.db)");
    println!("Recent runs ({}):", runs.len());
    for r in runs {
        println!(
            "  {}  {:<28}  {:<10}  #{}  {}",
            r.run_id,
            r.repo,
            r.status.as_str(),
            r.run_attempt,
            r.workflow_name
        );
    }
    Ok(0)
}

fn cmd_logs(
    run_id: &str,
    job_filter: Option<&str>,
    follow: bool,
    config_path: Option<&Path>,
    json: bool,
) -> Result<i32, String> {
    let cfg = load_config_or_default(config_path)?;

    // When `--follow` is requested and a live daemon is running, stream real-time SSE directly.
    if follow && !json {
        let rt_path = runtime_json_path(&cfg);
        if let Ok(raw) = std::fs::read_to_string(&rt_path)
            && let Ok(info) = serde_json::from_str::<DaemonRuntimeInfo>(&raw)
            && let Ok(streamed) = follow_daemon_sse(&info, run_id, job_filter)
            && streamed
        {
            return Ok(0);
        }
        eprintln!("Daemon offline or unreachable; falling back to local persisted logs.");
    }

    let db_path = cfg.resolved_data_dir().join("state.db");
    if !db_path.exists() {
        return Err(format!("state.db not found at {}", db_path.display()));
    }
    let store = StateStoreService::open(&db_path).map_err(|e| e.to_string())?;
    let jobs = store
        .list_job_runs_for_run(run_id)
        .map_err(|e| e.to_string())?;
    if jobs.is_empty() {
        return Err(format!("no jobs found for run_id '{run_id}'"));
    }
    let data_dir = cfg.resolved_data_dir();
    let mut json_jobs = Vec::new();
    for j in jobs {
        if let Some(filter) = job_filter
            && j.logical_job_id != filter
            && j.job_run_id != filter
        {
            continue;
        }
        let content = j
            .log_rel_path
            .as_deref()
            .and_then(|rel| std::fs::read_to_string(data_dir.join(rel)).ok())
            .unwrap_or_default();
        if json {
            json_jobs.push(serde_json::json!({
                "job_run_id": j.job_run_id,
                "logical_job_id": j.logical_job_id,
                "display_name": j.display_name,
                "status": j.status.as_str(),
                "lines": content.lines().collect::<Vec<_>>(),
            }));
        } else {
            println!(
                "=== Job {} ({}) [{:?}] ===",
                j.display_name, j.job_run_id, j.status
            );
            print!("{content}");
        }
    }
    if json {
        println!(
            "{}",
            serde_json::json!({ "run_id": run_id, "jobs": json_jobs })
        );
    }
    Ok(0)
}

fn follow_daemon_sse(
    info: &DaemonRuntimeInfo,
    run_id: &str,
    job_filter: Option<&str>,
) -> Result<bool, String> {
    use std::io::BufRead;

    let connect_addr = daemon_connect_addr(&info.ui_addr);
    let detail_url = format!("http://{connect_addr}/api/v1/readonly/runs/{run_id}");
    let mut detail_resp = match ureq::get(&detail_url)
        .header("Authorization", &format!("Bearer {}", info.admin_token))
        .config()
        .proxy(None)
        .timeout_global(Some(Duration::from_secs(5)))
        .build()
        .call()
    {
        Ok(r) => r,
        Err(_) => return Ok(false),
    };
    let body = detail_resp
        .body_mut()
        .read_to_string()
        .map_err(|e| e.to_string())?;
    let detail: serde_json::Value = serde_json::from_str(&body).map_err(|e| e.to_string())?;
    let jobs = detail
        .get("jobs")
        .and_then(|v| v.as_array())
        .cloned()
        .unwrap_or_default();
    if jobs.is_empty() {
        return Err(format!("no jobs found for run_id '{run_id}' on daemon"));
    }

    let mut matched_any = false;
    for item in jobs {
        let job = item.get("job").unwrap_or(&item);
        let job_run_id = job
            .get("job_run_id")
            .and_then(|v| v.as_str())
            .unwrap_or_default();
        let logical_id = job
            .get("logical_job_id")
            .and_then(|v| v.as_str())
            .unwrap_or_default();
        let display = job
            .get("display_name")
            .and_then(|v| v.as_str())
            .unwrap_or(job_run_id);
        if let Some(filter) = job_filter
            && logical_id != filter
            && job_run_id != filter
        {
            continue;
        }
        matched_any = true;
        println!("=== Streaming SSE for Job {display} ({job_run_id}) ===");

        let sse_url = format!("http://{connect_addr}/runs/{run_id}/jobs/{job_run_id}/events");
        let resp = ureq::get(&sse_url)
            .header("Authorization", &format!("Bearer {}", info.admin_token))
            .header("Accept", "text/event-stream")
            .config()
            .proxy(None)
            .timeout_connect(Some(Duration::from_secs(5)))
            .build()
            .call()
            .map_err(|e| format!("SSE connect failed: {e}"))?;

        let reader = std::io::BufReader::new(resp.into_body().into_reader());
        let mut current_event = String::new();
        for line_res in reader.lines() {
            let Ok(line) = line_res else {
                break;
            };
            if let Some(ev) = line.strip_prefix("event:") {
                current_event = ev.trim().to_string();
            } else if let Some(data) = line.strip_prefix("data:") {
                let payload = data.trim();
                if current_event == "done" {
                    break;
                }
                if let Ok(v) = serde_json::from_str::<serde_json::Value>(payload)
                    && let Some(text) = v.get("line").and_then(|s| s.as_str())
                {
                    println!("{text}");
                } else if !payload.is_empty() {
                    println!("{payload}");
                }
            }
        }
    }
    if !matched_any {
        return Err(format!(
            "no job matching filter '{}' found in run '{run_id}'",
            job_filter.unwrap_or_default()
        ));
    }
    Ok(true)
}

fn cmd_cache_prune(
    config_path: Option<&Path>,
    all: bool,
    max_age_days: Option<u64>,
    json: bool,
) -> Result<i32, String> {
    let cfg = load_config_or_default(config_path)?;
    let db_path = cfg.resolved_data_dir().join("state.db");
    if !db_path.exists() {
        if json {
            println!(
                "{}",
                serde_json::json!({
                    "pruned_caches": 0,
                    "orphan_blobs": 0,
                    "cache_freed_bytes": 0,
                    "pruned_artifacts": 0,
                    "artifact_freed_bytes": 0,
                })
            );
        } else {
            println!("Nothing to prune (no state.db).");
        }
        return Ok(0);
    }
    let store = StateStoreService::open(&db_path).map_err(|e| e.to_string())?;
    let data_dir = cfg.resolved_data_dir();
    let prune_all = all || max_age_days.is_none();

    let removed_caches = store
        .prune_caches(None, max_age_days, prune_all)
        .map_err(|e| e.to_string())?;
    let mut cache_freed = 0u64;
    for (rel, sz) in &removed_caches {
        let _ = std::fs::remove_file(data_dir.join(rel));
        cache_freed = cache_freed.saturating_add(*sz);
    }
    let (orphan_cnt, orphan_freed) = match store.all_cache_blob_rel_paths() {
        Ok(referenced) => actflow_mods::store::sweep_orphan_cache_blobs(&data_dir, &referenced),
        Err(e) => return Err(e.to_string()),
    };
    cache_freed = cache_freed.saturating_add(orphan_freed);

    let removed_artifacts = store
        .prune_artifacts(max_age_days, all)
        .map_err(|e| e.to_string())?;
    let mut art_freed = 0u64;
    for (rel, sz) in &removed_artifacts {
        let _ = std::fs::remove_file(data_dir.join(rel));
        art_freed = art_freed.saturating_add(*sz);
    }

    if json {
        println!(
            "{}",
            serde_json::json!({
                "pruned_caches": removed_caches.len(),
                "orphan_blobs": orphan_cnt,
                "cache_freed_bytes": cache_freed,
                "pruned_artifacts": removed_artifacts.len(),
                "artifact_freed_bytes": art_freed,
            })
        );
    } else if orphan_cnt > 0 {
        println!(
            "Pruned {} cache entries + {} orphan blobs ({} bytes freed) and {} artifacts ({} bytes freed).",
            removed_caches.len(),
            orphan_cnt,
            cache_freed,
            removed_artifacts.len(),
            art_freed
        );
    } else {
        println!(
            "Pruned {} cache entries ({} bytes freed) and {} artifacts ({} bytes freed).",
            removed_caches.len(),
            cache_freed,
            removed_artifacts.len(),
            art_freed
        );
    }
    Ok(0)
}

fn cmd_doctor(config_path: Option<&Path>, json: bool) -> Result<i32, String> {
    let cfg = load_config_or_default(config_path)?;
    let db_path = cfg.resolved_data_dir().join("state.db");
    let projects = if db_path.exists() {
        StateStoreService::open(&db_path)
            .ok()
            .and_then(|s| s.list_projects().ok())
            .unwrap_or_default()
    } else {
        Vec::new()
    };
    let checks = run_doctor_checks(&cfg, &projects, None);
    let any_fail = checks.iter().any(|c| c.status == "FAIL");
    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&checks).map_err(|e| e.to_string())?
        );
    } else {
        for c in checks {
            println!("[{:4}] {} — {}", c.status, c.name, c.detail);
        }
    }
    Ok(if any_fail { 1 } else { 0 })
}

fn cmd_decide_approval(
    job_run_id: &str,
    approved: bool,
    note: &str,
    config_path: Option<&Path>,
) -> Result<i32, String> {
    let cfg = load_config_or_default(config_path)?;
    let rt_path = runtime_json_path(&cfg);
    let raw = std::fs::read_to_string(&rt_path).map_err(|_| {
        format!(
            "daemon is not running (missing {}); start `actflow daemon` first",
            rt_path.display()
        )
    })?;
    let info: DaemonRuntimeInfo = serde_json::from_str(&raw).map_err(|e| e.to_string())?;
    let action = if approved { "approve" } else { "reject" };
    let connect_addr = daemon_connect_addr(&info.ui_addr);
    let url = format!("http://{connect_addr}/api/v1/admin/approvals/{job_run_id}/{action}");
    let mut resp = ureq::post(&url)
        .header("Authorization", &format!("Bearer {}", info.admin_token))
        .header("X-ActFlow-Admin", "1")
        .config()
        .proxy(None)
        .timeout_global(Some(Duration::from_secs(5)))
        .http_status_as_error(false)
        .build()
        .send_json(serde_json::json!({ "note": note }))
        .map_err(|e| format!("failed to contact daemon: {e}"))?;
    let status = resp.status().as_u16();
    let body = resp.body_mut().read_to_string().unwrap_or_default();
    if !(200..300).contains(&status) {
        return Err(format!("daemon returned HTTP {status}: {body}"));
    }
    println!(
        "Environment approval {} for job {}: {}",
        if approved { "APPROVED" } else { "REJECTED" },
        job_run_id,
        body
    );
    Ok(0)
}

async fn wait_shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_env_line_handles_comments_quotes_export_and_equals() {
        assert_eq!(parse_env_line(""), None);
        assert_eq!(parse_env_line("   # comment"), None);
        assert_eq!(
            parse_env_line("ACTFLOW_GITHUB_TOKEN=ghp_abc"),
            Some(("ACTFLOW_GITHUB_TOKEN".to_string(), "ghp_abc".to_string()))
        );
        assert_eq!(
            parse_env_line("export TOKEN=\"a=b=c\""),
            Some(("TOKEN".to_string(), "a=b=c".to_string()))
        );
        assert_eq!(
            parse_env_line("  SINGLE = 'hello world'  "),
            Some(("SINGLE".to_string(), "hello world".to_string()))
        );
        assert_eq!(parse_env_line("=novalue"), None);
    }

    #[test]
    fn load_env_file_ignores_missing_file() {
        let missing = std::env::temp_dir().join("actflow-nonexistent-env-file-test.env");
        assert_eq!(load_env_file(&missing).unwrap(), 0);
    }

    #[test]
    fn daemon_connect_addr_normalizes_unspecified_binds() {
        assert_eq!(daemon_connect_addr("0.0.0.0:9420"), "127.0.0.1:9420");
        assert_eq!(daemon_connect_addr("[::]:9420"), "[::1]:9420");
        assert_eq!(daemon_connect_addr("127.0.0.1:9420"), "127.0.0.1:9420");
        assert_eq!(
            daemon_connect_addr("192.168.11.247:9420"),
            "192.168.11.247:9420"
        );
    }

    #[test]
    fn resolve_oneshot_stub_bind_handles_docker_and_host() {
        assert_eq!(
            resolve_oneshot_stub_bind("127.0.0.1:0", false),
            "127.0.0.1:0"
        );
        assert_eq!(resolve_oneshot_stub_bind("127.0.0.1:0", true), "0.0.0.0:0");
        assert_eq!(resolve_oneshot_stub_bind("0.0.0.0:9421", true), "0.0.0.0:0");
        assert_eq!(
            resolve_oneshot_stub_bind("172.17.0.1:9421", true),
            "172.17.0.1:0"
        );
    }

    #[test]
    fn parse_cli_inputs_validates_pairs() {
        let ok = parse_cli_inputs(&["target=linux".to_string(), "expr=a=b".to_string()]).unwrap();
        assert_eq!(ok.get("target").map(String::as_str), Some("linux"));
        assert_eq!(ok.get("expr").map(String::as_str), Some("a=b"));
        assert!(parse_cli_inputs(&["missing_eq".to_string()]).is_err());
        assert!(parse_cli_inputs(&["=emptykey".to_string()]).is_err());
    }

    #[test]
    fn cli_parses_remote_and_json_subcommands() {
        let cli = Cli::try_parse_from([
            "actflow",
            "trigger",
            "--repo",
            "muidea/act-flow",
            "--branch",
            "master",
            "--input",
            "tag=v0.1.0-rc.5",
            "--idempotency-key",
            "idem-1",
            "--workspace-id",
            "WS-1",
            "--wait",
            "--json",
            "--url",
            "http://127.0.0.1:9420",
        ])
        .unwrap();
        if let Commands::Trigger(args) = cli.command {
            let payload = build_remote_trigger_payload(&args).unwrap();
            assert_eq!(payload["repo"], "muidea/act-flow");
            assert_eq!(payload["inputs"]["tag"], "v0.1.0-rc.5");
            assert_eq!(payload["idempotency_key"], "idem-1");
            assert_eq!(payload["external_ref"]["workspace_id"], "WS-1");
            assert!(args.wait);
            assert!(args.remote.json);
        } else {
            panic!("expected Trigger");
        }

        assert!(Cli::try_parse_from(["actflow", "drain", "--wait", "--json"]).is_ok());
        assert!(Cli::try_parse_from(["actflow", "cancel", "run-123", "--json"]).is_ok());
        assert!(Cli::try_parse_from(["actflow", "projects", "list", "--json"]).is_ok());
        assert!(Cli::try_parse_from(["actflow", "status", "--json"]).is_ok());
        assert!(Cli::try_parse_from(["actflow", "doctor", "--json"]).is_ok());
    }
}
