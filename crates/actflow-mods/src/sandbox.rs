use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use actflow_proto::{BackendKind, HostProfile, TakeoverConfig, component_id, expand_env_path};
use actflow_workflow::ServiceContainerSpec;
use modorch::prelude::*;
use modorch::{FrameworkError, FrameworkResult, ServicePublisher};
use thiserror::Error;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;
use tokio_util::sync::CancellationToken;

pub const SERVICE_NAME: &str = "sandbox";

#[derive(Debug, Error)]
pub enum SandboxError {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("docker command failed: {0}")]
    Docker(String),
    #[error("invalid sandbox configuration: {0}")]
    InvalidConfig(String),
}

/// Command specification executed inside a `JobSandbox`.
#[derive(Clone, Debug)]
pub struct CommandSpec {
    pub program: String,
    pub args: Vec<String>,
    pub working_dir: PathBuf,
    pub env: BTreeMap<String, String>,
    pub timeout: Option<Duration>,
}

/// Result of executing a single step command.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StepExit {
    pub code: i32,
    pub timed_out: bool,
    pub cancelled: bool,
}

/// Sink receiving raw stdout/stderr lines from the sandbox before command/masking processing.
pub trait LogSink: Send {
    fn on_line(&mut self, line: &str);
}

/// Unified sandbox interface hiding Host PGID vs Docker long-lived container backends.
#[async_trait]
pub trait JobSandbox: Send + Sync {
    fn sandbox_workspace_dir(&self) -> &str;
    fn sandbox_scratch_dir(&self) -> &str;
    fn sandbox_runner_temp_dir(&self) -> &str;
    fn sandbox_actions_dir(&self) -> &str;
    fn runtime_stub_base_url(&self) -> &str;
    /// Default `PATH` inside the sandbox (host profile PATH or container image PATH).
    fn base_path(&self) -> &str;
    /// Phase 2: Published port mappings for job-level `services:` containers (`service_name -> container_port -> host_port`).
    fn service_ports(&self) -> &BTreeMap<String, BTreeMap<String, String>>;

    async fn exec(
        &self,
        spec: CommandSpec,
        output_sink: &mut dyn LogSink,
        cancel: CancellationToken,
    ) -> Result<StepExit, SandboxError>;

    async fn destroy(self: Box<Self>) -> Result<(), SandboxError>;
}

/// Parameters for provisioning a per-Job sandbox.
pub struct SandboxCreateParams {
    pub run_id: String,
    pub job_run_id: String,
    pub backend: BackendKind,
    pub profile_or_image: String,
    pub host_workspace_dir: PathBuf,
    pub host_scratch_dir: PathBuf,
    pub host_runner_temp_dir: PathBuf,
    pub host_actions_dir: PathBuf,
    pub stub_base_url: String,
    /// Phase 2: Job-level `services:` containers to attach to this job's network / host ports.
    pub services: BTreeMap<String, ServiceContainerSpec>,
}

/// Shared service exported by `ci.sandbox`.
pub struct SandboxService {
    config: Arc<TakeoverConfig>,
}

impl SandboxService {
    pub fn new(config: Arc<TakeoverConfig>) -> Self {
        Self { config }
    }

    pub async fn create_sandbox(
        &self,
        params: SandboxCreateParams,
    ) -> Result<Box<dyn JobSandbox>, SandboxError> {
        std::fs::create_dir_all(&params.host_workspace_dir)?;
        std::fs::create_dir_all(&params.host_scratch_dir)?;
        std::fs::create_dir_all(&params.host_runner_temp_dir)?;
        std::fs::create_dir_all(&params.host_actions_dir)?;

        match params.backend {
            BackendKind::Host => {
                let profile = self
                    .config
                    .runner
                    .host_profiles
                    .get(&params.profile_or_image)
                    .cloned()
                    .unwrap_or_default();
                let base_path = compute_host_base_path(&profile);
                let services_rt = start_service_containers(&params, false).await?;
                Ok(Box::new(HostSandbox {
                    profile,
                    workspace_dir: params.host_workspace_dir.to_string_lossy().to_string(),
                    scratch_dir: params.host_scratch_dir.to_string_lossy().to_string(),
                    runner_temp_dir: params.host_runner_temp_dir.to_string_lossy().to_string(),
                    actions_dir: params.host_actions_dir.to_string_lossy().to_string(),
                    stub_base_url: params.stub_base_url,
                    base_path,
                    services_rt,
                }))
            }
            BackendKind::Docker => {
                let services_rt = start_service_containers(&params, true).await?;
                let container_id = match start_docker_container(
                    &params,
                    services_rt.network_name.as_deref(),
                )
                .await
                {
                    Ok(cid) => cid,
                    Err(e) => {
                        services_rt.destroy().await;
                        return Err(e);
                    }
                };
                let base_path = inspect_docker_container_path(&container_id).await;
                let _ = Command::new("docker")
                    .args([
                        "exec",
                        &container_id,
                        "sh",
                        "-c",
                        "command -v git >/dev/null 2>&1 && git config --global --add safe.directory '*' || true",
                    ])
                    .output()
                    .await;
                Ok(Box::new(DockerSandbox {
                    container_id,
                    host_workspace_dir: params.host_workspace_dir,
                    host_scratch_dir: params.host_scratch_dir,
                    host_runner_temp_dir: params.host_runner_temp_dir,
                    stub_base_url: params.stub_base_url,
                    base_path,
                    services_rt,
                }))
            }
            BackendKind::Skip => Err(SandboxError::InvalidConfig(
                "cannot instantiate sandbox for Skip backend".to_string(),
            )),
        }
    }

    /// Clean up any lingering Docker containers and per-job service networks carrying
    /// `actflow.run_id=<run_id>` (crash recovery).
    pub async fn cleanup_orphan_containers(&self, run_id: &str) -> Result<usize, SandboxError> {
        let output = Command::new("docker")
            .args([
                "ps",
                "-aq",
                "--filter",
                &format!("label=actflow.run_id={run_id}"),
            ])
            .output()
            .await;
        let Ok(out) = output else {
            return Ok(0);
        };
        if !out.status.success() {
            return Ok(0);
        }
        let ids: Vec<String> = String::from_utf8_lossy(&out.stdout)
            .lines()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
            .collect();
        for id in &ids {
            let _ = Command::new("docker")
                .args(["rm", "-f", "-v", id])
                .output()
                .await;
        }
        // Clean up any orphan per-job Docker bridge networks created for `services:`
        if let Ok(net_out) = Command::new("docker")
            .args([
                "network",
                "ls",
                "-q",
                "--filter",
                &format!("label=actflow.run_id={run_id}"),
            ])
            .output()
            .await
            && net_out.status.success()
        {
            for net_id in String::from_utf8_lossy(&net_out.stdout)
                .lines()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                let _ = Command::new("docker")
                    .args(["network", "rm", net_id])
                    .output()
                    .await;
            }
        }
        Ok(ids.len())
    }
}

#[derive(Default)]
struct ServiceNetworkRuntime {
    network_name: Option<String>,
    container_ids: Vec<String>,
    service_ports: BTreeMap<String, BTreeMap<String, String>>,
}

impl ServiceNetworkRuntime {
    async fn destroy(&self) {
        for cid in &self.container_ids {
            let _ = Command::new("docker")
                .args(["rm", "-f", "-v", cid])
                .output()
                .await;
        }
        if let Some(net) = &self.network_name {
            let _ = Command::new("docker")
                .args(["network", "rm", net])
                .output()
                .await;
        }
    }
}

async fn start_service_containers(
    params: &SandboxCreateParams,
    create_bridge_network: bool,
) -> Result<ServiceNetworkRuntime, SandboxError> {
    if params.services.is_empty() {
        return Ok(ServiceNetworkRuntime::default());
    }

    let mut rt = ServiceNetworkRuntime::default();
    if create_bridge_network {
        let short_id = &params.job_run_id[..params.job_run_id.len().min(12)];
        let net_name = format!("actflow-net-{short_id}");
        let out = Command::new("docker")
            .args([
                "network",
                "create",
                "--label",
                &format!("actflow.run_id={}", params.run_id),
                "--label",
                &format!("actflow.job_run_id={}", params.job_run_id),
                &net_name,
            ])
            .output()
            .await?;
        if !out.status.success() {
            return Err(SandboxError::Docker(format!(
                "docker network create failed: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            )));
        }
        rt.network_name = Some(net_name);
    }

    for (svc_name, spec) in &params.services {
        let mut cmd = Command::new("docker");
        cmd.args([
            "run",
            "-d",
            "--label",
            &format!("actflow.run_id={}", params.run_id),
            "--label",
            &format!("actflow.job_run_id={}", params.job_run_id),
            "--label",
            &format!("actflow.service={svc_name}"),
        ]);
        if let Some(net) = &rt.network_name {
            cmd.args(["--network", net, "--network-alias", svc_name]);
        }
        for (k, v) in &spec.env {
            cmd.args(["-e", &format!("{k}={v}")]);
        }
        for port in &spec.ports {
            let trimmed = port.trim();
            if trimmed.is_empty() {
                continue;
            }
            if !create_bridge_network && !trimmed.contains(':') {
                cmd.args(["-p", &format!("127.0.0.1::{trimmed}")]);
            } else {
                cmd.args(["-p", trimmed]);
            }
        }
        for vol in &spec.volumes {
            if !vol.trim().is_empty() {
                cmd.args(["-v", vol.trim()]);
            }
        }
        if let Some(opts) = &spec.options {
            for tok in split_docker_options(opts) {
                cmd.arg(tok);
            }
        }
        cmd.arg(&spec.image);

        let out = cmd.output().await?;
        if !out.status.success() {
            rt.destroy().await;
            return Err(SandboxError::Docker(format!(
                "failed to start service '{svc_name}' ({}): {}",
                spec.image,
                String::from_utf8_lossy(&out.stderr).trim()
            )));
        }
        let cid = String::from_utf8_lossy(&out.stdout).trim().to_string();
        rt.container_ids.push(cid.clone());

        if let Err(e) = wait_service_healthy(&cid, svc_name).await {
            rt.destroy().await;
            return Err(e);
        }

        if let Ok(port_out) = Command::new("docker").args(["port", &cid]).output().await
            && port_out.status.success()
        {
            let parsed = parse_docker_port_output(&String::from_utf8_lossy(&port_out.stdout));
            rt.service_ports.insert(svc_name.clone(), parsed);
        } else {
            rt.service_ports.insert(svc_name.clone(), BTreeMap::new());
        }
    }

    Ok(rt)
}

async fn wait_service_healthy(cid: &str, svc_name: &str) -> Result<(), SandboxError> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    loop {
        let out = Command::new("docker")
            .args([
                "inspect",
                "--format",
                "{{if .State.Health}}{{.State.Health.Status}}{{else if .State.Running}}running{{else}}stopped{{end}}",
                cid,
            ])
            .output()
            .await?;
        let status = String::from_utf8_lossy(&out.stdout).trim().to_string();
        match status.as_str() {
            "healthy" | "running" => return Ok(()),
            "unhealthy" | "stopped" => {
                return Err(SandboxError::Docker(format!(
                    "service '{svc_name}' entered unhealthy/stopped state ({status})"
                )));
            }
            _ => {
                if tokio::time::Instant::now() >= deadline {
                    return Err(SandboxError::Docker(format!(
                        "timed out waiting for service '{svc_name}' healthcheck (last: {status})"
                    )));
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
    }
}

/// Split shell-style `services.<id>.options` string into argv tokens respecting quotes.
fn split_docker_options(raw: &str) -> Vec<String> {
    let mut args = Vec::new();
    let mut cur = String::new();
    let mut in_single = false;
    let mut in_double = false;
    let mut chars = raw.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '\'' if !in_double => in_single = !in_single,
            '"' if !in_single => in_double = !in_double,
            '\\' if in_double => {
                if let Some(next) = chars.next() {
                    cur.push(next);
                }
            }
            c if c.is_whitespace() && !in_single && !in_double => {
                if !cur.is_empty() {
                    args.push(std::mem::take(&mut cur));
                }
            }
            _ => cur.push(c),
        }
    }
    if !cur.is_empty() {
        args.push(cur);
    }
    args
}

/// Parse `docker port <cid>` lines (`5432/tcp -> 127.0.0.1:32768`) into `container_port -> host_port`.
fn parse_docker_port_output(stdout: &str) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    for line in stdout.lines() {
        let Some((lhs, rhs)) = line.split_once("->") else {
            continue;
        };
        let container_port = lhs.trim().split('/').next().unwrap_or("").trim();
        let host_port = rhs.trim().rsplit(':').next().unwrap_or("").trim();
        if !container_port.is_empty() && !host_port.is_empty() {
            map.insert(container_port.to_string(), host_port.to_string());
        }
    }
    map
}

const DEFAULT_CONTAINER_PATH: &str = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin";

fn compute_host_base_path(profile: &HostProfile) -> String {
    let mut path_parts: Vec<String> = profile
        .extra_path
        .iter()
        .map(|p| expand_env_path(p).to_string_lossy().to_string())
        .collect();
    let path_sep = if cfg!(windows) { ";" } else { ":" };
    if let Ok(sys_path) = std::env::var("PATH") {
        path_parts.push(sys_path);
    }
    path_parts.join(path_sep)
}

async fn inspect_docker_container_path(container_id: &str) -> String {
    Command::new("docker")
        .args(["exec", container_id, "printenv", "PATH"])
        .output()
        .await
        .ok()
        .filter(|o| o.status.success())
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| DEFAULT_CONTAINER_PATH.to_string())
}

struct HostSandbox {
    profile: HostProfile,
    workspace_dir: String,
    scratch_dir: String,
    runner_temp_dir: String,
    actions_dir: String,
    stub_base_url: String,
    base_path: String,
    services_rt: ServiceNetworkRuntime,
}

impl HostSandbox {
    fn build_clean_env(&self, extra: &BTreeMap<String, String>) -> BTreeMap<String, String> {
        let mut env = BTreeMap::new();
        if self.profile.inherit_host_env {
            for (k, v) in std::env::vars() {
                env.insert(k, v);
            }
        } else {
            for key in &self.profile.allow_env_keys {
                if let Ok(val) = std::env::var(key) {
                    env.insert(key.clone(), val);
                }
            }
        }
        env.insert("PATH".to_string(), self.base_path.clone());
        for (k, v) in extra {
            env.insert(k.clone(), v.clone());
        }
        env
    }
}

#[async_trait]
impl JobSandbox for HostSandbox {
    fn sandbox_workspace_dir(&self) -> &str {
        &self.workspace_dir
    }

    fn sandbox_scratch_dir(&self) -> &str {
        &self.scratch_dir
    }

    fn sandbox_runner_temp_dir(&self) -> &str {
        &self.runner_temp_dir
    }

    fn sandbox_actions_dir(&self) -> &str {
        &self.actions_dir
    }

    fn runtime_stub_base_url(&self) -> &str {
        &self.stub_base_url
    }

    fn base_path(&self) -> &str {
        &self.base_path
    }

    fn service_ports(&self) -> &BTreeMap<String, BTreeMap<String, String>> {
        &self.services_rt.service_ports
    }

    async fn exec(
        &self,
        spec: CommandSpec,
        output_sink: &mut dyn LogSink,
        cancel: CancellationToken,
    ) -> Result<StepExit, SandboxError> {
        let env = self.build_clean_env(&spec.env);
        let mut cmd = Command::new(&spec.program);
        cmd.args(&spec.args)
            .current_dir(&spec.working_dir)
            .env_clear()
            .envs(&env)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());

        #[cfg(unix)]
        {
            cmd.process_group(0);
        }

        let mut child = cmd.spawn()?;
        let pid = child.id();

        let stdout = child.stdout.take();
        let stderr = child.stderr.take();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<String>();

        let out_task = stdout.map(|s| {
            let tx = tx.clone();
            tokio::spawn(async move {
                let mut reader = BufReader::new(s).lines();
                while let Ok(Some(line)) = reader.next_line().await {
                    let _ = tx.send(line);
                }
            })
        });
        let err_task = stderr.map(|s| {
            let tx = tx.clone();
            tokio::spawn(async move {
                let mut reader = BufReader::new(s).lines();
                while let Ok(Some(line)) = reader.next_line().await {
                    let _ = tx.send(line);
                }
            })
        });
        drop(tx);

        let deadline = spec.timeout.map(|d| tokio::time::Instant::now() + d);
        let mut timed_out = false;
        let mut cancelled = false;
        let mut exit_code = -1;
        let mut rx_closed = false;

        loop {
            tokio::select! {
                maybe_line = rx.recv(), if !rx_closed => {
                    match maybe_line {
                        Some(line) => output_sink.on_line(&line),
                        None => rx_closed = true,
                    }
                }
                status = child.wait() => {
                    exit_code = status?.code().unwrap_or(-1);
                    break;
                }
                _ = cancel.cancelled() => {
                    cancelled = true;
                    terminate_process_group(pid, &mut child).await;
                    break;
                }
                _ = async {
                    match deadline {
                        Some(d) => tokio::time::sleep_until(d).await,
                        None => std::future::pending::<()>().await,
                    }
                } => {
                    timed_out = true;
                    terminate_process_group(pid, &mut child).await;
                    break;
                }
            }
        }

        // Ensure no background grandchild holds the process group alive after step exit.
        terminate_pgid_only(pid);

        if let Some(t) = out_task {
            let _ = t.await;
        }
        if let Some(t) = err_task {
            let _ = t.await;
        }
        while let Ok(line) = rx.try_recv() {
            output_sink.on_line(&line);
        }

        Ok(StepExit {
            code: exit_code,
            timed_out,
            cancelled,
        })
    }

    async fn destroy(self: Box<Self>) -> Result<(), SandboxError> {
        self.services_rt.destroy().await;
        for dir in [
            &self.workspace_dir,
            &self.scratch_dir,
            &self.runner_temp_dir,
        ] {
            let p = Path::new(dir);
            if p.exists() {
                let _ = std::fs::remove_dir_all(p);
            }
        }
        Ok(())
    }
}

#[cfg(unix)]
async fn terminate_process_group(pid: Option<u32>, child: &mut tokio::process::Child) {
    use nix::sys::signal::{Signal, killpg};
    use nix::unistd::Pid;

    if let Some(raw_pid) = pid {
        let pgid = Pid::from_raw(raw_pid as i32);
        let _ = killpg(pgid, Signal::SIGTERM);
        if tokio::time::timeout(Duration::from_secs(5), child.wait())
            .await
            .is_err()
        {
            let _ = killpg(pgid, Signal::SIGKILL);
            let _ = child.kill().await;
        }
    } else {
        let _ = child.kill().await;
    }
}

#[cfg(not(unix))]
async fn terminate_process_group(_pid: Option<u32>, child: &mut tokio::process::Child) {
    let _ = child.kill().await;
}

#[cfg(unix)]
fn terminate_pgid_only(pid: Option<u32>) {
    use nix::sys::signal::{Signal, killpg};
    use nix::unistd::Pid;

    if let Some(raw_pid) = pid {
        let pgid = Pid::from_raw(raw_pid as i32);
        let _ = killpg(pgid, Signal::SIGKILL);
    }
}

#[cfg(not(unix))]
fn terminate_pgid_only(_pid: Option<u32>) {}

struct DockerSandbox {
    container_id: String,
    host_workspace_dir: PathBuf,
    host_scratch_dir: PathBuf,
    host_runner_temp_dir: PathBuf,
    stub_base_url: String,
    base_path: String,
    services_rt: ServiceNetworkRuntime,
}

async fn start_docker_container(
    params: &SandboxCreateParams,
    network_name: Option<&str>,
) -> Result<String, SandboxError> {
    let mut cmd = Command::new("docker");
    cmd.args([
        "run",
        "-d",
        "--label",
        &format!("actflow.run_id={}", params.run_id),
        "--label",
        &format!("actflow.job_run_id={}", params.job_run_id),
        "--add-host=host.docker.internal:host-gateway",
    ]);
    if let Some(net) = network_name {
        cmd.args(["--network", net]);
    }
    let out = cmd
        .args([
            "-v",
            &format!("{}:/github/workspace", params.host_workspace_dir.display()),
            "-v",
            &format!(
                "{}:/github/file_commands",
                params.host_scratch_dir.display()
            ),
            "-v",
            &format!(
                "{}:/github/runner_temp",
                params.host_runner_temp_dir.display()
            ),
            "-v",
            &format!("{}:/github/actions:ro", params.host_actions_dir.display()),
            "--entrypoint",
            "sh",
            &params.profile_or_image,
            "-c",
            "sleep infinity",
        ])
        .output()
        .await?;

    if !out.status.success() {
        return Err(SandboxError::Docker(
            String::from_utf8_lossy(&out.stderr).trim().to_string(),
        ));
    }
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
}

#[async_trait]
impl JobSandbox for DockerSandbox {
    fn sandbox_workspace_dir(&self) -> &str {
        "/github/workspace"
    }

    fn sandbox_scratch_dir(&self) -> &str {
        "/github/file_commands"
    }

    fn sandbox_runner_temp_dir(&self) -> &str {
        "/github/runner_temp"
    }

    fn sandbox_actions_dir(&self) -> &str {
        "/github/actions"
    }

    fn runtime_stub_base_url(&self) -> &str {
        &self.stub_base_url
    }

    fn base_path(&self) -> &str {
        &self.base_path
    }

    fn service_ports(&self) -> &BTreeMap<String, BTreeMap<String, String>> {
        &self.services_rt.service_ports
    }

    async fn exec(
        &self,
        spec: CommandSpec,
        output_sink: &mut dyn LogSink,
        cancel: CancellationToken,
    ) -> Result<StepExit, SandboxError> {
        let mut cmd = Command::new("docker");
        cmd.args(["exec", "-w", &spec.working_dir.to_string_lossy()]);
        for (k, v) in &spec.env {
            cmd.args(["-e", &format!("{k}={v}")]);
        }
        cmd.arg(&self.container_id)
            .arg(&spec.program)
            .args(&spec.args)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());

        let mut child = cmd.spawn()?;
        let stdout = child.stdout.take();
        let stderr = child.stderr.take();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<String>();
        let out_task = stdout.map(|s| {
            let tx = tx.clone();
            tokio::spawn(async move {
                let mut reader = BufReader::new(s).lines();
                while let Ok(Some(line)) = reader.next_line().await {
                    let _ = tx.send(line);
                }
            })
        });
        let err_task = stderr.map(|s| {
            let tx = tx.clone();
            tokio::spawn(async move {
                let mut reader = BufReader::new(s).lines();
                while let Ok(Some(line)) = reader.next_line().await {
                    let _ = tx.send(line);
                }
            })
        });
        drop(tx);

        let deadline = spec.timeout.map(|d| tokio::time::Instant::now() + d);
        let mut timed_out = false;
        let mut cancelled = false;
        let mut exit_code = -1;
        let mut rx_closed = false;

        loop {
            tokio::select! {
                maybe_line = rx.recv(), if !rx_closed => {
                    match maybe_line {
                        Some(line) => output_sink.on_line(&line),
                        None => rx_closed = true,
                    }
                }
                status = child.wait() => {
                    exit_code = status?.code().unwrap_or(-1);
                    break;
                }
                _ = cancel.cancelled() => {
                    cancelled = true;
                    let _ = child.kill().await;
                    break;
                }
                _ = async {
                    match deadline {
                        Some(d) => tokio::time::sleep_until(d).await,
                        None => std::future::pending::<()>().await,
                    }
                } => {
                    timed_out = true;
                    let _ = child.kill().await;
                    break;
                }
            }
        }
        if let Some(t) = out_task {
            let _ = t.await;
        }
        if let Some(t) = err_task {
            let _ = t.await;
        }
        while let Ok(line) = rx.try_recv() {
            output_sink.on_line(&line);
        }

        Ok(StepExit {
            code: exit_code,
            timed_out,
            cancelled,
        })
    }

    async fn destroy(self: Box<Self>) -> Result<(), SandboxError> {
        // In-container cleanup avoids host PermissionDenied on root-owned build outputs.
        let _ = Command::new("docker")
            .args([
                "exec",
                &self.container_id,
                "sh",
                "-c",
                "rm -rf /github/workspace/* /github/workspace/.[!.]* /github/file_commands/* /github/runner_temp/*",
            ])
            .output()
            .await;
        let _ = Command::new("docker")
            .args(["rm", "-f", "-v", &self.container_id])
            .output()
            .await;
        self.services_rt.destroy().await;
        for dir in [
            &self.host_workspace_dir,
            &self.host_scratch_dir,
            &self.host_runner_temp_dir,
        ] {
            if dir.exists() {
                let _ = std::fs::remove_dir_all(dir);
            }
        }
        Ok(())
    }
}

// ---- Modorch Initiator & Factory ----

pub struct SandboxFactory {
    config: Arc<TakeoverConfig>,
}

impl SandboxFactory {
    pub fn new(config: Arc<TakeoverConfig>) -> Self {
        Self { config }
    }
}

impl InitiatorFactory for SandboxFactory {
    fn descriptor(&self) -> ComponentDescriptor {
        ComponentDescriptor::new(ComponentRef::initiator(component_id::SANDBOX))
    }

    fn create(&self, _config: &modorch::ComponentConfig) -> FrameworkResult<Box<dyn Initiator>> {
        Ok(Box::new(SandboxInitiator {
            config: self.config.clone(),
            service: None,
        }))
    }
}

pub struct SandboxInitiator {
    config: Arc<TakeoverConfig>,
    service: Option<Arc<SandboxService>>,
}

#[async_trait]
impl Lifecycle for SandboxInitiator {
    async fn setup(&mut self, _ctx: &SetupContext) -> FrameworkResult<()> {
        self.service = Some(Arc::new(SandboxService::new(self.config.clone())));
        Ok(())
    }

    async fn teardown(&mut self, _ctx: &ShutdownContext) -> FrameworkResult<()> {
        self.service = None;
        Ok(())
    }
}

impl Initiator for SandboxInitiator {
    fn descriptor(&self) -> ComponentDescriptor {
        ComponentDescriptor::new(ComponentRef::initiator(component_id::SANDBOX))
    }

    fn export_services(&self, publisher: &mut ServicePublisher) -> FrameworkResult<()> {
        let svc = self
            .service
            .clone()
            .ok_or_else(|| FrameworkError::ServiceUnavailable(SERVICE_NAME.to_string()))?;
        publisher.publish(SERVICE_NAME, svc)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splits_quoted_docker_service_options_and_parses_ports() {
        let opts = split_docker_options(
            r#"--health-cmd "pg_isready -U postgres" --health-interval 10s --health-retries 5"#,
        );
        assert_eq!(
            opts,
            vec![
                "--health-cmd",
                "pg_isready -U postgres",
                "--health-interval",
                "10s",
                "--health-retries",
                "5"
            ]
        );

        let ports =
            parse_docker_port_output("5432/tcp -> 127.0.0.1:32771\n6379/tcp -> 0.0.0.0:6379\n");
        assert_eq!(ports.get("5432").map(String::as_str), Some("32771"));
        assert_eq!(ports.get("6379").map(String::as_str), Some("6379"));
    }
}
