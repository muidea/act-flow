use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use actflow_proto::{BackendKind, HostProfile, TakeoverConfig, component_id, expand_env_path};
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
                Ok(Box::new(HostSandbox {
                    profile,
                    workspace_dir: params.host_workspace_dir.to_string_lossy().to_string(),
                    scratch_dir: params.host_scratch_dir.to_string_lossy().to_string(),
                    runner_temp_dir: params.host_runner_temp_dir.to_string_lossy().to_string(),
                    actions_dir: params.host_actions_dir.to_string_lossy().to_string(),
                    stub_base_url: params.stub_base_url,
                }))
            }
            BackendKind::Docker => {
                let container_id = start_docker_container(&params).await?;
                Ok(Box::new(DockerSandbox {
                    container_id,
                    host_workspace_dir: params.host_workspace_dir,
                    host_scratch_dir: params.host_scratch_dir,
                    host_runner_temp_dir: params.host_runner_temp_dir,
                    stub_base_url: params.stub_base_url,
                }))
            }
            BackendKind::Skip => Err(SandboxError::InvalidConfig(
                "cannot instantiate sandbox for Skip backend".to_string(),
            )),
        }
    }

    /// Clean up any lingering Docker containers carrying `actflow.run_id=<run_id>` (crash recovery).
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
        Ok(ids.len())
    }
}

struct HostSandbox {
    profile: HostProfile,
    workspace_dir: String,
    scratch_dir: String,
    runner_temp_dir: String,
    actions_dir: String,
    stub_base_url: String,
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
        let mut path_parts: Vec<String> = self
            .profile
            .extra_path
            .iter()
            .map(|p| expand_env_path(p).to_string_lossy().to_string())
            .collect();
        if let Ok(sys_path) = std::env::var("PATH") {
            path_parts.push(sys_path);
        }
        env.insert("PATH".to_string(), path_parts.join(":"));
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
}

async fn start_docker_container(params: &SandboxCreateParams) -> Result<String, SandboxError> {
    let out = Command::new("docker")
        .args([
            "run",
            "-d",
            "--label",
            &format!("actflow.run_id={}", params.run_id),
            "--label",
            &format!("actflow.job_run_id={}", params.job_run_id),
            "--add-host=host.docker.internal:host-gateway",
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
