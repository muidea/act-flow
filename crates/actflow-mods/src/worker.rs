use std::collections::BTreeMap;
use std::fs::OpenOptions;
use std::io::Write;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use actflow_proto::{
    BackendKind, JobCompletedMsg, JobDispatchMsg, JobRunStatus, StatusReportMsg, StepPhase,
    StepRunRecord, TakeoverConfig, component_id, topic,
};
use actflow_workflow::{
    ActionManifest, ExprContext, LogAnnotation, OutputPipeline, SecretMasker, StepSpec, WorkflowIr,
    eval_if_condition, interpolate_template, map_to_json, parse_github_env_filtered,
    parse_key_value_file, value_to_string,
};
use dashmap::DashMap;
use modorch::prelude::*;
use modorch::{
    ConcurrentHandler, Destination, ExecutionPolicy, FrameworkError, FrameworkResult, HandlerReply,
    MessageOptions, SubscriptionSpec,
};
use serde_json::json;
use tokio_util::sync::CancellationToken;

use crate::coordinator::{
    SharedCoordinatorState, build_github_event_value, publish_status_best_effort,
};
use crate::git::{self, GitPoolService};
use crate::runtime_http::{self, JobTokenScope, LogLineEvent, RuntimeStubService};
use crate::sandbox::{self, CommandSpec, JobSandbox, LogSink, SandboxCreateParams, SandboxService};
use crate::store::{self, StateStoreService, now_ms};

/// Shared cancellation registry for active in-flight jobs in `ci.worker`.
#[derive(Default)]
pub struct SharedWorkerState {
    pub active_jobs: DashMap<String, CancellationToken>,
}

pub struct WorkerFactory {
    config: Arc<TakeoverConfig>,
    coordinator_shared: Arc<SharedCoordinatorState>,
}

impl WorkerFactory {
    pub fn new(
        config: Arc<TakeoverConfig>,
        coordinator_shared: Arc<SharedCoordinatorState>,
    ) -> Self {
        Self {
            config,
            coordinator_shared,
        }
    }
}

impl ModuleFactory for WorkerFactory {
    fn descriptor(&self) -> ComponentDescriptor {
        worker_descriptor(self.config.global.max_concurrent_jobs)
    }

    fn create(&self, _config: &modorch::ComponentConfig) -> FrameworkResult<Box<dyn Module>> {
        Ok(Box::new(WorkerModule {
            config: self.config.clone(),
            coordinator_shared: self.coordinator_shared.clone(),
            worker_shared: Arc::new(SharedWorkerState::default()),
            store: None,
            git: None,
            sandbox: None,
            runtime_http: None,
        }))
    }
}

fn worker_descriptor(max_concurrent_jobs: usize) -> ComponentDescriptor {
    let mut desc = ComponentDescriptor::new(ComponentRef::module(component_id::WORKER));
    desc.requires = vec![
        ComponentRef::initiator(component_id::STORE),
        ComponentRef::initiator(component_id::GIT),
        ComponentRef::initiator(component_id::SANDBOX),
        ComponentRef::initiator(component_id::RUNTIME_HTTP),
    ];
    desc.execution = ExecutionPolicy::Concurrent {
        max_in_flight: NonZeroUsize::new(max_concurrent_jobs.max(1)).expect("nonzero"),
    };
    desc
}

pub struct WorkerModule {
    config: Arc<TakeoverConfig>,
    coordinator_shared: Arc<SharedCoordinatorState>,
    worker_shared: Arc<SharedWorkerState>,
    store: Option<ServiceHandle<StateStoreService>>,
    git: Option<ServiceHandle<GitPoolService>>,
    sandbox: Option<ServiceHandle<SandboxService>>,
    runtime_http: Option<ServiceHandle<RuntimeStubService>>,
}

#[async_trait]
impl Lifecycle for WorkerModule {
    async fn setup(&mut self, ctx: &SetupContext) -> FrameworkResult<()> {
        self.store = Some(ctx.services.get(
            &ComponentRef::initiator(component_id::STORE),
            store::SERVICE_NAME,
        )?);
        self.git = Some(ctx.services.get(
            &ComponentRef::initiator(component_id::GIT),
            git::SERVICE_NAME,
        )?);
        self.sandbox = Some(ctx.services.get(
            &ComponentRef::initiator(component_id::SANDBOX),
            sandbox::SERVICE_NAME,
        )?);
        self.runtime_http = Some(ctx.services.get(
            &ComponentRef::initiator(component_id::RUNTIME_HTTP),
            runtime_http::SERVICE_NAME,
        )?);
        Ok(())
    }

    /// Cancel all in-flight jobs; framework `Phase::Drain` waits for `ConcurrentHandler`
    /// completion and `ServiceLease` drop before teardown.
    async fn begin_shutdown(&mut self, _ctx: &ShutdownContext) -> FrameworkResult<()> {
        for entry in self.worker_shared.active_jobs.iter() {
            entry.value().cancel();
        }
        Ok(())
    }
}

impl Module for WorkerModule {
    fn descriptor(&self) -> ComponentDescriptor {
        worker_descriptor(self.config.global.max_concurrent_jobs)
    }

    fn handlers(&mut self) -> FrameworkResult<Option<HandlerRegistration>> {
        let handler = Arc::new(WorkerConcurrentHandler {
            config: self.config.clone(),
            coordinator_shared: self.coordinator_shared.clone(),
            worker_shared: self.worker_shared.clone(),
            store: self.store.clone().ok_or_else(|| {
                FrameworkError::ServiceUnavailable(store::SERVICE_NAME.to_string())
            })?,
            git: self
                .git
                .clone()
                .ok_or_else(|| FrameworkError::ServiceUnavailable(git::SERVICE_NAME.to_string()))?,
            sandbox: self.sandbox.clone().ok_or_else(|| {
                FrameworkError::ServiceUnavailable(sandbox::SERVICE_NAME.to_string())
            })?,
            runtime_http: self.runtime_http.clone().ok_or_else(|| {
                FrameworkError::ServiceUnavailable(runtime_http::SERVICE_NAME.to_string())
            })?,
        });

        Ok(Some(HandlerRegistration::Concurrent {
            max_in_flight: NonZeroUsize::new(self.config.global.max_concurrent_jobs.max(1))
                .expect("nonzero"),
            handler,
            subscriptions: vec![SubscriptionSpec::new(
                201,
                ComponentRef::module(component_id::WORKER),
                topic::JOB_DISPATCH,
            )],
        }))
    }
}

struct WorkerConcurrentHandler {
    config: Arc<TakeoverConfig>,
    coordinator_shared: Arc<SharedCoordinatorState>,
    worker_shared: Arc<SharedWorkerState>,
    store: ServiceHandle<StateStoreService>,
    git: ServiceHandle<GitPoolService>,
    sandbox: ServiceHandle<SandboxService>,
    runtime_http: ServiceHandle<RuntimeStubService>,
}

type ActionStepOutput = (
    JobRunStatus,
    Option<i32>,
    BTreeMap<String, String>,
    Option<String>,
);
type ActionFuture<'a> =
    std::pin::Pin<Box<dyn std::future::Future<Output = ActionStepOutput> + Send + 'a>>;

struct DeferredPostStep {
    action_dir_sandbox: String,
    post_entry: String,
    post_if: Option<String>,
    inputs_env: BTreeMap<String, String>,
    action_instance_key: String,
    step_name: String,
}

#[async_trait]
impl ConcurrentHandler for WorkerConcurrentHandler {
    /// Executes a Job directly inside the `Concurrent` handler domain while holding `ServiceLease`s.
    ///
    /// Contract invariant: user build failures (non-zero step exit, checkout failure, docker pull
    /// error, timeout, cancellation) MUST be persisted & reported via `ci/job/completed/v1` and
    /// return `Ok(Arc::new(()))` so `FailureReporter` / `FailFast` is never tripped by user code.
    async fn handle(
        &self,
        ctx: &HandlerContext,
        message: MessageEnvelope,
    ) -> FrameworkResult<HandlerReply> {
        let job = message.payload::<JobDispatchMsg>()?;

        // Acquire all ServiceLeases up front and keep them alive until full cleanup completes.
        let store_lease = self.store.acquire()?;
        let git_lease = self.git.acquire()?;
        let sandbox_lease = self.sandbox.acquire()?;
        let http_lease = self.runtime_http.acquire()?;

        let cancel = self
            .coordinator_shared
            .job_cancels
            .get(&job.job_run_id)
            .map(|t| t.clone())
            .unwrap_or_default();
        self.worker_shared
            .active_jobs
            .insert(job.job_run_id.clone(), cancel.clone());

        let outcome = self
            .execute_job_inner(
                ctx,
                &job,
                &store_lease,
                &git_lease,
                &sandbox_lease,
                &http_lease,
                cancel,
            )
            .await;

        self.worker_shared.active_jobs.remove(&job.job_run_id);

        let (final_status, outputs, error_message) = outcome;
        if job.report_status {
            let desc = match final_status {
                JobRunStatus::Succeeded => "Succeeded".to_string(),
                JobRunStatus::Cancelled => "Cancelled".to_string(),
                JobRunStatus::Skipped => "Skipped".to_string(),
                _ => error_message
                    .clone()
                    .unwrap_or_else(|| "Job failed".to_string()),
            };
            publish_status_best_effort(
                ctx,
                StatusReportMsg {
                    repo: job.repo.clone(),
                    run_id: job.run_id.clone(),
                    job_run_id: job.job_run_id.clone(),
                    status_target_sha: job.head_sha.clone(),
                    workflow_name: job.workflow_name.clone(),
                    job_display_name: job.display_name.clone(),
                    state: final_status,
                    description: desc,
                },
            );
        }

        let completed = JobCompletedMsg {
            run_id: job.run_id.clone(),
            job_run_id: job.job_run_id.clone(),
            logical_job_id: job.logical_job_id.clone(),
            concurrency_group: job.concurrency_group.clone(),
            status: final_status,
            outputs,
            error_message,
        };
        let opts = MessageOptions {
            lane_key: Some(format!("{}:{}", job.repo, job.concurrency_group)),
            ..Default::default()
        };
        if let Err(err) = ctx.event_hub.command(
            topic::JOB_COMPLETED,
            Destination::Component(ComponentRef::module(component_id::COORDINATOR)),
            completed,
            opts,
        ) {
            tracing::warn!(job_run_id = %job.job_run_id, error = %err, "failed to send job completed");
        }

        Ok(Arc::new(()))
    }
}

struct JobLogSink<'a> {
    run_id: &'a str,
    job_run_id: &'a str,
    pipeline: OutputPipeline,
    file: std::fs::File,
    http: &'a RuntimeStubService,
    bytes_written: i64,
    legacy_outputs: BTreeMap<String, String>,
    legacy_states: BTreeMap<String, String>,
}

impl<'a> LogSink for JobLogSink<'a> {
    fn on_line(&mut self, line: &str) {
        let ann = self.pipeline.process_line(line);
        let formatted = match ann {
            LogAnnotation::Suppressed => return,
            LogAnnotation::Plain(s) => s,
            LogAnnotation::GroupStart(t) => format!("::group::{t}"),
            LogAnnotation::GroupEnd => "::endgroup::".to_string(),
            LogAnnotation::Warning(m) => format!("::warning::{m}"),
            LogAnnotation::Error(m) => format!("::error::{m}"),
            LogAnnotation::Debug(m) => format!("::debug::{m}"),
            LogAnnotation::LegacySetOutput { name, value } => {
                self.legacy_outputs.insert(name, value);
                return;
            }
            LogAnnotation::LegacySaveState { name, value } => {
                self.legacy_states.insert(name, value);
                return;
            }
        };
        let row = format!("{formatted}\n");
        if self.file.write_all(row.as_bytes()).is_ok() {
            self.bytes_written += row.len() as i64;
        }
        self.http.publish_log_line(LogLineEvent {
            run_id: self.run_id.to_string(),
            job_run_id: self.job_run_id.to_string(),
            line: formatted,
        });
    }
}

impl WorkerConcurrentHandler {
    #[allow(clippy::too_many_arguments)]
    async fn execute_job_inner(
        &self,
        ctx: &HandlerContext,
        job: &JobDispatchMsg,
        store: &StateStoreService,
        git: &GitPoolService,
        sandbox_svc: &SandboxService,
        http: &RuntimeStubService,
        cancel: CancellationToken,
    ) -> (JobRunStatus, BTreeMap<String, String>, Option<String>) {
        let host_workspace = git.workspaces_dir().join(&job.run_id).join(&job.job_run_id);
        let host_scratch = git.scratch_dir().join(&job.run_id).join(&job.job_run_id);
        let host_temp = git
            .runner_temp_dir()
            .join(&job.run_id)
            .join(&job.job_run_id);
        let host_actions = git.actions_dir();
        let log_dir = git.logs_dir().join(&job.run_id);
        let log_path = log_dir.join(format!("{}.log", job.job_run_id));
        let summary_path = log_dir.join(format!("{}.summary.md", job.job_run_id));

        if let Err(e) = std::fs::create_dir_all(&log_dir) {
            return (
                JobRunStatus::Failed,
                BTreeMap::new(),
                Some(format!("failed to create log dir: {e}")),
            );
        }

        // Issue HS256 JWT runtime token bound to this job, backend & branch scope
        let (runtime_token, jti) = http.issue_job_token(JobTokenScope {
            run_id: job.run_id.clone(),
            job_run_id: job.job_run_id.clone(),
            repo: job.repo.clone(),
            scope_branch: job.ref_name.clone(),
            default_branch: job.default_branch.clone(),
            allow_cache_write: !job.is_fork_pr,
            backend: job.backend,
        });

        // Build secret masker with runtime token, active/env PAT, managed host secrets, and resolved project secrets
        let data_dir = self.config.resolved_data_dir();
        let mut masker = SecretMasker::new();
        masker.register_secret(&runtime_token);
        if let Some(pat) =
            crate::pat_store::resolve_github_pat(&data_dir, &self.config.github.token_env)
        {
            masker.register_secret(&pat);
        }
        if let Ok(pat) = std::env::var(&self.config.github.token_env) {
            masker.register_secret(&pat);
        }
        for managed_secret in crate::credentials_store::all_managed_secret_values(&data_dir) {
            masker.register_secret(managed_secret.as_str());
        }
        let mut resolved_secrets = BTreeMap::new();
        if !job.is_fork_pr {
            for (k, v) in &job.project_secret_refs {
                if let Some(env_name) = v.strip_prefix("env:")
                    && let Some(val) =
                        crate::credentials_store::resolve_host_secret(&data_dir, env_name)
                    && !val.is_empty()
                {
                    masker.register_secret(val.as_str());
                    resolved_secrets.insert(k.clone(), val.as_str().to_string());
                }
            }
        }

        // Prepare workspace (local snapshot, standalone credential-free clone for Docker, or git worktree for Host)
        let prep_res = if let Some(local_src) = &job.local_workspace_source {
            git.snapshot_local_dir(local_src, &host_workspace)
        } else if job.backend == BackendKind::Docker {
            git.checkout_standalone_clone(&job.repo, &job.checkout_sha, &host_workspace)
        } else {
            git.checkout_worktree(&job.repo, &job.checkout_sha, &host_workspace)
        };
        if let Err(e) = prep_res {
            http.revoke_job_token(&jti);
            let _ = git.cleanup_worktree(
                if job.local_workspace_source.is_some() || job.backend == BackendKind::Docker {
                    None
                } else {
                    Some(job.repo.as_str())
                },
                &host_workspace,
            );
            return (
                JobRunStatus::Failed,
                BTreeMap::new(),
                Some(format!("workspace preparation failed: {e}")),
            );
        }

        let ir = match WorkflowIr::parse_yaml(&job.workflow_yaml) {
            Ok(ir) => ir,
            Err(e) => {
                http.revoke_job_token(&jti);
                let _ = git.cleanup_worktree(None, &host_workspace);
                return (
                    JobRunStatus::Failed,
                    BTreeMap::new(),
                    Some(format!("workflow YAML parse error: {e}")),
                );
            }
        };
        let Some(job_spec) = ir.jobs.get(&job.logical_job_id) else {
            http.revoke_job_token(&jti);
            let _ = git.cleanup_worktree(None, &host_workspace);
            return (
                JobRunStatus::Failed,
                BTreeMap::new(),
                Some(format!("logical job '{}' not found", job.logical_job_id)),
            );
        };

        // Render Phase 2 `services:` definitions with job inputs/matrix/vars/secrets
        let pre_ctx = build_step_expr_ctx(
            job,
            &host_workspace,
            &BTreeMap::new(),
            &BTreeMap::new(),
            &resolved_secrets,
            &BTreeMap::new(),
            false,
            false,
        );
        let mut rendered_services = BTreeMap::new();
        for (svc_name, svc) in &job_spec.services {
            let mut s = svc.clone();
            s.image = interpolate_template(&s.image, &pre_ctx).unwrap_or(s.image);
            s.env = s
                .env
                .into_iter()
                .map(|(k, v)| (k, interpolate_template(&v, &pre_ctx).unwrap_or(v)))
                .collect();
            s.ports = s
                .ports
                .into_iter()
                .map(|p| interpolate_template(&p, &pre_ctx).unwrap_or(p))
                .collect();
            s.volumes = s
                .volumes
                .into_iter()
                .map(|v| interpolate_template(&v, &pre_ctx).unwrap_or(v))
                .collect();
            s.options = s
                .options
                .map(|o| interpolate_template(&o, &pre_ctx).unwrap_or(o));
            rendered_services.insert(svc_name.clone(), s);
        }

        let stub_url = http.stub_endpoint_for(job.backend);
        let sandbox = match sandbox_svc
            .create_sandbox(SandboxCreateParams {
                run_id: job.run_id.clone(),
                job_run_id: job.job_run_id.clone(),
                backend: job.backend,
                profile_or_image: job.profile_or_image.clone(),
                host_workspace_dir: host_workspace.clone(),
                host_scratch_dir: host_scratch.clone(),
                host_runner_temp_dir: host_temp.clone(),
                host_actions_dir: host_actions.clone(),
                stub_base_url: stub_url.clone(),
                services: rendered_services,
            })
            .await
        {
            Ok(s) => s,
            Err(e) => {
                http.revoke_job_token(&jti);
                let _ = git.cleanup_worktree(None, &host_workspace);
                return (
                    JobRunStatus::Failed,
                    BTreeMap::new(),
                    Some(format!("sandbox creation failed: {e}")),
                );
            }
        };

        let _ = store.update_job_run_status(&job.job_run_id, JobRunStatus::Running, None, None);
        if job.report_status {
            publish_status_best_effort(
                ctx,
                StatusReportMsg {
                    repo: job.repo.clone(),
                    run_id: job.run_id.clone(),
                    job_run_id: job.job_run_id.clone(),
                    status_target_sha: job.head_sha.clone(),
                    workflow_name: job.workflow_name.clone(),
                    job_display_name: job.display_name.clone(),
                    state: JobRunStatus::Running,
                    description: format!(
                        "Running on {} ({})",
                        job.backend.as_str(),
                        job.profile_or_image
                    ),
                },
            );
        }

        let log_file = match OpenOptions::new().create(true).append(true).open(&log_path) {
            Ok(f) => f,
            Err(e) => {
                let _ = sandbox.destroy().await;
                http.revoke_job_token(&jti);
                return (
                    JobRunStatus::Failed,
                    BTreeMap::new(),
                    Some(format!("failed to open log file: {e}")),
                );
            }
        };

        // Write synthesized GITHUB_EVENT_PATH
        let host_event_path = host_scratch.join("event.json");
        let _ = std::fs::write(&host_event_path, &job.event_payload_json);

        let mut sink = JobLogSink {
            run_id: &job.run_id,
            job_run_id: &job.job_run_id,
            pipeline: OutputPipeline::new(masker),
            file: log_file,
            http,
            bytes_written: 0,
            legacy_outputs: BTreeMap::new(),
            legacy_states: BTreeMap::new(),
        };

        // Base environment & dynamic state across steps
        let (ref_short, ref_type) = parse_ref_metadata(&job.ref_name);
        let runner_os = normalized_runner_os(job.backend);
        let runner_arch = normalized_runner_arch();
        let tool_cache_dir = if job.backend == BackendKind::Docker {
            "/opt/hostedtoolcache".to_string()
        } else {
            let dir = self.config.resolved_data_dir().join("tool_cache");
            let _ = std::fs::create_dir_all(&dir);
            dir.to_string_lossy().to_string()
        };
        let repo_owner = job.repo.split('/').next().unwrap_or("");
        let api_base = self.config.github.api_base.trim_end_matches('/');

        let mut job_env =
            crate::credentials_store::resolve_runtime_env_for_backend(&data_dir, job.backend);
        if job.backend == BackendKind::Host
            && self
                .config
                .runner
                .host_profiles
                .get(&job.profile_or_image)
                .is_none_or(|p| p.isolate_tool_homes)
        {
            apply_host_tool_home_isolation(&data_dir, &mut job_env);
        }
        job_env.insert("CI".to_string(), "true".to_string());
        job_env.insert("GITHUB_ACTIONS".to_string(), "true".to_string());
        job_env.insert("GITHUB_REPOSITORY".to_string(), job.repo.clone());
        job_env.insert(
            "GITHUB_REPOSITORY_OWNER".to_string(),
            repo_owner.to_string(),
        );
        job_env.insert(
            "GITHUB_EVENT_NAME".to_string(),
            job.event_name.as_str().to_string(),
        );
        job_env.insert("GITHUB_SHA".to_string(), job.checkout_sha.clone());
        job_env.insert("GITHUB_REF".to_string(), job.ref_name.clone());
        job_env.insert("GITHUB_REF_NAME".to_string(), ref_short.to_string());
        job_env.insert("GITHUB_REF_TYPE".to_string(), ref_type.to_string());
        job_env.insert(
            "GITHUB_SERVER_URL".to_string(),
            "https://github.com".to_string(),
        );
        job_env.insert("GITHUB_API_URL".to_string(), api_base.to_string());
        job_env.insert("GITHUB_RUN_ID".to_string(), job.run_id.clone());
        job_env.insert(
            "GITHUB_RUN_ATTEMPT".to_string(),
            job.run_attempt.to_string(),
        );
        job_env.insert("GITHUB_JOB".to_string(), job.logical_job_id.clone());
        job_env.insert(
            "GITHUB_WORKSPACE".to_string(),
            sandbox.sandbox_workspace_dir().to_string(),
        );
        job_env.insert(
            "RUNNER_TEMP".to_string(),
            sandbox.sandbox_runner_temp_dir().to_string(),
        );
        job_env.insert("RUNNER_TOOL_CACHE".to_string(), tool_cache_dir);
        job_env.insert("RUNNER_OS".to_string(), runner_os.to_string());
        job_env.insert("RUNNER_ARCH".to_string(), runner_arch.to_string());
        job_env.insert(
            "GITHUB_EVENT_PATH".to_string(),
            format!("{}/event.json", sandbox.sandbox_scratch_dir()),
        );
        job_env.insert("ACTIONS_RUNTIME_TOKEN".to_string(), runtime_token.clone());
        job_env.insert("ACTIONS_RUNTIME_URL".to_string(), stub_url.clone());
        job_env.insert("ACTIONS_RESULTS_URL".to_string(), stub_url.clone());
        job_env.insert("ACTIONS_CACHE_URL".to_string(), stub_url.clone());
        job_env.insert("ACTIONS_CACHE_SERVICE_V2".to_string(), "true".to_string());

        for (k, v) in &ir.env {
            job_env.insert(k.clone(), v.clone());
        }
        for (k, v) in &job_spec.env {
            job_env.insert(k.clone(), v.clone());
        }
        ensure_stub_host_in_no_proxy(&mut job_env, &stub_url, job.backend == BackendKind::Host);

        let mut extra_paths: Vec<String> = Vec::new();
        let mut steps_outputs: BTreeMap<String, serde_json::Value> = BTreeMap::new();
        let mut action_states: BTreeMap<String, BTreeMap<String, String>> = BTreeMap::new();
        let mut post_stack: Vec<DeferredPostStep> = Vec::new();
        let mut job_failed = false;
        let mut job_cancelled = false;
        let mut failure_reason: Option<String> = None;

        for (idx, step) in job_spec.steps.iter().enumerate() {
            let step_seq = (idx + 1) as i64;
            let step_name = step
                .name
                .clone()
                .or_else(|| step.uses.clone())
                .or_else(|| {
                    step.run
                        .as_deref()
                        .and_then(|r| r.lines().next())
                        .map(|l| l.chars().take(60).collect())
                })
                .unwrap_or_else(|| format!("Step {step_seq}"));

            let expr_ctx = build_step_expr_ctx(
                job,
                &host_workspace,
                &job_env,
                &steps_outputs,
                &resolved_secrets,
                sandbox.service_ports(),
                job_failed,
                job_cancelled,
            );

            let should_run = eval_if_condition(step.if_expr.as_deref(), &expr_ctx).unwrap_or(false);
            if !should_run {
                let _ = store.upsert_step_run(&StepRunRecord {
                    job_run_id: job.job_run_id.clone(),
                    step_seq,
                    phase: StepPhase::Main,
                    step_id: step.id.clone(),
                    step_name,
                    status: JobRunStatus::Skipped,
                    exit_code: None,
                    log_byte_offset: sink.bytes_written,
                    log_byte_len: 0,
                    started_at_ms: Some(now_ms()),
                    finished_at_ms: Some(now_ms()),
                });
                continue;
            }

            let step_start_offset = sink.bytes_written;
            let step_started = now_ms();
            let _ = store.upsert_step_run(&StepRunRecord {
                job_run_id: job.job_run_id.clone(),
                step_seq,
                phase: StepPhase::Main,
                step_id: step.id.clone(),
                step_name: step_name.clone(),
                status: JobRunStatus::Running,
                exit_code: None,
                log_byte_offset: step_start_offset,
                log_byte_len: 0,
                started_at_ms: Some(step_started),
                finished_at_ms: None,
            });

            let action_instance_key = format!("main-{step_seq}");
            let step_res = self
                .run_single_step(
                    job,
                    &ir,
                    job_spec,
                    step,
                    step_seq,
                    &action_instance_key,
                    sandbox.as_ref(),
                    git,
                    &host_workspace,
                    &host_scratch,
                    &summary_path,
                    &expr_ctx,
                    &mut job_env,
                    &mut extra_paths,
                    &mut action_states,
                    &mut post_stack,
                    &mut sink,
                    cancel.clone(),
                )
                .await;

            let (step_status, exit_code, step_outputs, err_msg) = step_res;
            // Mask any secrets (including dynamic `::add-mask::`) written directly to $GITHUB_STEP_SUMMARY.
            sanitize_summary_file(&summary_path, &sink.pipeline.masker);
            let step_failure_reason = if step_status == JobRunStatus::Failed {
                let reason = err_msg.clone().unwrap_or_else(|| {
                    format!(
                        "Failed at step '{}' (exit {})",
                        step_name,
                        exit_code.unwrap_or(-1)
                    )
                });
                if !step.continue_on_error {
                    sink.on_line(&format!("::error::Step '{step_name}' failed: {reason}"));
                } else {
                    sink.on_line(&format!(
                        "::warning::Step '{step_name}' failed (continue-on-error): {reason}"
                    ));
                }
                Some(reason)
            } else if step_status == JobRunStatus::Cancelled {
                sink.on_line(&format!("::warning::Step '{step_name}' cancelled"));
                None
            } else {
                None
            };
            if let Some(sid) = &step.id {
                steps_outputs.insert(
                    sid.clone(),
                    json!({
                        "outcome": step_status.to_needs_result(),
                        "conclusion": if step.continue_on_error && step_status == JobRunStatus::Failed { "success" } else { step_status.to_needs_result() },
                        "outputs": map_to_json(&step_outputs),
                    }),
                );
            }

            let _ = store.upsert_step_run(&StepRunRecord {
                job_run_id: job.job_run_id.clone(),
                step_seq,
                phase: StepPhase::Main,
                step_id: step.id.clone(),
                step_name: step_name.clone(),
                status: step_status,
                exit_code,
                log_byte_offset: step_start_offset,
                log_byte_len: (sink.bytes_written - step_start_offset).max(0),
                started_at_ms: Some(step_started),
                finished_at_ms: Some(now_ms()),
            });

            if step_status == JobRunStatus::Cancelled {
                job_cancelled = true;
                failure_reason = Some("Cancelled".to_string());
                break;
            }
            if step_status == JobRunStatus::Failed && !step.continue_on_error {
                job_failed = true;
                failure_reason = step_failure_reason;
            }
        }

        // LIFO post-step execution stack (always evaluated even on failure/cancellation)
        let mut post_seq = 0i64;
        while let Some(post) = post_stack.pop() {
            post_seq += 1;
            let post_ctx = build_step_expr_ctx(
                job,
                &host_workspace,
                &job_env,
                &steps_outputs,
                &resolved_secrets,
                sandbox.service_ports(),
                job_failed,
                job_cancelled,
            );
            let post_cond = post.post_if.as_deref().unwrap_or("always()");
            if !eval_if_condition(Some(post_cond), &post_ctx).unwrap_or(true) {
                continue;
            }
            let mut env = job_env.clone();
            apply_extra_paths(&mut env, &extra_paths, sandbox.base_path(), job.backend);
            for (k, v) in &post.inputs_env {
                env.insert(k.clone(), v.clone());
            }
            if let Some(st) = action_states.get(&post.action_instance_key) {
                for (sk, sv) in st {
                    env.insert(format!("STATE_{sk}"), sv.clone());
                }
            }
            let entry_path = format!("{}/{}", post.action_dir_sandbox, post.post_entry);
            let spec = CommandSpec {
                program: "node".to_string(),
                args: vec![entry_path],
                working_dir: PathBuf::from(sandbox.sandbox_workspace_dir()),
                env,
                timeout: Some(Duration::from_secs(300)),
            };
            let _ = sandbox
                .exec(spec, &mut sink, CancellationToken::new())
                .await;
            let _ = store.upsert_step_run(&StepRunRecord {
                job_run_id: job.job_run_id.clone(),
                step_seq: post_seq,
                phase: StepPhase::Post,
                step_id: None,
                step_name: format!("Post {}", post.step_name),
                status: JobRunStatus::Succeeded,
                exit_code: Some(0),
                log_byte_offset: sink.bytes_written,
                log_byte_len: 0,
                started_at_ms: Some(now_ms()),
                finished_at_ms: Some(now_ms()),
            });
        }

        // Unconditional summary redaction after LIFO post steps
        sanitize_summary_file(&summary_path, &sink.pipeline.masker);

        // Evaluate declared `jobs.<id>.outputs`
        let final_ctx = build_step_expr_ctx(
            job,
            &host_workspace,
            &job_env,
            &steps_outputs,
            &resolved_secrets,
            sandbox.service_ports(),
            job_failed,
            job_cancelled,
        );
        let mut declared_outputs = BTreeMap::new();
        for (ok, tmpl) in &job_spec.outputs {
            if let Ok(val) = interpolate_template(tmpl, &final_ctx) {
                declared_outputs.insert(ok.clone(), val);
            }
        }

        // Unconditional teardown: destroy sandbox, clean worktree, revoke JWT token
        let _ = sandbox.destroy().await;
        let _ = git.cleanup_worktree(
            if job.local_workspace_source.is_some() || job.backend == BackendKind::Docker {
                None
            } else {
                Some(job.repo.as_str())
            },
            &host_workspace,
        );
        http.revoke_job_token(&jti);

        let final_status = if job_cancelled {
            JobRunStatus::Cancelled
        } else if job_failed {
            JobRunStatus::Failed
        } else {
            JobRunStatus::Succeeded
        };
        (final_status, declared_outputs, failure_reason)
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_single_step(
        &self,
        job: &JobDispatchMsg,
        ir: &WorkflowIr,
        job_spec: &actflow_workflow::JobSpec,
        step: &StepSpec,
        step_seq: i64,
        action_instance_key: &str,
        sandbox: &dyn JobSandbox,
        git: &GitPoolService,
        host_workspace: &Path,
        host_scratch: &Path,
        summary_path: &Path,
        expr_ctx: &ExprContext,
        job_env: &mut BTreeMap<String, String>,
        extra_paths: &mut Vec<String>,
        action_states: &mut BTreeMap<String, BTreeMap<String, String>>,
        post_stack: &mut Vec<DeferredPostStep>,
        sink: &mut JobLogSink<'_>,
        cancel: CancellationToken,
    ) -> (
        JobRunStatus,
        Option<i32>,
        BTreeMap<String, String>,
        Option<String>,
    ) {
        // Prepare per-step 5 protocol files
        let step_tag = format!("step-{step_seq}");
        let host_out = host_scratch.join(format!("{step_tag}.output"));
        let host_env = host_scratch.join(format!("{step_tag}.env"));
        let host_path_file = host_scratch.join(format!("{step_tag}.path"));
        let host_state = host_scratch.join(format!("{step_tag}.state"));
        let host_summary = host_scratch.join(format!("{step_tag}.summary"));
        for f in [
            &host_out,
            &host_env,
            &host_path_file,
            &host_state,
            &host_summary,
        ] {
            let _ = std::fs::write(f, b"");
        }

        let mut env = job_env.clone();
        for (k, v) in &step.env {
            let val = interpolate_template(v, expr_ctx).unwrap_or_else(|_| v.clone());
            env.insert(k.clone(), val);
        }
        apply_extra_paths(&mut env, extra_paths, sandbox.base_path(), job.backend);
        env.insert(
            "GITHUB_OUTPUT".to_string(),
            format!("{}/{step_tag}.output", sandbox.sandbox_scratch_dir()),
        );
        env.insert(
            "GITHUB_ENV".to_string(),
            format!("{}/{step_tag}.env", sandbox.sandbox_scratch_dir()),
        );
        env.insert(
            "GITHUB_PATH".to_string(),
            format!("{}/{step_tag}.path", sandbox.sandbox_scratch_dir()),
        );
        env.insert(
            "GITHUB_STATE".to_string(),
            format!("{}/{step_tag}.state", sandbox.sandbox_scratch_dir()),
        );
        env.insert(
            "GITHUB_STEP_SUMMARY".to_string(),
            format!("{}/{step_tag}.summary", sandbox.sandbox_scratch_dir()),
        );

        let mut outputs = BTreeMap::new();
        sink.legacy_outputs.clear();
        sink.legacy_states.clear();

        // Dispatch step driver
        let (status, code, err_msg) = if let Some(uses) = &step.uses {
            // 1. NativeShim::Checkout
            if self.config.shims.native_checkout && uses.starts_with("actions/checkout@") {
                self.run_native_checkout_shim(job, step, git, host_workspace, expr_ctx, sink)
            } else {
                // 2. Local or Remote Action (Composite or Node, recursive up to depth 8)
                let (st, cd, action_outputs, err) = self
                    .run_uses_action(
                        uses,
                        step,
                        action_instance_key,
                        sandbox,
                        git,
                        host_workspace,
                        host_scratch,
                        summary_path,
                        expr_ctx,
                        &mut env,
                        job_env,
                        extra_paths,
                        action_states,
                        post_stack,
                        sink,
                        cancel,
                        0,
                    )
                    .await;
                outputs.extend(action_outputs);
                (st, cd, err)
            }
        } else if let Some(run_script) = &step.run {
            let rendered =
                interpolate_template(run_script, expr_ctx).unwrap_or_else(|_| run_script.clone());
            let default_shell = if cfg!(windows) && job.backend == BackendKind::Host {
                "pwsh"
            } else {
                "bash"
            };
            let shell = step
                .shell
                .as_deref()
                .or(job_spec.defaults.run.shell.as_deref())
                .or(ir.defaults.run.shell.as_deref())
                .unwrap_or(default_shell);
            let script_ext = match shell {
                "pwsh" | "powershell" => "ps1",
                "cmd" => "cmd",
                "python" | "python3" => "py",
                _ => "sh",
            };
            let script_name = format!("{step_tag}.{script_ext}");
            let host_script = host_scratch.join(&script_name);
            let sandbox_script = format!("{}/{script_name}", sandbox.sandbox_scratch_dir());
            if let Err(e) = std::fs::write(&host_script, rendered.as_bytes()) {
                (
                    JobRunStatus::Failed,
                    Some(-1),
                    Some(format!("failed to write step script: {e}")),
                )
            } else {
                let (program, args) = build_shell_command(
                    shell,
                    sandbox_script,
                    cfg!(unix) && job.backend == BackendKind::Host,
                );
                let workdir = match step
                    .working_directory
                    .as_deref()
                    .or(job_spec.defaults.run.working_directory.as_deref())
                    .or(ir.defaults.run.working_directory.as_deref())
                {
                    Some(rel) => PathBuf::from(sandbox.sandbox_workspace_dir()).join(rel),
                    None => PathBuf::from(sandbox.sandbox_workspace_dir()),
                };
                let timeout = step
                    .timeout_minutes
                    .or(job_spec.timeout_minutes)
                    .map(|m| Duration::from_secs(m * 60));
                let spec = CommandSpec {
                    program,
                    args,
                    working_dir: workdir,
                    env,
                    timeout,
                };
                match sandbox.exec(spec, sink, cancel).await {
                    Ok(exit) if exit.cancelled => (JobRunStatus::Cancelled, Some(exit.code), None),
                    Ok(exit) if exit.timed_out => (
                        JobRunStatus::Failed,
                        Some(exit.code),
                        Some("Step timed out".to_string()),
                    ),
                    Ok(exit) if exit.code == 0 => (JobRunStatus::Succeeded, Some(0), None),
                    Ok(exit) => (
                        JobRunStatus::Failed,
                        Some(exit.code),
                        Some(format!("Process completed with exit code {}", exit.code)),
                    ),
                    Err(e) => (
                        JobRunStatus::Failed,
                        Some(-1),
                        Some(format!("sandbox exec error: {e}")),
                    ),
                }
            }
        } else {
            (JobRunStatus::Succeeded, Some(0), None)
        };

        // Parse 5 step protocol files back into Job state
        if let Ok(raw) = std::fs::read_to_string(&host_out)
            && let Ok(parsed) = parse_key_value_file(&raw, false)
        {
            outputs.extend(parsed);
        }
        outputs.extend(std::mem::take(&mut sink.legacy_outputs));

        if let Ok(raw) = std::fs::read_to_string(&host_env) {
            match parse_github_env_filtered(&raw) {
                Ok((parsed, skipped_blocked)) => {
                    for blocked in skipped_blocked {
                        sink.on_line(&format!(
                            "::warning::Skipped blocked environment variable '{blocked}' in $GITHUB_ENV"
                        ));
                    }
                    for (k, v) in parsed {
                        job_env.insert(k, v);
                    }
                }
                Err(e) => {
                    sink.on_line(&format!("::error::Rejected $GITHUB_ENV update: {e}"));
                }
            }
        }

        if let Ok(raw) = std::fs::read_to_string(&host_path_file) {
            let mut new_paths: Vec<String> = raw
                .lines()
                .map(str::trim)
                .filter(|l| !l.is_empty())
                .map(ToString::to_string)
                .collect();
            new_paths.reverse();
            for p in new_paths {
                extra_paths.insert(0, p);
            }
        }

        if let Ok(raw) = std::fs::read_to_string(&host_state)
            && let Ok(parsed) = parse_key_value_file(&raw, false)
            && !parsed.is_empty()
        {
            action_states
                .entry(action_instance_key.to_string())
                .or_default()
                .extend(parsed);
        }
        if !sink.legacy_states.is_empty() {
            action_states
                .entry(action_instance_key.to_string())
                .or_default()
                .extend(std::mem::take(&mut sink.legacy_states));
        }

        if let Ok(raw) = std::fs::read_to_string(&host_summary)
            && !raw.trim().is_empty()
            && let Ok(mut sf) = OpenOptions::new()
                .create(true)
                .append(true)
                .open(summary_path)
        {
            let _ = sf.write_all(raw.as_bytes());
            let _ = sf.write_all(b"\n");
        }

        (status, code, outputs, err_msg)
    }

    fn run_native_checkout_shim(
        &self,
        job: &JobDispatchMsg,
        step: &StepSpec,
        git: &GitPoolService,
        host_workspace: &Path,
        expr_ctx: &ExprContext,
        sink: &mut JobLogSink<'_>,
    ) -> (JobRunStatus, Option<i32>, Option<String>) {
        let render_with = |key: &str| -> String {
            step.with
                .get(key)
                .map(|v| {
                    let raw = value_to_string(v);
                    interpolate_template(&raw, expr_ctx).unwrap_or(raw)
                })
                .unwrap_or_default()
                .trim()
                .to_string()
        };

        let target_repo = render_with("repository");
        let target_ref = render_with("ref");
        let target_path = render_with("path");
        let clean = !render_with("clean").eq_ignore_ascii_case("false");
        let submodules_raw = render_with("submodules");
        let submodules =
            if submodules_raw.is_empty() || submodules_raw.eq_ignore_ascii_case("false") {
                None
            } else {
                Some(submodules_raw.as_str())
            };

        // `--local` snapshot preservation when checking out the default repo at workspace root.
        if job.local_workspace_source.is_some()
            && target_repo.is_empty()
            && target_path.is_empty()
            && target_ref.is_empty()
            && submodules.is_none()
        {
            sink.on_line("::group::actions/checkout (NativeShim::Checkout --local)");
            sink.on_line(
                "Preserving isolated local working-tree snapshot without overwriting uncommitted edits.",
            );
            sink.on_line("::endgroup::");
            return (JobRunStatus::Succeeded, Some(0), None);
        }

        // Default already checked out at Preparing when no custom parameters are requested.
        if target_repo.is_empty()
            && target_path.is_empty()
            && target_ref.is_empty()
            && submodules.is_none()
        {
            sink.on_line("::group::actions/checkout (NativeShim::Checkout)");
            sink.on_line(&format!(
                "Workspace already checked out at {} via local bare pool.",
                job.checkout_sha
            ));
            sink.on_line("::endgroup::");
            return (JobRunStatus::Succeeded, Some(0), None);
        }

        // Guard against path traversal outside workspace
        let dest = if target_path.is_empty() {
            host_workspace.to_path_buf()
        } else {
            let rel = Path::new(&target_path);
            if rel.is_absolute()
                || rel
                    .components()
                    .any(|c| matches!(c, std::path::Component::ParentDir))
            {
                return (
                    JobRunStatus::Failed,
                    Some(1),
                    Some(format!("invalid checkout path '{target_path}'")),
                );
            }
            host_workspace.join(rel)
        };

        let effective_repo = if target_repo.is_empty() {
            job.repo.as_str()
        } else {
            target_repo.as_str()
        };
        let effective_ref = if target_ref.is_empty() {
            job.checkout_sha.as_str()
        } else {
            target_ref.as_str()
        };

        sink.on_line(&format!(
            "::group::actions/checkout (NativeShim::Checkout {effective_repo}@{effective_ref})"
        ));
        match git.checkout_action_target_with_mode(
            effective_repo,
            effective_ref,
            &dest,
            clean,
            submodules,
            job.backend == BackendKind::Docker,
        ) {
            Ok(sha) => {
                sink.on_line(&format!(
                    "Checked out {effective_repo}@{sha} into {}",
                    if target_path.is_empty() {
                        "."
                    } else {
                        &target_path
                    }
                ));
                sink.on_line("::endgroup::");
                (JobRunStatus::Succeeded, Some(0), None)
            }
            Err(e) => {
                sink.on_line(&format!("Checkout error: {e}"));
                sink.on_line("::endgroup::");
                (
                    JobRunStatus::Failed,
                    Some(1),
                    Some(format!("NativeShim::Checkout failed: {e}")),
                )
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn run_uses_action<'a>(
        &'a self,
        uses: &'a str,
        step: &'a StepSpec,
        action_instance_key: &'a str,
        sandbox: &'a dyn JobSandbox,
        git: &'a GitPoolService,
        host_workspace: &'a Path,
        host_scratch: &'a Path,
        summary_path: &'a Path,
        expr_ctx: &'a ExprContext,
        env: &'a mut BTreeMap<String, String>,
        job_env: &'a mut BTreeMap<String, String>,
        extra_paths: &'a mut Vec<String>,
        action_states: &'a mut BTreeMap<String, BTreeMap<String, String>>,
        post_stack: &'a mut Vec<DeferredPostStep>,
        sink: &'a mut JobLogSink<'_>,
        cancel: CancellationToken,
        depth: usize,
    ) -> ActionFuture<'a> {
        Box::pin(async move {
            if depth > 8 {
                return (
                    JobRunStatus::Failed,
                    Some(-1),
                    BTreeMap::new(),
                    Some(format!(
                        "composite action recursion depth exceeded at '{uses}'"
                    )),
                );
            }

            // Resolve action directory (local `./...` or remote `owner/repo[/sub]@ref`)
            let (host_action_dir, sandbox_action_dir) = if let Some(rel) = uses.strip_prefix("./") {
                (
                    host_workspace.join(rel),
                    format!("{}/{rel}", sandbox.sandbox_workspace_dir()),
                )
            } else if let Some((coord, git_ref)) = uses.split_once('@') {
                let parts: Vec<&str> = coord.split('/').collect();
                if parts.len() < 2 {
                    return (
                        JobRunStatus::Failed,
                        Some(-1),
                        BTreeMap::new(),
                        Some(format!("invalid uses coordinate '{uses}'")),
                    );
                }
                let owner_repo = format!("{}/{}", parts[0], parts[1]);
                let sub = if parts.len() > 2 {
                    Some(parts[2..].join("/"))
                } else {
                    None
                };
                match git.resolve_remote_action(&owner_repo, git_ref) {
                    Ok((sha, root_dir)) => {
                        let host_dir = match &sub {
                            Some(s) => root_dir.join(s),
                            None => root_dir,
                        };
                        let sbx_dir = match &sub {
                            Some(s) => {
                                format!("{}/{owner_repo}/{sha}/{s}", sandbox.sandbox_actions_dir())
                            }
                            None => format!("{}/{owner_repo}/{sha}", sandbox.sandbox_actions_dir()),
                        };
                        (host_dir, sbx_dir)
                    }
                    Err(e) => {
                        return (
                            JobRunStatus::Failed,
                            Some(-1),
                            BTreeMap::new(),
                            Some(format!("failed to resolve action '{uses}': {e}")),
                        );
                    }
                }
            } else {
                return (
                    JobRunStatus::Failed,
                    Some(-1),
                    BTreeMap::new(),
                    Some(format!("unsupported uses syntax '{uses}'")),
                );
            };

            let manifest_path = if host_action_dir.join("action.yml").is_file() {
                host_action_dir.join("action.yml")
            } else {
                host_action_dir.join("action.yaml")
            };
            let manifest_raw = match std::fs::read_to_string(&manifest_path) {
                Ok(s) => s,
                Err(e) => {
                    return (
                        JobRunStatus::Failed,
                        Some(-1),
                        BTreeMap::new(),
                        Some(format!("failed to read {}: {e}", manifest_path.display())),
                    );
                }
            };
            let manifest: ActionManifest = match ActionManifest::parse_yaml(&manifest_raw) {
                Ok(m) => m,
                Err(e) => {
                    return (
                        JobRunStatus::Failed,
                        Some(-1),
                        BTreeMap::new(),
                        Some(format!("failed to parse action manifest: {e}")),
                    );
                }
            };

            // Merge defaults + step.with into INPUT_<NAME> and `inputs` expression map
            let mut inputs_env = BTreeMap::new();
            let mut inputs_ctx = BTreeMap::new();
            for (k, spec) in &manifest.inputs {
                if let Some(def) = &spec.default {
                    let rendered =
                        interpolate_template(def, expr_ctx).unwrap_or_else(|_| def.clone());
                    let env_key = format!("INPUT_{}", k.replace(' ', "_").to_ascii_uppercase());
                    inputs_env.insert(env_key, rendered.clone());
                    inputs_ctx.insert(k.clone(), rendered);
                }
            }
            for (k, v) in &step.with {
                let rendered = interpolate_template(&value_to_string(v), expr_ctx)
                    .unwrap_or_else(|_| value_to_string(v));
                let env_key = format!("INPUT_{}", k.replace(' ', "_").to_ascii_uppercase());
                inputs_env.insert(env_key, rendered.clone());
                inputs_ctx.insert(k.clone(), rendered);
            }
            for (k, v) in &inputs_env {
                env.insert(k.clone(), v.clone());
            }
            env.insert("GITHUB_ACTION_PATH".to_string(), sandbox_action_dir.clone());

            match manifest.runs.using.as_str() {
                "node12" | "node16" | "node20" | "node24" => {
                    if manifest.runs.using == "node12" {
                        sink.on_line(&format!(
                            "::warning::Action '{uses}' uses deprecated runtime 'node12'; executing with available Node runtime"
                        ));
                    }
                    if let Some(pre) = &manifest.runs.pre {
                        let pre_ok = eval_if_condition(manifest.runs.pre_if.as_deref(), expr_ctx)
                            .unwrap_or(true);
                        if pre_ok {
                            let spec = CommandSpec {
                                program: "node".to_string(),
                                args: vec![format!("{sandbox_action_dir}/{pre}")],
                                working_dir: PathBuf::from(sandbox.sandbox_workspace_dir()),
                                env: env.clone(),
                                timeout: Some(Duration::from_secs(600)),
                            };
                            if let Ok(exit) = sandbox.exec(spec, sink, cancel.clone()).await
                                && exit.code != 0
                            {
                                return (
                                    JobRunStatus::Failed,
                                    Some(exit.code),
                                    BTreeMap::new(),
                                    Some(format!("Action pre step failed (exit {})", exit.code)),
                                );
                            }
                        }
                    }
                    if let Some(post) = &manifest.runs.post {
                        post_stack.push(DeferredPostStep {
                            action_dir_sandbox: sandbox_action_dir.clone(),
                            post_entry: post.clone(),
                            post_if: manifest.runs.post_if.clone(),
                            inputs_env,
                            action_instance_key: action_instance_key.to_string(),
                            step_name: uses.to_string(),
                        });
                    }
                    let Some(main_js) = &manifest.runs.main else {
                        return (JobRunStatus::Succeeded, Some(0), BTreeMap::new(), None);
                    };
                    let spec = CommandSpec {
                        program: "node".to_string(),
                        args: vec![format!("{sandbox_action_dir}/{main_js}")],
                        working_dir: PathBuf::from(sandbox.sandbox_workspace_dir()),
                        env: env.clone(),
                        timeout: Some(Duration::from_secs(1800)),
                    };
                    match sandbox.exec(spec, sink, cancel).await {
                        Ok(exit) if exit.cancelled => (
                            JobRunStatus::Cancelled,
                            Some(exit.code),
                            BTreeMap::new(),
                            None,
                        ),
                        Ok(exit) if exit.code == 0 => {
                            (JobRunStatus::Succeeded, Some(0), BTreeMap::new(), None)
                        }
                        Ok(exit) => (
                            JobRunStatus::Failed,
                            Some(exit.code),
                            BTreeMap::new(),
                            Some(format!("Node action '{uses}' exited with {}", exit.code)),
                        ),
                        Err(e) => (
                            JobRunStatus::Failed,
                            Some(-1),
                            BTreeMap::new(),
                            Some(format!("Node action exec error: {e}")),
                        ),
                    }
                }
                "composite" => {
                    let mut comp_steps_outputs: BTreeMap<String, serde_json::Value> =
                        BTreeMap::new();
                    let mut comp_failed = false;
                    let mut comp_cancelled = false;
                    let mut comp_err: Option<String> = None;
                    let mut last_exit_code: Option<i32> = Some(0);

                    for (sub_idx, sub) in manifest.runs.steps.iter().enumerate() {
                        let mut sub_ctx = expr_ctx.clone();
                        sub_ctx.job_failed = comp_failed;
                        sub_ctx.job_cancelled = comp_cancelled || cancel.is_cancelled();
                        sub_ctx.set_scope("inputs", map_to_json(&inputs_ctx));
                        sub_ctx.set_scope("env", map_to_json(job_env));
                        sub_ctx.set_scope(
                            "steps",
                            serde_json::Value::Object(
                                comp_steps_outputs
                                    .iter()
                                    .map(|(k, v)| (k.clone(), v.clone()))
                                    .collect(),
                            ),
                        );
                        // Preserve existing github scope fields and inject action_path
                        let mut gh_obj = expr_ctx
                            .scopes
                            .get("github")
                            .and_then(|v| v.as_object())
                            .cloned()
                            .unwrap_or_default();
                        gh_obj.insert("action_path".to_string(), json!(sandbox_action_dir));
                        sub_ctx.set_scope("github", serde_json::Value::Object(gh_obj));

                        let should_run = eval_if_condition(sub.if_expr.as_deref(), &sub_ctx)
                            .unwrap_or(!comp_failed);
                        if !should_run {
                            continue;
                        }

                        // Per-sub-step protocol files so outputs, env, path & state stay isolated and bubble cleanly
                        let sub_tag = format!("{action_instance_key}-d{depth}-s{sub_idx}");
                        let host_sub_out = host_scratch.join(format!("{sub_tag}.output"));
                        let host_sub_env = host_scratch.join(format!("{sub_tag}.env"));
                        let host_sub_path = host_scratch.join(format!("{sub_tag}.path"));
                        let host_sub_state = host_scratch.join(format!("{sub_tag}.state"));
                        let host_sub_summary = host_scratch.join(format!("{sub_tag}.summary"));
                        for f in [
                            &host_sub_out,
                            &host_sub_env,
                            &host_sub_path,
                            &host_sub_state,
                            &host_sub_summary,
                        ] {
                            let _ = std::fs::write(f, b"");
                        }

                        let mut sub_env = job_env.clone();
                        for (k, v) in &sub.env {
                            let val =
                                interpolate_template(v, &sub_ctx).unwrap_or_else(|_| v.clone());
                            sub_env.insert(k.clone(), val);
                        }
                        let sub_backend = if sandbox.sandbox_workspace_dir() == "/github/workspace"
                        {
                            BackendKind::Docker
                        } else {
                            BackendKind::Host
                        };
                        apply_extra_paths(
                            &mut sub_env,
                            extra_paths,
                            sandbox.base_path(),
                            sub_backend,
                        );
                        sub_env
                            .insert("GITHUB_ACTION_PATH".to_string(), sandbox_action_dir.clone());
                        sub_env.insert(
                            "GITHUB_OUTPUT".to_string(),
                            format!("{}/{sub_tag}.output", sandbox.sandbox_scratch_dir()),
                        );
                        sub_env.insert(
                            "GITHUB_ENV".to_string(),
                            format!("{}/{sub_tag}.env", sandbox.sandbox_scratch_dir()),
                        );
                        sub_env.insert(
                            "GITHUB_PATH".to_string(),
                            format!("{}/{sub_tag}.path", sandbox.sandbox_scratch_dir()),
                        );
                        sub_env.insert(
                            "GITHUB_STATE".to_string(),
                            format!("{}/{sub_tag}.state", sandbox.sandbox_scratch_dir()),
                        );
                        sub_env.insert(
                            "GITHUB_STEP_SUMMARY".to_string(),
                            format!("{}/{sub_tag}.summary", sandbox.sandbox_scratch_dir()),
                        );

                        sink.legacy_outputs.clear();
                        sink.legacy_states.clear();

                        let mut sub_outputs = BTreeMap::new();
                        let (sub_status, sub_code, sub_err) = if let Some(nested_uses) = &sub.uses {
                            let (nst, ncd, nouts, nerr) = self
                                .run_uses_action(
                                    nested_uses,
                                    sub,
                                    &sub_tag,
                                    sandbox,
                                    git,
                                    host_workspace,
                                    host_scratch,
                                    summary_path,
                                    &sub_ctx,
                                    &mut sub_env,
                                    job_env,
                                    extra_paths,
                                    action_states,
                                    post_stack,
                                    sink,
                                    cancel.clone(),
                                    depth + 1,
                                )
                                .await;
                            sub_outputs.extend(nouts);
                            (nst, ncd, nerr)
                        } else if let Some(cmd_str) = &sub.run {
                            let rendered = interpolate_template(cmd_str, &sub_ctx)
                                .unwrap_or_else(|_| cmd_str.clone());
                            let shell = sub.shell.as_deref().unwrap_or(if cfg!(windows) {
                                "pwsh"
                            } else {
                                "bash"
                            });
                            let script_ext = match shell {
                                "pwsh" | "powershell" => "ps1",
                                "cmd" => "cmd",
                                "python" | "python3" => "py",
                                _ => "sh",
                            };
                            let script_name = format!("{sub_tag}.{script_ext}");
                            let host_script = host_scratch.join(&script_name);
                            let sandbox_script =
                                format!("{}/{script_name}", sandbox.sandbox_scratch_dir());
                            if let Err(e) = std::fs::write(&host_script, rendered.as_bytes()) {
                                (
                                    JobRunStatus::Failed,
                                    Some(-1),
                                    Some(format!("failed to write composite script: {e}")),
                                )
                            } else {
                                let (program, args) = build_shell_command(
                                    shell,
                                    sandbox_script,
                                    cfg!(unix) && sub_backend == BackendKind::Host,
                                );
                                let wd = match &sub.working_directory {
                                    Some(rel) => PathBuf::from(sandbox.sandbox_workspace_dir())
                                        .join(
                                            interpolate_template(rel, &sub_ctx)
                                                .unwrap_or_else(|_| rel.clone()),
                                        ),
                                    None => PathBuf::from(sandbox.sandbox_workspace_dir()),
                                };
                                let spec = CommandSpec {
                                    program,
                                    args,
                                    working_dir: wd,
                                    env: sub_env.clone(),
                                    timeout: Some(Duration::from_secs(
                                        sub.timeout_minutes.unwrap_or(10) * 60,
                                    )),
                                };
                                match sandbox.exec(spec, sink, cancel.clone()).await {
                                    Ok(exit) if exit.cancelled => {
                                        (JobRunStatus::Cancelled, Some(exit.code), None)
                                    }
                                    Ok(exit) if exit.code == 0 => {
                                        (JobRunStatus::Succeeded, Some(0), None)
                                    }
                                    Ok(exit) => (
                                        JobRunStatus::Failed,
                                        Some(exit.code),
                                        Some(format!(
                                            "Composite action '{uses}' sub-step failed (exit {})",
                                            exit.code
                                        )),
                                    ),
                                    Err(e) => (
                                        JobRunStatus::Failed,
                                        Some(-1),
                                        Some(format!("Composite action error: {e}")),
                                    ),
                                }
                            }
                        } else {
                            (JobRunStatus::Succeeded, Some(0), None)
                        };

                        // Harvest sub-step protocol files & bubble env/path/summary to parent job
                        if let Ok(raw) = std::fs::read_to_string(&host_sub_out)
                            && let Ok(parsed) = parse_key_value_file(&raw, false)
                        {
                            sub_outputs.extend(parsed);
                        }
                        sub_outputs.extend(std::mem::take(&mut sink.legacy_outputs));

                        if let Ok(raw) = std::fs::read_to_string(&host_sub_env) {
                            match parse_github_env_filtered(&raw) {
                                Ok((parsed, skipped_blocked)) => {
                                    for blocked in skipped_blocked {
                                        sink.on_line(&format!(
                                            "::warning::Skipped blocked environment variable '{blocked}' in $GITHUB_ENV"
                                        ));
                                    }
                                    for (k, v) in parsed {
                                        env.insert(k.clone(), v.clone());
                                        job_env.insert(k, v);
                                    }
                                }
                                Err(e) => {
                                    sink.on_line(&format!(
                                        "::error::Rejected $GITHUB_ENV update: {e}"
                                    ));
                                }
                            }
                        }

                        if let Ok(raw) = std::fs::read_to_string(&host_sub_path) {
                            let new_paths: Vec<String> = raw
                                .lines()
                                .map(str::trim)
                                .filter(|l| !l.is_empty())
                                .map(ToString::to_string)
                                .collect();
                            for p in new_paths.into_iter().rev() {
                                extra_paths.insert(0, p);
                            }
                        }

                        let mut state_map = BTreeMap::new();
                        if let Ok(raw) = std::fs::read_to_string(&host_sub_state)
                            && let Ok(parsed) = parse_key_value_file(&raw, false)
                        {
                            state_map.extend(parsed);
                        }
                        state_map.extend(std::mem::take(&mut sink.legacy_states));
                        if !state_map.is_empty() {
                            action_states
                                .entry(sub_tag.clone())
                                .or_default()
                                .extend(state_map);
                        }

                        if let Ok(raw) = std::fs::read_to_string(&host_sub_summary)
                            && !raw.trim().is_empty()
                            && let Ok(mut f) = std::fs::OpenOptions::new()
                                .create(true)
                                .append(true)
                                .open(summary_path)
                        {
                            let _ = std::io::Write::write_all(&mut f, raw.as_bytes());
                            let _ = std::io::Write::write_all(&mut f, b"\n");
                        }

                        if let Some(sub_id) = &sub.id {
                            let conclusion =
                                if sub.continue_on_error && sub_status == JobRunStatus::Failed {
                                    "success"
                                } else {
                                    sub_status.to_needs_result()
                                };
                            comp_steps_outputs.insert(
                                sub_id.clone(),
                                json!({
                                    "outcome": sub_status.to_needs_result(),
                                    "conclusion": conclusion,
                                    "outputs": map_to_json(&sub_outputs),
                                }),
                            );
                        }

                        last_exit_code = sub_code;
                        if sub_status == JobRunStatus::Cancelled {
                            comp_cancelled = true;
                            comp_err = sub_err;
                            break;
                        }
                        if sub_status == JobRunStatus::Failed && !sub.continue_on_error {
                            comp_failed = true;
                            comp_err = sub_err;
                            break;
                        }
                    }

                    // Evaluate declared composite `outputs.<k>.value`
                    let mut final_outputs = BTreeMap::new();
                    if !manifest.outputs.is_empty() {
                        let mut out_ctx = expr_ctx.clone();
                        out_ctx.job_failed = comp_failed;
                        out_ctx.job_cancelled = comp_cancelled;
                        out_ctx.set_scope("inputs", map_to_json(&inputs_ctx));
                        out_ctx.set_scope("env", map_to_json(job_env));
                        out_ctx.set_scope(
                            "steps",
                            serde_json::Value::Object(
                                comp_steps_outputs
                                    .iter()
                                    .map(|(k, v)| (k.clone(), v.clone()))
                                    .collect(),
                            ),
                        );
                        for (ok, spec) in &manifest.outputs {
                            if let Some(tmpl) = &spec.value {
                                let val = interpolate_template(tmpl, &out_ctx)
                                    .unwrap_or_else(|_| tmpl.clone());
                                final_outputs.insert(ok.clone(), val);
                            }
                        }
                    }

                    let final_status = if comp_cancelled {
                        JobRunStatus::Cancelled
                    } else if comp_failed {
                        JobRunStatus::Failed
                    } else {
                        JobRunStatus::Succeeded
                    };
                    (final_status, last_exit_code, final_outputs, comp_err)
                }
                other => (
                    JobRunStatus::Failed,
                    Some(-1),
                    BTreeMap::new(),
                    Some(format!("unsupported action runtime '{other}'")),
                ),
            }
        })
    }
}

#[allow(clippy::too_many_arguments)]
fn build_step_expr_ctx(
    job: &JobDispatchMsg,
    host_workspace: &Path,
    job_env: &BTreeMap<String, String>,
    steps_outputs: &BTreeMap<String, serde_json::Value>,
    secrets: &BTreeMap<String, String>,
    service_ports: &BTreeMap<String, BTreeMap<String, String>>,
    job_failed: bool,
    job_cancelled: bool,
) -> ExprContext {
    let mut ctx = ExprContext {
        job_failed,
        job_cancelled,
        workspace_root: Some(host_workspace.to_path_buf()),
        ..Default::default()
    };
    let (ref_short, ref_type) = parse_ref_metadata(&job.ref_name);
    let repo_owner = job.repo.split('/').next().unwrap_or("");
    let event_val =
        build_github_event_value(job.event_name, &job.event_payload_json, &job.inputs_context);
    ctx.set_scope(
        "github",
        json!({
            "repository": job.repo,
            "repository_owner": repo_owner,
            "event_name": job.event_name.as_str(),
            "event": event_val,
            "ref": job.ref_name,
            "ref_name": ref_short,
            "ref_type": ref_type,
            "server_url": "https://github.com",
            "sha": job.checkout_sha,
            "run_id": job.run_id,
            "run_attempt": job.run_attempt,
            "workspace": host_workspace.to_string_lossy(),
            "environment": job.environment_name.as_deref().unwrap_or(""),
        }),
    );
    let fallback_os = normalized_runner_os(job.backend);
    let fallback_arch = normalized_runner_arch();
    ctx.set_scope(
        "runner",
        json!({
            "os": job_env.get("RUNNER_OS").map_or(fallback_os, String::as_str),
            "arch": job_env.get("RUNNER_ARCH").map_or(fallback_arch, String::as_str),
            "temp": job_env.get("RUNNER_TEMP").map_or("", String::as_str),
            "tool_cache": job_env.get("RUNNER_TOOL_CACHE").map_or("", String::as_str),
        }),
    );
    ctx.set_scope("env", map_to_json(job_env));
    ctx.set_scope("vars", map_to_json(&job.project_vars));
    ctx.set_scope("secrets", map_to_json(secrets));
    ctx.set_scope(
        "inputs",
        serde_json::Value::Object(
            job.inputs_context
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
        ),
    );
    let mut svc_map = serde_json::Map::new();
    for (svc_name, ports) in service_ports {
        svc_map.insert(
            svc_name.clone(),
            json!({
                "id": svc_name,
                "ports": map_to_json(ports),
            }),
        );
    }
    ctx.set_scope(
        "job",
        json!({
            "status": if job_cancelled { "cancelled" } else if job_failed { "failure" } else { "success" },
            "services": svc_map,
        }),
    );
    ctx.set_scope(
        "matrix",
        serde_json::Value::Object(
            job.matrix_values
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
        ),
    );
    ctx.set_scope(
        "needs",
        serde_json::Value::Object(
            job.needs_context
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
        ),
    );
    ctx.set_scope(
        "steps",
        serde_json::Value::Object(
            steps_outputs
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
        ),
    );
    ctx
}

fn build_shell_command(
    shell: &str,
    sandbox_script: String,
    enforce_unix_umask: bool,
) -> (String, Vec<String>) {
    match shell {
        "sh" if enforce_unix_umask => (
            "sh".to_string(),
            vec![
                "-c".to_string(),
                "umask 022 && exec sh -e \"$1\"".to_string(),
                "_".to_string(),
                sandbox_script,
            ],
        ),
        "sh" => ("sh".to_string(), vec!["-e".to_string(), sandbox_script]),
        "python" | "python3" => (shell.to_string(), vec![sandbox_script]),
        "pwsh" => (
            "pwsh".to_string(),
            vec![
                "-NoProfile".to_string(),
                "-NonInteractive".to_string(),
                "-File".to_string(),
                sandbox_script,
            ],
        ),
        "powershell" => (
            "powershell".to_string(),
            vec![
                "-NoProfile".to_string(),
                "-ExecutionPolicy".to_string(),
                "Bypass".to_string(),
                "-File".to_string(),
                sandbox_script,
            ],
        ),
        "cmd" => (
            "cmd".to_string(),
            vec![
                "/D".to_string(),
                "/E:ON".to_string(),
                "/V:OFF".to_string(),
                "/S".to_string(),
                "/C".to_string(),
                sandbox_script,
            ],
        ),
        _ if enforce_unix_umask => (
            "bash".to_string(),
            vec![
                "-c".to_string(),
                "umask 022 && exec bash --noprofile --norc -eo pipefail \"$1\"".to_string(),
                "_".to_string(),
                sandbox_script,
            ],
        ),
        _ => (
            "bash".to_string(),
            vec![
                "--noprofile".to_string(),
                "--norc".to_string(),
                "-eo".to_string(),
                "pipefail".to_string(),
                sandbox_script,
            ],
        ),
    }
}

pub(crate) fn parse_ref_metadata(ref_name: &str) -> (&str, &'static str) {
    if let Some(tag) = ref_name.strip_prefix("refs/tags/") {
        (tag, "tag")
    } else if let Some(branch) = ref_name.strip_prefix("refs/heads/") {
        (branch, "branch")
    } else {
        (ref_name, "branch")
    }
}

fn normalized_runner_os(backend: BackendKind) -> &'static str {
    if backend == BackendKind::Docker {
        "Linux"
    } else if cfg!(windows) {
        "Windows"
    } else if cfg!(target_os = "macos") {
        "macOS"
    } else {
        "Linux"
    }
}

fn normalized_runner_arch() -> &'static str {
    match std::env::consts::ARCH {
        "x86_64" => "X64",
        "aarch64" => "ARM64",
        "x86" => "X86",
        "arm" => "ARM",
        other => other,
    }
}

fn apply_extra_paths(
    env: &mut BTreeMap<String, String>,
    extra_paths: &[String],
    base_path: &str,
    backend: BackendKind,
) {
    if extra_paths.is_empty() {
        return;
    }
    let path_sep = if cfg!(windows) && backend == BackendKind::Host {
        ";"
    } else {
        ":"
    };
    let mut joined = extra_paths.to_vec();
    if let Some(cur) = env.get("PATH").filter(|s| !s.is_empty()) {
        joined.push(cur.clone());
    } else if !base_path.is_empty() {
        joined.push(base_path.to_string());
    }
    env.insert("PATH".to_string(), joined.join(path_sep));
}

fn extract_stub_host(stub_url: &str) -> Option<String> {
    let (_, rest) = stub_url.split_once("://")?;
    let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let authority = &rest[..authority_end];
    let hostport = authority.rsplit_once('@').map_or(authority, |(_, hp)| hp);
    if hostport.starts_with('[') {
        let close = hostport.find(']')?;
        return Some(hostport[1..close].to_string());
    }
    let host = hostport.split(':').next()?.trim();
    (!host.is_empty()).then(|| host.to_string())
}

/// Redirect mutable cache/tool homes for Host backend runs into `<data_dir>/tool_cache/`
/// so actions such as `Swatinem/rust-cache` cannot delete host `$HOME/.cargo/bin/rustup`,
/// while keeping `RUSTUP_HOME` pointing at the installed host toolchains.
fn apply_host_tool_home_isolation(data_dir: &Path, job_env: &mut BTreeMap<String, String>) {
    let base = data_dir.join("tool_cache");
    for (key, subdir) in [
        ("CARGO_HOME", "cargo_home"),
        ("NPM_CONFIG_CACHE", "npm_cache"),
        ("PIP_CACHE_DIR", "pip_cache"),
        ("GOCACHE", "go_cache"),
    ] {
        if !job_env.contains_key(key) {
            let dir = base.join(subdir);
            if let Err(e) = std::fs::create_dir_all(&dir) {
                tracing::warn!(key, path = %dir.display(), error = %e, "failed to create isolated tool cache dir");
            }
            job_env.insert(key.to_string(), dir.to_string_lossy().to_string());
        }
    }
    if !job_env.contains_key("RUSTUP_HOME") {
        if let Ok(val) = std::env::var("RUSTUP_HOME")
            && !val.trim().is_empty()
        {
            job_env.insert("RUSTUP_HOME".to_string(), val);
        } else if let Ok(home) = std::env::var("HOME").or_else(|_| std::env::var("USERPROFILE")) {
            let candidate = PathBuf::from(home).join(".rustup");
            if candidate.exists() {
                job_env.insert(
                    "RUSTUP_HOME".to_string(),
                    candidate.to_string_lossy().to_string(),
                );
            }
        }
    }
}

fn ensure_stub_host_in_no_proxy(
    env: &mut BTreeMap<String, String>,
    stub_url: &str,
    inherit_host_no_proxy: bool,
) {
    let Some(stub_host) = extract_stub_host(stub_url) else {
        return;
    };
    let existing = env
        .get("NO_PROXY")
        .or_else(|| env.get("no_proxy"))
        .cloned()
        .or_else(|| {
            if inherit_host_no_proxy {
                std::env::var("NO_PROXY")
                    .or_else(|_| std::env::var("no_proxy"))
                    .ok()
            } else {
                None
            }
        });
    let has_proxy = [
        "HTTP_PROXY",
        "http_proxy",
        "HTTPS_PROXY",
        "https_proxy",
        "ALL_PROXY",
        "all_proxy",
    ]
    .iter()
    .any(|k| env.get(*k).is_some_and(|v| !v.trim().is_empty()));

    if stub_host.eq_ignore_ascii_case("127.0.0.1")
        && !has_proxy
        && existing.as_deref().is_none_or(|s| s.trim().is_empty())
    {
        return;
    }

    let mut entries: Vec<String> = Vec::new();
    let mut push_unique = |raw: &str| {
        let trimmed = raw.trim();
        if !trimmed.is_empty() && !entries.iter().any(|e| e.eq_ignore_ascii_case(trimmed)) {
            entries.push(trimmed.to_string());
        }
    };
    if let Some(raw) = existing.as_deref() {
        for part in raw.split(',') {
            push_unique(part);
        }
    }
    push_unique("127.0.0.1");
    push_unique("localhost");
    push_unique(&stub_host);

    let merged = entries.join(",");
    env.insert("NO_PROXY".to_string(), merged.clone());
    env.insert("no_proxy".to_string(), merged);
}

/// Redact registered secrets (static, managed, PAT, runtime token, and dynamic `::add-mask::`)
/// inside `$GITHUB_STEP_SUMMARY` (`*.summary.md`) atomically while preserving line endings.
fn sanitize_summary_file(summary_path: &Path, masker: &SecretMasker) {
    if !summary_path.is_file() {
        return;
    }
    let Ok(raw) = std::fs::read_to_string(summary_path) else {
        return;
    };
    let mut masked = String::with_capacity(raw.len());
    for segment in raw.split_inclusive('\n') {
        if let Some(line) = segment.strip_suffix('\n') {
            if let Some(cr_line) = line.strip_suffix('\r') {
                masked.push_str(&masker.mask_line(cr_line));
                masked.push_str("\r\n");
            } else {
                masked.push_str(&masker.mask_line(line));
                masked.push('\n');
            }
        } else {
            masked.push_str(&masker.mask_line(segment));
        }
    }
    if masked != raw {
        let tmp = summary_path.with_extension("md.tmp");
        if std::fs::write(&tmp, masked.as_bytes()).is_ok() {
            if std::fs::rename(&tmp, summary_path).is_err() {
                let _ = std::fs::write(summary_path, masked.as_bytes());
                let _ = std::fs::remove_file(&tmp);
            }
        } else {
            let _ = std::fs::write(summary_path, masked.as_bytes());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;

    #[test]
    fn apply_extra_paths_preserves_sandbox_base_path() {
        let mut env = BTreeMap::new();
        let extra = vec!["/opt/hostedtoolcache/Python/3.12.16/x64/bin".to_string()];
        apply_extra_paths(
            &mut env,
            &extra,
            "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
            BackendKind::Docker,
        );
        assert_eq!(
            env.get("PATH").map(String::as_str),
            Some(
                "/opt/hostedtoolcache/Python/3.12.16/x64/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
            )
        );

        let mut env_with_explicit =
            BTreeMap::from([("PATH".to_string(), "/custom/base:/usr/bin".to_string())]);
        apply_extra_paths(
            &mut env_with_explicit,
            &extra,
            "/should/not/be/used",
            BackendKind::Docker,
        );
        assert_eq!(
            env_with_explicit.get("PATH").map(String::as_str),
            Some("/opt/hostedtoolcache/Python/3.12.16/x64/bin:/custom/base:/usr/bin")
        );
    }

    #[test]
    fn ref_metadata_and_runner_labels_normalize_correctly() {
        assert_eq!(
            parse_ref_metadata("refs/heads/master"),
            ("master", "branch")
        );
        assert_eq!(
            parse_ref_metadata("refs/heads/release/v1.0"),
            ("release/v1.0", "branch")
        );
        assert_eq!(
            parse_ref_metadata("refs/tags/v0.1.0-rc.3"),
            ("v0.1.0-rc.3", "tag")
        );
        assert_eq!(
            parse_ref_metadata("refs/pull/42/merge"),
            ("refs/pull/42/merge", "branch")
        );
        assert_eq!(normalized_runner_os(BackendKind::Docker), "Linux");
        assert!(matches!(
            normalized_runner_os(BackendKind::Host),
            "Linux" | "Windows" | "macOS"
        ));
        assert!(!normalized_runner_arch().is_empty());
    }

    #[test]
    fn build_shell_command_applies_unix_umask_only_when_requested() {
        let (sh_prog, sh_args) = build_shell_command("sh", "/tmp/step.sh".to_string(), true);
        assert_eq!(sh_prog, "sh");
        assert_eq!(
            sh_args,
            vec!["-c", "umask 022 && exec sh -e \"$1\"", "_", "/tmp/step.sh"]
        );

        let (sh_plain_prog, sh_plain_args) =
            build_shell_command("sh", "/tmp/step.sh".to_string(), false);
        assert_eq!(sh_plain_prog, "sh");
        assert_eq!(sh_plain_args, vec!["-e", "/tmp/step.sh"]);

        let (bash_prog, bash_args) = build_shell_command("bash", "/tmp/step.sh".to_string(), true);
        assert_eq!(bash_prog, "bash");
        assert_eq!(
            bash_args,
            vec![
                "-c",
                "umask 022 && exec bash --noprofile --norc -eo pipefail \"$1\"",
                "_",
                "/tmp/step.sh",
            ]
        );

        let (bash_plain_prog, bash_plain_args) =
            build_shell_command("bash", "/tmp/step.sh".to_string(), false);
        assert_eq!(bash_plain_prog, "bash");
        assert_eq!(
            bash_plain_args,
            vec!["--noprofile", "--norc", "-eo", "pipefail", "/tmp/step.sh"]
        );
    }

    #[test]
    fn build_step_expr_ctx_populates_event_inputs_and_preserves_normalized_runner() {
        let mut job = JobDispatchMsg {
            repo: "muidea/magicDataHub".to_string(),
            event_name: actflow_proto::EventName::WorkflowDispatch,
            ref_name: "refs/heads/main".to_string(),
            backend: BackendKind::Docker,
            event_payload_json: "{}".to_string(),
            ..Default::default()
        };
        job.inputs_context
            .insert("plugins".to_string(), json!("sqlserver,oracle"));
        job.inputs_context.insert("push".to_string(), json!(false));

        let ctx = build_step_expr_ctx(
            &job,
            Path::new("/tmp/ws"),
            &BTreeMap::new(),
            &BTreeMap::new(),
            &BTreeMap::new(),
            &BTreeMap::new(),
            false,
            false,
        );
        assert_eq!(
            interpolate_template("${{ inputs.plugins }}", &ctx).unwrap(),
            "sqlserver,oracle"
        );
        assert_eq!(
            interpolate_template("${{ github.event.inputs.plugins }}", &ctx).unwrap(),
            "sqlserver,oracle"
        );
        assert_eq!(
            interpolate_template("${{ github.event.inputs.push }}", &ctx).unwrap(),
            "false"
        );
        assert_eq!(
            interpolate_template("${{ runner.os }}", &ctx).unwrap(),
            "Linux"
        );
        let arch = interpolate_template("${{ runner.arch }}", &ctx).unwrap();
        assert_eq!(arch, normalized_runner_arch());
        #[cfg(target_arch = "x86_64")]
        assert_eq!(arch, "X64");
        #[cfg(target_arch = "aarch64")]
        assert_eq!(arch, "ARM64");
    }

    #[test]
    fn ensure_stub_host_in_no_proxy_merges_without_duplicates() {
        let mut plain = BTreeMap::new();
        ensure_stub_host_in_no_proxy(&mut plain, "http://127.0.0.1:45123/", false);
        assert!(!plain.contains_key("NO_PROXY"));

        let mut env = BTreeMap::new();
        env.insert("HTTP_PROXY".to_string(), "http://proxy:8080".to_string());
        env.insert(
            "NO_PROXY".to_string(),
            "LOCALHOST,.corp.internal".to_string(),
        );
        ensure_stub_host_in_no_proxy(&mut env, "http://172.17.0.1:45123/", false);
        assert_eq!(
            env.get("NO_PROXY").map(String::as_str),
            Some("LOCALHOST,.corp.internal,127.0.0.1,172.17.0.1")
        );
        assert_eq!(env.get("no_proxy"), env.get("NO_PROXY"));

        let mut ipv6 = BTreeMap::new();
        ensure_stub_host_in_no_proxy(&mut ipv6, "http://[::1]:45123/", false);
        assert_eq!(
            ipv6.get("NO_PROXY").map(String::as_str),
            Some("127.0.0.1,localhost,::1")
        );
    }

    #[test]
    fn host_tool_home_isolation_sets_defaults_and_respects_overrides() {
        let tmp = std::env::temp_dir().join(format!("actflow-tool-iso-{}", Uuid::new_v4()));
        let mut env = BTreeMap::new();
        env.insert("CARGO_HOME".to_string(), "/custom/cargo".to_string());
        apply_host_tool_home_isolation(&tmp, &mut env);

        assert_eq!(
            env.get("CARGO_HOME").map(String::as_str),
            Some("/custom/cargo")
        );
        assert_eq!(
            env.get("NPM_CONFIG_CACHE").map(String::as_str),
            Some(tmp.join("tool_cache/npm_cache").to_string_lossy().as_ref())
        );
        assert_eq!(
            env.get("PIP_CACHE_DIR").map(String::as_str),
            Some(tmp.join("tool_cache/pip_cache").to_string_lossy().as_ref())
        );
        assert_eq!(
            env.get("GOCACHE").map(String::as_str),
            Some(tmp.join("tool_cache/go_cache").to_string_lossy().as_ref())
        );
        assert!(tmp.join("tool_cache/npm_cache").is_dir());
        assert!(!tmp.join("tool_cache/cargo_home").exists());

        let mut env_default = BTreeMap::new();
        apply_host_tool_home_isolation(&tmp, &mut env_default);
        assert_eq!(
            env_default.get("CARGO_HOME").map(String::as_str),
            Some(tmp.join("tool_cache/cargo_home").to_string_lossy().as_ref())
        );
        assert!(tmp.join("tool_cache/cargo_home").is_dir());
        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn sanitize_summary_file_masks_static_and_dynamic_secrets() {
        let tmp = std::env::temp_dir().join(format!("actflow-sum-mask-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&tmp).unwrap();
        let summary_path = tmp.join("job.summary.md");
        std::fs::write(
            &summary_path,
            "user=muidea\r\ntoken=ghp_dynamic_123456\nno newline muidea",
        )
        .unwrap();
        let mut masker = SecretMasker::new();
        masker.register_secret("muidea");
        masker.register_secret("ghp_dynamic_123456");
        sanitize_summary_file(&summary_path, &masker);
        let out = std::fs::read_to_string(&summary_path).unwrap();
        assert_eq!(out, "user=***\r\ntoken=***\nno newline ***");
        let _ = std::fs::remove_dir_all(&tmp);
    }
}
