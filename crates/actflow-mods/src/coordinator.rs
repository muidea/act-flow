use std::collections::{BTreeMap, HashSet};
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use actflow_proto::{
    BackendKind, CancelRunMsg, ExecuteOnceAck, ExecuteOnceRequest, JobCompletedMsg, JobDispatchMsg,
    JobRunRecord, JobRunStatus, LabelRoute, ManagedProjectRecord, RecoveryPolicy, RunOutcome,
    StatusReportMsg, TakeoverConfig, TriggerDetectedMsg, TriggerSource, WorkflowEnqueueMsg,
    WorkflowRunRecord, WorkflowRunStatus, component_id, topic,
};
use actflow_workflow::{
    ExprContext, WorkflowIr, eval_if_condition, expand_matrix, interpolate_template,
    matches_event_filter, reduce_matrix_result, topological_job_order,
};
use dashmap::DashMap;
use modorch::prelude::*;
use modorch::{
    Destination, ExecutionPolicy, FrameworkError, FrameworkResult, HandlerFactory, HandlerReply,
    MessageOptions, PublishPolicy, SubscriptionSpec,
};
use serde_json::json;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::git::{self, GitPoolService};
use crate::sandbox::{self, SandboxService};
use crate::store::{self, StateStoreService, now_ms};

/// Shared state across dynamically created/evicted `SerialHandler` lanes (`MSG-LANE-001`).
pub struct SharedCoordinatorState {
    pub run_cancels: DashMap<String, CancellationToken>,
    pub job_cancels: DashMap<String, CancellationToken>,
    pub outcome_waiters: DashMap<String, watch::Sender<Option<RunOutcome>>>,
    pub workflow_yaml_cache: DashMap<String, String>,
    pub local_source_cache: DashMap<String, std::path::PathBuf>,
    pub pending_requeue: Mutex<Vec<WorkflowRunRecord>>,
}

impl Default for SharedCoordinatorState {
    fn default() -> Self {
        Self {
            run_cancels: DashMap::new(),
            job_cancels: DashMap::new(),
            outcome_waiters: DashMap::new(),
            workflow_yaml_cache: DashMap::new(),
            local_source_cache: DashMap::new(),
            pending_requeue: Mutex::new(Vec::new()),
        }
    }
}

impl SharedCoordinatorState {
    pub fn cancel_run(&self, run_id: &str) {
        if let Some(tok) = self.run_cancels.get(run_id) {
            tok.cancel();
        }
    }

    pub fn token_for_run(&self, run_id: &str) -> CancellationToken {
        self.run_cancels
            .entry(run_id.to_string())
            .or_default()
            .clone()
    }
}

pub struct CoordinatorFactory {
    config: Arc<TakeoverConfig>,
    shared: Arc<SharedCoordinatorState>,
}

impl CoordinatorFactory {
    pub fn new(config: Arc<TakeoverConfig>, shared: Arc<SharedCoordinatorState>) -> Self {
        Self { config, shared }
    }
}

impl ModuleFactory for CoordinatorFactory {
    fn descriptor(&self) -> ComponentDescriptor {
        coordinator_descriptor()
    }

    fn create(&self, _config: &modorch::ComponentConfig) -> FrameworkResult<Box<dyn Module>> {
        Ok(Box::new(CoordinatorModule {
            config: self.config.clone(),
            shared: self.shared.clone(),
            store: None,
            git: None,
            sandbox: None,
        }))
    }
}

fn coordinator_descriptor() -> ComponentDescriptor {
    let mut desc = ComponentDescriptor::new(ComponentRef::module(component_id::COORDINATOR));
    desc.requires = vec![
        ComponentRef::initiator(component_id::STORE),
        ComponentRef::initiator(component_id::GIT),
        ComponentRef::initiator(component_id::SANDBOX),
    ];
    desc.execution = ExecutionPolicy::Dynamic {
        max_lanes: NonZeroUsize::new(64).expect("nonzero"),
        idle_timeout: Duration::from_secs(60),
    };
    desc
}

pub struct CoordinatorModule {
    config: Arc<TakeoverConfig>,
    shared: Arc<SharedCoordinatorState>,
    store: Option<ServiceHandle<StateStoreService>>,
    git: Option<ServiceHandle<GitPoolService>>,
    sandbox: Option<ServiceHandle<SandboxService>>,
}

#[async_trait]
impl Lifecycle for CoordinatorModule {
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
        Ok(())
    }

    /// Stage 1 of crash reconciliation (during `Admission::Startup`):
    /// scan SQLite for dangling runs, clean orphan containers & worktrees via `ServiceLease`,
    /// and mark failed or record pending requeue items (NO EventHub sends here!).
    async fn start(&mut self, _ctx: &RuntimeContext) -> FrameworkResult<()> {
        let store_lease = self
            .store
            .as_ref()
            .ok_or_else(|| FrameworkError::ServiceUnavailable(store::SERVICE_NAME.to_string()))?
            .acquire()?;
        let git_lease = self
            .git
            .as_ref()
            .ok_or_else(|| FrameworkError::ServiceUnavailable(git::SERVICE_NAME.to_string()))?
            .acquire()?;
        let sbx_lease = self
            .sandbox
            .as_ref()
            .ok_or_else(|| FrameworkError::ServiceUnavailable(sandbox::SERVICE_NAME.to_string()))?
            .acquire()?;

        let dangling = store_lease.list_dangling_runs().map_err(|e| {
            FrameworkError::InvalidConfig(format!("failed to scan dangling runs: {e}"))
        })?;

        for run in dangling {
            tracing::warn!(run_id = %run.run_id, repo = %run.repo, "reconciling dangling run after restart");
            let _ = sbx_lease.cleanup_orphan_containers(&run.run_id).await;
            let _ = git_lease.cleanup_run_dirs(&run.run_id);

            match self.config.global.recovery_policy {
                RecoveryPolicy::MarkFailed => {
                    if let Ok(jobs) = store_lease.list_job_runs_for_run(&run.run_id) {
                        for j in jobs {
                            if !j.status.is_terminal() {
                                let _ = store_lease.update_job_run_status(
                                    &j.job_run_id,
                                    JobRunStatus::Failed,
                                    None,
                                    Some("interrupted by daemon restart"),
                                );
                            }
                        }
                    }
                    let _ = store_lease
                        .update_workflow_run_status(&run.run_id, WorkflowRunStatus::Failed);
                }
                RecoveryPolicy::Requeue => {
                    self.shared.pending_requeue.lock().unwrap().push(run);
                }
            }
        }
        Ok(())
    }

    async fn begin_shutdown(&mut self, _ctx: &ShutdownContext) -> FrameworkResult<()> {
        for entry in self.shared.run_cancels.iter() {
            entry.value().cancel();
        }
        Ok(())
    }
}

#[async_trait]
impl Module for CoordinatorModule {
    fn descriptor(&self) -> ComponentDescriptor {
        coordinator_descriptor()
    }

    fn handlers(&mut self) -> FrameworkResult<Option<HandlerRegistration>> {
        let store = self
            .store
            .clone()
            .ok_or_else(|| FrameworkError::ServiceUnavailable(store::SERVICE_NAME.to_string()))?;
        let git = self
            .git
            .clone()
            .ok_or_else(|| FrameworkError::ServiceUnavailable(git::SERVICE_NAME.to_string()))?;
        let config = self.config.clone();
        let shared = self.shared.clone();
        let target = ComponentRef::module(component_id::COORDINATOR);

        let factory: Box<dyn HandlerFactory> = Box::new(move |_lane_id: usize| {
            Ok(Box::new(CoordinatorLaneHandler {
                config: config.clone(),
                shared: shared.clone(),
                store: store.clone(),
                git: git.clone(),
            }) as Box<dyn SerialHandler>)
        });

        Ok(Some(HandlerRegistration::Dynamic {
            max_lanes: NonZeroUsize::new(64).expect("nonzero"),
            idle_timeout: Duration::from_secs(60),
            factory,
            subscriptions: vec![
                SubscriptionSpec::new(101, target.clone(), topic::TRIGGER_DETECTED),
                SubscriptionSpec::new(102, target.clone(), topic::WORKFLOW_ENQUEUE),
                SubscriptionSpec::new(103, target.clone(), topic::RUN_EXECUTE_ONCE),
                SubscriptionSpec::new(104, target.clone(), topic::RUN_CANCEL),
                SubscriptionSpec::new(105, target, topic::JOB_COMPLETED),
            ],
        }))
    }

    /// Stage 2 of crash reconciliation (after `tracker.open()`):
    /// dispatch `recovery_policy = "requeue"` runs via `external()`.
    async fn activate_ingress(&mut self, ctx: &RuntimeContext) -> FrameworkResult<()> {
        let to_requeue: Vec<WorkflowRunRecord> = {
            let mut guard = self.shared.pending_requeue.lock().unwrap();
            std::mem::take(&mut *guard)
        };
        for run in to_requeue {
            let req = ExecuteOnceRequest {
                repo: run.repo.clone(),
                trigger_source: run.trigger_source,
                event_name: run.event_name,
                ref_name: run.ref_name.clone(),
                head_sha: run.head_sha.clone(),
                checkout_sha: run.checkout_sha.clone(),
                workflow_file: Some(run.workflow_path.clone()),
                report_status: run.report_status,
                event_payload_json: run.event_payload_json.clone(),
                default_branch: "refs/heads/main".to_string(),
                ..Default::default()
            };
            let opts = MessageOptions {
                lane_key: Some(format!("manual:{}:requeue", run.repo)),
                ..Default::default()
            };
            let _ = ctx.event_hub.external().request::<_, ExecuteOnceAck>(
                topic::RUN_EXECUTE_ONCE,
                Destination::Component(ComponentRef::module(component_id::COORDINATOR)),
                req,
                opts,
            );
        }
        Ok(())
    }
}

struct CoordinatorLaneHandler {
    config: Arc<TakeoverConfig>,
    shared: Arc<SharedCoordinatorState>,
    store: ServiceHandle<StateStoreService>,
    git: ServiceHandle<GitPoolService>,
}

#[async_trait]
impl SerialHandler for CoordinatorLaneHandler {
    async fn handle(
        &mut self,
        ctx: &HandlerContext,
        message: MessageEnvelope,
    ) -> FrameworkResult<HandlerReply> {
        match message.topic.as_str() {
            topic::TRIGGER_DETECTED => {
                let msg = message.payload::<TriggerDetectedMsg>()?;
                self.handle_trigger_detected(ctx, &msg)?;
                Ok(Arc::new(()))
            }
            topic::WORKFLOW_ENQUEUE => {
                let msg = message.payload::<WorkflowEnqueueMsg>()?;
                self.handle_workflow_enqueue(ctx, &msg)?;
                Ok(Arc::new(()))
            }
            topic::RUN_EXECUTE_ONCE => {
                let req = message.payload::<ExecuteOnceRequest>()?;
                let ack = self.handle_execute_once(ctx, &req)?;
                Ok(Arc::new(ack))
            }
            topic::RUN_CANCEL => {
                let msg = message.payload::<CancelRunMsg>()?;
                self.handle_cancel_run(ctx, &msg)?;
                Ok(Arc::new(()))
            }
            topic::JOB_COMPLETED => {
                let msg = message.payload::<JobCompletedMsg>()?;
                self.handle_job_completed(ctx, &msg)?;
                Ok(Arc::new(()))
            }
            other => Err(FrameworkError::Unroutable(other.to_string())),
        }
    }
}

impl CoordinatorLaneHandler {
    fn handle_trigger_detected(
        &self,
        ctx: &HandlerContext,
        msg: &TriggerDetectedMsg,
    ) -> FrameworkResult<()> {
        let store = self.store.acquire()?;
        let git = self.git.acquire()?;

        let project = store
            .get_project(&msg.repo)
            .ok()
            .flatten()
            .unwrap_or_else(|| ManagedProjectRecord {
                repo: msg.repo.clone(),
                enabled: true,
                ..Default::default()
            });

        let workflows = git
            .read_bare_workflows(&msg.repo, &msg.checkout_sha, &project.workflows)
            .unwrap_or_default();

        for (wf_path, yaml) in workflows {
            let Ok(ir) = WorkflowIr::parse_yaml(&yaml) else {
                tracing::warn!(repo = %msg.repo, workflow = %wf_path, "skipping invalid workflow YAML");
                continue;
            };
            let Some(filter) = ir.on.get(msg.event_name.as_str()) else {
                continue;
            };
            let pr_action = serde_json::from_str::<serde_json::Value>(&msg.event_payload_json)
                .ok()
                .and_then(|v| {
                    v.get("action")
                        .and_then(|a| a.as_str())
                        .map(ToString::to_string)
                });
            let changed = if msg.changed_paths.is_empty() {
                None
            } else {
                Some(msg.changed_paths.as_slice())
            };
            if !matches_event_filter(filter, &msg.ref_name, pr_action.as_deref(), changed)
                .unwrap_or(false)
            {
                continue;
            }

            let wf_name = ir.display_name(&wf_path).to_string();
            let (group, cancel_in_progress) = eval_concurrency_group(
                &ir,
                &msg.repo,
                &wf_name,
                &msg.ref_name,
                project.cancel_in_progress,
                &project.vars,
            );
            let run_id = Uuid::now_v7().to_string();
            let enqueue = WorkflowEnqueueMsg {
                run_id,
                repo: msg.repo.clone(),
                workflow_path: wf_path,
                workflow_name: wf_name,
                trigger_source: TriggerSource::Poller,
                event_name: msg.event_name,
                ref_name: msg.ref_name.clone(),
                head_sha: msg.head_sha.clone(),
                checkout_sha: msg.checkout_sha.clone(),
                concurrency_group: group.clone(),
                cancel_in_progress,
                event_payload_json: msg.event_payload_json.clone(),
                report_status: msg.report_status,
                local_workspace_source: None,
                backend_override: None,
                job_filter: None,
                matrix_filter: BTreeMap::new(),
                workflow_yaml: yaml,
                default_branch: msg.default_branch.clone(),
                is_fork_pr: msg.is_fork_pr,
            };
            let opts = MessageOptions {
                lane_key: Some(format!("{}:{group}", msg.repo)),
                ..Default::default()
            };
            let _ = ctx.event_hub.command(
                topic::WORKFLOW_ENQUEUE,
                Destination::Component(ComponentRef::module(component_id::COORDINATOR)),
                enqueue,
                opts,
            );
        }
        Ok(())
    }

    fn handle_execute_once(
        &self,
        ctx: &HandlerContext,
        req: &ExecuteOnceRequest,
    ) -> FrameworkResult<ExecuteOnceAck> {
        let store = self.store.acquire()?;
        let git = self.git.acquire()?;

        let workflows = if let Some(local_dir) = &req.local_repo_dir {
            git.read_local_workflows(local_dir, req.workflow_file.as_deref())
                .map_err(|e| {
                    FrameworkError::InvalidConfig(format!("failed to read local workflows: {e}"))
                })?
        } else {
            let whitelist = req
                .workflow_file
                .clone()
                .map(|w| vec![w])
                .unwrap_or_default();
            git.read_bare_workflows(&req.repo, &req.checkout_sha, &whitelist)
                .map_err(|e| {
                    FrameworkError::InvalidConfig(format!("failed to read bare workflows: {e}"))
                })?
        };

        let Some((wf_path, yaml)) = workflows.into_iter().next() else {
            return Err(FrameworkError::InvalidConfig(
                "no matching .github/workflows/*.yml file found".to_string(),
            ));
        };

        let ir = WorkflowIr::parse_yaml(&yaml)
            .map_err(|e| FrameworkError::InvalidConfig(format!("invalid workflow YAML: {e}")))?;
        let wf_name = ir.display_name(&wf_path).to_string();
        let attempt = store
            .next_run_attempt(&req.repo, &wf_path, req.event_name, &req.head_sha)
            .map_err(|e| FrameworkError::InvalidConfig(format!("store error: {e}")))?;
        let run_id = Uuid::now_v7().to_string();
        let (tx, rx) = watch::channel(None);
        self.shared.outcome_waiters.insert(run_id.clone(), tx);

        let group = format!("manual:{}:{wf_path}", req.repo);
        let enqueue = WorkflowEnqueueMsg {
            run_id: run_id.clone(),
            repo: req.repo.clone(),
            workflow_path: wf_path,
            workflow_name: wf_name,
            trigger_source: req.trigger_source,
            event_name: req.event_name,
            ref_name: req.ref_name.clone(),
            head_sha: req.head_sha.clone(),
            checkout_sha: req.checkout_sha.clone(),
            concurrency_group: group.clone(),
            cancel_in_progress: false,
            event_payload_json: req.event_payload_json.clone(),
            report_status: req.report_status,
            local_workspace_source: req.local_repo_dir.clone(),
            backend_override: req.backend_override,
            job_filter: req.job_filter.clone(),
            matrix_filter: req.matrix_filter.clone(),
            workflow_yaml: yaml,
            default_branch: if req.default_branch.is_empty() {
                "refs/heads/main".to_string()
            } else {
                req.default_branch.clone()
            },
            is_fork_pr: false,
        };

        let opts = MessageOptions {
            lane_key: Some(format!("{}:{group}", req.repo)),
            ..Default::default()
        };
        ctx.event_hub.command(
            topic::WORKFLOW_ENQUEUE,
            Destination::Component(ComponentRef::module(component_id::COORDINATOR)),
            enqueue,
            opts,
        )?;

        Ok(ExecuteOnceAck {
            run_id,
            run_attempt: attempt,
            outcome_rx: rx,
        })
    }

    fn handle_workflow_enqueue(
        &self,
        ctx: &HandlerContext,
        msg: &WorkflowEnqueueMsg,
    ) -> FrameworkResult<()> {
        let store = self.store.acquire()?;
        let ir = match WorkflowIr::parse_yaml(&msg.workflow_yaml) {
            Ok(ir) => ir,
            Err(e) => {
                tracing::error!(run_id = %msg.run_id, error = %e, "failed to parse workflow YAML");
                self.notify_outcome(&msg.run_id, WorkflowRunStatus::Failed, 1, e.to_string());
                return Ok(());
            }
        };

        let topo = match topological_job_order(&ir) {
            Ok(order) => order,
            Err(e) => {
                tracing::error!(run_id = %msg.run_id, error = %e, "invalid workflow DAG");
                self.notify_outcome(&msg.run_id, WorkflowRunStatus::Failed, 1, e.to_string());
                return Ok(());
            }
        };

        // Preempt active runs in the same concurrency group if enabled
        if msg.cancel_in_progress
            && let Ok(active_ids) =
                store.find_active_runs_in_group(&msg.concurrency_group, &msg.run_id)
        {
            for old_id in active_ids {
                self.shared.cancel_run(&old_id);
                let _ = store.update_workflow_run_status(&old_id, WorkflowRunStatus::Cancelled);
            }
        }

        let attempt = store
            .next_run_attempt(&msg.repo, &msg.workflow_path, msg.event_name, &msg.head_sha)
            .unwrap_or(1);

        let run_rec = WorkflowRunRecord {
            run_id: msg.run_id.clone(),
            repo: msg.repo.clone(),
            workflow_path: msg.workflow_path.clone(),
            workflow_name: msg.workflow_name.clone(),
            trigger_source: msg.trigger_source,
            event_name: msg.event_name,
            ref_name: msg.ref_name.clone(),
            head_sha: msg.head_sha.clone(),
            checkout_sha: msg.checkout_sha.clone(),
            run_attempt: attempt,
            concurrency_group: msg.concurrency_group.clone(),
            cancel_in_progress: msg.cancel_in_progress,
            event_payload_json: msg.event_payload_json.clone(),
            status: WorkflowRunStatus::Queued,
            report_status: msg.report_status,
            created_at_ms: now_ms(),
            started_at_ms: None,
            finished_at_ms: None,
        };
        if let Err(e) = store.insert_workflow_run(&run_rec) {
            tracing::error!(run_id = %msg.run_id, error = %e, "failed to insert workflow_run");
            self.notify_outcome(&msg.run_id, WorkflowRunStatus::Failed, 1, e.to_string());
            return Ok(());
        }

        self.shared
            .workflow_yaml_cache
            .insert(msg.run_id.clone(), msg.workflow_yaml.clone());
        if let Some(src) = &msg.local_workspace_source {
            self.shared
                .local_source_cache
                .insert(msg.run_id.clone(), src.clone());
        }
        let _ = self.shared.token_for_run(&msg.run_id);

        // Expand Matrix & persist all JobRun instances
        let mut created_jobs = Vec::new();
        for logical_id in &topo {
            if let Some(filter_job) = &msg.job_filter
                && filter_job != logical_id
            {
                continue;
            }
            let job_spec = &ir.jobs[logical_id];
            let combos = expand_matrix(job_spec.strategy.as_ref());
            let fail_fast = job_spec.strategy.as_ref().is_none_or(|s| s.fail_fast);
            let max_parallel = job_spec.strategy.as_ref().and_then(|s| s.max_parallel);

            for matrix_row in combos {
                if !msg.matrix_filter.is_empty()
                    && !msg.matrix_filter.iter().all(|(k, v)| {
                        matrix_row
                            .get(k)
                            .is_some_and(|mv| actflow_workflow::value_to_string(mv) == *v)
                    })
                {
                    continue;
                }

                let mut label_ctx = ExprContext::default();
                label_ctx.set_scope(
                    "matrix",
                    serde_json::Value::Object(
                        matrix_row
                            .iter()
                            .map(|(k, v)| (k.clone(), v.clone()))
                            .collect(),
                    ),
                );
                let raw_label = job_spec
                    .runs_on
                    .first()
                    .cloned()
                    .unwrap_or_else(|| "ubuntu-latest".to_string());
                let resolved_label =
                    interpolate_template(&raw_label, &label_ctx).unwrap_or(raw_label);
                let (backend, _target) =
                    self.resolve_label(&resolved_label, msg.backend_override, msg.is_fork_pr);

                let display_name = if matrix_row.is_empty() {
                    job_spec.name.clone().unwrap_or_else(|| logical_id.clone())
                } else {
                    let params: Vec<String> = matrix_row
                        .values()
                        .map(actflow_workflow::value_to_string)
                        .collect();
                    format!(
                        "{} ({})",
                        job_spec.name.as_deref().unwrap_or(logical_id.as_str()),
                        params.join(", ")
                    )
                };

                let job_run_id = Uuid::now_v7().to_string();
                let init_status = if backend == BackendKind::Skip {
                    JobRunStatus::Skipped
                } else {
                    JobRunStatus::Queued
                };
                let job_rec = JobRunRecord {
                    job_run_id: job_run_id.clone(),
                    run_id: msg.run_id.clone(),
                    logical_job_id: logical_id.clone(),
                    display_name,
                    needs: job_spec.needs.clone(),
                    matrix_values: matrix_row,
                    fail_fast,
                    max_parallel,
                    runs_on_label: resolved_label,
                    resolved_backend: backend,
                    status: init_status,
                    outputs: BTreeMap::new(),
                    log_rel_path: Some(format!("logs/{}/{job_run_id}.log", msg.run_id)),
                    summary_rel_path: Some(format!("logs/{}/{job_run_id}.summary.md", msg.run_id)),
                    error_message: if backend == BackendKind::Skip {
                        Some("Skipped by runner.labels skip policy".to_string())
                    } else {
                        None
                    },
                    started_at_ms: None,
                    finished_at_ms: if init_status.is_terminal() {
                        Some(now_ms())
                    } else {
                        None
                    },
                };
                if let Err(e) = store.insert_job_run(&job_rec) {
                    tracing::error!(job_run_id = %job_rec.job_run_id, error = %e, "insert_job_run failed");
                }
                created_jobs.push(job_rec);
            }
        }

        if created_jobs.is_empty() {
            let _ = store.update_workflow_run_status(&msg.run_id, WorkflowRunStatus::Skipped);
            self.notify_outcome(
                &msg.run_id,
                WorkflowRunStatus::Skipped,
                0,
                "no matching jobs to run".to_string(),
            );
            return Ok(());
        }

        self.schedule_ready_jobs(
            ctx,
            &store,
            &run_rec,
            &ir,
            &msg.default_branch,
            msg.is_fork_pr,
        )
    }

    fn handle_cancel_run(&self, ctx: &HandlerContext, msg: &CancelRunMsg) -> FrameworkResult<()> {
        let store = self.store.acquire()?;
        self.shared.cancel_run(&msg.run_id);
        let _ = store.update_workflow_run_status(&msg.run_id, WorkflowRunStatus::Cancelled);
        if let Some(run) = store.get_workflow_run(&msg.run_id).ok().flatten()
            && let Ok(jobs) = store.list_job_runs_for_run(&msg.run_id)
        {
            for j in jobs {
                if !j.status.is_terminal() {
                    let _ = store.update_job_run_status(
                        &j.job_run_id,
                        JobRunStatus::Cancelled,
                        None,
                        Some(&msg.reason),
                    );
                    if run.report_status {
                        publish_status_best_effort(
                            ctx,
                            StatusReportMsg {
                                repo: run.repo.clone(),
                                run_id: run.run_id.clone(),
                                job_run_id: j.job_run_id.clone(),
                                status_target_sha: run.head_sha.clone(),
                                workflow_name: run.workflow_name.clone(),
                                job_display_name: j.display_name.clone(),
                                state: JobRunStatus::Cancelled,
                                description: format!("Cancelled: {}", msg.reason),
                            },
                        );
                    }
                }
            }
        }
        self.notify_outcome(
            &msg.run_id,
            WorkflowRunStatus::Cancelled,
            130,
            msg.reason.clone(),
        );
        Ok(())
    }

    fn handle_job_completed(
        &self,
        ctx: &HandlerContext,
        msg: &JobCompletedMsg,
    ) -> FrameworkResult<()> {
        let store = self.store.acquire()?;
        let _ = store.update_job_run_status(
            &msg.job_run_id,
            msg.status,
            Some(&msg.outputs),
            msg.error_message.as_deref(),
        );
        self.shared.job_cancels.remove(&msg.job_run_id);

        let Some(run) = store.get_workflow_run(&msg.run_id).ok().flatten() else {
            return Ok(());
        };
        let jobs = store.list_job_runs_for_run(&msg.run_id).unwrap_or_default();

        // Matrix fail-fast: cancel sibling matrix jobs of the same logical_job_id
        if msg.status == JobRunStatus::Failed {
            let is_fail_fast = jobs
                .iter()
                .find(|j| j.job_run_id == msg.job_run_id)
                .is_none_or(|j| j.fail_fast);
            if is_fail_fast {
                for sibling in &jobs {
                    if sibling.logical_job_id == msg.logical_job_id
                        && sibling.job_run_id != msg.job_run_id
                        && !sibling.status.is_terminal()
                    {
                        if let Some(tok) = self.shared.job_cancels.get(&sibling.job_run_id) {
                            tok.cancel();
                        }
                        if sibling.status == JobRunStatus::Queued {
                            let _ = store.update_job_run_status(
                                &sibling.job_run_id,
                                JobRunStatus::Cancelled,
                                None,
                                Some("Cancelled by strategy.fail-fast"),
                            );
                        }
                    }
                }
            }
        }

        let cached_yaml = self
            .shared
            .workflow_yaml_cache
            .get(&msg.run_id)
            .map(|v| v.clone());
        if let Some(yaml) = cached_yaml
            && let Ok(ir) = WorkflowIr::parse_yaml(&yaml)
        {
            self.schedule_ready_jobs(ctx, &store, &run, &ir, "refs/heads/main", false)?;
        } else {
            self.finalize_if_all_terminal(&store, &run);
        }
        Ok(())
    }

    fn schedule_ready_jobs(
        &self,
        ctx: &HandlerContext,
        store: &StateStoreService,
        run: &WorkflowRunRecord,
        ir: &WorkflowIr,
        default_branch: &str,
        is_fork_pr: bool,
    ) -> FrameworkResult<()> {
        let jobs = store.list_job_runs_for_run(&run.run_id).unwrap_or_default();
        let project = store.get_project(&run.repo).ok().flatten();
        let mut any_dispatched = false;

        // Track active count per logical_job_id for `strategy.max-parallel`
        let mut active_per_logical: BTreeMap<String, usize> = BTreeMap::new();
        for j in &jobs {
            if matches!(j.status, JobRunStatus::Preparing | JobRunStatus::Running) {
                *active_per_logical
                    .entry(j.logical_job_id.clone())
                    .or_default() += 1;
            }
        }

        for j in &jobs {
            if j.status != JobRunStatus::Queued {
                continue;
            }
            // Check all `needs` logical jobs have reached terminal states
            let mut all_needs_done = true;
            let mut needs_map = BTreeMap::new();
            let mut any_need_failed = false;

            for dep in &j.needs {
                let dep_instances: Vec<&JobRunRecord> =
                    jobs.iter().filter(|x| x.logical_job_id == *dep).collect();
                if dep_instances.is_empty() || dep_instances.iter().any(|x| !x.status.is_terminal())
                {
                    all_needs_done = false;
                    break;
                }
                let statuses: Vec<JobRunStatus> = dep_instances.iter().map(|x| x.status).collect();
                let skipped_as_ok = dep_instances.iter().all(|x| {
                    matches!(
                        self.config.runner.labels.get(&x.runs_on_label),
                        Some(LabelRoute::Skip {
                            skipped_as_success: true
                        })
                    )
                });
                let result_str = reduce_matrix_result(&statuses, skipped_as_ok);
                if result_str == "failure" || result_str == "cancelled" {
                    any_need_failed = true;
                }
                let mut merged_outputs = serde_json::Map::new();
                for inst in dep_instances {
                    for (ok, ov) in &inst.outputs {
                        merged_outputs.insert(ok.clone(), serde_json::Value::String(ov.clone()));
                    }
                }
                needs_map.insert(
                    dep.clone(),
                    json!({ "result": result_str, "outputs": merged_outputs }),
                );
            }

            if !all_needs_done {
                continue;
            }

            // Evaluate job `if:` condition
            let job_spec = ir.jobs.get(&j.logical_job_id);
            let mut expr_ctx = ExprContext {
                job_failed: any_need_failed,
                job_cancelled: run.status == WorkflowRunStatus::Cancelled,
                ..Default::default()
            };
            expr_ctx.set_scope(
                "github",
                json!({
                    "event_name": run.event_name.as_str(),
                    "ref": run.ref_name,
                    "sha": run.checkout_sha,
                    "repository": run.repo,
                }),
            );
            expr_ctx.set_scope(
                "needs",
                serde_json::Value::Object(needs_map.clone().into_iter().collect()),
            );
            expr_ctx.set_scope(
                "matrix",
                serde_json::Value::Object(
                    j.matrix_values
                        .iter()
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect(),
                ),
            );

            let should_run =
                eval_if_condition(job_spec.and_then(|s| s.if_expr.as_deref()), &expr_ctx)
                    .unwrap_or(!any_need_failed);

            if !should_run {
                let _ = store.update_job_run_status(
                    &j.job_run_id,
                    JobRunStatus::Skipped,
                    None,
                    Some("Job condition evaluated to false"),
                );
                continue;
            }

            // Enforce `strategy.max-parallel`
            if let Some(limit) = j.max_parallel {
                let cur = active_per_logical
                    .get(&j.logical_job_id)
                    .copied()
                    .unwrap_or(0);
                if cur >= limit {
                    continue;
                }
                *active_per_logical
                    .entry(j.logical_job_id.clone())
                    .or_default() += 1;
            }

            let (backend, profile_or_image) =
                self.resolve_label(&j.runs_on_label, Some(j.resolved_backend), is_fork_pr);
            let _ = store.update_job_run_status(&j.job_run_id, JobRunStatus::Preparing, None, None);

            let run_tok = self.shared.token_for_run(&run.run_id);
            let job_tok = run_tok.child_token();
            self.shared
                .job_cancels
                .insert(j.job_run_id.clone(), job_tok);

            if run.report_status {
                publish_status_best_effort(
                    ctx,
                    StatusReportMsg {
                        repo: run.repo.clone(),
                        run_id: run.run_id.clone(),
                        job_run_id: j.job_run_id.clone(),
                        status_target_sha: run.head_sha.clone(),
                        workflow_name: run.workflow_name.clone(),
                        job_display_name: j.display_name.clone(),
                        state: JobRunStatus::Preparing,
                        description: format!("Preparing on {}", backend.as_str()),
                    },
                );
            }

            let dispatch = JobDispatchMsg {
                run_id: run.run_id.clone(),
                job_run_id: j.job_run_id.clone(),
                repo: run.repo.clone(),
                workflow_name: run.workflow_name.clone(),
                logical_job_id: j.logical_job_id.clone(),
                display_name: j.display_name.clone(),
                concurrency_group: run.concurrency_group.clone(),
                event_name: run.event_name,
                ref_name: run.ref_name.clone(),
                head_sha: run.head_sha.clone(),
                checkout_sha: run.checkout_sha.clone(),
                default_branch: default_branch.to_string(),
                run_attempt: run.run_attempt,
                backend,
                profile_or_image,
                report_status: run.report_status,
                is_fork_pr,
                local_workspace_source: self
                    .shared
                    .local_source_cache
                    .get(&run.run_id)
                    .map(|v| v.clone()),
                event_payload_json: run.event_payload_json.clone(),
                workflow_yaml: self
                    .shared
                    .workflow_yaml_cache
                    .get(&run.run_id)
                    .map(|v| v.clone())
                    .unwrap_or_default(),
                matrix_values: j.matrix_values.clone(),
                needs_context: needs_map,
                project_vars: project.as_ref().map(|p| p.vars.clone()).unwrap_or_default(),
                project_secret_refs: if is_fork_pr {
                    BTreeMap::new()
                } else {
                    project
                        .as_ref()
                        .map(|p| p.secret_refs.clone())
                        .unwrap_or_default()
                },
            };

            let _ = ctx.event_hub.command(
                topic::JOB_DISPATCH,
                Destination::Component(ComponentRef::module(component_id::WORKER)),
                dispatch,
                MessageOptions::default(),
            );
            any_dispatched = true;
        }

        if any_dispatched && run.status == WorkflowRunStatus::Queued {
            let _ = store.update_workflow_run_status(&run.run_id, WorkflowRunStatus::Running);
        } else {
            self.finalize_if_all_terminal(store, run);
        }
        Ok(())
    }

    fn finalize_if_all_terminal(&self, store: &StateStoreService, run: &WorkflowRunRecord) {
        let jobs = store.list_job_runs_for_run(&run.run_id).unwrap_or_default();
        if jobs.is_empty() || jobs.iter().any(|j| !j.status.is_terminal()) {
            return;
        }
        let final_status = if jobs.iter().any(|j| j.status == JobRunStatus::Failed) {
            WorkflowRunStatus::Failed
        } else if jobs.iter().any(|j| j.status == JobRunStatus::Cancelled) {
            WorkflowRunStatus::Cancelled
        } else if jobs.iter().all(|j| j.status == JobRunStatus::Skipped) {
            WorkflowRunStatus::Skipped
        } else {
            WorkflowRunStatus::Succeeded
        };
        let _ = store.update_workflow_run_status(&run.run_id, final_status);
        let exit_code = match final_status {
            WorkflowRunStatus::Succeeded | WorkflowRunStatus::Skipped => 0,
            WorkflowRunStatus::Cancelled => 130,
            _ => 1,
        };
        self.shared.run_cancels.remove(&run.run_id);
        self.shared.workflow_yaml_cache.remove(&run.run_id);
        self.shared.local_source_cache.remove(&run.run_id);
        self.notify_outcome(
            &run.run_id,
            final_status,
            exit_code,
            format!(
                "Workflow {} finished: {:?}",
                run.workflow_name, final_status
            ),
        );
    }

    fn notify_outcome(
        &self,
        run_id: &str,
        status: WorkflowRunStatus,
        exit_code: i32,
        summary: String,
    ) {
        if let Some((_, tx)) = self.shared.outcome_waiters.remove(run_id) {
            let _ = tx.send(Some(RunOutcome {
                run_id: run_id.to_string(),
                status,
                exit_code,
                summary,
            }));
        }
    }

    fn resolve_label(
        &self,
        label: &str,
        override_backend: Option<BackendKind>,
        is_fork_pr: bool,
    ) -> (BackendKind, String) {
        if is_fork_pr {
            let docker_img = self
                .config
                .runner
                .labels
                .values()
                .find_map(|r| match r {
                    LabelRoute::Docker { image } => Some(image.clone()),
                    _ => None,
                })
                .unwrap_or_else(|| "catthehacker/ubuntu:act-24.04".to_string());
            return (BackendKind::Docker, docker_img);
        }
        if let Some(ov) = override_backend {
            return match ov {
                BackendKind::Host => (BackendKind::Host, "default".to_string()),
                BackendKind::Docker => (
                    BackendKind::Docker,
                    "catthehacker/ubuntu:act-24.04".to_string(),
                ),
                BackendKind::Skip => (BackendKind::Skip, String::new()),
            };
        }
        match self.config.runner.labels.get(label) {
            Some(LabelRoute::Host { profile }) => (BackendKind::Host, profile.clone()),
            Some(LabelRoute::Docker { image }) => (BackendKind::Docker, image.clone()),
            Some(LabelRoute::Skip { .. }) => (BackendKind::Skip, String::new()),
            None => (BackendKind::Host, "default".to_string()),
        }
    }
}

fn eval_concurrency_group(
    ir: &WorkflowIr,
    repo: &str,
    wf_name: &str,
    ref_name: &str,
    project_default_cancel: bool,
    vars: &BTreeMap<String, String>,
) -> (String, bool) {
    let Some(spec) = &ir.concurrency else {
        return (format!("{wf_name}:{ref_name}"), project_default_cancel);
    };
    let mut ctx = ExprContext::default();
    ctx.set_scope(
        "github",
        json!({ "workflow": wf_name, "ref": ref_name, "repository": repo }),
    );
    ctx.set_scope("vars", actflow_workflow::map_to_json(vars));
    let group = interpolate_template(spec.group_expr(), &ctx)
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| format!("{wf_name}:{ref_name}"));
    (group, spec.cancel_in_progress() || project_default_cancel)
}

/// Publish a Commit Status report only when `ci.reporter` is active; silently ignores `Unroutable`
/// so disabled `ci.reporter` (e.g. `--local`) never trips `FailureReporter`.
pub fn publish_status_best_effort(ctx: &HandlerContext, msg: StatusReportMsg) {
    let opts = MessageOptions {
        lane_key: Some(msg.repo.clone()),
        ..Default::default()
    };
    let res = ctx.event_hub.publish(
        topic::STATUS_REPORT,
        Destination::Component(ComponentRef::module(component_id::REPORTER)),
        msg,
        opts,
        PublishPolicy::Reject,
    );
    if let Err(err) = res
        && !matches!(err, FrameworkError::Unroutable(_))
    {
        tracing::warn!(error = %err, "failed to enqueue status report event");
    }
}

#[allow(dead_code)]
fn _dedup_helper(_set: &HashSet<String>) {}
