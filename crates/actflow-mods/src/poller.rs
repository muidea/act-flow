use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime};

use actflow_proto::{
    EventName, ForkPrPolicy, ManagedProjectRecord, PollNowMsg, ProjectsChangedMsg, TakeoverConfig,
    TriggerDetectedMsg, component_id, topic,
};
use actflow_workflow::matches_ordered_patterns;
use modorch::prelude::*;
use modorch::{
    Destination, ExecutionPolicy, FrameworkError, FrameworkResult, HandlerReply, IntervalSpec,
    MessageOptions, SubscriptionSpec, TaskFactory, TickPolicy, TimerHandle,
};
use serde_json::json;

use crate::git::{self, GitPoolService};
use crate::github::{self, ConditionalResponse, GithubApiService};
use crate::store::{self, StateStoreService};

pub struct PollerFactory {
    config: Arc<TakeoverConfig>,
    trigger_head_on_init: bool,
    draining: Arc<AtomicBool>,
}

impl PollerFactory {
    pub fn new(
        config: Arc<TakeoverConfig>,
        trigger_head_on_init: bool,
        draining: Arc<AtomicBool>,
    ) -> Self {
        Self {
            config,
            trigger_head_on_init,
            draining,
        }
    }
}

impl ModuleFactory for PollerFactory {
    fn descriptor(&self) -> ComponentDescriptor {
        poller_descriptor()
    }

    fn create(&self, _config: &modorch::ComponentConfig) -> FrameworkResult<Box<dyn Module>> {
        Ok(Box::new(PollerModule {
            config: self.config.clone(),
            trigger_head_on_init: self.trigger_head_on_init,
            draining: self.draining.clone(),
            store: None,
            git: None,
            github: None,
            tasks: None,
            timer: None,
            maintenance_timer: None,
        }))
    }
}

fn poller_descriptor() -> ComponentDescriptor {
    let mut desc = ComponentDescriptor::new(ComponentRef::module(component_id::POLLER));
    desc.requires = vec![
        ComponentRef::initiator(component_id::STORE),
        ComponentRef::initiator(component_id::GIT),
        ComponentRef::initiator(component_id::GITHUB),
        ComponentRef::module(component_id::COORDINATOR),
    ];
    desc.execution = ExecutionPolicy::Serial;
    desc
}

pub struct PollerModule {
    config: Arc<TakeoverConfig>,
    trigger_head_on_init: bool,
    draining: Arc<AtomicBool>,
    store: Option<ServiceHandle<StateStoreService>>,
    git: Option<ServiceHandle<GitPoolService>>,
    github: Option<ServiceHandle<GithubApiService>>,
    tasks: Option<TaskScheduler>,
    timer: Option<TimerHandle>,
    maintenance_timer: Option<TimerHandle>,
}

#[async_trait]
impl Lifecycle for PollerModule {
    async fn setup(&mut self, ctx: &SetupContext) -> FrameworkResult<()> {
        self.store = Some(ctx.services.get(
            &ComponentRef::initiator(component_id::STORE),
            store::SERVICE_NAME,
        )?);
        self.git = Some(ctx.services.get(
            &ComponentRef::initiator(component_id::GIT),
            git::SERVICE_NAME,
        )?);
        self.github = Some(ctx.services.get(
            &ComponentRef::initiator(component_id::GITHUB),
            github::SERVICE_NAME,
        )?);
        self.tasks = Some(ctx.tasks.clone());
        Ok(())
    }

    async fn begin_shutdown(&mut self, _ctx: &ShutdownContext) -> FrameworkResult<()> {
        if let Some(timer) = self.timer.take() {
            timer.cancel();
            let _ = timer.wait().await;
        }
        if let Some(timer) = self.maintenance_timer.take() {
            timer.cancel();
            let _ = timer.wait().await;
        }
        Ok(())
    }
}

#[async_trait]
impl Module for PollerModule {
    fn descriptor(&self) -> ComponentDescriptor {
        poller_descriptor()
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
        let github = self
            .github
            .clone()
            .ok_or_else(|| FrameworkError::ServiceUnavailable(github::SERVICE_NAME.to_string()))?;
        let tasks = self
            .tasks
            .clone()
            .ok_or_else(|| FrameworkError::InvalidConfig("missing poller scheduler".to_string()))?;
        let target = ComponentRef::module(component_id::POLLER);

        Ok(Some(HandlerRegistration::Serial {
            handler: Box::new(PollerControlHandler {
                store,
                git,
                github,
                tasks,
                trigger_head_on_init: self.trigger_head_on_init,
            }),
            subscriptions: vec![
                SubscriptionSpec::new(401, target.clone(), topic::CONFIG_PROJECTS_CHANGED),
                SubscriptionSpec::new(402, target, topic::POLLER_POLL_NOW),
            ],
        }))
    }

    async fn activate_ingress(&mut self, ctx: &RuntimeContext) -> FrameworkResult<()> {
        let store = self
            .store
            .clone()
            .ok_or_else(|| FrameworkError::ServiceUnavailable(store::SERVICE_NAME.to_string()))?;
        let git = self
            .git
            .clone()
            .ok_or_else(|| FrameworkError::ServiceUnavailable(git::SERVICE_NAME.to_string()))?;
        let github = self
            .github
            .clone()
            .ok_or_else(|| FrameworkError::ServiceUnavailable(github::SERVICE_NAME.to_string()))?;
        let tasks = ctx.tasks.clone();
        let external_hub = ctx.event_hub.external();
        let trigger_head_on_init = self.trigger_head_on_init;
        let draining = self.draining.clone();

        let factory: TaskFactory = Arc::new(move |cancel| {
            let store = store.clone();
            let git = git.clone();
            let github = github.clone();
            let tasks = tasks.clone();
            let external_hub = external_hub.clone();
            let draining = draining.clone();
            Box::pin(async move {
                if cancel.is_cancelled() {
                    return Ok(());
                }
                if draining.load(Ordering::Relaxed) {
                    tracing::debug!("poller skipped tick: daemon is draining");
                    return Ok(());
                }
                let Ok(store_lease) = store.acquire() else {
                    return Ok(());
                };
                let Ok(gh_lease) = github.acquire() else {
                    return Ok(());
                };
                let (rem, _) = gh_lease.rate_limit_snapshot();
                if rem < 200 {
                    tracing::warn!(
                        remaining = rem,
                        "GitHub API rate limit low; backing off poll tick"
                    );
                    return Ok(());
                }
                let projects = store_lease.list_projects().unwrap_or_default();
                drop(store_lease);
                drop(gh_lease);

                for project in projects.into_iter().filter(|p| p.enabled) {
                    if cancel.is_cancelled() {
                        break;
                    }
                    poll_single_project(
                        &store,
                        &git,
                        &github,
                        &tasks,
                        &external_hub,
                        &project,
                        trigger_head_on_init,
                    )
                    .await;
                }
                Ok(())
            })
        });

        let period = Duration::from_secs(self.config.global.poll_interval_secs.max(5));
        let timer = ctx.tasks.interval(
            IntervalSpec {
                period,
                policy: TickPolicy::SkipIfRunning,
            },
            factory,
        )?;
        self.timer = Some(timer);

        if self.config.global.maintenance_interval_secs > 0 {
            let m_store = self.store.clone().ok_or_else(|| {
                FrameworkError::ServiceUnavailable(store::SERVICE_NAME.to_string())
            })?;
            let m_cfg = self.config.clone();
            let m_factory: TaskFactory = Arc::new(move |cancel| {
                let m_store = m_store.clone();
                let m_cfg = m_cfg.clone();
                Box::pin(async move {
                    if cancel.is_cancelled() {
                        return Ok(());
                    }
                    let _ = tokio::task::spawn_blocking(move || {
                        let Ok(store_lease) = m_store.acquire() else {
                            return;
                        };
                        let report = run_retention_sweep(&store_lease, &m_cfg);
                        if report.pruned_runs > 0
                            || report.pruned_artifacts > 0
                            || report.removed_work_dirs > 0
                        {
                            tracing::info!(
                                pruned_runs = report.pruned_runs,
                                pruned_artifacts = report.pruned_artifacts,
                                removed_work_dirs = report.removed_work_dirs,
                                "retention sweep completed"
                            );
                        }
                    })
                    .await;
                    Ok(())
                })
            });
            let m_period =
                Duration::from_secs(self.config.global.maintenance_interval_secs.max(60));
            self.maintenance_timer = Some(ctx.tasks.interval(
                IntervalSpec {
                    period: m_period,
                    policy: TickPolicy::SkipIfRunning,
                },
                m_factory,
            )?);
        }
        Ok(())
    }
}

/// Summary counts produced by one automatic retention cleanup sweep.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RetentionSweepReport {
    pub pruned_artifacts: usize,
    pub pruned_runs: usize,
    pub removed_work_dirs: usize,
}

/// Automatically purge expired/old artifacts, aged/excess terminal workflow runs (+ log dirs),
/// and orphaned `work/<run_id>` directories older than 600s that are not active.
pub fn run_retention_sweep(
    store: &StateStoreService,
    config: &TakeoverConfig,
) -> RetentionSweepReport {
    let data_dir = config.resolved_data_dir();
    let mut report = RetentionSweepReport::default();

    let artifact_max_age = if config.global.artifact_retention_days > 0 {
        Some(config.global.artifact_retention_days)
    } else {
        None
    };
    match store.prune_artifacts(artifact_max_age, false) {
        Ok(removed_arts) => {
            report.pruned_artifacts = removed_arts.len();
            for (rel, _) in removed_arts {
                let path = data_dir.join(rel);
                if path.exists()
                    && let Err(e) = std::fs::remove_file(&path)
                {
                    tracing::warn!(path = %path.display(), error = %e, "failed to delete expired artifact file");
                }
            }
        }
        Err(e) => tracing::warn!(error = %e, "retention sweep failed to prune artifacts"),
    }

    match store.prune_old_runs(
        config.global.log_retention_days,
        config.global.max_run_history,
    ) {
        Ok((deleted_runs, art_rels)) => {
            report.pruned_runs = deleted_runs.len();
            for rel in art_rels {
                let path = data_dir.join(rel);
                if path.exists()
                    && let Err(e) = std::fs::remove_file(&path)
                {
                    tracing::warn!(path = %path.display(), error = %e, "failed to delete pruned run artifact");
                }
            }
            let logs_root = data_dir.join("logs");
            for rid in deleted_runs {
                let dir = logs_root.join(&rid);
                if dir.exists()
                    && let Err(e) = std::fs::remove_dir_all(&dir)
                {
                    tracing::warn!(path = %dir.display(), error = %e, "failed to remove pruned run log dir");
                }
            }
        }
        Err(e) => tracing::warn!(error = %e, "retention sweep failed to prune old runs"),
    }

    let work_root = data_dir.join("work");
    if work_root.is_dir() {
        let active_ids = match store.active_run_ids() {
            Ok(ids) => ids,
            Err(e) => {
                tracing::warn!(error = %e, "retention sweep skipped orphan work cleanup: failed to read active runs");
                return report;
            }
        };
        let now = SystemTime::now();
        if let Ok(entries) = std::fs::read_dir(&work_root) {
            for entry in entries.flatten() {
                let path = entry.path();
                if !path.is_dir() {
                    continue;
                }
                let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
                    continue;
                };
                if active_ids.contains(name) {
                    continue;
                }
                let age_ok = entry
                    .metadata()
                    .and_then(|m| m.modified())
                    .ok()
                    .and_then(|mtime| now.duration_since(mtime).ok())
                    .is_some_and(|age| age > Duration::from_secs(600));
                if age_ok {
                    match std::fs::remove_dir_all(&path) {
                        Ok(()) => report.removed_work_dirs += 1,
                        Err(e) => {
                            tracing::warn!(path = %path.display(), error = %e, "failed to remove orphan work dir");
                        }
                    }
                }
            }
        }
    }

    report
}

struct PollerControlHandler {
    store: ServiceHandle<StateStoreService>,
    git: ServiceHandle<GitPoolService>,
    github: ServiceHandle<GithubApiService>,
    tasks: TaskScheduler,
    trigger_head_on_init: bool,
}

#[async_trait]
impl SerialHandler for PollerControlHandler {
    async fn handle(
        &mut self,
        ctx: &HandlerContext,
        message: MessageEnvelope,
    ) -> FrameworkResult<HandlerReply> {
        match message.topic.as_str() {
            topic::CONFIG_PROJECTS_CHANGED => {
                let msg = message.payload::<ProjectsChangedMsg>()?;
                tracing::info!(repo = ?msg.repo, reason = %msg.reason, "ci.poller reloaded managed_projects");
                Ok(Arc::new(()))
            }
            topic::POLLER_POLL_NOW => {
                let msg = message.payload::<PollNowMsg>()?;
                let store_lease = self.store.acquire()?;
                let proj = store_lease.get_project(&msg.repo).ok().flatten();
                drop(store_lease);
                if let Some(project) = proj {
                    let external = ctx.event_hub.external();
                    poll_single_project(
                        &self.store,
                        &self.git,
                        &self.github,
                        &self.tasks,
                        &external,
                        &project,
                        self.trigger_head_on_init,
                    )
                    .await;
                }
                Ok(Arc::new(()))
            }
            other => Err(FrameworkError::Unroutable(other.to_string())),
        }
    }
}

async fn poll_single_project(
    store_handle: &ServiceHandle<StateStoreService>,
    git_handle: &ServiceHandle<GitPoolService>,
    github_handle: &ServiceHandle<GithubApiService>,
    tasks: &TaskScheduler,
    external_hub: &modorch::ExternalEventHub,
    project: &ManagedProjectRecord,
    trigger_head_on_init: bool,
) {
    let Ok(store) = store_handle.acquire() else {
        return;
    };
    let Ok(git) = git_handle.acquire() else {
        return;
    };
    let Ok(gh) = github_handle.acquire() else {
        return;
    };

    let proj = project.clone();
    let io_task = tasks.spawn_blocking_io(move |_cancel| {
        let mut detected = Vec::<TriggerDetectedMsg>::new();

        // 1. Branch polling (ETag conditional)
        if !proj.branches.is_empty() {
            let etag = store
                .get_cursor(&proj.repo, "branches")
                .ok()
                .flatten()
                .and_then(|(e, _, _)| e);
            if let Ok(ConditionalResponse::Modified { data, etag: new_et }) =
                gh.list_branches(&proj.repo, etag.as_deref())
            {
                let _ = store.upsert_cursor(&proj.repo, "branches", new_et.as_deref(), None);
                for br in data {
                    if !matches_ordered_patterns(&proj.branches, &br.name).unwrap_or(false) {
                        continue;
                    }
                    let key = format!("branch:{}", br.name);
                    let prev_sha = store
                        .get_cursor(&proj.repo, &key)
                        .ok()
                        .flatten()
                        .and_then(|(_, s, _)| s);
                    if prev_sha.as_deref() == Some(br.commit.sha.as_str()) {
                        continue;
                    }
                    let _ = store.upsert_cursor(&proj.repo, &key, None, Some(&br.commit.sha));
                    if prev_sha.is_none() && !trigger_head_on_init {
                        continue;
                    }
                    if git.ensure_and_fetch_bare(&proj.repo, &[]).is_ok() {
                        let changed = git
                            .compute_changed_paths(
                                &proj.repo,
                                prev_sha.as_deref(),
                                &br.commit.sha,
                                Some("refs/heads/main"),
                            )
                            .ok()
                            .flatten()
                            .unwrap_or_default();
                        detected.push(TriggerDetectedMsg {
                            repo: proj.repo.clone(),
                            event_name: EventName::Push,
                            ref_name: format!("refs/heads/{}", br.name),
                            head_sha: br.commit.sha.clone(),
                            checkout_sha: br.commit.sha.clone(),
                            changed_paths: changed,
                            event_payload_json: json!({
                                "ref": format!("refs/heads/{}", br.name),
                                "after": br.commit.sha,
                                "before": prev_sha.unwrap_or_default(),
                                "repository": { "full_name": proj.repo }
                            })
                            .to_string(),
                            is_fork_pr: false,
                            default_branch: "refs/heads/main".to_string(),
                            report_status: true,
                        });
                    }
                }
            }
        }

        // 2. Tag polling (with annotated tag dereference)
        if !proj.tags.is_empty() {
            let etag = store
                .get_cursor(&proj.repo, "tags")
                .ok()
                .flatten()
                .and_then(|(e, _, _)| e);
            if let Ok(ConditionalResponse::Modified { data, etag: new_et }) =
                gh.list_tags(&proj.repo, etag.as_deref())
            {
                let _ = store.upsert_cursor(&proj.repo, "tags", new_et.as_deref(), None);
                for tag_ref in data {
                    let Some(tag_name) = tag_ref.git_ref.strip_prefix("refs/tags/") else {
                        continue;
                    };
                    if !matches_ordered_patterns(&proj.tags, tag_name).unwrap_or(false) {
                        continue;
                    }
                    let key = format!("tag:{tag_name}");
                    let prev_sha = store
                        .get_cursor(&proj.repo, &key)
                        .ok()
                        .flatten()
                        .and_then(|(_, s, _)| s);
                    if prev_sha.is_some() {
                        continue;
                    }
                    let _ = store.upsert_cursor(&proj.repo, &key, None, Some(&tag_ref.object.sha));
                    if !trigger_head_on_init {
                        continue;
                    }
                    if git.ensure_and_fetch_bare(&proj.repo, &[]).is_ok() {
                        let commit_sha = if tag_ref.object.obj_type == "tag" {
                            git.deref_tag_to_commit(&proj.repo, tag_name)
                                .unwrap_or_else(|_| tag_ref.object.sha.clone())
                        } else {
                            tag_ref.object.sha.clone()
                        };
                        detected.push(TriggerDetectedMsg {
                            repo: proj.repo.clone(),
                            event_name: EventName::Push,
                            ref_name: tag_ref.git_ref.clone(),
                            head_sha: commit_sha.clone(),
                            checkout_sha: commit_sha,
                            changed_paths: Vec::new(),
                            event_payload_json: json!({
                                "ref": tag_ref.git_ref,
                                "repository": { "full_name": proj.repo }
                            })
                            .to_string(),
                            is_fork_pr: false,
                            default_branch: "refs/heads/main".to_string(),
                            report_status: true,
                        });
                    }
                }
            }
        }

        // 3. Open PR polling (with Fork security gate & refs/pull/{num}/merge freshness check)
        if proj.poll_prs {
            let etag = store
                .get_cursor(&proj.repo, "pulls")
                .ok()
                .flatten()
                .and_then(|(e, _, _)| e);
            if let Ok(ConditionalResponse::Modified { data, etag: new_et }) =
                gh.list_open_pulls(&proj.repo, etag.as_deref())
            {
                let _ = store.upsert_cursor(&proj.repo, "pulls", new_et.as_deref(), None);
                for pr in data {
                    let key = format!("pr:{}", pr.number);
                    let prev_sha = store
                        .get_cursor(&proj.repo, &key)
                        .ok()
                        .flatten()
                        .and_then(|(_, s, _)| s);
                    if prev_sha.as_deref() == Some(pr.head.sha.as_str()) {
                        continue;
                    }
                    let action = if prev_sha.is_none() {
                        "opened"
                    } else {
                        "synchronize"
                    };
                    let _ = store.upsert_cursor(&proj.repo, &key, None, Some(&pr.head.sha));

                    let head_repo = pr
                        .head
                        .repo
                        .as_ref()
                        .map(|r| r.full_name.as_str())
                        .unwrap_or("");
                    let base_repo = pr
                        .base
                        .repo
                        .as_ref()
                        .map(|r| r.full_name.as_str())
                        .unwrap_or(&proj.repo);
                    let is_fork = head_repo != base_repo;
                    if is_fork && proj.fork_pr_policy != ForkPrPolicy::AllowNoSecrets {
                        tracing::info!(
                            repo = %proj.repo,
                            pr = pr.number,
                            policy = %proj.fork_pr_policy.as_str(),
                            "skipping external fork PR per fork_pr_policy"
                        );
                        continue;
                    }

                    let pr_merge_ref = format!(
                        "+refs/pull/{}/merge:refs/pull/{}/merge",
                        pr.number, pr.number
                    );
                    let pr_head_ref =
                        format!("+refs/pull/{}/head:refs/pull/{}/head", pr.number, pr.number);
                    if git
                        .ensure_and_fetch_bare(&proj.repo, &[&pr_merge_ref, &pr_head_ref])
                        .is_ok()
                    {
                        let mut checkout_sha = pr.head.sha.clone();
                        if let Ok(detail) = gh.get_pull(&proj.repo, pr.number)
                            && let Some(merge_sha) = detail.merge_commit_sha
                            && git
                                .merge_commit_contains_parent(&proj.repo, &merge_sha, &pr.head.sha)
                                .unwrap_or(false)
                        {
                            checkout_sha = merge_sha;
                        }
                        let changed = git
                            .compute_changed_paths(
                                &proj.repo,
                                Some(&pr.base.sha),
                                &pr.head.sha,
                                None,
                            )
                            .ok()
                            .flatten()
                            .unwrap_or_default();
                        detected.push(TriggerDetectedMsg {
                            repo: proj.repo.clone(),
                            event_name: EventName::PullRequest,
                            ref_name: format!("refs/pull/{}/merge", pr.number),
                            head_sha: pr.head.sha.clone(),
                            checkout_sha,
                            changed_paths: changed,
                            event_payload_json: json!({
                                "action": action,
                                "number": pr.number,
                                "pull_request": {
                                    "number": pr.number,
                                    "head": { "ref": pr.head.git_ref, "sha": pr.head.sha },
                                    "base": { "ref": pr.base.git_ref, "sha": pr.base.sha }
                                },
                                "repository": { "full_name": proj.repo }
                            })
                            .to_string(),
                            is_fork_pr: is_fork,
                            default_branch: format!("refs/heads/{}", pr.base.git_ref),
                            report_status: true,
                        });
                    }
                }
            }
        }

        Ok(detected)
    });

    if let Ok(handle) = io_task
        && let Ok(events) = handle.wait().await
    {
        for ev in events {
            let opts = MessageOptions {
                lane_key: Some(format!("ingest:{}:{}", ev.repo, ev.ref_name)),
                ..Default::default()
            };
            let _ = external_hub.command(
                topic::TRIGGER_DETECTED,
                Destination::Component(ComponentRef::module(component_id::COORDINATOR)),
                ev,
                opts,
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use actflow_proto::{EventName, TriggerSource, WorkflowRunRecord, WorkflowRunStatus};
    use uuid::Uuid;

    #[test]
    fn retention_sweep_cleans_aged_logs_and_orphan_work_dirs() {
        let tmp = std::env::temp_dir().join(format!("actflow-ret-sweep-{}", Uuid::new_v4()));
        std::fs::create_dir_all(tmp.join("logs/old-run")).unwrap();
        std::fs::write(tmp.join("logs/old-run/job.log"), "old").unwrap();
        std::fs::create_dir_all(tmp.join("logs/active-run")).unwrap();
        std::fs::create_dir_all(tmp.join("work/orphan-old")).unwrap();
        std::fs::create_dir_all(tmp.join("work/active-run")).unwrap();

        // Backdate mtime on work/orphan-old and work/active-run so only active status protects active-run.
        #[cfg(unix)]
        let aged_ok = std::process::Command::new("touch")
            .args(["-d", "2 hours ago"])
            .arg(tmp.join("work/orphan-old"))
            .arg(tmp.join("work/active-run"))
            .status()
            .is_ok_and(|s| s.success());
        #[cfg(not(unix))]
        let aged_ok = false;

        let store = StateStoreService::open(&tmp.join("state.db")).unwrap();
        let now = crate::store::now_ms();
        store
            .insert_workflow_run(&WorkflowRunRecord {
                run_id: "old-run".to_string(),
                repo: "a/b".to_string(),
                workflow_path: "ci.yml".to_string(),
                workflow_name: "CI".to_string(),
                trigger_source: TriggerSource::Manual,
                event_name: EventName::Push,
                ref_name: "refs/heads/main".to_string(),
                head_sha: "1".repeat(40),
                checkout_sha: "1".repeat(40),
                run_attempt: 1,
                status: WorkflowRunStatus::Succeeded,
                created_at_ms: now - 20 * 86_400_000,
                finished_at_ms: Some(now - 20 * 86_400_000),
                ..Default::default()
            })
            .unwrap();
        store
            .insert_workflow_run(&WorkflowRunRecord {
                run_id: "active-run".to_string(),
                repo: "a/b".to_string(),
                workflow_path: "ci.yml".to_string(),
                workflow_name: "CI".to_string(),
                trigger_source: TriggerSource::Manual,
                event_name: EventName::Push,
                ref_name: "refs/heads/main".to_string(),
                head_sha: "2".repeat(40),
                checkout_sha: "2".repeat(40),
                run_attempt: 1,
                status: WorkflowRunStatus::Running,
                created_at_ms: now - 20 * 86_400_000,
                ..Default::default()
            })
            .unwrap();

        let mut cfg = TakeoverConfig::default();
        cfg.global.data_dir = tmp.to_string_lossy().to_string();
        cfg.global.log_retention_days = 14;
        cfg.global.max_run_history = 100;
        let report = run_retention_sweep(&store, &cfg);
        assert_eq!(report.pruned_runs, 1);
        assert!(!tmp.join("logs/old-run").exists());
        assert!(tmp.join("logs/active-run").exists());
        assert!(tmp.join("work/active-run").exists());
        if aged_ok {
            assert!(!tmp.join("work/orphan-old").exists());
            assert_eq!(report.removed_work_dirs, 1);
        }

        let _ = std::fs::remove_dir_all(&tmp);
    }
}
