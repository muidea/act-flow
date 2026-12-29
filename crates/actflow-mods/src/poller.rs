use std::sync::Arc;
use std::time::Duration;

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
}

impl PollerFactory {
    pub fn new(config: Arc<TakeoverConfig>, trigger_head_on_init: bool) -> Self {
        Self {
            config,
            trigger_head_on_init,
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
            store: None,
            git: None,
            github: None,
            tasks: None,
            timer: None,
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
    store: Option<ServiceHandle<StateStoreService>>,
    git: Option<ServiceHandle<GitPoolService>>,
    github: Option<ServiceHandle<GithubApiService>>,
    tasks: Option<TaskScheduler>,
    timer: Option<TimerHandle>,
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

        let factory: TaskFactory = Arc::new(move |cancel| {
            let store = store.clone();
            let git = git.clone();
            let github = github.clone();
            let tasks = tasks.clone();
            let external_hub = external_hub.clone();
            Box::pin(async move {
                if cancel.is_cancelled() {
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
        Ok(())
    }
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
