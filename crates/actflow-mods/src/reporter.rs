use std::num::NonZeroUsize;
use std::sync::Arc;

use actflow_proto::{StatusReportMsg, TakeoverConfig, component_id, topic};
use modorch::prelude::*;
use modorch::{
    ExecutionPolicy, FrameworkError, FrameworkResult, HandlerFactory, HandlerReply,
    SubscriptionSpec,
};

use crate::github::{self, GithubApiService};
use crate::store::{self, StateStoreService};

const SHARDS: usize = 4;

pub struct ReporterFactory {
    config: Arc<TakeoverConfig>,
}

impl ReporterFactory {
    pub fn new(config: Arc<TakeoverConfig>) -> Self {
        Self { config }
    }
}

impl ModuleFactory for ReporterFactory {
    fn descriptor(&self) -> ComponentDescriptor {
        reporter_descriptor()
    }

    fn create(&self, _config: &modorch::ComponentConfig) -> FrameworkResult<Box<dyn Module>> {
        Ok(Box::new(ReporterModule {
            config: self.config.clone(),
            store: None,
            github: None,
            tasks: None,
        }))
    }
}

fn reporter_descriptor() -> ComponentDescriptor {
    let mut desc = ComponentDescriptor::new(ComponentRef::module(component_id::REPORTER));
    desc.requires = vec![
        ComponentRef::initiator(component_id::STORE),
        ComponentRef::initiator(component_id::GITHUB),
    ];
    desc.execution = ExecutionPolicy::Partitioned {
        shards: NonZeroUsize::new(SHARDS).expect("nonzero"),
    };
    desc
}

pub struct ReporterModule {
    config: Arc<TakeoverConfig>,
    store: Option<ServiceHandle<StateStoreService>>,
    github: Option<ServiceHandle<GithubApiService>>,
    tasks: Option<TaskScheduler>,
}

#[async_trait]
impl Lifecycle for ReporterModule {
    async fn setup(&mut self, ctx: &SetupContext) -> FrameworkResult<()> {
        self.store = Some(ctx.services.get(
            &ComponentRef::initiator(component_id::STORE),
            store::SERVICE_NAME,
        )?);
        self.github = Some(ctx.services.get(
            &ComponentRef::initiator(component_id::GITHUB),
            github::SERVICE_NAME,
        )?);
        self.tasks = Some(ctx.tasks.clone());
        Ok(())
    }
}

impl Module for ReporterModule {
    fn descriptor(&self) -> ComponentDescriptor {
        reporter_descriptor()
    }

    fn handlers(&mut self) -> FrameworkResult<Option<HandlerRegistration>> {
        let config = self.config.clone();
        let github = self
            .github
            .clone()
            .ok_or_else(|| FrameworkError::ServiceUnavailable(github::SERVICE_NAME.to_string()))?;
        let tasks = self.tasks.clone().ok_or_else(|| {
            FrameworkError::InvalidConfig("missing reporter scheduler".to_string())
        })?;

        let factory: Box<dyn HandlerFactory> = Box::new(move |_shard: usize| {
            Ok(Box::new(ReporterShardHandler {
                config: config.clone(),
                github: github.clone(),
                tasks: tasks.clone(),
            }) as Box<dyn SerialHandler>)
        });

        Ok(Some(HandlerRegistration::Partitioned {
            shards: NonZeroUsize::new(SHARDS).expect("nonzero"),
            factory,
            subscriptions: vec![SubscriptionSpec::new(
                301,
                ComponentRef::module(component_id::REPORTER),
                topic::STATUS_REPORT,
            )],
        }))
    }
}

struct ReporterShardHandler {
    config: Arc<TakeoverConfig>,
    github: ServiceHandle<GithubApiService>,
    tasks: TaskScheduler,
}

#[async_trait]
impl SerialHandler for ReporterShardHandler {
    async fn handle(
        &mut self,
        _ctx: &HandlerContext,
        message: MessageEnvelope,
    ) -> FrameworkResult<HandlerReply> {
        let msg = message.payload::<StatusReportMsg>()?;
        let gh_lease = self.github.acquire()?;
        let state_str = msg.state.to_github_status_state().to_string();
        let context = format!(
            "{} / {} / {}",
            gh_lease.status_context_prefix(),
            msg.workflow_name,
            msg.job_display_name
        );
        let target_url = self.config.global.public_base_url.as_ref().map(|base| {
            format!(
                "{}/runs/{}#job-{}",
                base.trim_end_matches('/'),
                msg.run_id,
                msg.job_run_id
            )
        });
        let repo = msg.repo.clone();
        let sha = msg.status_target_sha.clone();
        let desc = msg.description.clone();

        // Offload synchronous HTTP call to blocking_io pool while holding the ServiceLease.
        let io_task = self.tasks.spawn_blocking_io(move |_cancel| {
            if let Err(err) = gh_lease.post_commit_status(
                &repo,
                &sha,
                &state_str,
                &context,
                &desc,
                target_url.as_deref(),
            ) {
                tracing::warn!(repo = %repo, sha = %sha, error = %err, "GitHub Commit Status report failed after retries");
            }
            Ok(())
        });

        if let Ok(handle) = io_task {
            let _ = handle.wait().await;
        }
        Ok(Arc::new(()))
    }
}
