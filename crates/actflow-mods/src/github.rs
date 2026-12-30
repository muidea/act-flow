use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use actflow_proto::{TakeoverConfig, component_id};
use modorch::prelude::*;
use modorch::{FrameworkError, FrameworkResult, ServicePublisher};
use serde::Deserialize;
use thiserror::Error;

pub const SERVICE_NAME: &str = "github_api";

#[derive(Debug, Error)]
pub enum GithubError {
    #[error("missing GitHub token (configure via Web UI or host env '{0}')")]
    MissingToken(String),
    #[error("http error ({status}): {body}")]
    Http { status: u16, body: String },
    #[error("transport error: {0}")]
    Transport(String),
    #[error("json decode error: {0}")]
    Json(#[from] serde_json::Error),
}

#[derive(Clone, Debug, Deserialize)]
pub struct GhBranch {
    pub name: String,
    pub commit: GhCommitRef,
}

#[derive(Clone, Debug, Deserialize)]
pub struct GhCommitRef {
    pub sha: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct GhTagRef {
    #[serde(rename = "ref")]
    pub git_ref: String,
    pub object: GhRefObject,
}

#[derive(Clone, Debug, Deserialize)]
pub struct GhRefObject {
    pub sha: String,
    #[serde(rename = "type")]
    pub obj_type: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct GhPullRequest {
    pub number: u64,
    pub title: Option<String>,
    pub head: GhPrBranch,
    pub base: GhPrBranch,
    pub merge_commit_sha: Option<String>,
    pub mergeable: Option<bool>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct GhPrBranch {
    #[serde(rename = "ref")]
    pub git_ref: String,
    pub sha: String,
    pub repo: Option<GhRepoRef>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct GhRepoRef {
    pub full_name: String,
    pub default_branch: Option<String>,
}

/// Conditional GET result supporting `304 Not Modified`.
#[derive(Clone, Debug)]
pub enum ConditionalResponse<T> {
    NotModified,
    Modified { data: T, etag: Option<String> },
}

/// Shared GitHub REST API client exported by `ci.github` (intended for `spawn_blocking_io`).
pub struct GithubApiService {
    data_dir: PathBuf,
    api_base: String,
    token_env: String,
    status_context_prefix: String,
    rate_limit_remaining: AtomicI64,
    rate_limit_limit: AtomicI64,
}

impl GithubApiService {
    pub fn new(config: &TakeoverConfig) -> Self {
        Self {
            data_dir: config.resolved_data_dir(),
            api_base: config.github.api_base.trim_end_matches('/').to_string(),
            token_env: config.github.token_env.clone(),
            status_context_prefix: config.github.status_context_prefix.clone(),
            rate_limit_remaining: AtomicI64::new(5000),
            rate_limit_limit: AtomicI64::new(5000),
        }
    }

    pub fn status_context_prefix(&self) -> &str {
        &self.status_context_prefix
    }

    pub fn rate_limit_snapshot(&self) -> (i64, i64) {
        (
            self.rate_limit_remaining.load(Ordering::Relaxed),
            self.rate_limit_limit.load(Ordering::Relaxed),
        )
    }

    fn token(&self) -> Result<String, GithubError> {
        crate::pat_store::resolve_github_pat(&self.data_dir, &self.token_env)
            .ok_or_else(|| GithubError::MissingToken(self.token_env.clone()))
    }

    fn update_rate_limits(&self, resp: &http::Response<ureq::Body>) {
        if let Some(rem) = resp
            .headers()
            .get("x-ratelimit-remaining")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<i64>().ok())
        {
            self.rate_limit_remaining.store(rem, Ordering::Relaxed);
        }
        if let Some(lim) = resp
            .headers()
            .get("x-ratelimit-limit")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<i64>().ok())
        {
            self.rate_limit_limit.store(lim, Ordering::Relaxed);
        }
    }

    /// Perform a conditional GET with bounded `Link: rel="next"` pagination (`max_pages = 5`).
    pub fn get_paginated<T: serde::de::DeserializeOwned>(
        &self,
        path: &str,
        etag: Option<&str>,
        max_pages: usize,
    ) -> Result<ConditionalResponse<Vec<T>>, GithubError> {
        let token = self.token()?;
        let mut next_url = Some(format!("{}{}", self.api_base, path));
        let mut first_etag = None;
        let mut all = Vec::new();
        let mut page = 0;

        while let Some(url) = next_url {
            if page >= max_pages.max(1) {
                break;
            }
            let mut req = ureq::get(&url)
                .header("Authorization", &format!("Bearer {token}"))
                .header("Accept", "application/vnd.github+json")
                .header("User-Agent", "actflow/0.1")
                .header("X-GitHub-Api-Version", "2022-11-28");
            if page == 0
                && let Some(et) = etag
            {
                req = req.header("If-None-Match", et);
            }
            let mut resp = req
                .config()
                .http_status_as_error(false)
                .timeout_global(Some(Duration::from_secs(15)))
                .build()
                .call()
                .map_err(|e| GithubError::Transport(e.to_string()))?;

            self.update_rate_limits(&resp);
            let status = resp.status().as_u16();
            if page == 0 && status == 304 {
                return Ok(ConditionalResponse::NotModified);
            }
            if !(200..300).contains(&status) {
                let body = resp.body_mut().read_to_string().unwrap_or_default();
                return Err(GithubError::Http { status, body });
            }
            if page == 0 {
                first_etag = resp
                    .headers()
                    .get("etag")
                    .and_then(|v| v.to_str().ok())
                    .map(ToString::to_string);
            }
            next_url = resp
                .headers()
                .get("link")
                .and_then(|v| v.to_str().ok())
                .and_then(parse_next_link);

            let body = resp
                .body_mut()
                .read_to_string()
                .map_err(|e| GithubError::Transport(e.to_string()))?;
            let items: Vec<T> = serde_json::from_str(&body)?;
            all.extend(items);
            page += 1;
        }

        Ok(ConditionalResponse::Modified {
            data: all,
            etag: first_etag,
        })
    }

    pub fn list_branches(
        &self,
        repo: &str,
        etag: Option<&str>,
    ) -> Result<ConditionalResponse<Vec<GhBranch>>, GithubError> {
        self.get_paginated(&format!("/repos/{repo}/branches?per_page=100"), etag, 5)
    }

    pub fn list_tags(
        &self,
        repo: &str,
        etag: Option<&str>,
    ) -> Result<ConditionalResponse<Vec<GhTagRef>>, GithubError> {
        self.get_paginated(&format!("/repos/{repo}/git/matching-refs/tags"), etag, 5)
    }

    pub fn list_open_pulls(
        &self,
        repo: &str,
        etag: Option<&str>,
    ) -> Result<ConditionalResponse<Vec<GhPullRequest>>, GithubError> {
        self.get_paginated(
            &format!("/repos/{repo}/pulls?state=open&sort=updated&direction=desc&per_page=30"),
            etag,
            3,
        )
    }

    pub fn get_pull(&self, repo: &str, number: u64) -> Result<GhPullRequest, GithubError> {
        let token = self.token()?;
        let url = format!("{}/repos/{repo}/pulls/{number}", self.api_base);
        let mut resp = ureq::get(&url)
            .header("Authorization", &format!("Bearer {token}"))
            .header("Accept", "application/vnd.github+json")
            .header("User-Agent", "actflow/0.1")
            .header("X-GitHub-Api-Version", "2022-11-28")
            .config()
            .http_status_as_error(false)
            .timeout_global(Some(Duration::from_secs(15)))
            .build()
            .call()
            .map_err(|e| GithubError::Transport(e.to_string()))?;
        self.update_rate_limits(&resp);
        let status = resp.status().as_u16();
        let body = resp.body_mut().read_to_string().unwrap_or_default();
        if !(200..300).contains(&status) {
            return Err(GithubError::Http { status, body });
        }
        Ok(serde_json::from_str(&body)?)
    }

    /// Post a Commit Status with bounded exponential backoff retries (max 3 attempts) on 5xx/transport errors.
    pub fn post_commit_status(
        &self,
        repo: &str,
        sha: &str,
        state: &str,
        context: &str,
        description: &str,
        target_url: Option<&str>,
    ) -> Result<(), GithubError> {
        let token = self.token()?;
        let url = format!("{}/repos/{repo}/statuses/{sha}", self.api_base);
        let truncated_desc: String = description.chars().take(140).collect();

        let mut payload = serde_json::json!({
            "state": state,
            "context": context,
            "description": truncated_desc,
        });
        if let Some(turl) = target_url {
            payload["target_url"] = serde_json::Value::String(turl.to_string());
        }

        let mut last_err = None;
        for attempt in 0..3u32 {
            let res = ureq::post(&url)
                .header("Authorization", &format!("Bearer {token}"))
                .header("Accept", "application/vnd.github+json")
                .header("User-Agent", "actflow/0.1")
                .header("X-GitHub-Api-Version", "2022-11-28")
                .config()
                .http_status_as_error(false)
                .timeout_global(Some(Duration::from_secs(15)))
                .build()
                .send_json(&payload);

            match res {
                Ok(mut resp) => {
                    self.update_rate_limits(&resp);
                    let status = resp.status().as_u16();
                    if (200..300).contains(&status) {
                        return Ok(());
                    }
                    let body = resp.body_mut().read_to_string().unwrap_or_default();
                    let err = GithubError::Http { status, body };
                    if status >= 500 && attempt < 2 {
                        last_err = Some(err);
                        std::thread::sleep(Duration::from_millis(300 * (1 << attempt)));
                        continue;
                    }
                    return Err(err);
                }
                Err(e) => {
                    last_err = Some(GithubError::Transport(e.to_string()));
                    if attempt < 2 {
                        std::thread::sleep(Duration::from_millis(300 * (1 << attempt)));
                        continue;
                    }
                }
            }
        }
        Err(last_err.unwrap_or_else(|| GithubError::Transport("unknown retry error".to_string())))
    }
}

fn parse_next_link(header: &str) -> Option<String> {
    for part in header.split(',') {
        let mut segments = part.split(';').map(str::trim);
        let url_part = segments.next()?;
        if segments.any(|s| s == "rel=\"next\"") {
            return url_part
                .strip_prefix('<')
                .and_then(|s| s.strip_suffix('>'))
                .map(ToString::to_string);
        }
    }
    None
}

// ---- Modorch Initiator & Factory ----

pub struct GithubApiFactory {
    config: Arc<TakeoverConfig>,
}

impl GithubApiFactory {
    pub fn new(config: Arc<TakeoverConfig>) -> Self {
        Self { config }
    }
}

impl InitiatorFactory for GithubApiFactory {
    fn descriptor(&self) -> ComponentDescriptor {
        ComponentDescriptor::new(ComponentRef::initiator(component_id::GITHUB))
    }

    fn create(&self, _config: &modorch::ComponentConfig) -> FrameworkResult<Box<dyn Initiator>> {
        Ok(Box::new(GithubApiInitiator {
            config: self.config.clone(),
            service: None,
        }))
    }
}

pub struct GithubApiInitiator {
    config: Arc<TakeoverConfig>,
    service: Option<Arc<GithubApiService>>,
}

#[async_trait]
impl Lifecycle for GithubApiInitiator {
    async fn setup(&mut self, _ctx: &SetupContext) -> FrameworkResult<()> {
        self.service = Some(Arc::new(GithubApiService::new(&self.config)));
        Ok(())
    }

    async fn teardown(&mut self, _ctx: &ShutdownContext) -> FrameworkResult<()> {
        self.service = None;
        Ok(())
    }
}

impl Initiator for GithubApiInitiator {
    fn descriptor(&self) -> ComponentDescriptor {
        ComponentDescriptor::new(ComponentRef::initiator(component_id::GITHUB))
    }

    fn export_services(&self, publisher: &mut ServicePublisher) -> FrameworkResult<()> {
        let svc = self
            .service
            .clone()
            .ok_or_else(|| FrameworkError::ServiceUnavailable(SERVICE_NAME.to_string()))?;
        publisher.publish(SERVICE_NAME, svc)
    }
}
