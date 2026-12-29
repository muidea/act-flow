use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;

use actflow_proto::{TakeoverConfig, component_id, validate_repo_slug};
use base64::Engine;
use modorch::prelude::*;
use modorch::{FrameworkError, FrameworkResult, ServicePublisher};
use thiserror::Error;

pub const SERVICE_NAME: &str = "git_pool";

#[derive(Debug, Error)]
pub enum GitError {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("git command failed ({cmd}): {stderr}")]
    CommandFailed { cmd: String, stderr: String },
    #[error("invalid repository '{0}'")]
    InvalidRepo(String),
}

#[derive(Clone, Debug)]
pub struct OrphanBareRepo {
    pub repo: String,
    pub path: PathBuf,
    pub size_bytes: u64,
}

/// Manages local shared bare repositories, transient worktrees/snapshots,
/// zero-quota local `git diff` path discovery, and credential-free Action snapshots.
pub struct GitPoolService {
    data_dir: PathBuf,
    github_token_env: String,
}

impl GitPoolService {
    pub fn new(data_dir: PathBuf, github_token_env: String) -> Self {
        Self {
            data_dir,
            github_token_env,
        }
    }

    pub fn repos_dir(&self) -> PathBuf {
        self.data_dir.join("repos")
    }

    pub fn workspaces_dir(&self) -> PathBuf {
        self.data_dir.join("workspaces")
    }

    pub fn scratch_dir(&self) -> PathBuf {
        self.data_dir.join("scratch")
    }

    pub fn runner_temp_dir(&self) -> PathBuf {
        self.data_dir.join("runner_temp")
    }

    pub fn actions_dir(&self) -> PathBuf {
        self.data_dir.join("actions")
    }

    pub fn logs_dir(&self) -> PathBuf {
        self.data_dir.join("logs")
    }

    pub fn bare_repo_path(&self, repo: &str) -> Result<PathBuf, GitError> {
        validate_repo_slug(repo).map_err(|_| GitError::InvalidRepo(repo.to_string()))?;
        Ok(self.repos_dir().join(format!("{repo}.git")))
    }

    pub fn ensure_layout(&self) -> Result<(), GitError> {
        for dir in [
            self.repos_dir(),
            self.workspaces_dir(),
            self.scratch_dir(),
            self.runner_temp_dir(),
            self.actions_dir(),
            self.logs_dir(),
            self.data_dir.join("cache").join("blobs"),
            self.data_dir.join("artifacts"),
        ] {
            std::fs::create_dir_all(dir)?;
        }
        Ok(())
    }

    /// Build a `git` command with optional transient `http.extraheader` auth (never written to `.git/config`).
    fn git_cmd(&self, with_auth: bool) -> Command {
        let mut cmd = Command::new("git");
        cmd.env("GIT_TERMINAL_PROMPT", "0");
        if with_auth
            && let Ok(token) = std::env::var(&self.github_token_env)
            && !token.trim().is_empty()
        {
            let basic = base64::engine::general_purpose::STANDARD
                .encode(format!("x-access-token:{}", token.trim()));
            cmd.arg("-c")
                .arg(format!("http.extraheader=AUTHORIZATION: basic {basic}"));
        }
        cmd
    }

    fn run_git(&self, mut cmd: Command, desc: &str) -> Result<String, GitError> {
        let output = cmd.output()?;
        if !output.status.success() {
            return Err(GitError::CommandFailed {
                cmd: desc.to_string(),
                stderr: String::from_utf8_lossy(&output.stderr).trim().to_string(),
            });
        }
        Ok(String::from_utf8_lossy(&output.stdout).to_string())
    }

    /// Ensure the shared bare repository exists and incrementally fetch refs (`--prune`).
    pub fn ensure_and_fetch_bare(
        &self,
        repo: &str,
        extra_refspecs: &[&str],
    ) -> Result<PathBuf, GitError> {
        let bare = self.bare_repo_path(repo)?;
        let remote_url = format!("https://github.com/{repo}.git");
        if !bare.exists() {
            if let Some(parent) = bare.parent() {
                std::fs::create_dir_all(parent)?;
            }
            let mut cmd = self.git_cmd(true);
            cmd.args(["init", "--bare", bare.to_str().unwrap_or_default()]);
            self.run_git(cmd, "git init --bare")?;
            let mut set_remote = self.git_cmd(false);
            set_remote
                .arg("-C")
                .arg(&bare)
                .args(["remote", "add", "origin", &remote_url]);
            self.run_git(set_remote, "git remote add origin")?;
        }
        let mut fetch = self.git_cmd(true);
        fetch.arg("-C").arg(&bare).args([
            "fetch",
            "--prune",
            "--no-tags",
            "origin",
            "+refs/heads/*:refs/heads/*",
            "+refs/tags/*:refs/tags/*",
        ]);
        for spec in extra_refspecs {
            fetch.arg(spec);
        }
        self.run_git(fetch, "git fetch bare")?;
        Ok(bare)
    }

    /// Dereference an annotated or lightweight tag to its underlying commit SHA (`<tag>^{commit}`).
    pub fn deref_tag_to_commit(&self, repo: &str, tag: &str) -> Result<String, GitError> {
        let bare = self.bare_repo_path(repo)?;
        let mut cmd = self.git_cmd(false);
        cmd.arg("-C")
            .arg(&bare)
            .args(["rev-parse", &format!("refs/tags/{tag}^{{commit}}")]);
        let sha = self.run_git(cmd, "git rev-parse tag^{commit}")?;
        Ok(sha.trim().to_string())
    }

    /// Check whether a PR merge commit's parents include the expected `head_sha`.
    pub fn merge_commit_contains_parent(
        &self,
        repo: &str,
        merge_sha: &str,
        head_sha: &str,
    ) -> Result<bool, GitError> {
        let bare = self.bare_repo_path(repo)?;
        let mut cmd = self.git_cmd(false);
        cmd.arg("-C")
            .arg(&bare)
            .args(["rev-list", "--parents", "-n", "1", merge_sha]);
        let out = self.run_git(cmd, "git rev-list --parents")?;
        Ok(out.split_whitespace().skip(1).any(|p| p == head_sha))
    }

    /// Compute changed file paths locally (zero GitHub API quota).
    /// Returns `None` if diff base is unavailable (new branch / force-push fallback) so callers
    /// can safely skip `paths:` pruning without missing triggers.
    pub fn compute_changed_paths(
        &self,
        repo: &str,
        prev_sha: Option<&str>,
        new_sha: &str,
        default_branch: Option<&str>,
    ) -> Result<Option<Vec<String>>, GitError> {
        let bare = self.bare_repo_path(repo)?;
        let base_ref = if let Some(prev) = prev_sha {
            // Verify `prev` exists and is an ancestor of `new_sha`
            let mut check = self.git_cmd(false);
            check
                .arg("-C")
                .arg(&bare)
                .args(["merge-base", "--is-ancestor", prev, new_sha]);
            if check.output().is_ok_and(|o| o.status.success()) {
                Some(prev.to_string())
            } else {
                None
            }
        } else {
            None
        };

        let effective_base = match base_ref {
            Some(b) => Some(b),
            None => {
                // Fallback to merge-base against default branch
                if let Some(def_branch) = default_branch {
                    let mut mb = self.git_cmd(false);
                    mb.arg("-C")
                        .arg(&bare)
                        .args(["merge-base", def_branch, new_sha]);
                    mb.output()
                        .ok()
                        .filter(|o| o.status.success())
                        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
                        .filter(|s| !s.is_empty())
                } else {
                    None
                }
            }
        };

        let Some(base) = effective_base else {
            return Ok(None);
        };

        let mut diff = self.git_cmd(false);
        diff.arg("-C")
            .arg(&bare)
            .args(["diff", "--name-only", &format!("{base}..{new_sha}")]);
        let out = self.run_git(diff, "git diff --name-only")?;
        let paths = out
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty())
            .map(ToString::to_string)
            .collect();
        Ok(Some(paths))
    }

    /// Derive a detached transient worktree from the shared bare repository.
    pub fn checkout_worktree(&self, repo: &str, sha: &str, dest: &Path) -> Result<(), GitError> {
        let bare = self.bare_repo_path(repo)?;
        if dest.exists() {
            let _ = std::fs::remove_dir_all(dest);
        }
        if let Some(parent) = dest.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let mut cmd = self.git_cmd(false);
        cmd.arg("-C").arg(&bare).args([
            "worktree",
            "add",
            "--detach",
            dest.to_str().unwrap_or_default(),
            sha,
        ]);
        self.run_git(cmd, "git worktree add")?;
        Ok(())
    }

    /// Snapshot a local working directory (including uncommitted edits, respecting `.gitignore`
    /// where `git ls-files` is available) into an isolated transient workspace without touching
    /// the developer's source directory.
    pub fn snapshot_local_dir(&self, source_dir: &Path, dest: &Path) -> Result<(), GitError> {
        if dest.exists() {
            std::fs::remove_dir_all(dest)?;
        }
        std::fs::create_dir_all(dest)?;

        // Prefer `git ls-files --cached --others --exclude-standard` when inside a git repo.
        let listed = Command::new("git")
            .arg("-C")
            .arg(source_dir)
            .args([
                "ls-files",
                "--cached",
                "--others",
                "--exclude-standard",
                "-z",
            ])
            .output();

        if let Ok(out) = listed
            && out.status.success()
        {
            for raw in out.stdout.split(|b| *b == 0) {
                if raw.is_empty() {
                    continue;
                }
                let rel = String::from_utf8_lossy(raw);
                let src = source_dir.join(rel.as_ref());
                if src.is_file() {
                    let dst = dest.join(rel.as_ref());
                    if let Some(parent) = dst.parent() {
                        std::fs::create_dir_all(parent)?;
                    }
                    std::fs::copy(&src, &dst)?;
                }
            }
            return Ok(());
        }

        // Fallback recursive copy skipping `.git` and `target`.
        copy_dir_filtered(source_dir, dest)
    }

    /// Read workflow YAML files from a local working directory (`.github/workflows/*.yml|yaml`).
    pub fn read_local_workflows(
        &self,
        source_dir: &Path,
        workflow_filter: Option<&str>,
    ) -> Result<Vec<(String, String)>, GitError> {
        let wf_dir = source_dir.join(".github").join("workflows");
        if !wf_dir.is_dir() {
            return Ok(Vec::new());
        }
        let mut out = Vec::new();
        for entry in std::fs::read_dir(&wf_dir)? {
            let entry = entry?;
            let path = entry.path();
            if !path.is_file() {
                continue;
            }
            let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            if !name.ends_with(".yml") && !name.ends_with(".yaml") {
                continue;
            }
            if let Some(wanted) = workflow_filter
                && name != wanted
                && format!(".github/workflows/{name}") != wanted
            {
                continue;
            }
            let content = std::fs::read_to_string(&path)?;
            out.push((format!(".github/workflows/{name}"), content));
        }
        out.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(out)
    }

    /// Read `.github/workflows/*.yml` directly from a commit inside the local bare repo.
    pub fn read_bare_workflows(
        &self,
        repo: &str,
        commit_sha: &str,
        whitelist: &[String],
    ) -> Result<Vec<(String, String)>, GitError> {
        let bare = self.bare_repo_path(repo)?;
        let mut ls = self.git_cmd(false);
        ls.arg("-C")
            .arg(&bare)
            .args(["ls-tree", "--name-only", commit_sha, ".github/workflows/"]);
        let Ok(listing) = self.run_git(ls, "git ls-tree workflows") else {
            return Ok(Vec::new());
        };
        let mut out = Vec::new();
        for rel in listing.lines().map(str::trim).filter(|l| !l.is_empty()) {
            if !rel.ends_with(".yml") && !rel.ends_with(".yaml") {
                continue;
            }
            let file_only = rel.rsplit('/').next().unwrap_or(rel);
            if !whitelist.is_empty() && !whitelist.iter().any(|w| w == file_only || w == rel) {
                continue;
            }
            let mut show = self.git_cmd(false);
            show.arg("-C")
                .arg(&bare)
                .args(["show", &format!("{commit_sha}:{rel}")]);
            if let Ok(content) = self.run_git(show, "git show workflow") {
                out.push((rel.to_string(), content));
            }
        }
        out.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(out)
    }

    /// Remove a transient worktree directory and prune bare-repo worktree bookkeeping.
    pub fn cleanup_worktree(
        &self,
        repo: Option<&str>,
        worktree_dir: &Path,
    ) -> Result<(), GitError> {
        if worktree_dir.exists() {
            std::fs::remove_dir_all(worktree_dir)?;
        }
        if let Some(r) = repo
            && let Ok(bare) = self.bare_repo_path(r)
            && bare.exists()
        {
            let mut cmd = self.git_cmd(false);
            cmd.arg("-C").arg(&bare).args(["worktree", "prune"]);
            let _ = cmd.output();
        }
        Ok(())
    }

    /// Clean all orphan transient directories under `workspaces/`, `scratch/`, `runner_temp/` for a run.
    pub fn cleanup_run_dirs(&self, run_id: &str) -> Result<(), GitError> {
        for base in [
            self.workspaces_dir(),
            self.scratch_dir(),
            self.runner_temp_dir(),
        ] {
            let target = base.join(run_id);
            if target.exists() {
                std::fs::remove_dir_all(&target)?;
            }
        }
        Ok(())
    }

    /// Run maintenance (`fetch_prune`, `gc_auto`, `purge_orphan_worktrees`) on a bare repo.
    /// Returns `(before_bytes, after_bytes)`.
    pub fn maintain_bare_repo(&self, repo: &str, action: &str) -> Result<(u64, u64), GitError> {
        let bare = self.bare_repo_path(repo)?;
        if !bare.exists() {
            return Ok((0, 0));
        }
        let before = dir_size_bytes(&bare);
        match action {
            "fetch_prune" => {
                let mut cmd = self.git_cmd(true);
                cmd.arg("-C")
                    .arg(&bare)
                    .args(["fetch", "--prune", "origin"]);
                let _ = self.run_git(cmd, "git fetch --prune");
            }
            "gc_auto" => {
                let mut cmd = self.git_cmd(false);
                cmd.arg("-C").arg(&bare).args(["gc", "--auto"]);
                self.run_git(cmd, "git gc --auto")?;
            }
            "purge_orphan_worktrees" => {
                let mut cmd = self.git_cmd(false);
                cmd.arg("-C").arg(&bare).args(["worktree", "prune"]);
                self.run_git(cmd, "git worktree prune")?;
            }
            other => {
                return Err(GitError::CommandFailed {
                    cmd: other.to_string(),
                    stderr: "unsupported repo maintenance action".to_string(),
                });
            }
        }
        let after = dir_size_bytes(&bare);
        Ok((before, after))
    }

    pub fn bare_repo_size_bytes(&self, repo: &str) -> u64 {
        self.bare_repo_path(repo)
            .ok()
            .filter(|p| p.exists())
            .map(|p| dir_size_bytes(&p))
            .unwrap_or(0)
    }

    pub fn purge_bare_repo(&self, repo: &str) -> Result<u64, GitError> {
        let bare = self.bare_repo_path(repo)?;
        if !bare.exists() {
            return Ok(0);
        }
        let bytes = dir_size_bytes(&bare);
        std::fs::remove_dir_all(&bare)?;
        Ok(bytes)
    }

    /// Discover bare repositories under `<data_dir>/repos/` that are no longer in `active_repos`.
    pub fn list_orphan_repos(&self, active_repos: &[String]) -> Vec<OrphanBareRepo> {
        let mut out = Vec::new();
        let root = self.repos_dir();
        let Ok(owners) = std::fs::read_dir(&root) else {
            return out;
        };
        for owner_entry in owners.flatten() {
            let owner_path = owner_entry.path();
            if !owner_path.is_dir() {
                continue;
            }
            let Some(owner) = owner_path.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            let Ok(repos) = std::fs::read_dir(&owner_path) else {
                continue;
            };
            for repo_entry in repos.flatten() {
                let repo_path = repo_entry.path();
                if !repo_path.is_dir() {
                    continue;
                }
                let Some(fname) = repo_path.file_name().and_then(|n| n.to_str()) else {
                    continue;
                };
                let Some(name) = fname.strip_suffix(".git") else {
                    continue;
                };
                let slug = format!("{owner}/{name}");
                if !active_repos.iter().any(|a| a == &slug) {
                    out.push(OrphanBareRepo {
                        repo: slug,
                        size_bytes: dir_size_bytes(&repo_path),
                        path: repo_path,
                    });
                }
            }
        }
        out.sort_by(|a, b| a.repo.cmp(&b.repo));
        out
    }

    /// Resolve and materialize a remote action (`owner/repo@ref` or `owner/repo/sub@ref`)
    /// into `<data_dir>/actions/<owner>/<repo>/<resolved_sha>/` with `.git/` stripped so
    /// zero PAT credentials ever exist inside the read-only mounted actions directory.
    pub fn resolve_remote_action(
        &self,
        owner_repo: &str,
        git_ref: &str,
    ) -> Result<(String, PathBuf), GitError> {
        validate_repo_slug(owner_repo)
            .map_err(|_| GitError::InvalidRepo(owner_repo.to_string()))?;
        let remote_url = format!("https://github.com/{owner_repo}.git");

        // Resolve ref to 40-char commit SHA via `git ls-remote` unless already a 40-hex SHA.
        let sha = if git_ref.len() == 40 && git_ref.bytes().all(|b| b.is_ascii_hexdigit()) {
            git_ref.to_ascii_lowercase()
        } else {
            let mut ls = self.git_cmd(true);
            ls.args(["ls-remote", &remote_url, git_ref]);
            let out = self.run_git(ls, "git ls-remote action")?;
            out.lines()
                .next()
                .and_then(|l| l.split_whitespace().next())
                .map(ToString::to_string)
                .ok_or_else(|| GitError::CommandFailed {
                    cmd: "git ls-remote".to_string(),
                    stderr: format!("unable to resolve ref '{git_ref}' for {owner_repo}"),
                })?
        };

        let target = self.actions_dir().join(owner_repo).join(&sha);
        if target.exists() {
            return Ok((sha, target));
        }

        let staging = self
            .actions_dir()
            .join(format!(".staging-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&staging)?;

        let mut clone = self.git_cmd(true);
        clone.args([
            "clone",
            "--depth",
            "1",
            "--branch",
            git_ref,
            &remote_url,
            staging.to_str().unwrap_or_default(),
        ]);
        if self.run_git(clone, "git clone action").is_err() {
            // Fallback for direct SHA checkout
            let _ = std::fs::remove_dir_all(&staging);
            std::fs::create_dir_all(&staging)?;
            let mut init = self.git_cmd(false);
            init.arg("-C").arg(&staging).arg("init");
            self.run_git(init, "git init action staging")?;
            let mut fetch = self.git_cmd(true);
            fetch
                .arg("-C")
                .arg(&staging)
                .args(["fetch", "--depth", "1", &remote_url, &sha]);
            self.run_git(fetch, "git fetch action sha")?;
            let mut co = self.git_cmd(false);
            co.arg("-C").arg(&staging).args(["checkout", "FETCH_HEAD"]);
            self.run_git(co, "git checkout action sha")?;
        }

        // Security invariant: strip `.git/` completely so no config/PAT can leak into containers.
        let dot_git = staging.join(".git");
        if dot_git.exists() {
            std::fs::remove_dir_all(&dot_git)?;
        }

        if let Some(parent) = target.parent() {
            std::fs::create_dir_all(parent)?;
        }
        if !target.exists() {
            std::fs::rename(&staging, &target)?;
        } else {
            let _ = std::fs::remove_dir_all(&staging);
        }
        Ok((sha, target))
    }

    /// Detect HEAD SHA and current branch of a local git repository (`--local` mode).
    pub fn inspect_local_repo(&self, repo_dir: &Path) -> (String, String) {
        let sha = Command::new("git")
            .arg("-C")
            .arg(repo_dir)
            .args(["rev-parse", "HEAD"])
            .output()
            .ok()
            .filter(|o| o.status.success())
            .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
            .filter(|s| s.len() == 40)
            .unwrap_or_else(|| "0000000000000000000000000000000000000000".to_string());

        let branch = Command::new("git")
            .arg("-C")
            .arg(repo_dir)
            .args(["rev-parse", "--abbrev-ref", "HEAD"])
            .output()
            .ok()
            .filter(|o| o.status.success())
            .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
            .filter(|s| !s.is_empty() && s != "HEAD")
            .unwrap_or_else(|| "main".to_string());

        (sha, format!("refs/heads/{branch}"))
    }
}

pub fn dir_size_bytes(path: &Path) -> u64 {
    let mut total = 0u64;
    let Ok(entries) = std::fs::read_dir(path) else {
        return 0;
    };
    for entry in entries.flatten() {
        let p = entry.path();
        if let Ok(meta) = std::fs::symlink_metadata(&p) {
            if meta.is_file() {
                total = total.saturating_add(meta.len());
            } else if meta.is_dir() {
                total = total.saturating_add(dir_size_bytes(&p));
            }
        }
    }
    total
}

fn copy_dir_filtered(src: &Path, dst: &Path) -> Result<(), GitError> {
    std::fs::create_dir_all(dst)?;
    for entry in std::fs::read_dir(src)? {
        let entry = entry?;
        let name = entry.file_name();
        if name == ".git" || name == "target" || name == "node_modules" {
            continue;
        }
        let from = entry.path();
        let to = dst.join(&name);
        if from.is_dir() {
            copy_dir_filtered(&from, &to)?;
        } else if from.is_file() {
            std::fs::copy(&from, &to)?;
        }
    }
    Ok(())
}

// ---- Modorch Initiator & Factory ----

pub struct GitPoolFactory {
    config: Arc<TakeoverConfig>,
}

impl GitPoolFactory {
    pub fn new(config: Arc<TakeoverConfig>) -> Self {
        Self { config }
    }
}

impl InitiatorFactory for GitPoolFactory {
    fn descriptor(&self) -> ComponentDescriptor {
        ComponentDescriptor::new(ComponentRef::initiator(component_id::GIT))
    }

    fn create(&self, _config: &modorch::ComponentConfig) -> FrameworkResult<Box<dyn Initiator>> {
        Ok(Box::new(GitPoolInitiator {
            config: self.config.clone(),
            service: None,
        }))
    }
}

pub struct GitPoolInitiator {
    config: Arc<TakeoverConfig>,
    service: Option<Arc<GitPoolService>>,
}

#[async_trait]
impl Lifecycle for GitPoolInitiator {
    async fn setup(&mut self, _ctx: &SetupContext) -> FrameworkResult<()> {
        let svc = GitPoolService::new(
            self.config.resolved_data_dir(),
            self.config.github.token_env.clone(),
        );
        svc.ensure_layout().map_err(|e| {
            FrameworkError::InvalidConfig(format!("failed to prepare data_dir: {e}"))
        })?;
        self.service = Some(Arc::new(svc));
        Ok(())
    }

    async fn teardown(&mut self, _ctx: &ShutdownContext) -> FrameworkResult<()> {
        self.service = None;
        Ok(())
    }
}

impl Initiator for GitPoolInitiator {
    fn descriptor(&self) -> ComponentDescriptor {
        ComponentDescriptor::new(ComponentRef::initiator(component_id::GIT))
    }

    fn export_services(&self, publisher: &mut ServicePublisher) -> FrameworkResult<()> {
        let svc = self
            .service
            .clone()
            .ok_or_else(|| FrameworkError::ServiceUnavailable(SERVICE_NAME.to_string()))?;
        publisher.publish(SERVICE_NAME, svc)
    }
}
