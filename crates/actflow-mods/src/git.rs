use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex};

use actflow_proto::{
    EventName, RepoCatalogDto, RepoWorkflowInfoDto, RepoWorkflowInputDto, TakeoverConfig,
    component_id, validate_repo_slug,
};
use base64::Engine;
use modorch::prelude::*;
use modorch::{FrameworkError, FrameworkResult, ServicePublisher};
use serde::{Deserialize, Serialize};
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

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
struct CachedActionRef {
    sha: String,
    resolved_at_secs: i64,
}

/// Resolved Git target metadata for manual triggers (Web UI & CLI `--repo`).
#[derive(Clone, Debug)]
pub struct ResolvedManualTarget {
    pub event_name: EventName,
    pub ref_name: String,
    pub head_sha: String,
    pub checkout_sha: String,
    pub default_branch: String,
}

/// Manages local shared bare repositories, transient worktrees/snapshots,
/// zero-quota local `git diff` path discovery, and credential-free Action snapshots.
pub struct GitPoolService {
    data_dir: PathBuf,
    github_token_env: String,
    action_ref_ttl_secs: u64,
    ref_cache_lock: Mutex<()>,
}

impl GitPoolService {
    pub fn new(data_dir: PathBuf, github_token_env: String) -> Self {
        Self {
            data_dir,
            github_token_env,
            action_ref_ttl_secs: 3600,
            ref_cache_lock: Mutex::new(()),
        }
    }

    pub fn with_action_ref_ttl_secs(mut self, ttl_secs: u64) -> Self {
        self.action_ref_ttl_secs = ttl_secs;
        self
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
            && let Some(token) =
                crate::pat_store::resolve_github_pat(&self.data_dir, &self.github_token_env)
        {
            let basic =
                base64::engine::general_purpose::STANDARD.encode(format!("x-access-token:{token}"));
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
        self.resolve_ref_to_commit(repo, &format!("refs/tags/{tag}"))
    }

    /// Resolve any branch ref, tag ref, PR ref, or commit SHA in the local bare repo to a 40-char commit SHA.
    pub fn resolve_ref_to_commit(&self, repo: &str, rev: &str) -> Result<String, GitError> {
        let bare = self.bare_repo_path(repo)?;
        let mut cmd = self.git_cmd(false);
        cmd.arg("-C")
            .arg(&bare)
            .args(["rev-parse", "--verify", &format!("{rev}^{{commit}}")]);
        let sha = self.run_git(cmd, "git rev-parse --verify ^{commit}")?;
        Ok(sha.trim().to_string())
    }

    /// Detect the local bare repo's default branch ref (`refs/heads/main` or `refs/heads/master`).
    pub fn detect_default_branch(&self, repo: &str) -> String {
        if self.resolve_ref_to_commit(repo, "refs/heads/main").is_ok() {
            "refs/heads/main".to_string()
        } else if self
            .resolve_ref_to_commit(repo, "refs/heads/master")
            .is_ok()
        {
            "refs/heads/master".to_string()
        } else {
            "refs/heads/main".to_string()
        }
    }

    /// Ensure the shared bare repository exists and is fetched, then resolve a manual trigger
    /// target (`branch`, `tag`, `pr`, or `sha`) into concrete 40-char commit SHAs.
    pub fn prepare_manual_target(
        &self,
        repo: &str,
        target_kind: &str,
        target_value: &str,
    ) -> Result<ResolvedManualTarget, GitError> {
        let raw_val = target_value.trim();
        if raw_val.is_empty() {
            return Err(GitError::CommandFailed {
                cmd: "prepare_manual_target".to_string(),
                stderr: "target value cannot be empty".to_string(),
            });
        }

        let (event_name, ref_name, head_sha, checkout_sha) = match target_kind {
            "pr" => {
                if !raw_val.bytes().all(|b| b.is_ascii_digit()) {
                    return Err(GitError::CommandFailed {
                        cmd: "prepare_manual_target".to_string(),
                        stderr: format!("invalid PR number '{raw_val}', expected digits"),
                    });
                }
                let head_spec = format!("+refs/pull/{raw_val}/head:refs/pull/{raw_val}/head");
                let merge_spec = format!("+refs/pull/{raw_val}/merge:refs/pull/{raw_val}/merge");
                if self
                    .ensure_and_fetch_bare(repo, &[&head_spec, &merge_spec])
                    .is_err()
                {
                    self.ensure_and_fetch_bare(repo, &[&head_spec])?;
                }
                let head_sha =
                    self.resolve_ref_to_commit(repo, &format!("refs/pull/{raw_val}/head"))?;
                let checkout_sha = self
                    .resolve_ref_to_commit(repo, &format!("refs/pull/{raw_val}/merge"))
                    .unwrap_or_else(|_| head_sha.clone());
                (
                    EventName::PullRequest,
                    format!("refs/pull/{raw_val}/merge"),
                    head_sha,
                    checkout_sha,
                )
            }
            "tag" => {
                let tag = raw_val.strip_prefix("refs/tags/").unwrap_or(raw_val);
                self.ensure_and_fetch_bare(repo, &[])?;
                let sha = self.resolve_ref_to_commit(repo, &format!("refs/tags/{tag}"))?;
                (
                    EventName::Push,
                    format!("refs/tags/{tag}"),
                    sha.clone(),
                    sha,
                )
            }
            "sha" => {
                self.ensure_and_fetch_bare(repo, &[])?;
                let sha = self.resolve_ref_to_commit(repo, raw_val)?;
                let def_br = self.detect_default_branch(repo);
                (EventName::WorkflowDispatch, def_br, sha.clone(), sha)
            }
            _ => {
                let branch = raw_val.strip_prefix("refs/heads/").unwrap_or(raw_val);
                self.ensure_and_fetch_bare(repo, &[])?;
                let sha = self.resolve_ref_to_commit(repo, &format!("refs/heads/{branch}"))?;
                (
                    EventName::WorkflowDispatch,
                    format!("refs/heads/{branch}"),
                    sha.clone(),
                    sha,
                )
            }
        };

        let default_branch = self.detect_default_branch(repo);
        Ok(ResolvedManualTarget {
            event_name,
            ref_name,
            head_sha,
            checkout_sha,
            default_branch,
        })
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

    /// Read a single file at `<sha>:<rel_path>` directly from the shared bare repository
    /// (used for resolving local Reusable Workflows `./.github/workflows/...` without a worktree).
    pub fn read_file_at_sha(
        &self,
        repo: &str,
        sha: &str,
        rel_path: &str,
    ) -> Result<String, GitError> {
        let bare = self.bare_repo_path(repo)?;
        let clean = rel_path.trim_start_matches("./").trim_start_matches('/');
        let mut cmd = self.git_cmd(false);
        cmd.arg("-C")
            .arg(&bare)
            .args(["show", &format!("{sha}:{clean}")]);
        self.run_git(cmd, "git show file")
    }

    /// Derive a detached transient worktree from the shared bare repository (Host backend).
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

    /// Materialize a self-contained, credential-free `.git` clone for Docker workspaces
    /// so in-container `git` commands (`rev-parse`, `ls-files`, `status`) work without
    /// mounting host bare repositories or leaking host paths/PATs.
    pub fn checkout_standalone_clone(
        &self,
        repo: &str,
        sha: &str,
        dest: &Path,
    ) -> Result<(), GitError> {
        let bare = self.bare_repo_path(repo)?;
        if dest.exists() {
            let _ = std::fs::remove_dir_all(dest);
        }
        if let Some(parent) = dest.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let mut clone = self.git_cmd(false);
        clone.args([
            "clone",
            "--no-checkout",
            "--no-hardlinks",
            "--local",
            bare.to_str().unwrap_or_default(),
            dest.to_str().unwrap_or_default(),
        ]);
        self.run_git(clone, "git clone --local standalone")?;

        let mut co = self.git_cmd(false);
        co.arg("-C")
            .arg(dest)
            .args(["checkout", "--detach", "--force", sha]);
        self.run_git(co, "git checkout --detach standalone")?;

        let public_origin = format!("https://github.com/{repo}.git");
        let mut set_url = self.git_cmd(false);
        set_url
            .arg("-C")
            .arg(dest)
            .args(["remote", "set-url", "origin", &public_origin]);
        self.run_git(set_url, "git remote set-url origin")?;
        Ok(())
    }

    /// Checkout a specific repository/ref into `dest` for `NativeShim::Checkout`
    /// supporting `with.repository`, `with.ref`, `with.path`, `with.clean`, and `with.submodules`.
    pub fn checkout_action_target(
        &self,
        repo: &str,
        git_ref: &str,
        dest: &Path,
        clean: bool,
        submodules: Option<&str>,
    ) -> Result<String, GitError> {
        self.checkout_action_target_with_mode(repo, git_ref, dest, clean, submodules, false)
    }

    /// Checkout a specific repository/ref into `dest`, optionally creating a standalone
    /// credential-free `.git` clone (for Docker container workspaces).
    pub fn checkout_action_target_with_mode(
        &self,
        repo: &str,
        git_ref: &str,
        dest: &Path,
        clean: bool,
        submodules: Option<&str>,
        standalone: bool,
    ) -> Result<String, GitError> {
        let bare = self.bare_repo_path(repo)?;
        if !bare.exists() {
            self.ensure_and_fetch_bare(repo, &[])?;
        }

        // Resolve ref against local bare repo; if missing, fetch once and retry.
        let resolve_in_bare = |target_ref: &str| -> Option<String> {
            let candidates = [
                format!("{target_ref}^{{commit}}"),
                format!("refs/heads/{target_ref}^{{commit}}"),
                format!("refs/tags/{target_ref}^{{commit}}"),
            ];
            for cand in candidates {
                let mut cmd = self.git_cmd(false);
                cmd.arg("-C")
                    .arg(&bare)
                    .args(["rev-parse", "--verify", &cand]);
                if let Ok(out) = self.run_git(cmd, "git rev-parse checkout ref") {
                    let s = out.trim().to_string();
                    if !s.is_empty() {
                        return Some(s);
                    }
                }
            }
            None
        };

        let resolved_sha = match resolve_in_bare(git_ref) {
            Some(sha) => sha,
            None => {
                let extra = format!("{git_ref}:refs/actflow/checkout-tmp");
                let _ = self.ensure_and_fetch_bare(repo, &[extra.as_str()]);
                resolve_in_bare(git_ref)
                    .or_else(|| resolve_in_bare("refs/actflow/checkout-tmp"))
                    .ok_or_else(|| GitError::CommandFailed {
                        cmd: "git rev-parse".to_string(),
                        stderr: format!("unable to resolve ref '{git_ref}' in {repo}"),
                    })?
            }
        };

        if clean && dest.exists() {
            let _ = std::fs::remove_dir_all(dest);
        }
        if let Some(parent) = dest.parent() {
            std::fs::create_dir_all(parent)?;
        }

        // Use standalone credential-free clone for Docker, detached worktree for Host.
        if !dest.exists() {
            if standalone {
                self.checkout_standalone_clone(repo, &resolved_sha, dest)?;
            } else {
                let mut cmd = self.git_cmd(false);
                cmd.arg("-C").arg(&bare).args([
                    "worktree",
                    "add",
                    "--detach",
                    "--force",
                    dest.to_str().unwrap_or_default(),
                    &resolved_sha,
                ]);
                self.run_git(cmd, "git worktree add target")?;
            }
        } else {
            let mut cmd = self.git_cmd(false);
            cmd.arg("-C")
                .arg(dest)
                .args(["checkout", "--force", &resolved_sha]);
            self.run_git(cmd, "git checkout target")?;
        }

        if let Some(sub_mode) = submodules {
            let norm = sub_mode.trim().to_ascii_lowercase();
            if norm == "true" || norm == "recursive" {
                let mut sm = self.git_cmd(true);
                sm.arg("-C")
                    .arg(dest)
                    .args(["submodule", "update", "--init"]);
                if norm == "recursive" {
                    sm.arg("--recursive");
                }
                self.run_git(sm, "git submodule update")?;
            }
        }

        Ok(resolved_sha)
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
        if !bare.exists() {
            return Err(GitError::CommandFailed {
                cmd: "read_bare_workflows".to_string(),
                stderr: format!("bare repo not initialized for {repo}"),
            });
        }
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

    /// Zero-network catalog discovery of branches, tags, workflows, jobs, and `workflow_dispatch.inputs`
    /// directly from a project's local bare repository.
    pub fn discover_repo_catalog(&self, repo: &str) -> Result<RepoCatalogDto, GitError> {
        let bare = self.bare_repo_path(repo)?;
        if !bare.exists() {
            return Ok(RepoCatalogDto {
                repo: repo.to_string(),
                bare_exists: false,
                default_branch: "main".to_string(),
                branches: Vec::new(),
                tags: Vec::new(),
                workflows: Vec::new(),
            });
        }

        let list_refs = |prefix: &str| -> Vec<String> {
            let mut cmd = self.git_cmd(false);
            cmd.arg("-C").arg(&bare).args([
                "for-each-ref",
                "--sort=-committerdate",
                "--format=%(refname:short)",
                prefix,
            ]);
            self.run_git(cmd, "git for-each-ref")
                .map(|out| {
                    out.lines()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .take(50)
                        .map(ToString::to_string)
                        .collect()
                })
                .unwrap_or_default()
        };

        let branches = list_refs("refs/heads");
        let tags = list_refs("refs/tags");
        let detected = self.detect_default_branch(repo);
        let detected_short = detected.strip_prefix("refs/heads/").unwrap_or(&detected);
        let default_branch = if branches.iter().any(|b| b == detected_short) {
            detected_short.to_string()
        } else {
            branches
                .first()
                .cloned()
                .unwrap_or_else(|| detected_short.to_string())
        };

        let mut workflows = Vec::new();
        if let Ok(head_sha) =
            self.resolve_ref_to_commit(repo, &format!("refs/heads/{default_branch}"))
            && let Ok(files) = self.read_bare_workflows(repo, &head_sha, &[])
        {
            for (file, yaml) in files {
                let Ok(ir) = actflow_workflow::WorkflowIr::parse_yaml(&yaml) else {
                    continue;
                };
                let name = ir.display_name(&file).to_string();
                let jobs = ir.jobs.keys().cloned().collect();
                let inputs = ir
                    .on
                    .get("workflow_dispatch")
                    .map(|spec| {
                        spec.inputs
                            .iter()
                            .map(|(inp_name, inp)| RepoWorkflowInputDto {
                                name: inp_name.clone(),
                                input_type: inp
                                    .value_type
                                    .clone()
                                    .unwrap_or_else(|| "string".to_string()),
                                default_value: inp
                                    .default
                                    .as_ref()
                                    .map(actflow_workflow::value_to_string)
                                    .unwrap_or_default(),
                                required: inp.required,
                                description: inp.description.clone().unwrap_or_default(),
                                options: inp.options.clone(),
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                workflows.push(RepoWorkflowInfoDto {
                    file,
                    name,
                    jobs,
                    inputs,
                });
            }
        }

        Ok(RepoCatalogDto {
            repo: repo.to_string(),
            bare_exists: true,
            default_branch,
            branches,
            tags,
            workflows,
        })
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

    fn ref_cache_path(&self) -> PathBuf {
        self.actions_dir().join(".ref_cache.json")
    }

    fn read_cached_action_ref(&self, cache_key: &str) -> Option<String> {
        let _guard = self.ref_cache_lock.lock().ok()?;
        let raw = std::fs::read_to_string(self.ref_cache_path()).ok()?;
        let map: BTreeMap<String, CachedActionRef> = serde_json::from_str(&raw).ok()?;
        let entry = map.get(cache_key)?;
        let now = chrono::Utc::now().timestamp();
        if self.action_ref_ttl_secs > 0
            && now.saturating_sub(entry.resolved_at_secs) < self.action_ref_ttl_secs as i64
            && !entry.sha.is_empty()
        {
            Some(entry.sha.clone())
        } else {
            None
        }
    }

    fn write_cached_action_ref(&self, cache_key: &str, sha: &str) {
        let Ok(_guard) = self.ref_cache_lock.lock() else {
            return;
        };
        let path = self.ref_cache_path();
        let mut map: BTreeMap<String, CachedActionRef> = std::fs::read_to_string(&path)
            .ok()
            .and_then(|s| serde_json::from_str(&s).ok())
            .unwrap_or_default();
        map.insert(
            cache_key.to_string(),
            CachedActionRef {
                sha: sha.to_string(),
                resolved_at_secs: chrono::Utc::now().timestamp(),
            },
        );
        if let Some(parent) = path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        if let Ok(body) = serde_json::to_string_pretty(&map) {
            let tmp = path.with_extension("json.tmp");
            if std::fs::write(&tmp, body).is_ok() {
                let _ = std::fs::rename(&tmp, &path);
            }
        }
    }

    /// Resolve and materialize a remote action (`owner/repo@ref` or `owner/repo/sub@ref`)
    /// into `<data_dir>/actions/<owner>/<repo>/<resolved_sha>/` with `.git/` stripped so
    /// zero PAT credentials ever exist inside the read-only mounted actions directory.
    /// Mutable refs (tags/branches like `@v4`) honor `action_ref_ttl_secs` local cache before
    /// re-validating via `git ls-remote`.
    pub fn resolve_remote_action(
        &self,
        owner_repo: &str,
        git_ref: &str,
    ) -> Result<(String, PathBuf), GitError> {
        validate_repo_slug(owner_repo)
            .map_err(|_| GitError::InvalidRepo(owner_repo.to_string()))?;
        let remote_url = format!("https://github.com/{owner_repo}.git");
        let cache_key = format!("{owner_repo}@{git_ref}");

        // Resolve ref to 40-char commit SHA via TTL cache or `git ls-remote` unless already a 40-hex SHA.
        let sha = if git_ref.len() == 40 && git_ref.bytes().all(|b| b.is_ascii_hexdigit()) {
            git_ref.to_ascii_lowercase()
        } else if let Some(cached_sha) = self.read_cached_action_ref(&cache_key)
            && self
                .actions_dir()
                .join(owner_repo)
                .join(&cached_sha)
                .exists()
        {
            cached_sha
        } else {
            let mut ls = self.git_cmd(true);
            ls.args(["ls-remote", &remote_url, git_ref]);
            let out = self.run_git(ls, "git ls-remote action")?;
            let resolved = out
                .lines()
                .next()
                .and_then(|l| l.split_whitespace().next())
                .map(ToString::to_string)
                .ok_or_else(|| GitError::CommandFailed {
                    cmd: "git ls-remote".to_string(),
                    stderr: format!("unable to resolve ref '{git_ref}' for {owner_repo}"),
                })?;
            self.write_cached_action_ref(&cache_key, &resolved);
            resolved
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
        )
        .with_action_ref_ttl_secs(self.config.global.action_ref_ttl_secs);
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn action_ref_ttl_cache_resolves_offline_when_fresh() {
        let tmp = std::env::temp_dir().join(format!("actflow-git-ttl-{}", uuid::Uuid::new_v4()));
        let svc = GitPoolService::new(tmp.clone(), "ACTFLOW_TEST_TOKEN".to_string())
            .with_action_ref_ttl_secs(3600);
        svc.ensure_layout().unwrap();

        let fake_sha = "0123456789abcdef0123456789abcdef01234567";
        let cached_dir = svc.actions_dir().join("actions/demo").join(fake_sha);
        std::fs::create_dir_all(&cached_dir).unwrap();
        std::fs::write(cached_dir.join("action.yml"), "name: demo\n").unwrap();
        svc.write_cached_action_ref("actions/demo@v4", fake_sha);

        // Must resolve purely from local TTL cache without attempting network `git ls-remote`
        let (sha, path) = svc
            .resolve_remote_action("actions/demo", "v4")
            .expect("should hit warm TTL cache");
        assert_eq!(sha, fake_sha);
        assert_eq!(path, cached_dir);

        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn checkout_action_target_supports_branch_and_subdirectory_path() {
        let tmp = std::env::temp_dir().join(format!("actflow-git-co-{}", uuid::Uuid::new_v4()));
        let data_dir = tmp.join("data");
        let src_repo = tmp.join("src");
        std::fs::create_dir_all(&src_repo).unwrap();

        let run = |args: &[&str], dir: &Path| {
            let st = Command::new("git")
                .args(args)
                .current_dir(dir)
                .status()
                .unwrap();
            assert!(st.success(), "git {args:?} failed");
        };

        run(&["init", "-b", "main"], &src_repo);
        run(&["config", "user.email", "test@actflow.local"], &src_repo);
        run(&["config", "user.name", "ActFlow Test"], &src_repo);
        std::fs::write(src_repo.join("version.txt"), "main-v1\n").unwrap();
        run(&["add", "."], &src_repo);
        run(&["commit", "-m", "init"], &src_repo);
        run(&["checkout", "-b", "feature/sub"], &src_repo);
        std::fs::write(src_repo.join("version.txt"), "feature-v2\n").unwrap();
        run(&["add", "."], &src_repo);
        run(&["commit", "-m", "feat"], &src_repo);

        let svc = GitPoolService::new(data_dir.clone(), "ACTFLOW_TEST_TOKEN".to_string());
        svc.ensure_layout().unwrap();
        let bare = svc.bare_repo_path("example-org/demo").unwrap();
        std::fs::create_dir_all(bare.parent().unwrap()).unwrap();
        run(
            &[
                "clone",
                "--bare",
                src_repo.to_str().unwrap(),
                bare.to_str().unwrap(),
            ],
            &tmp,
        );

        let sub_dest = tmp.join("workspace/nested/sub");
        let sha = svc
            .checkout_action_target("example-org/demo", "feature/sub", &sub_dest, true, None)
            .expect("checkout feature/sub into nested path");
        assert_eq!(sha.len(), 40);
        assert_eq!(
            std::fs::read_to_string(sub_dest.join("version.txt")).unwrap(),
            "feature-v2\n"
        );

        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn read_bare_workflows_errors_when_missing_and_ref_resolution_works() {
        let tmp = std::env::temp_dir().join(format!("actflow-git-ref-{}", uuid::Uuid::new_v4()));
        let data_dir = tmp.join("data");
        let src_repo = tmp.join("src");
        std::fs::create_dir_all(&src_repo).unwrap();

        let svc = GitPoolService::new(data_dir, "ACTFLOW_TEST_TOKEN".to_string());
        svc.ensure_layout().unwrap();

        // Missing bare repo must return Err rather than silently empty workflows
        let missing = svc.read_bare_workflows("example-org/missing", "HEAD", &[]);
        assert!(missing.is_err(), "expected error for missing bare repo");

        let run = |args: &[&str], dir: &Path| {
            let st = Command::new("git")
                .args(args)
                .current_dir(dir)
                .status()
                .unwrap();
            assert!(st.success(), "git {args:?} failed");
        };

        run(&["init", "-b", "master"], &src_repo);
        run(&["config", "user.email", "test@actflow.local"], &src_repo);
        run(&["config", "user.name", "ActFlow Test"], &src_repo);
        std::fs::write(src_repo.join("README.md"), "hello\n").unwrap();
        run(&["add", "."], &src_repo);
        run(&["commit", "-m", "initial"], &src_repo);
        run(&["tag", "-a", "v1.0.0", "-m", "release v1"], &src_repo);

        let head_out = Command::new("git")
            .args(["rev-parse", "HEAD"])
            .current_dir(&src_repo)
            .output()
            .unwrap();
        let expected_sha = String::from_utf8_lossy(&head_out.stdout).trim().to_string();
        assert_eq!(expected_sha.len(), 40);

        let bare = svc.bare_repo_path("example-org/master-only").unwrap();
        std::fs::create_dir_all(bare.parent().unwrap()).unwrap();
        run(
            &[
                "clone",
                "--bare",
                src_repo.to_str().unwrap(),
                bare.to_str().unwrap(),
            ],
            &tmp,
        );

        assert_eq!(
            svc.detect_default_branch("example-org/master-only"),
            "refs/heads/master"
        );
        assert_eq!(
            svc.resolve_ref_to_commit("example-org/master-only", "refs/heads/master")
                .unwrap(),
            expected_sha
        );
        assert_eq!(
            svc.resolve_ref_to_commit("example-org/master-only", "refs/tags/v1.0.0")
                .unwrap(),
            expected_sha
        );
        assert_eq!(
            svc.resolve_ref_to_commit("example-org/master-only", &expected_sha[..7])
                .unwrap(),
            expected_sha
        );

        // When `main` exists, detect_default_branch prefers `refs/heads/main`
        run(&["branch", "main", "master"], &src_repo);
        let bare_main = svc.bare_repo_path("example-org/main-repo").unwrap();
        run(
            &[
                "clone",
                "--bare",
                src_repo.to_str().unwrap(),
                bare_main.to_str().unwrap(),
            ],
            &tmp,
        );
        assert_eq!(
            svc.detect_default_branch("example-org/main-repo"),
            "refs/heads/main"
        );

        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn checkout_standalone_clone_creates_self_contained_git_dir_without_host_pointer() {
        let tmp =
            std::env::temp_dir().join(format!("actflow-git-standalone-{}", uuid::Uuid::new_v4()));
        let data_dir = tmp.join("data");
        let src_repo = tmp.join("src");
        std::fs::create_dir_all(&src_repo).unwrap();

        let run = |args: &[&str], dir: &Path| {
            let st = Command::new("git")
                .args(args)
                .current_dir(dir)
                .status()
                .unwrap();
            assert!(st.success(), "git {args:?} failed");
        };

        run(&["init", "-b", "main"], &src_repo);
        run(&["config", "user.email", "test@actflow.local"], &src_repo);
        run(&["config", "user.name", "ActFlow Test"], &src_repo);
        std::fs::write(src_repo.join("hello.txt"), "world\n").unwrap();
        run(&["add", "."], &src_repo);
        run(&["commit", "-m", "init"], &src_repo);
        let head_out = Command::new("git")
            .args(["rev-parse", "HEAD"])
            .current_dir(&src_repo)
            .output()
            .unwrap();
        let expected_sha = String::from_utf8_lossy(&head_out.stdout).trim().to_string();

        let svc = GitPoolService::new(data_dir.clone(), "ACTFLOW_TEST_TOKEN".to_string());
        svc.ensure_layout().unwrap();
        let bare = svc.bare_repo_path("example-org/docker-demo").unwrap();
        std::fs::create_dir_all(bare.parent().unwrap()).unwrap();
        run(
            &[
                "clone",
                "--bare",
                src_repo.to_str().unwrap(),
                bare.to_str().unwrap(),
            ],
            &tmp,
        );

        let dest = tmp.join("workspace/job");
        svc.checkout_standalone_clone("example-org/docker-demo", &expected_sha, &dest)
            .expect("standalone clone should succeed");
        assert!(
            dest.join(".git").is_dir(),
            "expected self-contained .git dir"
        );

        // Remove bare repo completely to prove zero host-path dependency
        std::fs::remove_dir_all(&bare).unwrap();
        let rev_out = Command::new("git")
            .args(["-C", dest.to_str().unwrap(), "rev-parse", "HEAD"])
            .output()
            .unwrap();
        assert!(rev_out.status.success());
        assert_eq!(
            String::from_utf8_lossy(&rev_out.stdout).trim(),
            expected_sha
        );

        let ls_out = Command::new("git")
            .args(["-C", dest.to_str().unwrap(), "ls-files"])
            .output()
            .unwrap();
        assert!(ls_out.status.success());
        assert!(String::from_utf8_lossy(&ls_out.stdout).contains("hello.txt"));

        let url_out = Command::new("git")
            .args(["-C", dest.to_str().unwrap(), "remote", "get-url", "origin"])
            .output()
            .unwrap();
        assert!(url_out.status.success());
        assert_eq!(
            String::from_utf8_lossy(&url_out.stdout).trim(),
            "https://github.com/example-org/docker-demo.git"
        );

        let _ = std::fs::remove_dir_all(&tmp);
    }
}
