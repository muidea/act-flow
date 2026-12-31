use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Configuration loading and validation errors.
#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("failed to read config file {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("failed to parse TOML config: {0}")]
    Toml(#[from] toml::de::Error),
    #[error("invalid configuration: {0}")]
    Validation(String),
}

/// Top-level `takeover.toml` configuration.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct TakeoverConfig {
    pub global: GlobalConfig,
    pub github: GithubConfig,
    pub shims: ShimsConfig,
    pub runner: RunnerConfig,
    pub projects: Vec<ProjectConfig>,
    pub webhooks: Vec<WebhookConfig>,
}

/// Global runtime, port, storage, and recovery configuration.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct GlobalConfig {
    pub data_dir: String,
    pub max_concurrent_jobs: usize,
    pub poll_interval_secs: u64,
    pub stub_bind: String,
    pub ui_bind: String,
    pub public_base_url: Option<String>,
    pub allowed_origins: Vec<String>,
    pub admin_token_env: String,
    pub ui_readonly: bool,
    pub ui_public_readonly: bool,
    pub cache_max_bytes: u64,
    pub action_ref_ttl_secs: u64,
    #[serde(default = "default_log_retention_days")]
    pub log_retention_days: u64,
    #[serde(default = "default_artifact_retention_days")]
    pub artifact_retention_days: u64,
    #[serde(default = "default_max_run_history")]
    pub max_run_history: usize,
    #[serde(default = "default_maintenance_interval_secs")]
    pub maintenance_interval_secs: u64,
    pub recovery_policy: RecoveryPolicy,
}

fn default_log_retention_days() -> u64 {
    14
}

fn default_artifact_retention_days() -> u64 {
    30
}

fn default_max_run_history() -> usize {
    500
}

fn default_maintenance_interval_secs() -> u64 {
    3600
}

impl Default for GlobalConfig {
    fn default() -> Self {
        Self {
            data_dir: "$HOME/.local/share/actflow".to_string(),
            max_concurrent_jobs: 4,
            poll_interval_secs: 20,
            stub_bind: "127.0.0.1:0".to_string(),
            ui_bind: "127.0.0.1:9420".to_string(),
            public_base_url: Some("http://127.0.0.1:9420".to_string()),
            allowed_origins: Vec::new(),
            admin_token_env: "ACTFLOW_ADMIN_TOKEN".to_string(),
            ui_readonly: false,
            ui_public_readonly: true,
            cache_max_bytes: 20 * 1024 * 1024 * 1024,
            action_ref_ttl_secs: 3600,
            log_retention_days: default_log_retention_days(),
            artifact_retention_days: default_artifact_retention_days(),
            max_run_history: default_max_run_history(),
            maintenance_interval_secs: default_maintenance_interval_secs(),
            recovery_policy: RecoveryPolicy::MarkFailed,
        }
    }
}

/// Recovery strategy for dangling Preparing/Running tasks found after a crash.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RecoveryPolicy {
    #[default]
    MarkFailed,
    Requeue,
}

/// GitHub REST API integration configuration.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct GithubConfig {
    pub api_base: String,
    pub token_env: String,
    pub status_context_prefix: String,
}

impl Default for GithubConfig {
    fn default() -> Self {
        Self {
            api_base: "https://api.github.com".to_string(),
            token_env: "ACTFLOW_GITHUB_TOKEN".to_string(),
            status_context_prefix: "actflow".to_string(),
        }
    }
}

/// Native action shim toggles.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct ShimsConfig {
    pub native_checkout: bool,
}

impl Default for ShimsConfig {
    fn default() -> Self {
        Self {
            native_checkout: true,
        }
    }
}

/// Runner label routing and host execution profiles.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct RunnerConfig {
    pub labels: BTreeMap<String, LabelRoute>,
    pub host_profiles: BTreeMap<String, HostProfile>,
}

impl Default for RunnerConfig {
    fn default() -> Self {
        let mut labels = BTreeMap::new();
        labels.insert(
            "ubuntu-latest".to_string(),
            LabelRoute::Host {
                profile: "default".to_string(),
            },
        );
        labels.insert(
            "windows-latest".to_string(),
            LabelRoute::Skip {
                skipped_as_success: true,
            },
        );
        labels.insert(
            "macos-latest".to_string(),
            LabelRoute::Skip {
                skipped_as_success: true,
            },
        );
        let mut host_profiles = BTreeMap::new();
        host_profiles.insert("default".to_string(), HostProfile::default());
        Self {
            labels,
            host_profiles,
        }
    }
}

/// Transparent mapping from `runs-on` label to a local execution backend.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "backend", rename_all = "snake_case")]
pub enum LabelRoute {
    Host {
        #[serde(default = "default_profile_name")]
        profile: String,
    },
    Docker {
        #[serde(default)]
        image: String,
    },
    Skip {
        #[serde(default = "default_true")]
        skipped_as_success: bool,
    },
}

fn default_profile_name() -> String {
    "default".to_string()
}

fn default_true() -> bool {
    true
}

/// Host process-group sandbox execution profile.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct HostProfile {
    pub shell: String,
    pub extra_path: Vec<String>,
    pub inherit_host_env: bool,
    pub allow_env_keys: Vec<String>,
    #[serde(default = "default_true")]
    pub isolate_tool_homes: bool,
}

impl Default for HostProfile {
    fn default() -> Self {
        Self {
            shell: "bash".to_string(),
            extra_path: vec![
                "$HOME/.cargo/bin".to_string(),
                "/usr/local/go/bin".to_string(),
            ],
            inherit_host_env: false,
            allow_env_keys: vec![
                "HOME".to_string(),
                "USER".to_string(),
                "LANG".to_string(),
                "LC_ALL".to_string(),
                "RUSTUP_HOME".to_string(),
                "CARGO_HOME".to_string(),
                "GOPATH".to_string(),
            ],
            isolate_tool_homes: true,
        }
    }
}

/// Outbound webhook payload adapter format.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WebhookAdapter {
    #[default]
    Generic,
    TaskflowDraft,
    TaskflowTodo,
}

impl WebhookAdapter {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Generic => "generic",
            Self::TaskflowDraft => "taskflow_draft",
            Self::TaskflowTodo => "taskflow_todo",
        }
    }

    pub fn parse_str(s: &str) -> Option<Self> {
        match s {
            "generic" => Some(Self::Generic),
            "taskflow_draft" => Some(Self::TaskflowDraft),
            "taskflow_todo" => Some(Self::TaskflowTodo),
            _ => None,
        }
    }
}

/// Subscribed lifecycle event emitted to outbound webhooks.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum WebhookEvent {
    #[serde(rename = "run.succeeded")]
    RunSucceeded,
    #[default]
    #[serde(rename = "run.failed")]
    RunFailed,
    #[serde(rename = "run.cancelled")]
    RunCancelled,
    #[serde(rename = "job.waiting_approval")]
    JobWaitingApproval,
    #[serde(rename = "job.approval_decided")]
    JobApprovalDecided,
}

impl WebhookEvent {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::RunSucceeded => "run.succeeded",
            Self::RunFailed => "run.failed",
            Self::RunCancelled => "run.cancelled",
            Self::JobWaitingApproval => "job.waiting_approval",
            Self::JobApprovalDecided => "job.approval_decided",
        }
    }

    pub fn parse_str(s: &str) -> Option<Self> {
        match s {
            "run.succeeded" => Some(Self::RunSucceeded),
            "run.failed" => Some(Self::RunFailed),
            "run.cancelled" => Some(Self::RunCancelled),
            "job.waiting_approval" => Some(Self::JobWaitingApproval),
            "job.approval_decided" => Some(Self::JobApprovalDecided),
            _ => None,
        }
    }
}

fn default_webhook_timeout_secs() -> u64 {
    10
}

fn default_webhook_max_attempts() -> u32 {
    5
}

/// Outbound webhook subscription defined in `takeover.toml` (`[[webhooks]]`).
/// Plaintext bearer tokens and HMAC secrets are forbidden in TOML; use `token_env` / `hmac_secret_env`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct WebhookConfig {
    pub id: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
    pub adapter: WebhookAdapter,
    pub url: String,
    pub repos: Vec<String>,
    pub events: Vec<WebhookEvent>,
    pub token_env: Option<String>,
    pub hmac_secret_env: Option<String>,
    #[serde(default = "default_webhook_timeout_secs")]
    pub timeout_secs: u64,
    #[serde(default = "default_webhook_max_attempts")]
    pub max_attempts: u32,
    pub options: BTreeMap<String, String>,
}

impl Default for WebhookConfig {
    fn default() -> Self {
        Self {
            id: String::new(),
            enabled: true,
            adapter: WebhookAdapter::Generic,
            url: String::new(),
            repos: Vec::new(),
            events: vec![WebhookEvent::RunFailed],
            token_env: None,
            hmac_secret_env: None,
            timeout_secs: default_webhook_timeout_secs(),
            max_attempts: default_webhook_max_attempts(),
            options: BTreeMap::new(),
        }
    }
}

/// Security policy for external fork pull requests.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ForkPrPolicy {
    #[default]
    Skip,
    RequireManual,
    AllowNoSecrets,
}

impl ForkPrPolicy {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Skip => "skip",
            Self::RequireManual => "require_manual",
            Self::AllowNoSecrets => "allow_no_secrets",
        }
    }

    pub fn parse_str(s: &str) -> Option<Self> {
        match s {
            "skip" => Some(Self::Skip),
            "require_manual" => Some(Self::RequireManual),
            "allow_no_secrets" => Some(Self::AllowNoSecrets),
            _ => None,
        }
    }
}

/// Protected deployment environment configuration (Phase 2 Environments approval gate).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct EnvironmentConfig {
    pub require_approval: bool,
    /// Environment-scoped secret references (`env:HOST_ENV_NAME` only, never plaintext).
    pub secrets: BTreeMap<String, String>,
    /// Environment-scoped plain variables overriding project vars when executing in this environment.
    pub vars: BTreeMap<String, String>,
}

/// Bootstrap project specification from `takeover.toml`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct ProjectConfig {
    pub repo: String,
    pub enabled: bool,
    pub branches: Vec<String>,
    pub tags: Vec<String>,
    pub poll_prs: bool,
    pub fork_pr_policy: ForkPrPolicy,
    pub workflows: Vec<String>,
    pub cancel_in_progress: bool,
    pub secrets: BTreeMap<String, String>,
    pub vars: BTreeMap<String, String>,
    pub environments: BTreeMap<String, EnvironmentConfig>,
}

impl Default for ProjectConfig {
    fn default() -> Self {
        Self {
            repo: String::new(),
            enabled: true,
            branches: vec!["main".to_string(), "master".to_string()],
            tags: Vec::new(),
            poll_prs: true,
            fork_pr_policy: ForkPrPolicy::Skip,
            workflows: Vec::new(),
            cancel_in_progress: true,
            secrets: BTreeMap::new(),
            vars: BTreeMap::new(),
            environments: BTreeMap::new(),
        }
    }
}

impl TakeoverConfig {
    /// Load and validate a `takeover.toml` file from disk.
    pub fn load_from_path(path: &Path) -> Result<Self, ConfigError> {
        let raw = std::fs::read_to_string(path).map_err(|source| ConfigError::Io {
            path: path.to_path_buf(),
            source,
        })?;
        let mut cfg: Self = toml::from_str(&raw)?;
        for proj in &mut cfg.projects {
            proj.repo = normalize_repo_slug(&proj.repo)?;
        }
        cfg.validate()?;
        Ok(cfg)
    }

    /// Resolve expanded `data_dir` path (`~` and `$HOME`).
    pub fn resolved_data_dir(&self) -> PathBuf {
        expand_env_path(&self.global.data_dir)
    }

    /// Validate configuration invariants before starting any component.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.global.max_concurrent_jobs == 0 {
            return Err(ConfigError::Validation(
                "global.max_concurrent_jobs must be >= 1".to_string(),
            ));
        }
        if self.global.poll_interval_secs == 0 {
            return Err(ConfigError::Validation(
                "global.poll_interval_secs must be >= 1".to_string(),
            ));
        }
        if self
            .global
            .stub_bind
            .parse::<std::net::SocketAddr>()
            .is_err()
        {
            return Err(ConfigError::Validation(format!(
                "invalid global.stub_bind socket addr: {}",
                self.global.stub_bind
            )));
        }
        if self.global.ui_bind.parse::<std::net::SocketAddr>().is_err() {
            return Err(ConfigError::Validation(format!(
                "invalid global.ui_bind socket addr: {}",
                self.global.ui_bind
            )));
        }
        for (label, route) in &self.runner.labels {
            match route {
                LabelRoute::Host { profile } => {
                    if !self.runner.host_profiles.contains_key(profile) {
                        return Err(ConfigError::Validation(format!(
                            "runner label '{label}' references unknown host profile '{profile}'"
                        )));
                    }
                }
                LabelRoute::Docker { image } => {
                    if image.trim().is_empty() {
                        return Err(ConfigError::Validation(format!(
                            "runner label '{label}' docker route requires a non-empty image"
                        )));
                    }
                }
                LabelRoute::Skip { .. } => {}
            }
        }
        for proj in &self.projects {
            validate_repo_slug(&proj.repo)?;
            validate_secret_refs(&proj.secrets)?;
            for env_cfg in proj.environments.values() {
                validate_secret_refs(&env_cfg.secrets)?;
            }
        }
        let mut seen_webhooks = std::collections::BTreeSet::new();
        for wh in &self.webhooks {
            validate_webhook_config(wh)?;
            if !seen_webhooks.insert(wh.id.clone()) {
                return Err(ConfigError::Validation(format!(
                    "duplicate webhook id '{}'",
                    wh.id
                )));
            }
        }
        Ok(())
    }

    /// Whether any configured label route targets Docker.
    pub fn has_docker_backend(&self) -> bool {
        self.runner
            .labels
            .values()
            .any(|r| matches!(r, LabelRoute::Docker { .. }))
    }
}

/// Validate `owner/repo` format.
pub fn validate_repo_slug(repo: &str) -> Result<(), ConfigError> {
    let parts: Vec<&str> = repo.split('/').collect();
    let valid_part = |p: &str| {
        !p.is_empty()
            && p != "."
            && p != ".."
            && p.bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    };
    if parts.len() != 2 || !valid_part(parts[0]) || !valid_part(parts[1]) {
        return Err(ConfigError::Validation(format!(
            "invalid repository coordinate '{repo}', expected 'owner/repo'"
        )));
    }
    Ok(())
}

/// Normalize a GitHub repository input (plain `owner/repo[.git]`, SCP SSH `git@github.com:owner/repo.git`,
/// `ssh://`, `https://`, `http://`, `git://`, or `github.com/owner/repo[.git]`) into canonical `owner/repo`.
pub fn normalize_repo_slug(raw: &str) -> Result<String, ConfigError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(ConfigError::Validation(
            "repository coordinate cannot be empty".to_string(),
        ));
    }

    let check_github_host = |host: &str| -> Result<(), ConfigError> {
        let lower = host.to_ascii_lowercase();
        if lower != "github.com" && lower != "www.github.com" {
            return Err(ConfigError::Validation(format!(
                "unsupported git host '{host}', only github.com is supported"
            )));
        }
        Ok(())
    };

    let lower = trimmed.to_ascii_lowercase();
    let raw_path = if let Some(scheme_len) = ["https://", "http://", "ssh://", "git://"]
        .into_iter()
        .find(|p| lower.starts_with(p))
        .map(str::len)
    {
        let rest = &trimmed[scheme_len..];
        let Some((authority, path)) = rest.split_once('/') else {
            return Err(ConfigError::Validation(format!(
                "invalid repository URL '{trimmed}', expected 'owner/repo' path"
            )));
        };
        let host_port = authority.rsplit_once('@').map_or(authority, |(_, hp)| hp);
        let host = host_port.split_once(':').map_or(host_port, |(h, _)| h);
        check_github_host(host)?;
        path
    } else if !trimmed.contains("://")
        && let Some((user, after_at)) = trimmed.split_once('@')
        && !user.is_empty()
        && user
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        && let Some((host, path)) = after_at.split_once(':')
        && !host.is_empty()
        && !host.contains('/')
    {
        check_github_host(host)?;
        path
    } else if lower.starts_with("github.com/") {
        &trimmed["github.com/".len()..]
    } else if lower.starts_with("www.github.com/") {
        &trimmed["www.github.com/".len()..]
    } else {
        trimmed
    };

    let path = raw_path
        .strip_prefix('/')
        .unwrap_or(raw_path)
        .trim_end_matches('/');
    let parts: Vec<&str> = path.split('/').collect();
    if parts.len() != 2 {
        return Err(ConfigError::Validation(format!(
            "invalid repository coordinate '{trimmed}', expected 'owner/repo' or GitHub clone URL"
        )));
    }
    let owner = parts[0];
    let mut name = parts[1];
    if name.len() >= 4 && name[name.len() - 4..].eq_ignore_ascii_case(".git") {
        name = &name[..name.len() - 4];
    }
    let candidate = format!("{owner}/{name}");
    validate_repo_slug(&candidate)?;
    Ok(candidate)
}

/// Enforce that every project secret uses `env:HOST_ENV_NAME` reference syntax (zero plaintext).
pub fn validate_secret_refs(secrets: &BTreeMap<String, String>) -> Result<(), ConfigError> {
    for (k, v) in secrets {
        if !is_valid_env_ident(k) {
            return Err(ConfigError::Validation(format!(
                "invalid secret key identifier '{k}'"
            )));
        }
        let Some(env_name) = v.strip_prefix("env:") else {
            return Err(ConfigError::Validation(format!(
                "secret '{k}' must use 'env:HOST_ENV_NAME' reference syntax; plaintext secrets are forbidden"
            )));
        };
        if !is_valid_env_ident(env_name) {
            return Err(ConfigError::Validation(format!(
                "secret '{k}' references invalid environment variable name '{env_name}'"
            )));
        }
    }
    Ok(())
}

/// Validate webhook identifier (`[A-Za-z0-9._-]`, 1..=64 chars).
pub fn is_valid_webhook_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 64
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

/// Normalize and validate an env-var reference (`KEY` or `env:KEY`), rejecting plaintext literals.
pub fn normalize_env_key_ref(raw: &str, field: &str) -> Result<String, ConfigError> {
    let trimmed = raw.trim();
    let key = trimmed.strip_prefix("env:").unwrap_or(trimmed);
    if !is_valid_env_ident(key) {
        return Err(ConfigError::Validation(format!(
            "{field} must reference a valid environment variable name (KEY or env:KEY); plaintext secrets are forbidden"
        )));
    }
    Ok(key.to_string())
}

/// Validate an outbound webhook configuration (URL scheme, ID, bounds, env-ref secrets).
pub fn validate_webhook_config(wh: &WebhookConfig) -> Result<(), ConfigError> {
    if !is_valid_webhook_id(&wh.id) {
        return Err(ConfigError::Validation(format!(
            "invalid webhook id '{}': expected 1..=64 chars of [A-Za-z0-9._-]",
            wh.id
        )));
    }
    let url = wh.url.trim();
    if !(url.starts_with("http://") || url.starts_with("https://"))
        || url.chars().any(|c| c.is_whitespace() || c.is_control())
    {
        return Err(ConfigError::Validation(format!(
            "webhook '{}' url must start with http:// or https:// without whitespace",
            wh.id
        )));
    }
    if wh.timeout_secs == 0 || wh.timeout_secs > 120 {
        return Err(ConfigError::Validation(format!(
            "webhook '{}' timeout_secs must be within 1..=120",
            wh.id
        )));
    }
    if wh.max_attempts == 0 || wh.max_attempts > 20 {
        return Err(ConfigError::Validation(format!(
            "webhook '{}' max_attempts must be within 1..=20",
            wh.id
        )));
    }
    if let Some(tok_env) = wh.token_env.as_deref().filter(|s| !s.trim().is_empty()) {
        normalize_env_key_ref(tok_env, &format!("webhook '{}'.token_env", wh.id))?;
    }
    if let Some(hmac_env) = wh
        .hmac_secret_env
        .as_deref()
        .filter(|s| !s.trim().is_empty())
    {
        normalize_env_key_ref(hmac_env, &format!("webhook '{}'.hmac_secret_env", wh.id))?;
    }
    for repo in &wh.repos {
        validate_repo_slug(repo)?;
    }
    Ok(())
}

/// Validate POSIX-style environment variable identifier.
pub fn is_valid_env_ident(name: &str) -> bool {
    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    (first.is_ascii_alphabetic() || first == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// Expand leading `~`, `$HOME`, `%USERPROFILE%`, `%LOCALAPPDATA%`, `%APPDATA%`, and `%ProgramData%` in paths.
pub fn expand_env_path(raw: &str) -> PathBuf {
    let home = std::env::var("HOME")
        .or_else(|_| std::env::var("USERPROFILE"))
        .unwrap_or_else(|_| std::env::temp_dir().to_string_lossy().to_string());
    let mut expanded = if let Some(rest) = raw.strip_prefix("~/") {
        format!("{home}/{rest}")
    } else if raw == "~" {
        home.clone()
    } else {
        raw.replace("$HOME", &home).replace("%USERPROFILE%", &home)
    };
    for (token, env_key) in [
        ("$XDG_DATA_HOME", "XDG_DATA_HOME"),
        ("$XDG_CONFIG_HOME", "XDG_CONFIG_HOME"),
        ("%LOCALAPPDATA%", "LOCALAPPDATA"),
        ("%APPDATA%", "APPDATA"),
        ("%ProgramData%", "ProgramData"),
    ] {
        if expanded.contains(token)
            && let Ok(val) = std::env::var(env_key)
            && !val.trim().is_empty()
        {
            expanded = expanded.replace(token, &val);
        }
    }
    PathBuf::from(expanded)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn example_config_parses_and_validates() {
        let toml_str = r#"
[global]
data_dir = "$HOME/.local/share/actflow"
max_concurrent_jobs = 2
poll_interval_secs = 15
stub_bind = "127.0.0.1:0"
ui_bind = "127.0.0.1:9420"

[runner.labels]
"ubuntu-latest" = { backend = "host", profile = "default" }
"macos-latest" = { backend = "skip", skipped_as_success = true }

[[projects]]
repo = "example-org/example-repo"
branches = ["main"]

[projects.secrets]
CARGO_TOKEN = "env:LOCAL_CARGO_TOKEN"
"#;
        let cfg: TakeoverConfig = toml::from_str(toml_str).expect("parse toml");
        assert!(cfg.validate().is_ok());
        assert_eq!(cfg.projects.len(), 1);
        assert!(cfg.runner.host_profiles["default"].isolate_tool_homes);
    }

    #[test]
    fn webhook_config_validates_env_refs_urls_and_defaults() {
        let toml_str = r#"
[[webhooks]]
id = "taskflow-issues"
adapter = "taskflow_draft"
url = "http://127.0.0.1:8080/api/v1/ingest/drafts"
repos = ["muidea/act-flow"]
events = ["run.failed"]
token_env = "env:TASKFLOW_INGEST_TOKEN"
"#;
        let cfg: TakeoverConfig = toml::from_str(toml_str).expect("parse webhook toml");
        assert!(cfg.validate().is_ok());
        assert_eq!(cfg.webhooks.len(), 1);
        assert_eq!(cfg.webhooks[0].adapter, WebhookAdapter::TaskflowDraft);
        assert_eq!(cfg.webhooks[0].timeout_secs, 10);
        assert_eq!(cfg.webhooks[0].max_attempts, 5);
        assert!(cfg.webhooks[0].enabled);

        let bad_secret = r#"
[[webhooks]]
id = "bad"
url = "https://example.com/hook"
token_env = "ghp_plaintext-secret"
"#;
        let bad_cfg: TakeoverConfig = toml::from_str(bad_secret).unwrap();
        assert!(bad_cfg.validate().is_err());

        let bad_url = r#"
[[webhooks]]
id = "badurl"
url = "ftp://example.com/hook"
"#;
        let bad_url_cfg: TakeoverConfig = toml::from_str(bad_url).unwrap();
        assert!(bad_url_cfg.validate().is_err());
    }

    #[test]
    fn rejects_plaintext_secret_in_config() {
        let mut secrets = BTreeMap::new();
        secrets.insert("TOKEN".to_string(), "ghp_plaintext_12345".to_string());
        let err = validate_secret_refs(&secrets).unwrap_err();
        assert!(err.to_string().contains("env:HOST_ENV_NAME"));
    }

    #[test]
    fn expands_home_and_xdg_env_paths() {
        let p = expand_env_path("~/actflow-data");
        assert!(p.to_string_lossy().ends_with("actflow-data"));
        assert!(!p.to_string_lossy().starts_with('~'));
    }

    #[test]
    fn normalizes_github_clone_urls_and_rejects_invalid_inputs() {
        for input in [
            "muidea/magicDataHub",
            "muidea/magicDataHub.git",
            "muidea/magicDataHub/",
            "git@github.com:muidea/magicDataHub.git",
            "git@github.com:muidea/magicDataHub",
            "  git@github.com:muidea/magicDataHub.git  ",
            "ssh://git@github.com/muidea/magicDataHub.git",
            "ssh://git@github.com:22/muidea/magicDataHub.git",
            "https://github.com/muidea/magicDataHub.git",
            "https://github.com/muidea/magicDataHub/",
            "https://www.github.com/muidea/magicDataHub",
            "https://user@github.com/muidea/magicDataHub.git",
            "http://github.com/muidea/magicDataHub.GIT",
            "git://github.com/muidea/magicDataHub.git",
            "github.com/muidea/magicDataHub.git",
        ] {
            assert_eq!(
                normalize_repo_slug(input).unwrap(),
                "muidea/magicDataHub",
                "failed for input: {input}"
            );
        }

        for bad in [
            "",
            "   ",
            "git@gitlab.com:muidea/magicDataHub.git",
            "https://gitee.com/muidea/magicDataHub.git",
            "https://github.com/muidea/magicDataHub/issues",
            "https://github.com/muidea/magicDataHub/tree/main",
            "muidea/..",
            "../magicDataHub",
            "./magicDataHub",
            "https://github.com/muidea/.git",
            "https://github.com",
        ] {
            assert!(
                normalize_repo_slug(bad).is_err(),
                "expected error for bad input: {bad}"
            );
        }
    }
}
