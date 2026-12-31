//! Dedicated `0600` store for Web-UI-managed outbound webhooks and secret overrides.
//!
//! File: `<data_dir>/webhooks.store.json` (`0600` on Unix).
//! Precedence: `webhooks.store.json` (`ui_override`) > `takeover.toml` (`toml`) + host env vars.
//! Plaintext bearer tokens and HMAC secrets are never echoed over HTTP or logged.

use std::collections::{BTreeMap, HashMap};
use std::fs::{self, OpenOptions};
use std::io::{ErrorKind, Write};
#[cfg(unix)]
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};

use actflow_proto::{
    UpsertWebhookRequest, WebhookAdapter, WebhookConfig, WebhookEvent, WebhookSummaryDto,
    is_valid_webhook_id, normalize_env_key_ref, validate_repo_slug, validate_webhook_config,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;
use zeroize::{Zeroize, Zeroizing};

use crate::pat_store::mask_pat_preview;

pub const WEBHOOKS_FILE_NAME: &str = "webhooks.store.json";

#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(default)]
struct StoredWebhookEntry {
    enabled: bool,
    adapter: WebhookAdapter,
    url: String,
    repos: Vec<String>,
    events: Vec<WebhookEvent>,
    token_env: Option<String>,
    token_value: Option<String>,
    hmac_secret_env: Option<String>,
    hmac_secret_value: Option<String>,
    timeout_secs: u64,
    max_attempts: u32,
    options: BTreeMap<String, String>,
    updated_at_ms: i64,
}

#[derive(Default, Serialize, Deserialize)]
#[serde(default)]
struct StoredWebhooksFile {
    webhooks: BTreeMap<String, StoredWebhookEntry>,
}

/// Resolved outbound webhook ready for in-memory delivery (never serialize or log).
#[derive(Clone)]
pub struct EffectiveWebhook {
    pub id: String,
    pub enabled: bool,
    pub adapter: WebhookAdapter,
    pub url: String,
    pub repos: Vec<String>,
    pub events: Vec<WebhookEvent>,
    pub bearer_token: Option<Zeroizing<String>>,
    pub hmac_secret: Option<Zeroizing<String>>,
    pub timeout_secs: u64,
    pub max_attempts: u32,
    pub options: BTreeMap<String, String>,
}

impl EffectiveWebhook {
    pub fn matches(&self, repo: &str, event: WebhookEvent) -> bool {
        if !self.enabled {
            return false;
        }
        if !self.events.is_empty() && !self.events.contains(&event) {
            return false;
        }
        if self.repos.is_empty() {
            return true;
        }
        self.repos.iter().any(|r| r.eq_ignore_ascii_case(repo))
    }
}

/// Full path to `<data_dir>/webhooks.store.json`.
pub fn webhooks_file_path(data_dir: &Path) -> PathBuf {
    data_dir.join(WEBHOOKS_FILE_NAME)
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

fn read_store(data_dir: &Path) -> Result<StoredWebhooksFile, String> {
    let path = webhooks_file_path(data_dir);
    let mut raw = match fs::read_to_string(&path) {
        Ok(content) => content,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(StoredWebhooksFile::default()),
        Err(e) => return Err(format!("failed to read {}: {e}", path.display())),
    };
    let parsed_res: Result<StoredWebhooksFile, _> = serde_json::from_str(&raw);
    raw.zeroize();
    parsed_res.map_err(|e| format!("failed to parse {}: {e}", path.display()))
}

fn write_store_atomic(data_dir: &Path, store: &StoredWebhooksFile) -> Result<(), String> {
    fs::create_dir_all(data_dir)
        .map_err(|e| format!("failed to create {}: {e}", data_dir.display()))?;
    let path = webhooks_file_path(data_dir);
    let tmp = data_dir.join(format!(".{WEBHOOKS_FILE_NAME}.{}.tmp", Uuid::new_v4()));
    let mut json =
        serde_json::to_string_pretty(store).map_err(|e| format!("serialize webhooks: {e}"))?;

    let mut opts = OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    opts.mode(0o600);
    let mut file = opts
        .open(&tmp)
        .map_err(|e| format!("failed to create temp file {}: {e}", tmp.display()))?;
    let write_res = file
        .write_all(json.as_bytes())
        .and_then(|()| file.sync_all());
    json.zeroize();
    if let Err(e) = write_res {
        let _ = fs::remove_file(&tmp);
        return Err(format!("failed to write {}: {e}", tmp.display()));
    }
    drop(file);
    #[cfg(unix)]
    if let Err(e) = fs::set_permissions(&tmp, fs::Permissions::from_mode(0o600)) {
        let _ = fs::remove_file(&tmp);
        return Err(format!("failed to chmod 0600 {}: {e}", tmp.display()));
    }
    fs::rename(&tmp, &path).map_err(|e| {
        let _ = fs::remove_file(&tmp);
        format!("failed to commit {}: {e}", path.display())
    })
}

fn read_env_secret(env_ref: Option<&str>) -> Option<Zeroizing<String>> {
    let raw = env_ref?.trim();
    if raw.is_empty() {
        return None;
    }
    let key = raw.strip_prefix("env:").unwrap_or(raw);
    std::env::var(key)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .map(Zeroizing::new)
}

fn secret_status(ui_val: Option<&str>, env_ref: Option<&str>) -> (&'static str, Option<String>) {
    if let Some(v) = ui_val.map(str::trim).filter(|s| !s.is_empty()) {
        return ("ui_override", Some(mask_pat_preview(v)));
    }
    if let Some(v) = read_env_secret(env_ref) {
        return ("env", Some(mask_pat_preview(v.as_str())));
    }
    ("missing", None)
}

#[allow(clippy::too_many_arguments)]
fn to_summary(
    id: String,
    source: &'static str,
    enabled: bool,
    adapter: WebhookAdapter,
    url: String,
    repos: Vec<String>,
    events: Vec<WebhookEvent>,
    token_env: Option<String>,
    token_ui: Option<&str>,
    hmac_secret_env: Option<String>,
    hmac_ui: Option<&str>,
    timeout_secs: u64,
    max_attempts: u32,
    options: BTreeMap<String, String>,
    updated_at_ms: Option<i64>,
) -> WebhookSummaryDto {
    let (token_source, token_masked) = secret_status(token_ui, token_env.as_deref());
    let (hmac_source, hmac_masked) = secret_status(hmac_ui, hmac_secret_env.as_deref());
    WebhookSummaryDto {
        id,
        enabled,
        adapter,
        url,
        repos,
        events,
        source: source.to_string(),
        token_env,
        token_source: token_source.to_string(),
        token_masked,
        hmac_secret_env,
        hmac_source: hmac_source.to_string(),
        hmac_masked,
        timeout_secs,
        max_attempts,
        options,
        updated_at_ms,
    }
}

/// Merge TOML-configured webhooks and UI overrides into masked DTO summaries.
pub fn list_webhook_summaries(
    data_dir: &Path,
    toml_webhooks: &[WebhookConfig],
) -> Result<Vec<WebhookSummaryDto>, String> {
    let stored = read_store(data_dir)?;
    let mut merged: BTreeMap<String, WebhookSummaryDto> = BTreeMap::new();
    for wh in toml_webhooks {
        merged.insert(
            wh.id.clone(),
            to_summary(
                wh.id.clone(),
                "toml",
                wh.enabled,
                wh.adapter,
                wh.url.clone(),
                wh.repos.clone(),
                wh.events.clone(),
                wh.token_env.clone(),
                None,
                wh.hmac_secret_env.clone(),
                None,
                wh.timeout_secs,
                wh.max_attempts,
                wh.options.clone(),
                None,
            ),
        );
    }
    for (id, entry) in stored.webhooks {
        merged.insert(
            id.clone(),
            to_summary(
                id,
                "ui_override",
                entry.enabled,
                entry.adapter,
                entry.url,
                entry.repos,
                entry.events,
                entry.token_env,
                entry.token_value.as_deref(),
                entry.hmac_secret_env,
                entry.hmac_secret_value.as_deref(),
                entry.timeout_secs,
                entry.max_attempts,
                entry.options,
                Some(entry.updated_at_ms),
            ),
        );
    }
    Ok(merged.into_values().collect())
}

/// Resolve all effective webhooks with plaintext secrets strictly in-memory for outbound delivery.
pub fn resolve_effective_webhooks(
    data_dir: &Path,
    toml_webhooks: &[WebhookConfig],
) -> Result<Vec<EffectiveWebhook>, String> {
    let stored = read_store(data_dir)?;
    let mut by_id: HashMap<String, EffectiveWebhook> = HashMap::new();
    for wh in toml_webhooks {
        by_id.insert(
            wh.id.clone(),
            EffectiveWebhook {
                id: wh.id.clone(),
                enabled: wh.enabled,
                adapter: wh.adapter,
                url: wh.url.trim().to_string(),
                repos: wh.repos.clone(),
                events: wh.events.clone(),
                bearer_token: read_env_secret(wh.token_env.as_deref()),
                hmac_secret: read_env_secret(wh.hmac_secret_env.as_deref()),
                timeout_secs: wh.timeout_secs.clamp(1, 120),
                max_attempts: wh.max_attempts.clamp(1, 20),
                options: wh.options.clone(),
            },
        );
    }
    for (id, entry) in stored.webhooks {
        let bearer_token = entry
            .token_value
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| Zeroizing::new(s.to_string()))
            .or_else(|| read_env_secret(entry.token_env.as_deref()));
        let hmac_secret = entry
            .hmac_secret_value
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| Zeroizing::new(s.to_string()))
            .or_else(|| read_env_secret(entry.hmac_secret_env.as_deref()));
        by_id.insert(
            id.clone(),
            EffectiveWebhook {
                id,
                enabled: entry.enabled,
                adapter: entry.adapter,
                url: entry.url.trim().to_string(),
                repos: entry.repos,
                events: entry.events,
                bearer_token,
                hmac_secret,
                timeout_secs: entry.timeout_secs.clamp(1, 120),
                max_attempts: entry.max_attempts.clamp(1, 20),
                options: entry.options,
            },
        );
    }
    let mut out: Vec<EffectiveWebhook> = by_id.into_values().collect();
    out.sort_by(|a, b| a.id.cmp(&b.id));
    Ok(out)
}

/// Validate and persist a UI-managed webhook override in `webhooks.store.json`.
pub fn upsert_webhook(
    data_dir: &Path,
    id: &str,
    req: &UpsertWebhookRequest,
) -> Result<WebhookSummaryDto, String> {
    let clean_id = id.trim();
    if !is_valid_webhook_id(clean_id) {
        return Err(format!(
            "invalid webhook id '{clean_id}': expected 1..=64 chars of [A-Za-z0-9._-]"
        ));
    }
    let timeout_secs = if req.timeout_secs == 0 {
        10
    } else {
        req.timeout_secs
    };
    let max_attempts = if req.max_attempts == 0 {
        5
    } else {
        req.max_attempts
    };
    let token_env = match req
        .token_env
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(raw) => Some(normalize_env_key_ref(raw, "token_env").map_err(|e| e.to_string())?),
        None => None,
    };
    let hmac_secret_env = match req
        .hmac_secret_env
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(raw) => {
            Some(normalize_env_key_ref(raw, "hmac_secret_env").map_err(|e| e.to_string())?)
        }
        None => None,
    };
    let mut repos = Vec::new();
    for raw_r in &req.repos {
        let trimmed = raw_r.trim();
        if trimmed.is_empty() {
            continue;
        }
        validate_repo_slug(trimmed).map_err(|e| e.to_string())?;
        if !repos
            .iter()
            .any(|x: &String| x.eq_ignore_ascii_case(trimmed))
        {
            repos.push(trimmed.to_string());
        }
    }
    let events = if req.events.is_empty() {
        vec![WebhookEvent::RunFailed]
    } else {
        req.events.clone()
    };

    let check_cfg = WebhookConfig {
        id: clean_id.to_string(),
        enabled: req.enabled,
        adapter: req.adapter,
        url: req.url.trim().to_string(),
        repos: repos.clone(),
        events: events.clone(),
        token_env: token_env.clone(),
        hmac_secret_env: hmac_secret_env.clone(),
        timeout_secs,
        max_attempts,
        options: req.options.clone(),
    };
    validate_webhook_config(&check_cfg).map_err(|e| e.to_string())?;

    let mut store = read_store(data_dir)?;
    let prev = store.webhooks.get(clean_id).cloned();

    let next_token_val = if req.clear_token {
        None
    } else if let Some(val) = req
        .token_value
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if val.chars().any(|c| c.is_control()) {
            return Err("token_value must not contain control characters".to_string());
        }
        Some(val.to_string())
    } else {
        prev.as_ref().and_then(|p| p.token_value.clone())
    };

    let next_hmac_val = if req.clear_hmac_secret {
        None
    } else if let Some(val) = req
        .hmac_secret_value
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if val.chars().any(|c| c.is_control()) {
            return Err("hmac_secret_value must not contain control characters".to_string());
        }
        Some(val.to_string())
    } else {
        prev.as_ref().and_then(|p| p.hmac_secret_value.clone())
    };

    let updated_at_ms = now_ms();
    let entry = StoredWebhookEntry {
        enabled: req.enabled,
        adapter: req.adapter,
        url: req.url.trim().to_string(),
        repos: repos.clone(),
        events: events.clone(),
        token_env: token_env.clone(),
        token_value: next_token_val,
        hmac_secret_env: hmac_secret_env.clone(),
        hmac_secret_value: next_hmac_val,
        timeout_secs,
        max_attempts,
        options: req.options.clone(),
        updated_at_ms,
    };
    let summary = to_summary(
        clean_id.to_string(),
        "ui_override",
        entry.enabled,
        entry.adapter,
        entry.url.clone(),
        entry.repos.clone(),
        entry.events.clone(),
        entry.token_env.clone(),
        entry.token_value.as_deref(),
        entry.hmac_secret_env.clone(),
        entry.hmac_secret_value.as_deref(),
        entry.timeout_secs,
        entry.max_attempts,
        entry.options.clone(),
        Some(updated_at_ms),
    );
    store.webhooks.insert(clean_id.to_string(), entry);
    write_store_atomic(data_dir, &store)?;
    Ok(summary)
}

/// Remove a UI-managed webhook override from `webhooks.store.json`.
pub fn delete_webhook_override(data_dir: &Path, id: &str) -> Result<bool, String> {
    let mut store = read_store(data_dir)?;
    let removed = store.webhooks.remove(id.trim()).is_some();
    if removed {
        write_store_atomic(data_dir, &store)?;
    }
    Ok(removed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn webhook_store_persists_0600_masks_and_precedence() {
        let tmp = std::env::temp_dir().join(format!("actflow-wh-store-{}", Uuid::new_v4()));
        let toml_hooks = vec![WebhookConfig {
            id: "tf-draft".to_string(),
            enabled: true,
            adapter: WebhookAdapter::TaskflowDraft,
            url: "http://127.0.0.1:8080/api/v1/ingest/drafts".to_string(),
            repos: vec!["muidea/act-flow".to_string()],
            events: vec![WebhookEvent::RunFailed],
            token_env: Some("NON_EXISTENT_TF_TOK_TEST".to_string()),
            hmac_secret_env: None,
            timeout_secs: 10,
            max_attempts: 5,
            options: BTreeMap::new(),
        }];

        let initial = list_webhook_summaries(&tmp, &toml_hooks).unwrap();
        assert_eq!(initial.len(), 1);
        assert_eq!(initial[0].source, "toml");
        assert_eq!(initial[0].token_source, "missing");

        let saved = upsert_webhook(
            &tmp,
            "tf-draft",
            &UpsertWebhookRequest {
                enabled: true,
                adapter: WebhookAdapter::TaskflowDraft,
                url: "http://10.0.0.5:8080/api/v1/ingest/drafts".to_string(),
                repos: vec!["muidea/act-flow".to_string()],
                events: vec![WebhookEvent::RunFailed],
                token_env: None,
                token_value: Some("tf_ingest_super_secret_1234".to_string()),
                clear_token: false,
                hmac_secret_env: None,
                hmac_secret_value: Some("hmac_secret_value_abcd".to_string()),
                clear_hmac_secret: false,
                timeout_secs: 12,
                max_attempts: 4,
                options: BTreeMap::new(),
            },
        )
        .unwrap();
        assert_eq!(saved.source, "ui_override");
        assert_eq!(saved.token_source, "ui_override");
        assert!(
            !saved
                .token_masked
                .as_deref()
                .unwrap()
                .contains("super_secret")
        );
        assert_eq!(saved.hmac_source, "ui_override");

        #[cfg(unix)]
        {
            let mode = fs::metadata(webhooks_file_path(&tmp))
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600);
        }

        // Updating without token_value preserves existing stored secret
        let updated = upsert_webhook(
            &tmp,
            "tf-draft",
            &UpsertWebhookRequest {
                enabled: false,
                adapter: WebhookAdapter::TaskflowDraft,
                url: "http://10.0.0.5:8080/api/v1/ingest/drafts".to_string(),
                repos: vec![],
                events: vec![WebhookEvent::RunFailed],
                timeout_secs: 15,
                max_attempts: 3,
                ..Default::default()
            },
        )
        .unwrap();
        assert!(!updated.enabled);
        assert_eq!(updated.token_source, "ui_override");

        let eff = resolve_effective_webhooks(&tmp, &toml_hooks).unwrap();
        assert_eq!(
            eff[0].bearer_token.as_ref().map(|z| z.as_str()),
            Some("tf_ingest_super_secret_1234")
        );
        assert!(!eff[0].matches("muidea/act-flow", WebhookEvent::RunFailed));

        assert!(delete_webhook_override(&tmp, "tf-draft").unwrap());
        let after_del = list_webhook_summaries(&tmp, &toml_hooks).unwrap();
        assert_eq!(after_del[0].source, "toml");

        // Corrupt JSON surfaces explicit error
        fs::write(webhooks_file_path(&tmp), "{bad json").unwrap();
        assert!(list_webhook_summaries(&tmp, &toml_hooks).is_err());

        let _ = fs::remove_dir_all(&tmp);
    }
}
