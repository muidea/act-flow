//! Dedicated credential & non-sensitive runtime environment stores managed via the Web Console.
//!
//! 1. Managed Host Secrets Pool: `<data_dir>/secrets.store.json` (`0600` on Unix)
//!    - Precedence: `secrets.store.json` (`ui_override`) > `std::env::var(KEY)` (`env`) > missing.
//!    - Never echoed in plaintext over HTTP, logs, or `takeover.toml` / `state.db`.
//! 2. Global Non-Sensitive Runtime Env Vars: `<data_dir>/runtime.env.json`
//!    - Scoped to `all`, `host`, or `docker`.
//!    - Rejects dangerous keys (`LD_*`, `DYLD_*`, `NODE_OPTIONS`, `BASH_ENV`, `ENV`) and
//!      ActFlow/GitHub-reserved prefixes (`GITHUB_*`, `RUNNER_*`, `ACTIONS_*`).

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, OpenOptions};
use std::io::{ErrorKind, Write};
#[cfg(unix)]
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use actflow_proto::{
    BackendKind, HostSecretRefDto, HostSecretStatusDto, ManagedProjectRecord, RuntimeEnvEntryDto,
    RuntimeEnvScope,
};
use actflow_workflow::is_blocked_env_key;
use serde::{Deserialize, Serialize};
use uuid::Uuid;
use zeroize::{Zeroize, Zeroizing};

pub const SECRETS_FILE_NAME: &str = "secrets.store.json";
pub const RUNTIME_ENV_FILE_NAME: &str = "runtime.env.json";

pub const RESERVED_RUNNER_ENV_KEYS: &[&str] = &[
    "ACTIONS_RUNTIME_TOKEN",
    "ACTIONS_RUNTIME_URL",
    "ACTIONS_RESULTS_URL",
    "ACTIONS_CACHE_URL",
    "ACTIONS_CACHE_SERVICE_V2",
];

pub const HOST_INHERITED_ENV_CANDIDATES: &[&str] = &[
    "HTTPS_PROXY",
    "HTTP_PROXY",
    "NO_PROXY",
    "ALL_PROXY",
    "GOPROXY",
    "TZ",
    "RUSTUP_DIST_SERVER",
    "RUSTUP_UPDATE_ROOT",
];

static SECRETS_LOCK: Mutex<()> = Mutex::new(());
static RUNTIME_ENV_LOCK: Mutex<()> = Mutex::new(());

#[derive(Default, Serialize, Deserialize)]
struct StoredSecretsFile {
    #[serde(default)]
    entries: BTreeMap<String, StoredSecretRecord>,
}

impl Drop for StoredSecretsFile {
    fn drop(&mut self) {
        for rec in self.entries.values_mut() {
            rec.value.zeroize();
        }
    }
}

#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(default)]
struct StoredSecretRecord {
    value: String,
    description: String,
    updated_at_ms: i64,
}

#[derive(Default, Serialize, Deserialize)]
#[serde(default)]
struct StoredRuntimeEnvFile {
    entries: BTreeMap<String, StoredRuntimeEnvRecord>,
}

#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(default)]
struct StoredRuntimeEnvRecord {
    value: String,
    scope: RuntimeEnvScope,
    description: String,
    updated_at_ms: i64,
}

/// Full path to `<data_dir>/secrets.store.json`.
pub fn secrets_file_path(data_dir: &Path) -> PathBuf {
    data_dir.join(SECRETS_FILE_NAME)
}

/// Full path to `<data_dir>/runtime.env.json`.
pub fn runtime_env_file_path(data_dir: &Path) -> PathBuf {
    data_dir.join(RUNTIME_ENV_FILE_NAME)
}

fn is_upper_env_key(key: &str) -> bool {
    let mut chars = key.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    (first.is_ascii_uppercase() || first == '_')
        && chars.all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_')
}

/// Validate a managed host secret key (`^[A-Z_][A-Z0-9_]*$`).
pub fn validate_host_secret_key(raw: &str) -> Result<String, String> {
    let key = raw.trim();
    if key.is_empty() {
        return Err("宿主机 Secret 键名不能为空".to_string());
    }
    if !is_upper_env_key(key) {
        return Err("宿主机 Secret 键名仅支持 [A-Z_][A-Z0-9_]*".to_string());
    }
    Ok(key.to_string())
}

/// Validate a managed host secret value (non-empty, no whitespace or control characters).
pub fn validate_host_secret_value(raw: &str) -> Result<String, String> {
    if raw.is_empty() {
        return Err("Secret 密文值不能为空".to_string());
    }
    if raw.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return Err("Secret 密文值不能包含空白或控制字符".to_string());
    }
    Ok(raw.to_string())
}

/// Non-reversible masked preview suitable for HTTP APIs and UI display.
pub fn mask_secret_preview(val: &str) -> String {
    let chars: Vec<char> = val.chars().collect();
    if chars.len() >= 10 {
        let prefix: String = chars[..3].iter().collect();
        let suffix: String = chars[chars.len() - 3..].iter().collect();
        format!("{prefix}••••••{suffix}")
    } else {
        "••••••".to_string()
    }
}

/// Check whether a key is reserved by GitHub Actions / ActFlow runner internals.
pub fn is_reserved_runtime_env_key(key: &str) -> bool {
    let upper = key.to_ascii_uppercase();
    RESERVED_RUNNER_ENV_KEYS.contains(&upper.as_str())
        || upper.starts_with("GITHUB_")
        || upper.starts_with("RUNNER_")
}

/// Validate a non-sensitive global runtime environment variable key.
pub fn validate_runtime_env_key(raw: &str) -> Result<String, String> {
    let key = raw.trim();
    if key.is_empty() {
        return Err("环境变量名不能为空".to_string());
    }
    if !is_upper_env_key(key) {
        return Err("环境变量名仅支持 [A-Z_][A-Z0-9_]*".to_string());
    }
    if is_blocked_env_key(key) {
        return Err(format!("安全策略禁止设置危险环境变量：{key}"));
    }
    if is_reserved_runtime_env_key(key) {
        return Err(format!("安全策略禁止覆盖内置保留环境变量：{key}"));
    }
    Ok(key.to_string())
}

/// Validate a global runtime environment variable value (no CR/LF).
pub fn validate_runtime_env_value(raw: &str) -> Result<String, String> {
    if raw.contains(['\r', '\n']) {
        return Err("环境变量值不能包含换行符".to_string());
    }
    Ok(raw.to_string())
}

/// Detect credential-like env var names and return a non-blocking recommendation.
pub fn sensitive_env_name_warning(key: &str) -> Option<String> {
    let upper = key.to_ascii_uppercase();
    if ["TOKEN", "PASSWORD", "SECRET", "KEY"]
        .iter()
        .any(|needle| upper.contains(needle))
    {
        Some(format!(
            "变量名 {key} 含敏感词（TOKEN/PASSWORD/SECRET/KEY），建议改用「托管 Secrets 池」以避免明文落入日志"
        ))
    } else {
        None
    }
}

fn read_non_empty_host_env(key: &str) -> Option<String> {
    std::env::var(key)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn write_atomic_json(
    data_dir: &Path,
    file_name: &str,
    bytes: &mut [u8],
    chmod_0600: bool,
) -> Result<(), String> {
    fs::create_dir_all(data_dir)
        .map_err(|e| format!("failed to create data_dir {}: {e}", data_dir.display()))?;
    let tmp_path = data_dir.join(format!(".{file_name}.tmp.{}", Uuid::new_v4()));
    let write_res = (|| -> Result<(), String> {
        let mut opts = OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        if chmod_0600 {
            opts.mode(0o600);
        }
        let mut file = opts
            .open(&tmp_path)
            .map_err(|e| format!("failed to create temp file {}: {e}", tmp_path.display()))?;
        file.write_all(bytes)
            .map_err(|e| format!("failed to write temp file {}: {e}", tmp_path.display()))?;
        file.sync_all()
            .map_err(|e| format!("failed to sync temp file {}: {e}", tmp_path.display()))?;
        drop(file);
        #[cfg(unix)]
        if chmod_0600 {
            fs::set_permissions(&tmp_path, fs::Permissions::from_mode(0o600))
                .map_err(|e| format!("failed to chmod 0600 {}: {e}", tmp_path.display()))?;
        }
        Ok(())
    })();
    if chmod_0600 {
        bytes.zeroize();
    }
    if let Err(e) = write_res {
        let _ = fs::remove_file(&tmp_path);
        return Err(e);
    }
    let final_path = data_dir.join(file_name);
    if let Err(e) = fs::rename(&tmp_path, &final_path) {
        let _ = fs::remove_file(&tmp_path);
        return Err(format!("failed to replace {}: {e}", final_path.display()));
    }
    Ok(())
}

fn read_secrets_file(data_dir: &Path) -> Result<StoredSecretsFile, String> {
    let path = secrets_file_path(data_dir);
    let mut raw = match fs::read_to_string(&path) {
        Ok(content) => content,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(StoredSecretsFile::default()),
        Err(e) => return Err(format!("failed to read {}: {e}", path.display())),
    };
    let parsed_res: Result<StoredSecretsFile, _> = serde_json::from_str(&raw);
    raw.zeroize();
    parsed_res.map_err(|e| format!("failed to parse {}: {e}", path.display()))
}

fn write_secrets_file(data_dir: &Path, store: &StoredSecretsFile) -> Result<(), String> {
    let mut bytes = serde_json::to_vec_pretty(store)
        .map_err(|e| format!("failed to encode {SECRETS_FILE_NAME}: {e}"))?;
    write_atomic_json(data_dir, SECRETS_FILE_NAME, &mut bytes, true)
}

fn collect_secret_refs(
    projects: &[ManagedProjectRecord],
) -> BTreeMap<String, Vec<HostSecretRefDto>> {
    let mut refs: BTreeMap<String, Vec<HostSecretRefDto>> = BTreeMap::new();
    for p in projects {
        for (sec_name, ref_val) in &p.secret_refs {
            if let Some(env_name) = ref_val.strip_prefix("env:").map(str::trim)
                && !env_name.is_empty()
            {
                refs.entry(env_name.to_string())
                    .or_default()
                    .push(HostSecretRefDto {
                        repo: p.repo.clone(),
                        environment: None,
                        secret_name: sec_name.clone(),
                    });
            }
        }
        for (env_name, env_cfg) in &p.environments {
            for (sec_name, ref_val) in &env_cfg.secrets {
                if let Some(host_key) = ref_val.strip_prefix("env:").map(str::trim)
                    && !host_key.is_empty()
                {
                    refs.entry(host_key.to_string())
                        .or_default()
                        .push(HostSecretRefDto {
                            repo: p.repo.clone(),
                            environment: Some(env_name.clone()),
                            secret_name: sec_name.clone(),
                        });
                }
            }
        }
    }
    refs
}

fn resolve_host_secret_with_env_value(
    data_dir: &Path,
    key: &str,
    env_val: Option<String>,
) -> Option<(Zeroizing<String>, &'static str)> {
    match read_secrets_file(data_dir) {
        Ok(store) => {
            if let Some(rec) = store.entries.get(key)
                && !rec.value.is_empty()
            {
                return Some((Zeroizing::new(rec.value.clone()), "ui_override"));
            }
        }
        Err(e) => {
            tracing::warn!(error = %e, key, "failed to read secrets.store.json; falling back to host env");
        }
    }
    env_val
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .map(|v| (Zeroizing::new(v), "env"))
}

/// Resolve a host secret (`secrets.store.json` > host env) and its origin.
pub fn resolve_host_secret_with_source(
    data_dir: &Path,
    key: &str,
) -> Option<(Zeroizing<String>, &'static str)> {
    resolve_host_secret_with_env_value(data_dir, key, read_non_empty_host_env(key))
}

/// Resolve a host secret value without origin metadata.
pub fn resolve_host_secret(data_dir: &Path, key: &str) -> Option<Zeroizing<String>> {
    resolve_host_secret_with_source(data_dir, key).map(|(val, _)| val)
}

/// Return all secret values stored in `secrets.store.json` for `SecretMasker` registration.
pub fn all_managed_secret_values(data_dir: &Path) -> Vec<Zeroizing<String>> {
    let store = match read_secrets_file(data_dir) {
        Ok(s) => s,
        Err(e) => {
            tracing::warn!(error = %e, "failed to load secrets.store.json for SecretMasker");
            return Vec::new();
        }
    };
    store
        .entries
        .values()
        .filter(|rec| !rec.value.is_empty())
        .map(|rec| Zeroizing::new(rec.value.clone()))
        .collect()
}

/// List masked host secret statuses merged with reverse references across projects and environments.
pub fn list_host_secret_statuses(
    data_dir: &Path,
    projects: &[ManagedProjectRecord],
) -> Result<Vec<HostSecretStatusDto>, String> {
    let _guard = SECRETS_LOCK
        .lock()
        .map_err(|_| "secrets store lock poisoned".to_string())?;
    let store = read_secrets_file(data_dir)?;
    let refs_map = collect_secret_refs(projects);

    let mut all_keys = BTreeSet::new();
    for k in store.entries.keys() {
        all_keys.insert(k.clone());
    }
    for k in refs_map.keys() {
        all_keys.insert(k.clone());
    }

    let mut items = Vec::with_capacity(all_keys.len());
    for key in all_keys {
        let host_val = read_non_empty_host_env(&key);
        let env_present = host_val.is_some();
        let refs = refs_map.get(&key).cloned().unwrap_or_default();

        if let Some(rec) = store.entries.get(&key) {
            items.push(HostSecretStatusDto {
                key,
                source: "ui_override".to_string(),
                masked_preview: Some(mask_secret_preview(&rec.value)),
                env_present,
                description: rec.description.clone(),
                updated_at_ms: Some(rec.updated_at_ms),
                refs,
            });
        } else if let Some(val) = host_val {
            items.push(HostSecretStatusDto {
                key,
                source: "env".to_string(),
                masked_preview: Some(mask_secret_preview(&val)),
                env_present: true,
                description: "继承自宿主机环境变量".to_string(),
                updated_at_ms: None,
                refs,
            });
        } else {
            items.push(HostSecretStatusDto {
                key,
                source: "missing".to_string(),
                masked_preview: None,
                env_present: false,
                description: "被项目或受保护环境引用，尚未在宿主机或托管池配置".to_string(),
                updated_at_ms: None,
                refs,
            });
        }
    }

    let rank = |src: &str| match src {
        "missing" => 0,
        "ui_override" => 1,
        "env" => 2,
        _ => 9,
    };
    items.sort_by(|a, b| {
        rank(&a.source)
            .cmp(&rank(&b.source))
            .then(a.key.cmp(&b.key))
    });
    Ok(items)
}

/// Atomically create or rotate a managed host secret (`0600` on Unix) and return its masked DTO.
pub fn upsert_host_secret(
    data_dir: &Path,
    raw_key: &str,
    raw_value: &str,
    description: &str,
    projects: &[ManagedProjectRecord],
) -> Result<HostSecretStatusDto, String> {
    let key = validate_host_secret_key(raw_key)?;
    let value = validate_host_secret_value(raw_value)?;
    let desc = description.trim().to_string();
    let updated_at_ms = chrono::Utc::now().timestamp_millis();

    let _guard = SECRETS_LOCK
        .lock()
        .map_err(|_| "secrets store lock poisoned".to_string())?;
    let mut store = read_secrets_file(data_dir)?;
    let effective_desc = if !desc.is_empty() {
        desc
    } else {
        store
            .entries
            .get(&key)
            .map(|r| r.description.clone())
            .unwrap_or_default()
    };
    let preview = mask_secret_preview(&value);
    store.entries.insert(
        key.clone(),
        StoredSecretRecord {
            value,
            description: effective_desc.clone(),
            updated_at_ms,
        },
    );
    write_secrets_file(data_dir, &store)?;

    let refs = collect_secret_refs(projects)
        .remove(&key)
        .unwrap_or_default();
    Ok(HostSecretStatusDto {
        key: key.clone(),
        source: "ui_override".to_string(),
        masked_preview: Some(preview),
        env_present: read_non_empty_host_env(&key).is_some(),
        description: effective_desc,
        updated_at_ms: Some(updated_at_ms),
        refs,
    })
}

/// Remove a managed host secret override from `secrets.store.json` (idempotent).
pub fn delete_host_secret(data_dir: &Path, raw_key: &str) -> Result<(), String> {
    let key = validate_host_secret_key(raw_key)?;
    let _guard = SECRETS_LOCK
        .lock()
        .map_err(|_| "secrets store lock poisoned".to_string())?;
    let path = secrets_file_path(data_dir);
    if !path.exists() {
        return Ok(());
    }
    let mut store = read_secrets_file(data_dir)?;
    if store.entries.remove(&key).is_none() {
        return Ok(());
    }
    if store.entries.is_empty() {
        match fs::remove_file(&path) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
            Err(e) => Err(format!("failed to remove {}: {e}", path.display())),
        }
    } else {
        write_secrets_file(data_dir, &store)
    }
}

// =========================================================================
// Global Non-Sensitive Runtime Environment Variables (`runtime.env.json`)
// =========================================================================

fn read_runtime_env_file(data_dir: &Path) -> Result<StoredRuntimeEnvFile, String> {
    let path = runtime_env_file_path(data_dir);
    let raw = match fs::read_to_string(&path) {
        Ok(content) => content,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(StoredRuntimeEnvFile::default()),
        Err(e) => return Err(format!("failed to read {}: {e}", path.display())),
    };
    serde_json::from_str(&raw).map_err(|e| format!("failed to parse {}: {e}", path.display()))
}

fn write_runtime_env_file(data_dir: &Path, store: &StoredRuntimeEnvFile) -> Result<(), String> {
    let mut bytes = serde_json::to_vec_pretty(store)
        .map_err(|e| format!("failed to encode {RUNTIME_ENV_FILE_NAME}: {e}"))?;
    write_atomic_json(data_dir, RUNTIME_ENV_FILE_NAME, &mut bytes, true)
}

/// List UI-managed runtime env entries merged with non-sensitive active host env vars.
pub fn list_runtime_env_entries(
    data_dir: &Path,
    host_allow_keys: &[String],
) -> Result<Vec<RuntimeEnvEntryDto>, String> {
    let _guard = RUNTIME_ENV_LOCK
        .lock()
        .map_err(|_| "runtime env store lock poisoned".to_string())?;
    let store = read_runtime_env_file(data_dir)?;
    let mut entries = Vec::new();
    let mut seen = BTreeSet::new();

    for (key, rec) in &store.entries {
        seen.insert(key.clone());
        entries.push(RuntimeEnvEntryDto {
            key: key.clone(),
            value: rec.value.clone(),
            scope: rec.scope,
            source: "ui_override".to_string(),
            env_present: read_non_empty_host_env(key).is_some(),
            description: rec.description.clone(),
            updated_at_ms: Some(rec.updated_at_ms),
        });
    }

    let mut host_candidates = BTreeSet::new();
    for k in HOST_INHERITED_ENV_CANDIDATES {
        host_candidates.insert((*k).to_string());
    }
    for k in host_allow_keys {
        host_candidates.insert(k.clone());
    }
    for key in host_candidates {
        if seen.contains(&key)
            || is_blocked_env_key(&key)
            || is_reserved_runtime_env_key(&key)
            || sensitive_env_name_warning(&key).is_some()
        {
            continue;
        }
        if let Some(val) = read_non_empty_host_env(&key) {
            entries.push(RuntimeEnvEntryDto {
                key,
                value: val,
                scope: RuntimeEnvScope::Host,
                source: "env".to_string(),
                env_present: true,
                description: "继承自宿主机环境".to_string(),
                updated_at_ms: None,
            });
        }
    }

    entries.sort_by(|a, b| a.key.cmp(&b.key));
    Ok(entries)
}

/// Atomically persist a non-sensitive global runtime env var and return optional warning.
pub fn upsert_runtime_env(
    data_dir: &Path,
    raw_key: &str,
    raw_value: &str,
    scope: RuntimeEnvScope,
    description: &str,
) -> Result<(RuntimeEnvEntryDto, Option<String>), String> {
    let key = validate_runtime_env_key(raw_key)?;
    let value = validate_runtime_env_value(raw_value)?;
    let desc = description.trim().to_string();
    let updated_at_ms = chrono::Utc::now().timestamp_millis();

    let _guard = RUNTIME_ENV_LOCK
        .lock()
        .map_err(|_| "runtime env store lock poisoned".to_string())?;
    let mut store = read_runtime_env_file(data_dir)?;
    store.entries.insert(
        key.clone(),
        StoredRuntimeEnvRecord {
            value: value.clone(),
            scope,
            description: desc.clone(),
            updated_at_ms,
        },
    );
    write_runtime_env_file(data_dir, &store)?;

    let entry = RuntimeEnvEntryDto {
        key: key.clone(),
        value,
        scope,
        source: "ui_override".to_string(),
        env_present: read_non_empty_host_env(&key).is_some(),
        description: desc,
        updated_at_ms: Some(updated_at_ms),
    };
    Ok((entry, sensitive_env_name_warning(&key)))
}

/// Delete a UI-managed global runtime env var (idempotent).
pub fn delete_runtime_env(data_dir: &Path, raw_key: &str) -> Result<(), String> {
    let key = validate_runtime_env_key(raw_key)?;
    let _guard = RUNTIME_ENV_LOCK
        .lock()
        .map_err(|_| "runtime env store lock poisoned".to_string())?;
    let path = runtime_env_file_path(data_dir);
    if !path.exists() {
        return Ok(());
    }
    let mut store = read_runtime_env_file(data_dir)?;
    if store.entries.remove(&key).is_none() {
        return Ok(());
    }
    if store.entries.is_empty() {
        match fs::remove_file(&path) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
            Err(e) => Err(format!("failed to remove {}: {e}", path.display())),
        }
    } else {
        write_runtime_env_file(data_dir, &store)
    }
}

/// Resolve global runtime env vars applicable to a given execution backend.
pub fn resolve_runtime_env_for_backend(
    data_dir: &Path,
    backend: BackendKind,
) -> BTreeMap<String, String> {
    let store = match read_runtime_env_file(data_dir) {
        Ok(s) => s,
        Err(e) => {
            tracing::warn!(error = %e, "failed to load runtime.env.json for job execution");
            return BTreeMap::new();
        }
    };
    let mut out = BTreeMap::new();
    for (key, rec) in store.entries {
        if is_blocked_env_key(&key) || is_reserved_runtime_env_key(&key) {
            continue;
        }
        let matches = matches!(
            (rec.scope, backend),
            (
                RuntimeEnvScope::All,
                BackendKind::Host | BackendKind::Docker
            ) | (RuntimeEnvScope::Host, BackendKind::Host)
                | (RuntimeEnvScope::Docker, BackendKind::Docker)
        );
        if matches {
            out.insert(key, rec.value);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use actflow_proto::EnvironmentConfig;

    fn temp_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("actflow-creds-test-{tag}-{}", Uuid::new_v4()));
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn host_secret_store_masks_persists_0600_and_tracks_reverse_refs() {
        let dir = temp_dir("secrets");
        let mut proj = ManagedProjectRecord {
            repo: "muidea/magicBase".to_string(),
            ..Default::default()
        };
        proj.secret_refs.insert(
            "DOCKER_USER".to_string(),
            "env:LOCAL_DOCKER_USER".to_string(),
        );
        let mut prod_env = EnvironmentConfig {
            require_approval: true,
            ..Default::default()
        };
        prod_env
            .secrets
            .insert("DEPLOY_KEY".to_string(), "env:LOCAL_PROD_KEY".to_string());
        proj.environments.insert("production".to_string(), prod_env);
        let projects = vec![proj];

        assert!(validate_host_secret_key("bad-key").is_err());
        assert!(validate_host_secret_key("lowercase").is_err());
        assert!(validate_host_secret_value("has space").is_err());
        assert!(validate_host_secret_value("").is_err());

        // Initially both referenced keys appear as missing
        let initial = list_host_secret_statuses(&dir, &projects).unwrap();
        assert_eq!(initial.len(), 2);
        assert!(initial.iter().all(|s| s.source == "missing"));
        assert_eq!(
            initial
                .iter()
                .find(|s| s.key == "LOCAL_PROD_KEY")
                .unwrap()
                .refs[0]
                .environment
                .as_deref(),
            Some("production")
        );

        // Precedence: ui_override beats env fallback
        assert_eq!(
            resolve_host_secret_with_env_value(&dir, "LOCAL_DOCKER_USER", Some("envval".into()))
                .map(|(v, src)| (v.to_string(), src)),
            Some(("envval".to_string(), "env"))
        );

        let raw_secret = "super-secret-value-1234";
        let saved = upsert_host_secret(&dir, "LOCAL_DOCKER_USER", raw_secret, "DH user", &projects)
            .unwrap();
        assert_eq!(saved.source, "ui_override");
        assert_eq!(saved.masked_preview.as_deref(), Some("sup••••••234"));
        assert!(!serde_json::to_string(&saved).unwrap().contains(raw_secret));

        let path = secrets_file_path(&dir);
        #[cfg(unix)]
        {
            let mode = fs::metadata(&path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }

        assert_eq!(
            resolve_host_secret_with_env_value(&dir, "LOCAL_DOCKER_USER", Some("envval".into()))
                .map(|(v, src)| (v.to_string(), src)),
            Some((raw_secret.to_string(), "ui_override"))
        );
        assert_eq!(all_managed_secret_values(&dir).len(), 1);

        // Delete removes file when empty and is idempotent
        delete_host_secret(&dir, "LOCAL_DOCKER_USER").unwrap();
        assert!(!path.exists());
        delete_host_secret(&dir, "LOCAL_DOCKER_USER").unwrap();
        let after = list_host_secret_statuses(&dir, &projects).unwrap();
        assert_eq!(
            after
                .iter()
                .find(|s| s.key == "LOCAL_DOCKER_USER")
                .unwrap()
                .source,
            "missing"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn runtime_env_store_blocks_dangerous_keys_warns_sensitive_and_filters_scope() {
        let dir = temp_dir("env");

        for bad in [
            "LD_PRELOAD",
            "LD_LIBRARY_PATH",
            "DYLD_INSERT_LIBRARIES",
            "NODE_OPTIONS",
            "BASH_ENV",
            "ENV",
            "GITHUB_TOKEN",
            "RUNNER_TEMP",
            "ACTIONS_RUNTIME_TOKEN",
            "bad-key",
        ] {
            assert!(
                validate_runtime_env_key(bad).is_err(),
                "expected rejection for {bad}"
            );
        }
        assert!(validate_runtime_env_value("a\nb").is_err());

        let (all_entry, warn_none) = upsert_runtime_env(
            &dir,
            "HTTPS_PROXY",
            "http://proxy.internal:7890",
            RuntimeEnvScope::All,
            "proxy",
        )
        .unwrap();
        assert_eq!(all_entry.source, "ui_override");
        assert!(warn_none.is_none());

        upsert_runtime_env(
            &dir,
            "GOPROXY",
            "https://goproxy.cn,direct",
            RuntimeEnvScope::Host,
            "go mirror",
        )
        .unwrap();
        upsert_runtime_env(&dir, "TZ", "Asia/Shanghai", RuntimeEnvScope::Docker, "tz").unwrap();

        let (_, warn_tok) = upsert_runtime_env(
            &dir,
            "MY_API_TOKEN",
            "abc",
            RuntimeEnvScope::All,
            "warn test",
        )
        .unwrap();
        assert!(warn_tok.is_some());

        let host_env = resolve_runtime_env_for_backend(&dir, BackendKind::Host);
        assert!(host_env.contains_key("HTTPS_PROXY"));
        assert!(host_env.contains_key("GOPROXY"));
        assert!(!host_env.contains_key("TZ"));

        let docker_env = resolve_runtime_env_for_backend(&dir, BackendKind::Docker);
        assert!(docker_env.contains_key("HTTPS_PROXY"));
        assert!(!docker_env.contains_key("GOPROXY"));
        assert!(docker_env.contains_key("TZ"));

        delete_runtime_env(&dir, "MY_API_TOKEN").unwrap();
        assert!(
            !resolve_runtime_env_for_backend(&dir, BackendKind::Host).contains_key("MY_API_TOKEN")
        );
        delete_runtime_env(&dir, "MY_API_TOKEN").unwrap();

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn corrupt_store_files_return_explicit_errors() {
        let dir = temp_dir("corrupt");
        fs::write(secrets_file_path(&dir), "{invalid-json").unwrap();
        assert!(list_host_secret_statuses(&dir, &[]).is_err());

        fs::write(runtime_env_file_path(&dir), "{invalid-json").unwrap();
        assert!(list_runtime_env_entries(&dir, &[]).is_err());

        let _ = fs::remove_dir_all(&dir);
    }
}
