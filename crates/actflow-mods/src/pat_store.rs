//! Dedicated `0600` credential store and live API verifier for Web-UI-managed GitHub PATs.
//!
//! Precedence order across all runtime consumers (`ci.github`, `ci.git`, `ci.worker`, `doctor`):
//! 1. `<data_dir>/github.pat.json` (`source = "ui_override"`)
//! 2. Host environment variable `config.github.token_env` (`source = "env"`)
//! 3. Absent (`source = "none"`)
//!
//! Plaintext tokens are never written to `takeover.toml`, `state.db`, logs, or HTTP responses.

use std::fs::{self, OpenOptions};
use std::io::{ErrorKind, Write};
#[cfg(unix)]
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::time::Duration;

use actflow_proto::{GithubPatStatusDto, GithubPatVerifyResultDto, TakeoverConfig};
use serde::{Deserialize, Serialize};
use uuid::Uuid;
use zeroize::{Zeroize, Zeroizing};

pub const PAT_FILE_NAME: &str = "github.pat.json";

#[derive(Default, Serialize, Deserialize)]
#[serde(default)]
struct StoredPatFile {
    token: String,
    updated_at_ms: i64,
}

/// Full path to `<data_dir>/github.pat.json`.
pub fn pat_file_path(data_dir: &Path) -> PathBuf {
    data_dir.join(PAT_FILE_NAME)
}

/// Trim and validate a user-provided GitHub PAT input string.
pub fn validate_pat_input(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("GitHub PAT 不能为空".to_string());
    }
    if trimmed.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return Err("GitHub PAT 不能包含空白或控制字符".to_string());
    }
    Ok(trimmed.to_string())
}

/// Produce a non-reversible masked preview of a PAT suitable for Web UI display.
pub fn mask_pat_preview(token: &str) -> String {
    let chars: Vec<char> = token.trim().chars().collect();
    if chars.len() >= 10 {
        let prefix: String = chars[..4].iter().collect();
        let suffix: String = chars[chars.len() - 4..].iter().collect();
        format!("{prefix}••••••{suffix}")
    } else {
        "••••••".to_string()
    }
}

fn read_stored_pat(data_dir: &Path) -> Result<Option<(Zeroizing<String>, i64)>, String> {
    let path = pat_file_path(data_dir);
    let mut raw = match fs::read_to_string(&path) {
        Ok(content) => content,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(format!("failed to read {}: {e}", path.display())),
    };
    let parsed_res: Result<StoredPatFile, _> = serde_json::from_str(&raw);
    raw.zeroize();
    let mut parsed = parsed_res.map_err(|e| format!("failed to parse {}: {e}", path.display()))?;
    let trimmed = parsed.token.trim().to_string();
    parsed.token.zeroize();
    if trimmed.is_empty() {
        return Ok(None);
    }
    Ok(Some((Zeroizing::new(trimmed), parsed.updated_at_ms)))
}

fn read_env_token(token_env: &str) -> Option<String> {
    std::env::var(token_env)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn resolve_github_pat_with_env_value(
    data_dir: &Path,
    env_val: Option<String>,
) -> Option<(String, &'static str)> {
    match read_stored_pat(data_dir) {
        Ok(Some((token, _))) => return Some((token.as_str().to_string(), "ui_override")),
        Ok(None) => {}
        Err(e) => {
            tracing::warn!(error = %e, "failed to read github.pat.json; falling back to host env");
        }
    }
    env_val
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .map(|t| (t, "env"))
}

/// Resolve the active GitHub PAT and its origin (`"ui_override"` or `"env"`).
pub fn resolve_github_pat_with_source(
    data_dir: &Path,
    token_env: &str,
) -> Option<(String, &'static str)> {
    resolve_github_pat_with_env_value(data_dir, read_env_token(token_env))
}

/// Resolve the active GitHub PAT token without allocating source metadata.
pub fn resolve_github_pat(data_dir: &Path, token_env: &str) -> Option<String> {
    resolve_github_pat_with_source(data_dir, token_env).map(|(tok, _)| tok)
}

fn github_pat_status_with_env_value(
    data_dir: &Path,
    config: &TakeoverConfig,
    env_val: Option<String>,
) -> GithubPatStatusDto {
    let trimmed_env = env_val
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let env_present = trimmed_env.is_some();
    let api_base = config.github.api_base.trim_end_matches('/').to_string();
    let token_env = config.github.token_env.clone();

    match read_stored_pat(data_dir) {
        Ok(Some((token, updated_at_ms))) => {
            return GithubPatStatusDto {
                configured: true,
                source: "ui_override".to_string(),
                token_env,
                env_present,
                masked_preview: Some(mask_pat_preview(token.as_str())),
                updated_at_ms: Some(updated_at_ms),
                api_base,
            };
        }
        Ok(None) => {}
        Err(e) => {
            tracing::warn!(error = %e, "failed to read github.pat.json while building status");
        }
    }

    if let Some(env_tok) = trimmed_env {
        GithubPatStatusDto {
            configured: true,
            source: "env".to_string(),
            token_env,
            env_present,
            masked_preview: Some(mask_pat_preview(&env_tok)),
            updated_at_ms: None,
            api_base,
        }
    } else {
        GithubPatStatusDto {
            configured: false,
            source: "none".to_string(),
            token_env,
            env_present,
            masked_preview: None,
            updated_at_ms: None,
            api_base,
        }
    }
}

/// Build the masked GitHub PAT status DTO for the Web Admin API.
pub fn github_pat_status(data_dir: &Path, config: &TakeoverConfig) -> GithubPatStatusDto {
    github_pat_status_with_env_value(data_dir, config, read_env_token(&config.github.token_env))
}

/// Atomically persist a validated GitHub PAT to `<data_dir>/github.pat.json` (`0600` on Unix).
pub fn save_github_pat(data_dir: &Path, raw_token: &str) -> Result<i64, String> {
    let token = validate_pat_input(raw_token)?;
    fs::create_dir_all(data_dir)
        .map_err(|e| format!("failed to create data_dir {}: {e}", data_dir.display()))?;

    let updated_at_ms = chrono::Utc::now().timestamp_millis();
    let mut payload = StoredPatFile {
        token,
        updated_at_ms,
    };
    let bytes_res = serde_json::to_vec_pretty(&payload)
        .map_err(|e| format!("failed to encode PAT record: {e}"));
    payload.token.zeroize();
    let mut bytes = bytes_res?;

    let tmp_path = data_dir.join(format!(".{PAT_FILE_NAME}.tmp.{}", Uuid::new_v4()));
    let write_res = (|| -> Result<(), String> {
        let mut opts = OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        opts.mode(0o600);
        let mut file = opts
            .open(&tmp_path)
            .map_err(|e| format!("failed to create temp PAT file: {e}"))?;
        file.write_all(&bytes)
            .map_err(|e| format!("failed to write temp PAT file: {e}"))?;
        file.sync_all()
            .map_err(|e| format!("failed to sync temp PAT file: {e}"))?;
        drop(file);
        #[cfg(unix)]
        fs::set_permissions(&tmp_path, fs::Permissions::from_mode(0o600))
            .map_err(|e| format!("failed to chmod 0600 temp PAT file: {e}"))?;
        Ok(())
    })();
    bytes.zeroize();

    if let Err(e) = write_res {
        let _ = fs::remove_file(&tmp_path);
        return Err(e);
    }

    let final_path = pat_file_path(data_dir);
    if let Err(e) = fs::rename(&tmp_path, &final_path) {
        let _ = fs::remove_file(&tmp_path);
        return Err(format!("failed to replace {}: {e}", final_path.display()));
    }
    Ok(updated_at_ms)
}

/// Remove `<data_dir>/github.pat.json` so consumers fall back to host env or `"none"`.
pub fn clear_github_pat(data_dir: &Path) -> Result<(), String> {
    let path = pat_file_path(data_dir);
    match fs::remove_file(&path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
        Err(e) => Err(format!("failed to remove {}: {e}", path.display())),
    }
}

/// Probe `GET {api_base}/rate_limit` with the candidate token (5s timeout, never echoes token).
pub fn verify_github_pat(api_base: &str, token: &str) -> GithubPatVerifyResultDto {
    let base = api_base.trim_end_matches('/');
    let url = format!("{base}/rate_limit");
    let trimmed = token.trim();
    let is_local = url.starts_with("http://127.0.0.1")
        || url.starts_with("http://localhost")
        || url.starts_with("http://[::1]");

    let req = ureq::get(&url)
        .header("Authorization", &format!("Bearer {trimmed}"))
        .header("Accept", "application/vnd.github+json")
        .header("User-Agent", "actflow/0.1")
        .header("X-GitHub-Api-Version", "2022-11-28");
    let mut cfg = req
        .config()
        .timeout_global(Some(Duration::from_secs(5)))
        .http_status_as_error(false);
    if is_local {
        cfg = cfg.proxy(None);
    }

    match cfg.build().call() {
        Ok(resp) => {
            let status = resp.status().as_u16();
            let scopes = resp
                .headers()
                .get("x-oauth-scopes")
                .and_then(|v| v.to_str().ok())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string);
            let rate_limit_remaining = resp
                .headers()
                .get("x-ratelimit-remaining")
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.trim().parse::<i64>().ok());

            if status == 200 {
                GithubPatVerifyResultDto {
                    valid: true,
                    http_status: Some(status),
                    scopes,
                    rate_limit_remaining,
                    message: "GitHub API 鉴权有效".to_string(),
                }
            } else {
                GithubPatVerifyResultDto {
                    valid: false,
                    http_status: Some(status),
                    scopes,
                    rate_limit_remaining,
                    message: format!(
                        "GitHub API 鉴权失败（HTTP {status}），请检查 PAT 是否有效或未过期"
                    ),
                }
            }
        }
        Err(e) => GithubPatVerifyResultDto {
            valid: false,
            http_status: None,
            scopes: None,
            rate_limit_remaining: None,
            message: format!("无法连通 GitHub API（{base}）：{e}"),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("actflow-pat-test-{tag}-{}", Uuid::new_v4()));
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn mask_preview_hides_middle_and_short_tokens() {
        assert_eq!(mask_pat_preview("ghp_1234567890abcdef"), "ghp_••••••cdef");
        assert_eq!(mask_pat_preview("short_tok"), "••••••");
        assert_eq!(mask_pat_preview("  1234567890  "), "1234••••••7890");
    }

    #[test]
    fn validate_pat_rejects_empty_and_whitespace_or_control_chars() {
        assert!(validate_pat_input("").is_err());
        assert!(validate_pat_input("   \t ").is_err());
        assert!(validate_pat_input("ghp_abc def").is_err());
        assert!(validate_pat_input("ghp_abc\ndef").is_err());
        assert!(validate_pat_input("ghp_abc\x00def").is_err());
        assert_eq!(
            validate_pat_input("  ghp_valid_1234567890  ").unwrap(),
            "ghp_valid_1234567890"
        );
    }

    #[test]
    fn store_precedence_masking_permissions_and_clear_fallback() {
        let dir = temp_dir("precedence");
        let cfg = TakeoverConfig::default();
        let ui_tok = "ghp_ui_override_9876543210";
        let env_tok = "ghp_env_fallback_1122334455";

        // Initially absent
        assert!(resolve_github_pat_with_env_value(&dir, None).is_none());
        let st_none = github_pat_status_with_env_value(&dir, &cfg, None);
        assert!(!st_none.configured);
        assert_eq!(st_none.source, "none");
        assert!(!st_none.env_present);
        assert!(st_none.masked_preview.is_none());

        // Env-only fallback
        assert_eq!(
            resolve_github_pat_with_env_value(&dir, Some(env_tok.to_string())),
            Some((env_tok.to_string(), "env"))
        );
        let st_env = github_pat_status_with_env_value(&dir, &cfg, Some(env_tok.to_string()));
        assert!(st_env.configured);
        assert_eq!(st_env.source, "env");
        assert!(st_env.env_present);
        assert_eq!(st_env.masked_preview.as_deref(), Some("ghp_••••••4455"));
        assert!(!serde_json::to_string(&st_env).unwrap().contains(env_tok));

        // Save Web UI override -> takes precedence and writes 0600 on Unix
        let ts = save_github_pat(&dir, ui_tok).unwrap();
        assert!(ts > 0);
        let file_path = pat_file_path(&dir);
        assert!(file_path.exists());
        #[cfg(unix)]
        {
            let mode = fs::metadata(&file_path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600, "expected 0600 permissions, got {mode:o}");
        }

        assert_eq!(
            resolve_github_pat_with_env_value(&dir, Some(env_tok.to_string())),
            Some((ui_tok.to_string(), "ui_override"))
        );
        let st_ui = github_pat_status_with_env_value(&dir, &cfg, Some(env_tok.to_string()));
        assert!(st_ui.configured);
        assert_eq!(st_ui.source, "ui_override");
        assert!(st_ui.env_present);
        assert_eq!(st_ui.masked_preview.as_deref(), Some("ghp_••••••3210"));
        assert_eq!(st_ui.updated_at_ms, Some(ts));
        assert!(!serde_json::to_string(&st_ui).unwrap().contains(ui_tok));

        // Atomic overwrite works cleanly
        let ui_tok_2 = "github_pat_replaced_AAAABBBB";
        let ts_2 = save_github_pat(&dir, ui_tok_2).unwrap();
        assert!(ts_2 >= ts);
        assert_eq!(
            resolve_github_pat_with_env_value(&dir, Some(env_tok.to_string())),
            Some((ui_tok_2.to_string(), "ui_override"))
        );

        // Clear falls back to env, and repeated clear is idempotent
        clear_github_pat(&dir).unwrap();
        assert!(!file_path.exists());
        assert_eq!(
            resolve_github_pat_with_env_value(&dir, Some(env_tok.to_string())),
            Some((env_tok.to_string(), "env"))
        );
        assert!(resolve_github_pat_with_env_value(&dir, None).is_none());
        clear_github_pat(&dir).unwrap();

        let _ = fs::remove_dir_all(&dir);
    }
}
