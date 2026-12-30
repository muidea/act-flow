use std::collections::BTreeMap;

use thiserror::Error;

use crate::masker::SecretMasker;

/// High-risk environment variables blocked from injection via `$GITHUB_ENV`.
const BLOCKED_ENV_PREFIXES: &[&str] = &["LD_", "DYLD_"];
const BLOCKED_ENV_EXACT: &[&str] = &["NODE_OPTIONS", "BASH_ENV", "ENV"];

/// Errors returned while parsing `$GITHUB_ENV` / `$GITHUB_OUTPUT` / `$GITHUB_STATE` files.
#[derive(Debug, Error)]
pub enum FileCommandError {
    #[error("invalid file command syntax at line {line}: {reason}")]
    InvalidSyntax { line: usize, reason: String },
    #[error("blocked dangerous environment variable '{0}' in $GITHUB_ENV")]
    BlockedEnvKey(String),
}

/// Display annotation parsed after secret masking.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LogAnnotation {
    Plain(String),
    GroupStart(String),
    GroupEnd,
    Warning(String),
    Error(String),
    Debug(String),
    LegacySetOutput { name: String, value: String },
    LegacySaveState { name: String, value: String },
    Suppressed,
}

/// Three-stage GitHub Actions stdout/stderr command & masking pipeline:
/// 1. Pre-mask control command intercept (`::stop-commands::`, `::add-mask::`)
/// 2. Cross-chunk `SecretMasker` redaction
/// 3. Display annotation parsing (`::group::`, `::warning::`, etc.)
pub struct OutputPipeline {
    stop_token: Option<String>,
    pub masker: SecretMasker,
}

impl Default for OutputPipeline {
    fn default() -> Self {
        Self::new(SecretMasker::new())
    }
}

impl OutputPipeline {
    pub fn new(masker: SecretMasker) -> Self {
        Self {
            stop_token: None,
            masker,
        }
    }

    /// Process a single logical output line through all three stages.
    pub fn process_line(&mut self, raw_line: &str) -> LogAnnotation {
        let trimmed = raw_line.trim_end_matches(['\r', '\n']);

        // Stage 1: Control commands (before masking)
        if let Some(token) = &self.stop_token {
            let resume_cmd = format!("::{token}::");
            if trimmed == resume_cmd {
                self.stop_token = None;
                return LogAnnotation::Suppressed;
            }
            // While paused, skip command interpretation and go straight to masking.
            return LogAnnotation::Plain(self.masker.mask_line(trimmed));
        }

        if let Some(rest) = trimmed.strip_prefix("::stop-commands::") {
            let token = rest.trim();
            if !token.is_empty() {
                self.stop_token = Some(token.to_string());
                return LogAnnotation::Suppressed;
            }
        }

        if let Some(secret) = trimmed.strip_prefix("::add-mask::") {
            if !secret.is_empty() {
                self.masker.register_secret(secret);
            }
            return LogAnnotation::Suppressed;
        }

        // Stage 2: Secret masking
        let safe = self.masker.mask_line(trimmed);

        // Stage 3: Display annotation parsing
        if let Some(title) = safe.strip_prefix("::group::") {
            return LogAnnotation::GroupStart(title.to_string());
        }
        if safe == "::endgroup::" {
            return LogAnnotation::GroupEnd;
        }
        if let Some(msg) = strip_command_prefix(&safe, "warning") {
            return LogAnnotation::Warning(msg.to_string());
        }
        if let Some(msg) = strip_command_prefix(&safe, "error") {
            return LogAnnotation::Error(msg.to_string());
        }
        if let Some(msg) = strip_command_prefix(&safe, "debug") {
            return LogAnnotation::Debug(msg.to_string());
        }
        if let Some((name, val)) = parse_legacy_named_cmd(&safe, "set-output") {
            return LogAnnotation::LegacySetOutput { name, value: val };
        }
        if let Some((name, val)) = parse_legacy_named_cmd(&safe, "save-state") {
            return LogAnnotation::LegacySaveState { name, value: val };
        }

        LogAnnotation::Plain(safe)
    }
}

fn strip_command_prefix<'a>(line: &'a str, cmd: &str) -> Option<&'a str> {
    let prefix = format!("::{cmd}");
    let rest = line.strip_prefix(&prefix)?;
    if let Some(after) = rest.strip_prefix("::") {
        return Some(after);
    }
    if rest.starts_with(' ')
        && let Some(idx) = rest.find("::")
    {
        return Some(&rest[idx + 2..]);
    }
    None
}

fn parse_legacy_named_cmd(line: &str, cmd: &str) -> Option<(String, String)> {
    let prefix = format!("::{cmd} ");
    let rest = line.strip_prefix(&prefix)?;
    let (params, val) = rest.split_once("::")?;
    for part in params.split(',') {
        if let Some(name) = part.trim().strip_prefix("name=") {
            return Some((name.to_string(), val.to_string()));
        }
    }
    None
}

/// Parse `$GITHUB_ENV`, `$GITHUB_OUTPUT`, or `$GITHUB_STATE` file content.
/// Supports both `KEY=VALUE` and heredoc `KEY<<DELIMITER ... DELIMITER`.
/// When `enforce_env_blacklist` is true (`$GITHUB_ENV`), rejects high-risk keys.
pub fn parse_key_value_file(
    content: &str,
    enforce_env_blacklist: bool,
) -> Result<BTreeMap<String, String>, FileCommandError> {
    let mut out = BTreeMap::new();
    let lines: Vec<&str> = content.lines().collect();
    let mut i = 0;

    while i < lines.len() {
        let line = lines[i];
        if line.trim().is_empty() {
            i += 1;
            continue;
        }
        if let Some((key_raw, delim_raw)) = line.split_once("<<") {
            let key = key_raw.trim();
            if key.is_empty() {
                return Err(FileCommandError::InvalidSyntax {
                    line: i + 1,
                    reason: "empty key before '<<'".to_string(),
                });
            }
            if delim_raw.is_empty() {
                return Err(FileCommandError::InvalidSyntax {
                    line: i + 1,
                    reason: "empty heredoc delimiter".to_string(),
                });
            }
            if enforce_env_blacklist && is_blocked_env_key(key) {
                return Err(FileCommandError::BlockedEnvKey(key.to_string()));
            }
            i += 1;
            let mut buf = Vec::new();
            let mut closed = false;
            while i < lines.len() {
                if lines[i] == delim_raw {
                    closed = true;
                    i += 1;
                    break;
                }
                buf.push(lines[i]);
                i += 1;
            }
            if !closed {
                return Err(FileCommandError::InvalidSyntax {
                    line: i,
                    reason: format!("unterminated heredoc delimiter '{delim_raw}'"),
                });
            }
            out.insert(key.to_string(), buf.join("\n"));
        } else if let Some((key_raw, val)) = line.split_once('=') {
            let key = key_raw.trim();
            if key.is_empty() {
                return Err(FileCommandError::InvalidSyntax {
                    line: i + 1,
                    reason: "empty key before '='".to_string(),
                });
            }
            if enforce_env_blacklist && is_blocked_env_key(key) {
                return Err(FileCommandError::BlockedEnvKey(key.to_string()));
            }
            out.insert(key.to_string(), val.to_string());
            i += 1;
        } else {
            return Err(FileCommandError::InvalidSyntax {
                line: i + 1,
                reason: "expected KEY=VALUE or KEY<<DELIMITER".to_string(),
            });
        }
    }

    Ok(out)
}

/// Parse `$GITHUB_ENV` per-entry, applying safe keys and returning blocked key names
/// (e.g. `LD_*`, `DYLD_*`, `NODE_OPTIONS`, `BASH_ENV`, `ENV`) instead of aborting the whole file.
pub fn parse_github_env_filtered(
    content: &str,
) -> Result<(BTreeMap<String, String>, Vec<String>), FileCommandError> {
    let mut out = BTreeMap::new();
    let mut skipped_blocked = Vec::new();
    let lines: Vec<&str> = content.lines().collect();
    let mut i = 0;

    while i < lines.len() {
        let line = lines[i];
        if line.trim().is_empty() {
            i += 1;
            continue;
        }
        if let Some((key_raw, delim_raw)) = line.split_once("<<") {
            let key = key_raw.trim();
            if key.is_empty() {
                return Err(FileCommandError::InvalidSyntax {
                    line: i + 1,
                    reason: "empty key before '<<'".to_string(),
                });
            }
            if delim_raw.is_empty() {
                return Err(FileCommandError::InvalidSyntax {
                    line: i + 1,
                    reason: "empty heredoc delimiter".to_string(),
                });
            }
            let blocked = is_blocked_env_key(key);
            i += 1;
            let mut buf = Vec::new();
            let mut closed = false;
            while i < lines.len() {
                if lines[i] == delim_raw {
                    closed = true;
                    i += 1;
                    break;
                }
                buf.push(lines[i]);
                i += 1;
            }
            if !closed {
                return Err(FileCommandError::InvalidSyntax {
                    line: i,
                    reason: format!("unterminated heredoc delimiter '{delim_raw}'"),
                });
            }
            if blocked {
                skipped_blocked.push(key.to_string());
            } else {
                out.insert(key.to_string(), buf.join("\n"));
            }
        } else if let Some((key_raw, val)) = line.split_once('=') {
            let key = key_raw.trim();
            if key.is_empty() {
                return Err(FileCommandError::InvalidSyntax {
                    line: i + 1,
                    reason: "empty key before '='".to_string(),
                });
            }
            if is_blocked_env_key(key) {
                skipped_blocked.push(key.to_string());
            } else {
                out.insert(key.to_string(), val.to_string());
            }
            i += 1;
        } else {
            return Err(FileCommandError::InvalidSyntax {
                line: i + 1,
                reason: "expected KEY=VALUE or KEY<<DELIMITER".to_string(),
            });
        }
    }

    Ok((out, skipped_blocked))
}

/// Check whether an environment variable name is forbidden in `$GITHUB_ENV`.
pub fn is_blocked_env_key(key: &str) -> bool {
    let upper = key.to_ascii_uppercase();
    BLOCKED_ENV_EXACT.contains(&upper.as_str())
        || BLOCKED_ENV_PREFIXES.iter().any(|p| upper.starts_with(p))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn add_mask_and_stop_commands_pipeline() {
        let mut pipe = OutputPipeline::default();
        assert_eq!(
            pipe.process_line("::add-mask::s3cr3t"),
            LogAnnotation::Suppressed
        );
        assert_eq!(
            pipe.process_line("leaking s3cr3t here"),
            LogAnnotation::Plain("leaking *** here".to_string())
        );
        assert_eq!(
            pipe.process_line("::stop-commands::endtok"),
            LogAnnotation::Suppressed
        );
        assert_eq!(
            pipe.process_line("::warning::not parsed while paused s3cr3t"),
            LogAnnotation::Plain("::warning::not parsed while paused ***".to_string())
        );
        assert_eq!(pipe.process_line("::endtok::"), LogAnnotation::Suppressed);
        assert_eq!(
            pipe.process_line("::warning::active again"),
            LogAnnotation::Warning("active again".to_string())
        );
    }

    #[test]
    fn parses_multiline_github_env_and_blocks_dangerous_keys() {
        let good = "FOO=bar\nMULTI<<EOF\nline1\nline2\nEOF\n";
        let map = parse_key_value_file(good, true).unwrap();
        assert_eq!(map["FOO"], "bar");
        assert_eq!(map["MULTI"], "line1\nline2");

        let bad = "LD_PRELOAD=/tmp/evil.so\n";
        assert!(matches!(
            parse_key_value_file(bad, true),
            Err(FileCommandError::BlockedEnvKey(_))
        ));
        assert!(matches!(
            parse_key_value_file("NODE_OPTIONS=--require=/x.js\n", true),
            Err(FileCommandError::BlockedEnvKey(_))
        ));
    }

    #[test]
    fn parse_github_env_filtered_applies_safe_keys_and_skips_blocked_keys() {
        let content = "\
pythonLocation=/opt/python\n\
LD_LIBRARY_PATH=/opt/python/lib\n\
SAFE_MULTI<<EOF\n\
line1\n\
line2\n\
EOF\n\
LD_PRELOAD<<EOF\n\
/tmp/evil.so\n\
EOF\n\
PKG_CONFIG_PATH=/opt/python/lib/pkgconfig\n";
        let (safe, skipped) = parse_github_env_filtered(content).unwrap();
        assert_eq!(
            safe.get("pythonLocation").map(String::as_str),
            Some("/opt/python")
        );
        assert_eq!(
            safe.get("SAFE_MULTI").map(String::as_str),
            Some("line1\nline2")
        );
        assert_eq!(
            safe.get("PKG_CONFIG_PATH").map(String::as_str),
            Some("/opt/python/lib/pkgconfig")
        );
        assert_eq!(safe.len(), 3);
        assert_eq!(skipped, vec!["LD_LIBRARY_PATH", "LD_PRELOAD"]);
    }
}
