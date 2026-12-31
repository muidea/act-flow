//! Hot-reloadable Runner label route overrides persisted in `<data_dir>/runner.override.json`.
//!
//! When `runner.override.json` exists, its `labels` map fully replaces `takeover.toml`'s
//! `[runner.labels]` map so operators can add, modify, or remove labels without tombstones.
//! Deleting the override file restores `takeover.toml` defaults immediately.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use actflow_proto::{HostProfile, LabelRoute};
use serde::{Deserialize, Serialize};

pub const RUNNER_OVERRIDE_FILE: &str = "runner.override.json";

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct RunnerOverrideFile {
    pub labels: BTreeMap<String, LabelRoute>,
}

pub fn override_file_path(data_dir: &Path) -> PathBuf {
    data_dir.join(RUNNER_OVERRIDE_FILE)
}

/// Validate a runner label map against configured `host_profiles`.
pub fn validate_label_routes(
    labels: &BTreeMap<String, LabelRoute>,
    host_profiles: &BTreeMap<String, HostProfile>,
) -> Result<(), String> {
    if labels.is_empty() {
        return Err("at least one runner label route is required".to_string());
    }
    for (raw_label, route) in labels {
        let label = raw_label.trim();
        if label.is_empty() || label != raw_label {
            return Err(format!(
                "runner label '{raw_label}' must be non-empty without leading/trailing spaces"
            ));
        }
        if label.len() > 128 {
            return Err(format!("runner label '{label}' exceeds 128 characters"));
        }
        if label.chars().any(char::is_control) {
            return Err(format!(
                "runner label '{label}' must not contain control characters"
            ));
        }
        match route {
            LabelRoute::Host { profile } => {
                if profile.trim().is_empty() {
                    return Err(format!("label '{label}': host profile must be non-empty"));
                }
                if !host_profiles.contains_key(profile) {
                    return Err(format!("label '{label}': unknown host profile '{profile}'"));
                }
            }
            LabelRoute::Docker { image } => {
                if image.trim().is_empty() {
                    return Err(format!("label '{label}': docker image must be non-empty"));
                }
                if image.chars().any(char::is_control) {
                    return Err(format!(
                        "label '{label}': docker image must not contain control characters"
                    ));
                }
            }
            LabelRoute::Skip { .. } => {}
        }
    }
    Ok(())
}

/// Resolve the active label map. Returns `(effective_labels, override_active)`.
/// Corrupt JSON returns an explicit error instead of silently falling back.
pub fn resolve_effective_labels(
    data_dir: &Path,
    base: &BTreeMap<String, LabelRoute>,
) -> Result<(BTreeMap<String, LabelRoute>, bool), String> {
    let path = override_file_path(data_dir);
    if !path.exists() {
        return Ok((base.clone(), false));
    }
    let raw = std::fs::read_to_string(&path)
        .map_err(|e| format!("failed to read {}: {e}", path.display()))?;
    let parsed: RunnerOverrideFile = serde_json::from_str(&raw)
        .map_err(|e| format!("corrupt runner override file {}: {e}", path.display()))?;
    Ok((parsed.labels, true))
}

/// Atomically persist validated label route overrides to `<data_dir>/runner.override.json`.
pub fn save_label_overrides(
    data_dir: &Path,
    labels: &BTreeMap<String, LabelRoute>,
    host_profiles: &BTreeMap<String, HostProfile>,
) -> Result<BTreeMap<String, LabelRoute>, String> {
    validate_label_routes(labels, host_profiles)?;
    std::fs::create_dir_all(data_dir)
        .map_err(|e| format!("failed to create data_dir {}: {e}", data_dir.display()))?;
    let path = override_file_path(data_dir);
    let tmp = path.with_extension("json.tmp");
    let body = serde_json::to_string_pretty(&RunnerOverrideFile {
        labels: labels.clone(),
    })
    .map_err(|e| format!("failed to serialize runner override: {e}"))?;
    std::fs::write(&tmp, body).map_err(|e| format!("failed to write {}: {e}", tmp.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600));
    }
    std::fs::rename(&tmp, &path)
        .map_err(|e| format!("failed to commit {}: {e}", path.display()))?;
    Ok(labels.clone())
}

/// Remove `<data_dir>/runner.override.json` to restore `takeover.toml` defaults.
pub fn delete_label_overrides(data_dir: &Path) -> Result<bool, String> {
    let path = override_file_path(data_dir);
    if !path.exists() {
        return Ok(false);
    }
    std::fs::remove_file(&path).map_err(|e| format!("failed to delete {}: {e}", path.display()))?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;

    fn sample_profiles() -> BTreeMap<String, HostProfile> {
        let mut m = BTreeMap::new();
        m.insert("default".to_string(), HostProfile::default());
        m
    }

    #[test]
    fn runner_override_round_trip_and_delete() {
        let tmp = std::env::temp_dir().join(format!("actflow-runner-ov-{}", Uuid::new_v4()));
        let mut base = BTreeMap::new();
        base.insert(
            "ubuntu-latest".to_string(),
            LabelRoute::Host {
                profile: "default".to_string(),
            },
        );

        let (eff, active) = resolve_effective_labels(&tmp, &base).unwrap();
        assert!(!active);
        assert_eq!(eff, base);

        let mut custom = BTreeMap::new();
        custom.insert(
            "ubuntu-latest".to_string(),
            LabelRoute::Docker {
                image: "catthehacker/ubuntu:act-24.04".to_string(),
            },
        );
        custom.insert(
            "macos-latest".to_string(),
            LabelRoute::Skip {
                skipped_as_success: true,
            },
        );
        save_label_overrides(&tmp, &custom, &sample_profiles()).unwrap();
        let (eff2, active2) = resolve_effective_labels(&tmp, &base).unwrap();
        assert!(active2);
        assert_eq!(eff2, custom);

        assert!(delete_label_overrides(&tmp).unwrap());
        assert!(!delete_label_overrides(&tmp).unwrap());
        let (eff3, active3) = resolve_effective_labels(&tmp, &base).unwrap();
        assert!(!active3);
        assert_eq!(eff3, base);

        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn runner_override_validates_profiles_images_and_corrupt_json() {
        let profiles = sample_profiles();

        let mut bad_prof = BTreeMap::new();
        bad_prof.insert(
            "ubuntu-latest".to_string(),
            LabelRoute::Host {
                profile: "missing".to_string(),
            },
        );
        assert!(validate_label_routes(&bad_prof, &profiles).is_err());

        let mut bad_img = BTreeMap::new();
        bad_img.insert(
            "ubuntu-latest".to_string(),
            LabelRoute::Docker {
                image: "   ".to_string(),
            },
        );
        assert!(validate_label_routes(&bad_img, &profiles).is_err());

        assert!(validate_label_routes(&BTreeMap::new(), &profiles).is_err());

        let tmp = std::env::temp_dir().join(format!("actflow-runner-corrupt-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&tmp).unwrap();
        std::fs::write(override_file_path(&tmp), "{bad json").unwrap();
        assert!(resolve_effective_labels(&tmp, &BTreeMap::new()).is_err());
        let _ = std::fs::remove_dir_all(&tmp);
    }
}
