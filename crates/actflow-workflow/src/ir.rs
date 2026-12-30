use std::collections::BTreeMap;

use indexmap::IndexMap;
use serde::{Deserialize, Deserializer, Serialize};
use thiserror::Error;

/// Errors returned while normalizing GitHub Actions workflow or action YAML.
#[derive(Debug, Error)]
pub enum WorkflowParseError {
    #[error("YAML parse error: {0}")]
    Yaml(#[from] serde_yaml_ng::Error),
    #[error("workflow validation error: {0}")]
    Validation(String),
}

/// Normalized workflow intermediate representation (`WorkflowIr`).
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct WorkflowIr {
    pub name: Option<String>,
    #[serde(rename = "on", deserialize_with = "deserialize_on_spec")]
    pub on: IndexMap<String, EventFilterSpec>,
    pub env: BTreeMap<String, String>,
    pub defaults: DefaultsSpec,
    pub concurrency: Option<ConcurrencySpec>,
    pub jobs: IndexMap<String, JobSpec>,
}

impl WorkflowIr {
    /// Parse and normalize a GitHub Actions `.github/workflows/*.yml` document.
    pub fn parse_yaml(yaml: &str) -> Result<Self, WorkflowParseError> {
        let ir: Self = serde_yaml_ng::from_str(yaml)?;
        if ir.jobs.is_empty() {
            return Err(WorkflowParseError::Validation(
                "workflow defines no jobs".to_string(),
            ));
        }
        Ok(ir)
    }

    /// Serialize an expanded `WorkflowIr` back to YAML for downstream worker execution.
    pub fn to_yaml(&self) -> Result<String, WorkflowParseError> {
        Ok(serde_yaml_ng::to_string(self)?)
    }

    /// Effective display name falling back to workflow filename.
    pub fn display_name<'a>(&'a self, fallback_path: &'a str) -> &'a str {
        self.name
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(fallback_path)
    }
}

/// Trigger event filters normalized from `on:` (including Phase 2 `workflow_call` interface).
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct EventFilterSpec {
    pub branches: Vec<String>,
    #[serde(rename = "branches-ignore")]
    pub branches_ignore: Vec<String>,
    pub tags: Vec<String>,
    #[serde(rename = "tags-ignore")]
    pub tags_ignore: Vec<String>,
    pub paths: Vec<String>,
    #[serde(rename = "paths-ignore")]
    pub paths_ignore: Vec<String>,
    pub types: Vec<String>,
    pub inputs: BTreeMap<String, WorkflowCallInputSpec>,
    pub outputs: BTreeMap<String, WorkflowCallOutputSpec>,
    pub secrets: BTreeMap<String, WorkflowCallSecretSpec>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct WorkflowCallInputSpec {
    pub description: Option<String>,
    pub required: bool,
    #[serde(rename = "type")]
    pub value_type: Option<String>,
    pub default: Option<serde_json::Value>,
    pub options: Vec<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct WorkflowCallOutputSpec {
    pub description: Option<String>,
    pub value: Option<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct WorkflowCallSecretSpec {
    pub description: Option<String>,
    pub required: bool,
}

/// Polymorphic `environment:` specification (`"production"` or `{ name, url }`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct EnvironmentRefSpec {
    pub name: String,
    pub url: Option<String>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum RawEnvironmentRef {
    Name(String),
    Detailed {
        name: String,
        #[serde(default)]
        url: Option<String>,
    },
}

fn deserialize_environment_ref<'de, D>(
    deserializer: D,
) -> Result<Option<EnvironmentRefSpec>, D::Error>
where
    D: Deserializer<'de>,
{
    let raw = Option::<RawEnvironmentRef>::deserialize(deserializer)?;
    Ok(raw.map(|r| match r {
        RawEnvironmentRef::Name(name) => EnvironmentRefSpec { name, url: None },
        RawEnvironmentRef::Detailed { name, url } => EnvironmentRefSpec { name, url },
    }))
}

/// Polymorphic `secrets:` field on a reusable workflow caller job (`"inherit"` or key-value map).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum JobSecretsSpec {
    Inherit(String),
    Map(BTreeMap<String, String>),
}

impl JobSecretsSpec {
    pub fn is_inherit(&self) -> bool {
        matches!(self, Self::Inherit(s) if s.eq_ignore_ascii_case("inherit"))
    }
}

/// Post-expansion secret scoping policy for jobs expanded from a Reusable Workflow (`workflow_call`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum CallSecretsPolicy {
    /// `secrets: inherit` — callee receives all caller project secrets.
    Inherit,
    /// Explicit or empty mapping (`callee_secret_key -> caller_secret_key`).
    Mapped {
        #[serde(default)]
        mapping: BTreeMap<String, String>,
    },
}

/// Job-level service container specification (`jobs.<id>.services.<service_id>`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ServiceContainerSpec {
    pub image: String,
    pub env: BTreeMap<String, String>,
    pub ports: Vec<String>,
    pub volumes: Vec<String>,
    pub options: Option<String>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum RawOn {
    Single(String),
    List(Vec<String>),
    Map(IndexMap<String, Option<EventFilterSpec>>),
}

fn deserialize_on_spec<'de, D>(
    deserializer: D,
) -> Result<IndexMap<String, EventFilterSpec>, D::Error>
where
    D: Deserializer<'de>,
{
    let raw = Option::<RawOn>::deserialize(deserializer)?;
    let mut out = IndexMap::new();
    match raw {
        None => {}
        Some(RawOn::Single(ev)) => {
            out.insert(ev, EventFilterSpec::default());
        }
        Some(RawOn::List(list)) => {
            for ev in list {
                out.insert(ev, EventFilterSpec::default());
            }
        }
        Some(RawOn::Map(map)) => {
            for (k, v) in map {
                out.insert(k, v.unwrap_or_default());
            }
        }
    }
    Ok(out)
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct DefaultsSpec {
    pub run: RunDefaultsSpec,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct RunDefaultsSpec {
    pub shell: Option<String>,
    #[serde(rename = "working-directory")]
    pub working_directory: Option<String>,
}

/// Polymorphic `concurrency:` specification (`"group"` or `{ group, cancel-in-progress }`).
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ConcurrencySpec {
    Group(String),
    Detailed {
        group: String,
        #[serde(default, rename = "cancel-in-progress")]
        cancel_in_progress: bool,
    },
}

impl ConcurrencySpec {
    pub fn group_expr(&self) -> &str {
        match self {
            Self::Group(g) => g,
            Self::Detailed { group, .. } => group,
        }
    }

    pub fn cancel_in_progress(&self) -> bool {
        match self {
            Self::Group(_) => false,
            Self::Detailed {
                cancel_in_progress, ..
            } => *cancel_in_progress,
        }
    }
}

/// Normalized Job specification (Phase 1 + Phase 2 `uses:` reusable workflows, `environment:`, `services:`).
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct JobSpec {
    pub name: Option<String>,
    #[serde(rename = "runs-on", deserialize_with = "deserialize_runs_on")]
    pub runs_on: Vec<String>,
    #[serde(deserialize_with = "deserialize_string_or_vec")]
    pub needs: Vec<String>,
    #[serde(rename = "if")]
    pub if_expr: Option<String>,
    pub env: BTreeMap<String, String>,
    pub defaults: DefaultsSpec,
    pub strategy: Option<StrategySpec>,
    pub outputs: BTreeMap<String, String>,
    #[serde(rename = "timeout-minutes")]
    pub timeout_minutes: Option<u64>,
    #[serde(rename = "continue-on-error")]
    pub continue_on_error: bool,
    pub steps: Vec<StepSpec>,
    /// Phase 2: Reusable workflow reference (`./.github/workflows/foo.yml` or `owner/repo/.github/workflows/foo.yml@ref`).
    pub uses: Option<String>,
    /// Phase 2: Inputs passed to reusable workflow via `with:`.
    pub with: BTreeMap<String, serde_json::Value>,
    /// Phase 2: Secrets passed to reusable workflow (`inherit` or explicit map).
    pub secrets: Option<JobSecretsSpec>,
    /// Phase 2: Target deployment environment (`environment: production` or `{ name, url }`).
    #[serde(deserialize_with = "deserialize_environment_ref")]
    pub environment: Option<EnvironmentRefSpec>,
    /// Phase 2: Sidecar service containers (`services.<id>`).
    pub services: BTreeMap<String, ServiceContainerSpec>,
    /// Internal (post-expansion): inputs injected from `workflow_call`.
    #[serde(rename = "x-actflow-inputs")]
    pub call_inputs: BTreeMap<String, serde_json::Value>,
    /// Internal (post-expansion): secret isolation / key-remapping policy from `workflow_call`.
    #[serde(rename = "x-actflow-secrets-policy")]
    pub call_secrets_policy: Option<CallSecretsPolicy>,
    /// Internal (post-expansion): marks a zero-cost coordinator aggregator job for a reusable workflow call.
    #[serde(rename = "x-actflow-reusable-aggregator")]
    pub is_reusable_aggregator: bool,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum RawRunsOn {
    Single(String),
    List(Vec<String>),
    Group {
        #[serde(default)]
        group: Option<String>,
        #[serde(default)]
        labels: Vec<String>,
    },
}

fn deserialize_runs_on<'de, D>(deserializer: D) -> Result<Vec<String>, D::Error>
where
    D: Deserializer<'de>,
{
    let raw = Option::<RawRunsOn>::deserialize(deserializer)?;
    Ok(match raw {
        None => Vec::new(),
        Some(RawRunsOn::Single(s)) => vec![s],
        Some(RawRunsOn::List(v)) => v,
        Some(RawRunsOn::Group { group, mut labels }) => {
            if labels.is_empty()
                && let Some(g) = group
            {
                labels.push(g);
            }
            labels
        }
    })
}

#[derive(Deserialize)]
#[serde(untagged)]
enum StringOrVec {
    Single(String),
    List(Vec<String>),
}

fn deserialize_string_or_vec<'de, D>(deserializer: D) -> Result<Vec<String>, D::Error>
where
    D: Deserializer<'de>,
{
    let raw = Option::<StringOrVec>::deserialize(deserializer)?;
    Ok(match raw {
        None => Vec::new(),
        Some(StringOrVec::Single(s)) => vec![s],
        Some(StringOrVec::List(v)) => v,
    })
}

/// Matrix strategy configuration.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct StrategySpec {
    pub matrix: IndexMap<String, serde_json::Value>,
    #[serde(rename = "fail-fast")]
    pub fail_fast: bool,
    #[serde(rename = "max-parallel")]
    pub max_parallel: Option<usize>,
}

impl Default for StrategySpec {
    fn default() -> Self {
        Self {
            matrix: IndexMap::new(),
            fail_fast: true,
            max_parallel: None,
        }
    }
}

/// Normalized Step specification.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct StepSpec {
    pub id: Option<String>,
    pub name: Option<String>,
    #[serde(rename = "if")]
    pub if_expr: Option<String>,
    pub uses: Option<String>,
    pub run: Option<String>,
    pub shell: Option<String>,
    #[serde(rename = "working-directory")]
    pub working_directory: Option<String>,
    pub env: BTreeMap<String, String>,
    pub with: BTreeMap<String, serde_json::Value>,
    #[serde(rename = "continue-on-error")]
    pub continue_on_error: bool,
    #[serde(rename = "timeout-minutes")]
    pub timeout_minutes: Option<u64>,
}

/// Parsed `action.yml` / `action.yaml` manifest for Composite & Node actions.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ActionManifest {
    pub name: String,
    pub inputs: BTreeMap<String, ActionInputSpec>,
    pub outputs: BTreeMap<String, ActionOutputSpec>,
    pub runs: ActionRunsSpec,
}

impl ActionManifest {
    pub fn parse_yaml(yaml: &str) -> Result<Self, WorkflowParseError> {
        Ok(serde_yaml_ng::from_str(yaml)?)
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ActionInputSpec {
    pub description: Option<String>,
    pub required: bool,
    pub default: Option<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ActionOutputSpec {
    pub description: Option<String>,
    pub value: Option<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ActionRunsSpec {
    pub using: String,
    pub main: Option<String>,
    pub pre: Option<String>,
    #[serde(rename = "pre-if")]
    pub pre_if: Option<String>,
    pub post: Option<String>,
    #[serde(rename = "post-if")]
    pub post_if: Option<String>,
    pub steps: Vec<StepSpec>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_polymorphic_on_runs_on_and_needs() {
        let yaml = r#"
name: CI
on:
  push:
    branches: [main, "release/*"]
    paths: ["crates/**", "!docs/**"]
  pull_request:
    types: [opened, synchronize]
jobs:
  lint:
    runs-on: ubuntu-latest
    steps:
      - run: cargo fmt --check
  test:
    needs: lint
    runs-on: [self-hosted, linux]
    strategy:
      fail-fast: true
      max-parallel: 2
      matrix:
        os: [ubuntu-latest, macos-latest]
    steps:
      - uses: actions/checkout@v4
"#;
        let ir = WorkflowIr::parse_yaml(yaml).expect("parse workflow");
        assert_eq!(ir.name.as_deref(), Some("CI"));
        assert!(ir.on.contains_key("push"));
        assert!(ir.on.contains_key("pull_request"));
        assert_eq!(ir.jobs["lint"].runs_on, vec!["ubuntu-latest"]);
        assert_eq!(ir.jobs["test"].needs, vec!["lint"]);
        assert_eq!(ir.jobs["test"].runs_on, vec!["self-hosted", "linux"]);
        assert_eq!(
            ir.jobs["test"].strategy.as_ref().unwrap().max_parallel,
            Some(2)
        );
    }

    #[test]
    fn normalizes_shorthand_on_list_and_string() {
        let yaml = r#"
on: [push, pull_request]
jobs:
  build:
    runs-on: ubuntu-latest
    steps:
      - run: echo ok
"#;
        let ir = WorkflowIr::parse_yaml(yaml).expect("parse shorthand on");
        assert_eq!(ir.on.len(), 2);
        assert!(ir.on.contains_key("push"));
        assert!(ir.on.contains_key("pull_request"));
    }
}
