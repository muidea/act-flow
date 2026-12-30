use std::collections::{BTreeMap, HashMap};

use actflow_proto::JobRunStatus;
use globset::Glob;
use indexmap::IndexMap;
use petgraph::algo::toposort;
use petgraph::graph::DiGraph;
use serde_json::Value;
use thiserror::Error;

use crate::ir::{
    CallSecretsPolicy, EventFilterSpec, JobSecretsSpec, JobSpec, StrategySpec, WorkflowIr,
};

/// Errors during DAG validation, Matrix expansion, or Reusable Workflow (`workflow_call`) resolution.
#[derive(Debug, Error)]
pub enum PlanError {
    #[error("job '{job}' depends on unknown job '{missing}'")]
    UnknownNeeds { job: String, missing: String },
    #[error("workflow job graph contains a dependency cycle involving '{0}'")]
    CycleDetected(String),
    #[error("invalid glob pattern '{pattern}': {message}")]
    InvalidGlob { pattern: String, message: String },
    #[error("reusable workflow error for '{uses}': {message}")]
    ReusableWorkflow { uses: String, message: String },
}

/// Evaluate whether a list of glob patterns (supporting ordered `!negation`) matches a target string.
pub fn matches_ordered_patterns(patterns: &[String], target: &str) -> Result<bool, PlanError> {
    if patterns.is_empty() {
        return Ok(true);
    }
    let mut matched = false;
    let has_positive = patterns.iter().any(|p| !p.starts_with('!'));
    if !has_positive {
        matched = true;
    }
    for raw in patterns {
        let (negated, pat) = match raw.strip_prefix('!') {
            Some(rest) => (true, rest),
            None => (false, raw.as_str()),
        };
        let matcher = Glob::new(pat)
            .map_err(|e| PlanError::InvalidGlob {
                pattern: raw.clone(),
                message: e.to_string(),
            })?
            .compile_matcher();
        if matcher.is_match(target) {
            matched = !negated;
        }
    }
    Ok(matched)
}

/// Determine whether a workflow `on:` filter matches a trigger event, ref name, optional PR action,
/// and locally computed changed paths (`None` skips path pruning, e.g. on force-push fallback).
pub fn matches_event_filter(
    filter: &EventFilterSpec,
    ref_name: &str,
    pr_action: Option<&str>,
    changed_paths: Option<&[String]>,
) -> Result<bool, PlanError> {
    if !filter.types.is_empty()
        && let Some(action) = pr_action
        && !filter.types.iter().any(|t| t == action)
    {
        return Ok(false);
    }

    if let Some(branch) = ref_name.strip_prefix("refs/heads/") {
        if filter.branches.is_empty()
            && filter.branches_ignore.is_empty()
            && (!filter.tags.is_empty() || !filter.tags_ignore.is_empty())
        {
            return Ok(false);
        }
        if !filter.branches.is_empty() && !matches_ordered_patterns(&filter.branches, branch)? {
            return Ok(false);
        }
        if !filter.branches_ignore.is_empty()
            && matches_ordered_patterns(&filter.branches_ignore, branch)?
        {
            return Ok(false);
        }
    } else if let Some(tag) = ref_name.strip_prefix("refs/tags/") {
        if filter.tags.is_empty()
            && filter.tags_ignore.is_empty()
            && (!filter.branches.is_empty() || !filter.branches_ignore.is_empty())
        {
            return Ok(false);
        }
        if !filter.tags.is_empty() && !matches_ordered_patterns(&filter.tags, tag)? {
            return Ok(false);
        }
        if !filter.tags_ignore.is_empty() && matches_ordered_patterns(&filter.tags_ignore, tag)? {
            return Ok(false);
        }
    }

    if let Some(paths) = changed_paths {
        if !filter.paths.is_empty() {
            let mut any_match = false;
            for p in paths {
                if matches_ordered_patterns(&filter.paths, p)? {
                    any_match = true;
                    break;
                }
            }
            if !any_match {
                return Ok(false);
            }
        }
        if !filter.paths_ignore.is_empty() && !paths.is_empty() {
            let mut all_ignored = true;
            for p in paths {
                if !matches_ordered_patterns(&filter.paths_ignore, p)? {
                    all_ignored = false;
                    break;
                }
            }
            if all_ignored {
                return Ok(false);
            }
        }
    }

    Ok(true)
}

/// Validate the `needs` DAG and return logical job IDs in deterministic topological order.
pub fn topological_job_order(workflow: &WorkflowIr) -> Result<Vec<String>, PlanError> {
    let mut graph = DiGraph::<String, ()>::new();
    let mut indices = HashMap::new();

    for job_id in workflow.jobs.keys() {
        let idx = graph.add_node(job_id.clone());
        indices.insert(job_id.clone(), idx);
    }

    for (job_id, spec) in &workflow.jobs {
        let to = indices[job_id];
        for dep in &spec.needs {
            let Some(&from) = indices.get(dep) else {
                return Err(PlanError::UnknownNeeds {
                    job: job_id.clone(),
                    missing: dep.clone(),
                });
            };
            graph.add_edge(from, to, ());
        }
    }

    match toposort(&graph, None) {
        Ok(order) => Ok(order.into_iter().map(|idx| graph[idx].clone()).collect()),
        Err(cycle) => Err(PlanError::CycleDetected(graph[cycle.node_id()].clone())),
    }
}

/// Expand `strategy.matrix` using GitHub Actions semantics:
/// 1. Stable Cartesian product over base dimensions (excluding `include`/`exclude`)
/// 2. Remove combinations matching any `exclude` subset object
/// 3. Apply `include` objects (merge extra keys on full base match; append as new combination otherwise)
pub fn expand_matrix(strategy: Option<&StrategySpec>) -> Vec<BTreeMap<String, Value>> {
    let Some(spec) = strategy else {
        return vec![BTreeMap::new()];
    };
    if spec.matrix.is_empty() {
        return vec![BTreeMap::new()];
    }

    let mut base_dims: IndexMap<&str, Vec<Value>> = IndexMap::new();
    let mut excludes: Vec<BTreeMap<String, Value>> = Vec::new();
    let mut includes: Vec<BTreeMap<String, Value>> = Vec::new();

    for (k, v) in &spec.matrix {
        match k.as_str() {
            "exclude" => {
                if let Some(arr) = v.as_array() {
                    for item in arr {
                        if let Some(obj) = item.as_object() {
                            excludes.push(
                                obj.iter()
                                    .map(|(ek, ev)| (ek.clone(), ev.clone()))
                                    .collect(),
                            );
                        }
                    }
                }
            }
            "include" => {
                if let Some(arr) = v.as_array() {
                    for item in arr {
                        if let Some(obj) = item.as_object() {
                            includes.push(
                                obj.iter()
                                    .map(|(ik, iv)| (ik.clone(), iv.clone()))
                                    .collect(),
                            );
                        }
                    }
                }
            }
            _ => {
                if let Some(arr) = v.as_array() {
                    base_dims.insert(k.as_str(), arr.clone());
                }
            }
        }
    }

    let mut combos: Vec<BTreeMap<String, Value>> = if base_dims.is_empty() {
        Vec::new()
    } else {
        let mut acc = vec![BTreeMap::new()];
        for (dim_key, values) in &base_dims {
            let mut next = Vec::with_capacity(acc.len() * values.len().max(1));
            for row in &acc {
                for val in values {
                    let mut cloned = row.clone();
                    cloned.insert((*dim_key).to_string(), val.clone());
                    next.push(cloned);
                }
            }
            acc = next;
        }
        acc
    };

    // Apply excludes (subset match)
    combos.retain(|row| {
        !excludes.iter().any(|ex| {
            !ex.is_empty()
                && ex
                    .iter()
                    .all(|(ek, ev)| row.get(ek).is_some_and(|rv| rv == ev))
        })
    });

    // Apply includes
    for inc in includes {
        let mut matched_any = false;
        for row in &mut combos {
            let matches_all_shared = base_dims
                .keys()
                .filter(|k| inc.contains_key(**k))
                .all(|k| row.get(*k) == inc.get(*k));
            let has_base_keys = base_dims.keys().any(|k| inc.contains_key(*k));
            if has_base_keys && matches_all_shared {
                matched_any = true;
                for (ik, iv) in &inc {
                    row.insert(ik.clone(), iv.clone());
                }
            }
        }
        if !matched_any {
            combos.push(inc);
        }
    }

    if combos.is_empty() {
        vec![BTreeMap::new()]
    } else {
        combos
    }
}

/// Reduce multiple matrix instances of a single logical job into `needs.<job>.result`.
pub fn reduce_matrix_result(statuses: &[JobRunStatus], skipped_as_success: bool) -> &'static str {
    if statuses.contains(&JobRunStatus::Failed) {
        return "failure";
    }
    if statuses.contains(&JobRunStatus::Cancelled) {
        return "cancelled";
    }
    if !statuses.is_empty() && statuses.iter().all(|s| *s == JobRunStatus::Skipped) {
        return if skipped_as_success {
            "success"
        } else {
            "skipped"
        };
    }
    "success"
}

/// Expand any Phase 2 Reusable Workflow caller jobs (`jobs.<id>.uses`) recursively
/// into namespaced callee jobs plus a zero-cost coordinator aggregator job preserving
/// `needs.<caller>.result` and `needs.<caller>.outputs.<k>`.
pub fn expand_reusable_workflows<F>(
    workflow: &WorkflowIr,
    loader: &mut F,
) -> Result<WorkflowIr, PlanError>
where
    F: FnMut(&str) -> Result<String, String>,
{
    let mut visited = Vec::new();
    expand_reusable_inner(workflow, loader, &mut visited, 0)
}

fn expand_reusable_inner<F>(
    workflow: &WorkflowIr,
    loader: &mut F,
    visited: &mut Vec<String>,
    depth: usize,
) -> Result<WorkflowIr, PlanError>
where
    F: FnMut(&str) -> Result<String, String>,
{
    if depth > 4 {
        return Err(PlanError::ReusableWorkflow {
            uses: visited.last().cloned().unwrap_or_default(),
            message: "reusable workflow nesting depth exceeded limit (4)".to_string(),
        });
    }

    let mut out = workflow.clone();
    out.jobs = IndexMap::new();

    for (caller_id, caller_spec) in &workflow.jobs {
        let Some(uses_ref) = &caller_spec.uses else {
            out.jobs.insert(caller_id.clone(), caller_spec.clone());
            continue;
        };

        if visited.iter().any(|v| v == uses_ref) {
            return Err(PlanError::ReusableWorkflow {
                uses: uses_ref.clone(),
                message: "reusable workflow cycle detected".to_string(),
            });
        }

        let callee_yaml = loader(uses_ref).map_err(|e| PlanError::ReusableWorkflow {
            uses: uses_ref.clone(),
            message: e,
        })?;
        let parsed_callee =
            WorkflowIr::parse_yaml(&callee_yaml).map_err(|e| PlanError::ReusableWorkflow {
                uses: uses_ref.clone(),
                message: format!("failed to parse callee YAML: {e}"),
            })?;

        let Some(call_spec) = parsed_callee.on.get("workflow_call").cloned() else {
            return Err(PlanError::ReusableWorkflow {
                uses: uses_ref.clone(),
                message: "callee workflow does not declare `on: workflow_call`".to_string(),
            });
        };

        // Resolve callee inputs (callee defaults overridden by caller `with:`)
        let mut resolved_inputs = BTreeMap::new();
        for (k, inp) in &call_spec.inputs {
            if let Some(def) = &inp.default {
                resolved_inputs.insert(k.clone(), def.clone());
            }
        }
        for (k, v) in &caller_spec.with {
            resolved_inputs.insert(k.clone(), v.clone());
        }
        for (k, inp) in &call_spec.inputs {
            if inp.required && !resolved_inputs.contains_key(k) {
                return Err(PlanError::ReusableWorkflow {
                    uses: uses_ref.clone(),
                    message: format!("missing required workflow_call input '{k}'"),
                });
            }
        }

        // Resolve Phase 2 `secrets:` isolation & key-remapping policy per GitHub Actions spec
        let caller_secrets_policy = match &caller_spec.secrets {
            Some(s) if s.is_inherit() => CallSecretsPolicy::Inherit,
            Some(JobSecretsSpec::Map(m)) => {
                let mut mapping = BTreeMap::new();
                for (callee_key, expr_val) in m {
                    if let Some(src_key) = extract_secret_ref_name(expr_val) {
                        mapping.insert(callee_key.clone(), src_key);
                    }
                }
                for (req_key, spec) in &call_spec.secrets {
                    if spec.required && !mapping.contains_key(req_key) {
                        return Err(PlanError::ReusableWorkflow {
                            uses: uses_ref.clone(),
                            message: format!("missing required workflow_call secret '{req_key}'"),
                        });
                    }
                }
                CallSecretsPolicy::Mapped { mapping }
            }
            _ => {
                for (req_key, spec) in &call_spec.secrets {
                    if spec.required {
                        return Err(PlanError::ReusableWorkflow {
                            uses: uses_ref.clone(),
                            message: format!(
                                "missing required workflow_call secret '{req_key}' (no secrets passed)"
                            ),
                        });
                    }
                }
                CallSecretsPolicy::Mapped {
                    mapping: BTreeMap::new(),
                }
            }
        };

        // Recursively expand nested reusable workflows inside callee
        visited.push(uses_ref.clone());
        let expanded_callee = expand_reusable_inner(&parsed_callee, loader, visited, depth + 1)?;
        visited.pop();

        let caller_label = caller_spec.name.as_deref().unwrap_or(caller_id.as_str());
        let mut callee_ns_ids = Vec::new();
        for (callee_job_id, callee_job) in &expanded_callee.jobs {
            let ns_id = format!("{caller_id}__{callee_job_id}");
            callee_ns_ids.push(ns_id.clone());

            let mut job = callee_job.clone();
            let callee_label = job.name.as_deref().unwrap_or(callee_job_id.as_str());
            job.name = Some(format!("{caller_label} / {callee_label}"));

            if job.needs.is_empty() {
                job.needs = caller_spec.needs.clone();
            } else {
                job.needs = job
                    .needs
                    .iter()
                    .map(|dep| format!("{caller_id}__{dep}"))
                    .collect();
            }

            // Combine caller `if:` guard with callee `if:` guard if present
            if let Some(caller_if) = &caller_spec.if_expr {
                job.if_expr = match &job.if_expr {
                    Some(callee_if) => Some(format!("({caller_if}) && ({callee_if})")),
                    None => Some(caller_if.clone()),
                };
            }

            // Merge callee workflow-level env (lowest precedence) + caller job env + callee job env
            let mut merged_env = expanded_callee.env.clone();
            for (k, v) in &caller_spec.env {
                merged_env.insert(k.clone(), v.clone());
            }
            for (k, v) in &job.env {
                merged_env.insert(k.clone(), v.clone());
            }
            job.env = merged_env;

            if job.defaults.run.shell.is_none() {
                job.defaults.run.shell = expanded_callee.defaults.run.shell.clone();
            }
            if job.defaults.run.working_directory.is_none() {
                job.defaults.run.working_directory =
                    expanded_callee.defaults.run.working_directory.clone();
            }

            // Inject resolved workflow_call inputs into callee job
            let mut merged_inputs = resolved_inputs.clone();
            for (k, v) in &job.call_inputs {
                merged_inputs.insert(k.clone(), v.clone());
            }
            job.call_inputs = merged_inputs;

            // Compose secret scoping policy across nested reusable workflow calls
            job.call_secrets_policy = Some(compose_secrets_policy(
                &caller_secrets_policy,
                job.call_secrets_policy.as_ref(),
            ));

            out.jobs.insert(ns_id, job);
        }

        // Re-map callee `on.workflow_call.outputs` from `jobs.<cid>.outputs.<k>` -> `needs.<caller>__<cid>.outputs.<k>`
        let mut agg_outputs = BTreeMap::new();
        for (out_key, out_spec) in &call_spec.outputs {
            if let Some(val_tmpl) = &out_spec.value {
                let mut rewritten = val_tmpl.clone();
                for callee_job_id in expanded_callee.jobs.keys() {
                    let from = format!("jobs.{callee_job_id}.");
                    let to = format!("needs.{caller_id}__{callee_job_id}.");
                    rewritten = rewritten.replace(&from, &to);
                }
                agg_outputs.insert(out_key.clone(), rewritten);
            }
        }

        let agg_job = JobSpec {
            name: Some(caller_label.to_string()),
            needs: callee_ns_ids,
            outputs: agg_outputs,
            is_reusable_aggregator: true,
            ..Default::default()
        };
        out.jobs.insert(caller_id.clone(), agg_job);
    }

    Ok(out)
}

/// Extract source secret identifier from `${{ secrets.FOO }}` or `secrets.FOO`.
fn extract_secret_ref_name(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    let inner = trimmed
        .strip_prefix("${{")
        .and_then(|s| s.strip_suffix("}}"))
        .map(str::trim)
        .unwrap_or(trimmed);
    let key = inner.strip_prefix("secrets.")?.trim();
    if !key.is_empty() && key.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
        Some(key.to_string())
    } else {
        None
    }
}

fn compose_secrets_policy(
    outer: &CallSecretsPolicy,
    inner: Option<&CallSecretsPolicy>,
) -> CallSecretsPolicy {
    match (outer, inner) {
        (CallSecretsPolicy::Inherit, None) => CallSecretsPolicy::Inherit,
        (CallSecretsPolicy::Inherit, Some(p)) => p.clone(),
        (CallSecretsPolicy::Mapped { mapping }, None) => CallSecretsPolicy::Mapped {
            mapping: mapping.clone(),
        },
        (CallSecretsPolicy::Mapped { mapping }, Some(CallSecretsPolicy::Inherit)) => {
            CallSecretsPolicy::Mapped {
                mapping: mapping.clone(),
            }
        }
        (
            CallSecretsPolicy::Mapped { mapping: outer_map },
            Some(CallSecretsPolicy::Mapped { mapping: inner_map }),
        ) => {
            let mut composed = BTreeMap::new();
            for (inner_k, via_k) in inner_map {
                if let Some(root_k) = outer_map.get(via_k) {
                    composed.insert(inner_k.clone(), root_k.clone());
                }
            }
            CallSecretsPolicy::Mapped { mapping: composed }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn ordered_negation_paths_filter_works() {
        let patterns = vec!["crates/**".to_string(), "!crates/docs/**".to_string()];
        assert!(matches_ordered_patterns(&patterns, "crates/proto/src/lib.rs").unwrap());
        assert!(!matches_ordered_patterns(&patterns, "crates/docs/readme.md").unwrap());
        assert!(!matches_ordered_patterns(&patterns, "README.md").unwrap());
    }

    #[test]
    fn expands_matrix_with_exclude_and_include() {
        let mut matrix = IndexMap::new();
        matrix.insert("os".to_string(), json!(["ubuntu", "macos"]));
        matrix.insert("rust".to_string(), json!(["stable", "beta"]));
        matrix.insert(
            "exclude".to_string(),
            json!([{ "os": "macos", "rust": "beta" }]),
        );
        matrix.insert(
            "include".to_string(),
            json!([
                { "os": "ubuntu", "rust": "stable", "coverage": true },
                { "os": "windows", "rust": "nightly" }
            ]),
        );
        let spec = StrategySpec {
            matrix,
            fail_fast: true,
            max_parallel: None,
        };
        let rows = expand_matrix(Some(&spec));
        assert_eq!(rows.len(), 4);
        assert!(
            rows.iter()
                .any(|r| r["os"] == "ubuntu" && r["coverage"] == true)
        );
        assert!(
            rows.iter()
                .any(|r| r["os"] == "windows" && r["rust"] == "nightly")
        );
        assert!(
            !rows
                .iter()
                .any(|r| r["os"] == "macos" && r["rust"] == "beta")
        );
    }

    #[test]
    fn detects_dag_cycles_and_orders_valid_dag() {
        let good = WorkflowIr::parse_yaml(
            r#"
on: push
jobs:
  deploy:
    needs: [build, test]
    runs-on: ubuntu-latest
    steps: [{ run: echo deploy }]
  test:
    needs: build
    runs-on: ubuntu-latest
    steps: [{ run: echo test }]
  build:
    runs-on: ubuntu-latest
    steps: [{ run: echo build }]
"#,
        )
        .unwrap();
        let order = topological_job_order(&good).unwrap();
        assert_eq!(order, vec!["build", "test", "deploy"]);

        let cyclic = WorkflowIr::parse_yaml(
            r#"
on: push
jobs:
  a:
    needs: b
    runs-on: ubuntu-latest
    steps: [{ run: echo a }]
  b:
    needs: a
    runs-on: ubuntu-latest
    steps: [{ run: echo b }]
"#,
        )
        .unwrap();
        assert!(matches!(
            topological_job_order(&cyclic),
            Err(PlanError::CycleDetected(_))
        ));
    }

    #[test]
    fn reduces_matrix_results_with_skipped_policy() {
        assert_eq!(
            reduce_matrix_result(&[JobRunStatus::Succeeded, JobRunStatus::Failed], true),
            "failure"
        );
        assert_eq!(
            reduce_matrix_result(&[JobRunStatus::Skipped, JobRunStatus::Skipped], false),
            "skipped"
        );
        assert_eq!(
            reduce_matrix_result(&[JobRunStatus::Skipped, JobRunStatus::Skipped], true),
            "success"
        );
    }

    #[test]
    fn expands_reusable_workflow_with_inputs_outputs_and_cycle_detection() {
        let caller_yaml = r#"
name: Caller
on: push
jobs:
  build:
    uses: ./.github/workflows/reusable.yml
    with:
      target: x86_64
  deploy:
    needs: build
    runs-on: ubuntu-latest
    environment:
      name: production
      url: https://example.invalid
    services:
      redis:
        image: redis:7-alpine
        ports: ["6379:6379"]
    steps:
      - run: echo "${{ needs.build.outputs.pkg }}"
"#;
        let callee_yaml = r#"
name: Reusable Build
on:
  workflow_call:
    inputs:
      target:
        required: true
      mode:
        default: release
    outputs:
      pkg:
        value: "${{ jobs.pkg.outputs.name }}"
jobs:
  pkg:
    runs-on: ubuntu-latest
    outputs:
      name: "${{ steps.mk.outputs.pkg }}"
    steps:
      - id: mk
        run: echo "pkg=bin-${{ inputs.target }}-${{ inputs.mode }}" >> "$GITHUB_OUTPUT"
"#;
        let caller = WorkflowIr::parse_yaml(caller_yaml).unwrap();
        let mut loader = |uses: &str| -> Result<String, String> {
            if uses == "./.github/workflows/reusable.yml" {
                Ok(callee_yaml.to_string())
            } else {
                Err(format!("missing {uses}"))
            }
        };
        let expanded = expand_reusable_workflows(&caller, &mut loader).unwrap();
        assert!(expanded.jobs.contains_key("build__pkg"));
        assert!(expanded.jobs["build"].is_reusable_aggregator);
        assert_eq!(expanded.jobs["build"].needs, vec!["build__pkg"]);
        assert_eq!(
            expanded.jobs["build"]
                .outputs
                .get("pkg")
                .map(String::as_str),
            Some("${{ needs.build__pkg.outputs.name }}")
        );
        assert_eq!(
            expanded.jobs["build__pkg"]
                .call_inputs
                .get("mode")
                .and_then(|v| v.as_str()),
            Some("release")
        );
        assert_eq!(
            expanded.jobs["deploy"]
                .environment
                .as_ref()
                .map(|e| e.name.as_str()),
            Some("production")
        );
        assert_eq!(
            expanded.jobs["deploy"]
                .services
                .get("redis")
                .map(|s| s.image.as_str()),
            Some("redis:7-alpine")
        );
        let order = topological_job_order(&expanded).unwrap();
        assert_eq!(order, vec!["build__pkg", "build", "deploy"]);

        // Verify cycle detection
        let cyclic_yaml = r#"
name: Self Cycle
on: workflow_call
jobs:
  loop_job:
    uses: ./.github/workflows/self.yml
"#;
        let cyclic = WorkflowIr::parse_yaml(cyclic_yaml).unwrap();
        let mut cyclic_loader = |_: &str| Ok(cyclic_yaml.to_string());
        assert!(expand_reusable_workflows(&cyclic, &mut cyclic_loader).is_err());
    }

    #[test]
    fn enforces_reusable_workflow_secrets_isolation_and_explicit_mapping() {
        let callee_yaml = r#"
name: Secret Callee
on:
  workflow_call:
    secrets:
      DEPLOY_TOKEN:
        required: true
jobs:
  ship:
    runs-on: ubuntu-latest
    steps:
      - run: echo ok
"#;
        // 1. Explicit key remapping `${{ secrets.ROOT_TOKEN }}` -> `DEPLOY_TOKEN`
        let caller_mapped = WorkflowIr::parse_yaml(
            r#"
name: Caller Mapped
on: push
jobs:
  call:
    uses: ./.github/workflows/secret.yml
    secrets:
      DEPLOY_TOKEN: ${{ secrets.ROOT_TOKEN }}
"#,
        )
        .unwrap();
        let mut loader = |_: &str| Ok(callee_yaml.to_string());
        let expanded = expand_reusable_workflows(&caller_mapped, &mut loader).unwrap();
        assert_eq!(
            expanded.jobs["call__ship"].call_secrets_policy,
            Some(CallSecretsPolicy::Mapped {
                mapping: BTreeMap::from([("DEPLOY_TOKEN".to_string(), "ROOT_TOKEN".to_string())])
            })
        );

        // 2. `secrets: inherit`
        let caller_inherit = WorkflowIr::parse_yaml(
            r#"
name: Caller Inherit
on: push
jobs:
  call:
    uses: ./.github/workflows/secret.yml
    secrets: inherit
"#,
        )
        .unwrap();
        let expanded_inh = expand_reusable_workflows(&caller_inherit, &mut loader).unwrap();
        assert_eq!(
            expanded_inh.jobs["call__ship"].call_secrets_policy,
            Some(CallSecretsPolicy::Inherit)
        );

        // 3. Missing required secret rejected
        let caller_missing = WorkflowIr::parse_yaml(
            r#"
name: Caller Missing
on: push
jobs:
  call:
    uses: ./.github/workflows/secret.yml
"#,
        )
        .unwrap();
        assert!(expand_reusable_workflows(&caller_missing, &mut loader).is_err());
    }

    #[test]
    fn event_filter_isolates_tag_only_and_branch_only_push_triggers() {
        let tag_only = EventFilterSpec {
            tags: vec!["v*".to_string()],
            ..Default::default()
        };
        assert!(!matches_event_filter(&tag_only, "refs/heads/master", None, None).unwrap());
        assert!(matches_event_filter(&tag_only, "refs/tags/v0.1.0", None, None).unwrap());

        let branch_only = EventFilterSpec {
            branches: vec!["master".to_string()],
            ..Default::default()
        };
        assert!(!matches_event_filter(&branch_only, "refs/tags/v0.1.0", None, None).unwrap());
        assert!(matches_event_filter(&branch_only, "refs/heads/master", None, None).unwrap());

        let empty_filter = EventFilterSpec::default();
        assert!(matches_event_filter(&empty_filter, "refs/heads/master", None, None).unwrap());
        assert!(matches_event_filter(&empty_filter, "refs/tags/v0.1.0", None, None).unwrap());
    }
}
