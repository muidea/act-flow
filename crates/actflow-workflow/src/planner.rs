use std::collections::{BTreeMap, HashMap};

use actflow_proto::JobRunStatus;
use globset::Glob;
use indexmap::IndexMap;
use petgraph::algo::toposort;
use petgraph::graph::DiGraph;
use serde_json::Value;
use thiserror::Error;

use crate::ir::{EventFilterSpec, StrategySpec, WorkflowIr};

/// Errors during DAG validation or Matrix expansion.
#[derive(Debug, Error)]
pub enum PlanError {
    #[error("job '{job}' depends on unknown job '{missing}'")]
    UnknownNeeds { job: String, missing: String },
    #[error("workflow job graph contains a dependency cycle involving '{0}'")]
    CycleDetected(String),
    #[error("invalid glob pattern '{pattern}': {message}")]
    InvalidGlob { pattern: String, message: String },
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
        if !filter.branches.is_empty() && !matches_ordered_patterns(&filter.branches, branch)? {
            return Ok(false);
        }
        if !filter.branches_ignore.is_empty()
            && matches_ordered_patterns(&filter.branches_ignore, branch)?
        {
            return Ok(false);
        }
    } else if let Some(tag) = ref_name.strip_prefix("refs/tags/") {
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
}
