use std::collections::BTreeMap;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};
use tokio::sync::watch;

use crate::config::WebhookEvent;
use crate::dto::ExternalRunRef;
use crate::state::{BackendKind, EventName, JobRunStatus, TriggerSource, WorkflowRunStatus};

/// MQTT-compliant EventHub topic constants (non-empty, no `+`/`#`, explicit `/v1`).
pub mod topic {
    pub const TRIGGER_DETECTED: &str = "ci/trigger/detected/v1";
    pub const WORKFLOW_ENQUEUE: &str = "ci/workflow/enqueue/v1";
    pub const RUN_EXECUTE_ONCE: &str = "ci/run/execute_once/v1";
    pub const RUN_CANCEL: &str = "ci/run/cancel/v1";
    pub const CONFIG_PROJECTS_CHANGED: &str = "ci/config/projects_changed/v1";
    pub const POLLER_POLL_NOW: &str = "ci/poller/poll_now/v1";
    pub const JOB_DISPATCH: &str = "ci/job/dispatch/v1";
    pub const JOB_COMPLETED: &str = "ci/job/completed/v1";
    pub const JOB_APPROVAL_DECIDED: &str = "ci/job/approval_decided/v1";
    pub const STATUS_REPORT: &str = "ci/status/report/v1";
    pub const WEBHOOK_NOTIFY: &str = "ci/webhook/notify/v1";
}

/// Component identity constants matching `modorch` descriptors.
pub mod component_id {
    pub const STORE: &str = "ci.store";
    pub const GIT: &str = "ci.git";
    pub const SANDBOX: &str = "ci.sandbox";
    pub const GITHUB: &str = "ci.github";
    pub const RUNTIME_HTTP: &str = "ci.runtime_http";
    pub const COORDINATOR: &str = "ci.coordinator";
    pub const WORKER: &str = "ci.worker";
    pub const REPORTER: &str = "ci.reporter";
    pub const POLLER: &str = "ci.poller";
}

/// Emitted by `ci.poller` on `ci/trigger/detected/v1` (lane `ingest:{repo}:{ref_name}`).
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct TriggerDetectedMsg {
    pub repo: String,
    pub event_name: EventName,
    pub ref_name: String,
    pub head_sha: String,
    pub checkout_sha: String,
    pub changed_paths: Vec<String>,
    pub event_payload_json: String,
    pub is_fork_pr: bool,
    pub default_branch: String,
    pub report_status: bool,
}

/// Internal second-hop workflow enqueue command (`LaneKey = "{repo}:{concurrency_group}"`).
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct WorkflowEnqueueMsg {
    pub run_id: String,
    pub repo: String,
    pub workflow_path: String,
    pub workflow_name: String,
    pub trigger_source: TriggerSource,
    pub event_name: EventName,
    pub ref_name: String,
    pub head_sha: String,
    pub checkout_sha: String,
    pub concurrency_group: String,
    pub cancel_in_progress: bool,
    pub event_payload_json: String,
    pub report_status: bool,
    pub local_workspace_source: Option<PathBuf>,
    pub backend_override: Option<BackendKind>,
    pub job_filter: Option<String>,
    pub matrix_filter: BTreeMap<String, String>,
    pub workflow_yaml: String,
    pub default_branch: String,
    pub is_fork_pr: bool,
    pub idempotency_key: Option<String>,
    pub external_ref: Option<ExternalRunRef>,
}

/// Request sent via `external().request_wait("ci/run/execute_once/v1", ...)` for local or targeted runs.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ExecuteOnceRequest {
    pub repo: String,
    pub trigger_source: TriggerSource,
    pub event_name: EventName,
    pub ref_name: String,
    pub head_sha: String,
    pub checkout_sha: String,
    pub workflow_file: Option<String>,
    pub job_filter: Option<String>,
    pub matrix_filter: BTreeMap<String, String>,
    pub backend_override: Option<BackendKind>,
    pub report_status: bool,
    pub local_repo_dir: Option<PathBuf>,
    pub event_payload_json: String,
    pub default_branch: String,
    pub idempotency_key: Option<String>,
    pub external_ref: Option<ExternalRunRef>,
}

/// Terminal outcome delivered through `ExecuteOnceAck.outcome_rx`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct RunOutcome {
    pub run_id: String,
    pub status: WorkflowRunStatus,
    pub exit_code: i32,
    pub summary: String,
}

/// Non-blocking immediate acknowledgement returned by `ci.coordinator` for `ci/run/execute_once/v1`.
/// Uses `watch::Receiver` so callers holding `Arc<ExecuteOnceAck>` can clone and await safely.
#[derive(Clone, Debug)]
pub struct ExecuteOnceAck {
    pub run_id: String,
    pub run_attempt: i64,
    pub outcome_rx: watch::Receiver<Option<RunOutcome>>,
}

/// Cancellation command sent to `ci.coordinator` on `ci/run/cancel/v1`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct CancelRunMsg {
    pub run_id: String,
    pub reason: String,
}

/// Hot-reload broadcast emitted by `ci.runtime_http` on `ci/config/projects_changed/v1`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ProjectsChangedMsg {
    pub repo: Option<String>,
    pub reason: String,
}

/// Immediate poll request sent to `ci.poller` on `ci/poller/poll_now/v1`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct PollNowMsg {
    pub repo: String,
}

/// Job dispatch command sent from `ci.coordinator` to `ci.worker` on `ci/job/dispatch/v1`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct JobDispatchMsg {
    pub run_id: String,
    pub job_run_id: String,
    pub repo: String,
    pub workflow_name: String,
    pub logical_job_id: String,
    pub display_name: String,
    pub concurrency_group: String,
    pub event_name: EventName,
    pub ref_name: String,
    pub head_sha: String,
    pub checkout_sha: String,
    pub default_branch: String,
    pub run_attempt: i64,
    pub backend: BackendKind,
    pub profile_or_image: String,
    pub report_status: bool,
    pub is_fork_pr: bool,
    pub local_workspace_source: Option<PathBuf>,
    pub event_payload_json: String,
    pub workflow_yaml: String,
    pub matrix_values: BTreeMap<String, serde_json::Value>,
    pub needs_context: BTreeMap<String, serde_json::Value>,
    pub project_vars: BTreeMap<String, String>,
    pub project_secret_refs: BTreeMap<String, String>,
    pub environment_name: Option<String>,
    pub inputs_context: BTreeMap<String, serde_json::Value>,
}

/// Manual approval gate decision sent to `ci.coordinator` on `ci/job/approval_decided/v1`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct JobApprovalDecidedMsg {
    pub run_id: String,
    pub job_run_id: String,
    pub concurrency_group: String,
    pub approved: bool,
    pub note: String,
}

/// Job completion notification sent from `ci.worker` back to `ci.coordinator` on `ci/job/completed/v1`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct JobCompletedMsg {
    pub run_id: String,
    pub job_run_id: String,
    pub logical_job_id: String,
    pub concurrency_group: String,
    pub status: JobRunStatus,
    pub outputs: BTreeMap<String, String>,
    pub error_message: Option<String>,
}

/// Status report event sent to `ci.reporter` on `ci/status/report/v1` (partitioned by `repo`).
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct StatusReportMsg {
    pub repo: String,
    pub run_id: String,
    pub job_run_id: String,
    pub status_target_sha: String,
    pub workflow_name: String,
    pub job_display_name: String,
    pub state: JobRunStatus,
    pub description: String,
}

/// Outbound webhook notification event emitted to `ci.reporter` on `ci/webhook/notify/v1`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct WebhookNotifyMsg {
    pub event: WebhookEvent,
    pub repo: String,
    pub run_id: String,
    pub job_run_id: Option<String>,
    pub job_display_name: Option<String>,
    pub workflow_name: String,
    pub workflow_path: String,
    pub ref_name: String,
    pub head_sha: String,
    pub duration_ms: Option<i64>,
    pub environment_name: Option<String>,
    pub approval_approved: Option<bool>,
    pub approval_note: Option<String>,
    pub failure_excerpt: Option<String>,
    pub tail_log: Option<String>,
    pub external_ref: Option<ExternalRunRef>,
}
