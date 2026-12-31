use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::config::{EnvironmentConfig, ForkPrPolicy, WebhookAdapter, WebhookEvent};
use crate::state::{
    ApprovalStatus, BackendKind, EventName, JobRunStatus, StepPhase, TriggerSource,
    WorkflowRunStatus,
};

/// Unified JSON error payload returned by HTTP endpoints.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ApiErrorEnvelope {
    pub error: ApiErrorBody,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ApiErrorBody {
    pub code: String,
    pub message: String,
    pub retryable: bool,
}

impl ApiErrorEnvelope {
    pub fn new(code: impl Into<String>, message: impl Into<String>, retryable: bool) -> Self {
        Self {
            error: ApiErrorBody {
                code: code.into(),
                message: message.into(),
                retryable,
            },
        }
    }
}

/// Daemon runtime discovery metadata written atomically to `<data_dir>/daemon.runtime.json` (`0600`).
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct DaemonRuntimeInfo {
    pub pid: u32,
    pub ui_addr: String,
    pub stub_addr: String,
    pub admin_token: String,
    pub started_at_ms: i64,
}

/// SQLite `managed_projects` record & Web Admin DTO.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ManagedProjectRecord {
    pub repo: String,
    pub source: String,
    pub enabled: bool,
    pub branches: Vec<String>,
    pub tags: Vec<String>,
    pub poll_prs: bool,
    pub fork_pr_policy: ForkPrPolicy,
    pub workflows: Vec<String>,
    pub cancel_in_progress: bool,
    pub secret_refs: BTreeMap<String, String>,
    pub vars: BTreeMap<String, String>,
    pub environments: BTreeMap<String, EnvironmentConfig>,
    pub config_version: i64,
    pub deleted_tombstone: bool,
    pub updated_at_ms: i64,
}

/// Enriched project view returned by `GET /api/v1/admin/projects`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ManagedProjectView {
    #[serde(flatten)]
    pub project: ManagedProjectRecord,
    pub secret_env_present: BTreeMap<String, bool>,
    pub bare_repo_bytes: u64,
    pub last_sync_at_ms: Option<i64>,
    pub cursor_sha: Option<String>,
    pub last_run_status: Option<WorkflowRunStatus>,
}

/// Request payload for `POST /api/v1/admin/projects` and `PUT /api/v1/admin/projects/{owner}/{name}`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct UpsertProjectRequest {
    pub repo: String,
    pub enabled: bool,
    pub branches: Vec<String>,
    pub tags: Vec<String>,
    pub poll_prs: bool,
    pub fork_pr_policy: ForkPrPolicy,
    pub workflows: Vec<String>,
    pub cancel_in_progress: bool,
    pub secret_refs: BTreeMap<String, String>,
    pub vars: BTreeMap<String, String>,
    pub environments: BTreeMap<String, EnvironmentConfig>,
    pub config_version: i64,
}

/// Phase 2 SQLite `environment_approvals` record & Web/CLI approval DTO.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct EnvironmentApprovalRecord {
    pub approval_id: String,
    pub run_id: String,
    pub job_run_id: String,
    pub repo: String,
    pub workflow_name: String,
    pub job_display_name: String,
    pub environment_name: String,
    pub status: ApprovalStatus,
    pub reviewer_note: Option<String>,
    pub created_at_ms: i64,
    pub decided_at_ms: Option<i64>,
}

/// Request payload for `POST /api/v1/admin/approvals/{job_run_id}/approve|reject`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ApprovalDecisionRequest {
    pub note: String,
}

/// External correlation metadata linking an ActFlow run to an upstream orchestrator (e.g. TaskFlow).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ExternalRunRef {
    pub source: String,
    pub workspace_id: Option<String>,
    pub task_id: Option<String>,
    pub item_id: Option<String>,
    pub extra: BTreeMap<String, String>,
}

/// Validate `idempotency_key` characters and length.
pub fn validate_idempotency_key(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 128 {
        return Err("idempotency_key must be 1..=128 characters".to_string());
    }
    if !trimmed
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b':' | b'-'))
    {
        return Err("idempotency_key may only contain [A-Za-z0-9._:-]".to_string());
    }
    Ok(trimmed.to_string())
}

/// Validate `ExternalRunRef` to prevent oversized payloads or accidental secret keys.
pub fn validate_external_ref(ext: &ExternalRunRef) -> Result<(), String> {
    if ext.source.trim().is_empty() || ext.source.len() > 64 {
        return Err("external_ref.source must be 1..=64 characters".to_string());
    }
    for k in ext.extra.keys() {
        let lower = k.to_ascii_lowercase();
        if ["secret", "token", "password", "key", "credential"]
            .iter()
            .any(|banned| lower.contains(banned))
        {
            return Err(format!(
                "external_ref.extra key '{k}' looks sensitive and is forbidden"
            ));
        }
    }
    let json = serde_json::to_string(ext).map_err(|e| format!("invalid external_ref: {e}"))?;
    if json.len() > 2048 {
        return Err("external_ref serialized JSON exceeds 2048 bytes".to_string());
    }
    Ok(())
}

/// Request payload for `POST /api/v1/admin/runs/trigger`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct TriggerRunRequest {
    pub repo: String,
    pub target_kind: String,
    pub target_value: String,
    pub workflow: Option<String>,
    pub job: Option<String>,
    pub matrix: BTreeMap<String, String>,
    pub inputs: BTreeMap<String, String>,
    pub report_status: bool,
    pub idempotency_key: Option<String>,
    pub external_ref: Option<ExternalRunRef>,
}

/// Aggregated Job execution counts & first failure preview for run list views.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct RunJobSummaryDto {
    pub total: usize,
    pub succeeded: usize,
    pub failed: usize,
    pub running: usize,
    pub waiting_approval: usize,
    pub skipped: usize,
    pub first_error: Option<String>,
}

/// Enriched run list item returned by `GET /api/v1/readonly/runs`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct WorkflowRunListItemDto {
    #[serde(flatten)]
    pub run: WorkflowRunRecord,
    pub job_summary: RunJobSummaryDto,
    pub share_url: Option<String>,
    pub failure_excerpt: Option<String>,
}

/// SQLite `workflow_runs` record.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct WorkflowRunRecord {
    pub run_id: String,
    pub repo: String,
    pub workflow_path: String,
    pub workflow_name: String,
    pub trigger_source: TriggerSource,
    pub event_name: EventName,
    pub ref_name: String,
    pub head_sha: String,
    pub checkout_sha: String,
    pub run_attempt: i64,
    pub concurrency_group: String,
    pub cancel_in_progress: bool,
    pub event_payload_json: String,
    pub status: WorkflowRunStatus,
    pub report_status: bool,
    pub idempotency_key: Option<String>,
    pub external_ref: Option<ExternalRunRef>,
    pub created_at_ms: i64,
    pub started_at_ms: Option<i64>,
    pub finished_at_ms: Option<i64>,
}

/// Masked webhook configuration view returned by `GET /api/v1/admin/webhooks`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct WebhookSummaryDto {
    pub id: String,
    pub enabled: bool,
    pub adapter: WebhookAdapter,
    pub url: String,
    pub repos: Vec<String>,
    pub events: Vec<WebhookEvent>,
    pub source: String,
    pub token_env: Option<String>,
    pub token_source: String,
    pub token_masked: Option<String>,
    pub hmac_secret_env: Option<String>,
    pub hmac_source: String,
    pub hmac_masked: Option<String>,
    pub timeout_secs: u64,
    pub max_attempts: u32,
    pub options: BTreeMap<String, String>,
    pub updated_at_ms: Option<i64>,
}

/// Request payload for `PUT /api/v1/admin/webhooks/{id}`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct UpsertWebhookRequest {
    pub enabled: bool,
    pub adapter: WebhookAdapter,
    pub url: String,
    pub repos: Vec<String>,
    pub events: Vec<WebhookEvent>,
    pub token_env: Option<String>,
    pub token_value: Option<String>,
    pub clear_token: bool,
    pub hmac_secret_env: Option<String>,
    pub hmac_secret_value: Option<String>,
    pub clear_hmac_secret: bool,
    pub timeout_secs: u64,
    pub max_attempts: u32,
    pub options: BTreeMap<String, String>,
}

/// SQLite `webhook_deliveries` outbox record.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct WebhookDeliveryRecord {
    pub delivery_id: String,
    pub webhook_id: String,
    pub adapter: String,
    pub event_type: String,
    pub repo: String,
    pub run_id: String,
    pub job_run_id: Option<String>,
    pub idempotency_key: String,
    pub target_url: String,
    pub payload_json: String,
    pub status: String,
    pub attempts: u32,
    pub max_attempts: u32,
    pub next_retry_at_ms: i64,
    pub last_http_status: Option<u16>,
    pub last_error: Option<String>,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
}

/// Response payload for `POST /api/v1/admin/webhooks/{id}/test`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct WebhookTestResponse {
    pub ok: bool,
    pub status_code: Option<u16>,
    pub elapsed_ms: u64,
    pub message: String,
}

/// Tail log response returned by `GET /api/v1/readonly/runs/{run_id}/jobs/{job_run_id}/log`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct JobLogTailDto {
    pub run_id: String,
    pub job_run_id: String,
    pub total_lines: usize,
    pub truncated: bool,
    pub lines: Vec<String>,
}

/// SQLite `job_runs` record.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct JobRunRecord {
    pub job_run_id: String,
    pub run_id: String,
    pub logical_job_id: String,
    pub display_name: String,
    pub needs: Vec<String>,
    pub matrix_values: BTreeMap<String, serde_json::Value>,
    pub fail_fast: bool,
    pub max_parallel: Option<usize>,
    pub runs_on_label: String,
    pub resolved_backend: BackendKind,
    pub status: JobRunStatus,
    pub outputs: BTreeMap<String, String>,
    pub log_rel_path: Option<String>,
    pub summary_rel_path: Option<String>,
    pub error_message: Option<String>,
    pub environment_name: Option<String>,
    pub started_at_ms: Option<i64>,
    pub finished_at_ms: Option<i64>,
}

/// SQLite `step_runs` record.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct StepRunRecord {
    pub job_run_id: String,
    pub step_seq: i64,
    pub phase: StepPhase,
    pub step_id: Option<String>,
    pub step_name: String,
    pub status: JobRunStatus,
    pub exit_code: Option<i32>,
    pub log_byte_offset: i64,
    pub log_byte_len: i64,
    pub started_at_ms: Option<i64>,
    pub finished_at_ms: Option<i64>,
}

/// SQLite `cache_entries` record.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct CacheEntryRecord {
    pub cache_id: i64,
    pub repo: String,
    pub scope_branch: String,
    pub cache_key: String,
    pub version_hash: String,
    pub blob_sha256: Option<String>,
    pub blob_rel_path: String,
    pub size_bytes: u64,
    pub committed: bool,
    pub last_hit_at_ms: i64,
    pub created_at_ms: i64,
}

/// SQLite `artifacts` record.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ArtifactRecord {
    pub artifact_id: i64,
    pub run_id: String,
    pub job_run_id: String,
    pub name: String,
    pub rel_path: String,
    pub size_bytes: u64,
    pub digest_sha256: Option<String>,
    pub finalized: bool,
    pub expires_at_ms: Option<i64>,
    pub created_at_ms: i64,
}

/// Read-only Run detail aggregate returned by `GET /api/v1/readonly/runs/{run_id}`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct RunDetailDto {
    pub run: WorkflowRunRecord,
    pub jobs: Vec<JobDetailDto>,
    pub artifacts: Vec<ArtifactRecord>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct JobDetailDto {
    pub job: JobRunRecord,
    pub steps: Vec<StepRunRecord>,
    pub summary_markdown: String,
}

/// Serializable health & metrics snapshot mapped from `modorch::observe::ApplicationMetrics`
/// and `ApplicationHandle::health()` (since `RuntimeMetrics` does not derive `Serialize`).
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct HealthSnapshotDto {
    pub application_id: u64,
    pub name: String,
    pub state: String,
    pub live: bool,
    pub ready: bool,
    #[serde(default)]
    pub draining: bool,
    #[serde(default)]
    pub active_jobs: usize,
    #[serde(default)]
    pub active_runs: usize,
    pub pending_operations: usize,
    pub hub_accepted: u64,
    pub hub_rejected: u64,
    pub hub_queued: usize,
    pub worker_tasks: usize,
    pub cpu_queued: usize,
    pub cpu_running: usize,
    pub blocking_io_queued: usize,
    pub blocking_io_running: usize,
    pub drain_started: u64,
    pub drain_completed: u64,
    pub drain_interrupted: u64,
    pub components: Vec<ComponentHealthDto>,
    pub mailboxes: Vec<MailboxHealthDto>,
    pub storage: StorageSummaryDto,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ComponentHealthDto {
    pub id: String,
    pub kind: String,
    pub state: String,
    pub generation: u64,
    pub restarts: u32,
    pub last_failure: Option<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct MailboxHealthDto {
    pub target: String,
    pub active_lanes: usize,
    pub preparing_lanes: usize,
    pub shard_capacity: usize,
    pub total_queued: usize,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct StorageSummaryDto {
    pub cache_bytes: u64,
    pub cache_max_bytes: u64,
    pub artifact_bytes: u64,
    pub bare_repo_bytes: u64,
    pub orphan_repo_count: usize,
}

/// Doctor check report row.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct DoctorCheckDto {
    pub name: String,
    pub status: String,
    pub detail: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub action_tab: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub action_subtab: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub action_label: Option<String>,
}

impl DoctorCheckDto {
    pub fn new(
        name: impl Into<String>,
        status: impl Into<String>,
        detail: impl Into<String>,
    ) -> Self {
        Self {
            name: name.into(),
            status: status.into(),
            detail: detail.into(),
            action_tab: None,
            action_subtab: None,
            action_label: None,
        }
    }

    pub fn with_action(
        mut self,
        tab: impl Into<String>,
        subtab: impl Into<String>,
        label: impl Into<String>,
    ) -> Self {
        self.action_tab = Some(tab.into());
        self.action_subtab = Some(subtab.into());
        self.action_label = Some(label.into());
        self
    }
}

/// Reverse reference describing where a managed host secret `env:KEY` is consumed.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct HostSecretRefDto {
    pub repo: String,
    pub environment: Option<String>,
    pub secret_name: String,
}

/// Masked status record for a managed host secret (never contains plaintext value).
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct HostSecretStatusDto {
    pub key: String,
    pub source: String,
    pub masked_preview: Option<String>,
    pub env_present: bool,
    pub description: String,
    pub updated_at_ms: Option<i64>,
    pub refs: Vec<HostSecretRefDto>,
}

/// Request payload for `PUT /api/v1/admin/secrets/{key}`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct UpsertHostSecretRequest {
    pub value: String,
    pub description: String,
}

/// Execution backend scope for non-sensitive global runtime environment variables.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeEnvScope {
    #[default]
    All,
    Host,
    Docker,
}

/// Non-sensitive global runtime environment entry returned by `GET /api/v1/admin/runtime-env`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct RuntimeEnvEntryDto {
    pub key: String,
    pub value: String,
    pub scope: RuntimeEnvScope,
    pub source: String,
    pub env_present: bool,
    pub description: String,
    pub updated_at_ms: Option<i64>,
}

/// Request payload for `PUT /api/v1/admin/runtime-env/{key}`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct UpsertRuntimeEnvRequest {
    pub value: String,
    pub scope: RuntimeEnvScope,
    pub description: String,
}

/// Response payload for `PUT /api/v1/admin/runtime-env/{key}`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct UpsertRuntimeEnvResponse {
    pub entry: RuntimeEnvEntryDto,
    pub warning: Option<String>,
}

/// Discovered `workflow_dispatch.inputs` field metadata for the Smart Trigger modal.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct RepoWorkflowInputDto {
    pub name: String,
    pub input_type: String,
    pub default_value: String,
    pub required: bool,
    pub description: String,
    pub options: Vec<String>,
}

/// Discovered workflow summary inside a repository's local bare clone.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct RepoWorkflowInfoDto {
    pub file: String,
    pub name: String,
    pub jobs: Vec<String>,
    pub inputs: Vec<RepoWorkflowInputDto>,
}

/// Zero-network catalog discovered from a project's local bare repository.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct RepoCatalogDto {
    pub repo: String,
    pub bare_exists: bool,
    pub default_branch: String,
    pub branches: Vec<String>,
    pub tags: Vec<String>,
    pub workflows: Vec<RepoWorkflowInfoDto>,
}

/// Masked GitHub PAT status returned by `GET /api/v1/admin/github-pat` (never contains plaintext token).
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct GithubPatStatusDto {
    pub configured: bool,
    pub source: String,
    pub token_env: String,
    pub env_present: bool,
    pub masked_preview: Option<String>,
    pub updated_at_ms: Option<i64>,
    pub api_base: String,
}

/// Request payload for `PUT /api/v1/admin/github-pat`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct UpdateGithubPatRequest {
    pub token: String,
    pub verify: bool,
}

/// Request payload for `POST /api/v1/admin/github-pat/test`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct TestGithubPatRequest {
    pub token: Option<String>,
}

/// Live GitHub API `/rate_limit` verification outcome (never contains plaintext token).
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct GithubPatVerifyResultDto {
    pub valid: bool,
    pub http_status: Option<u16>,
    pub scopes: Option<String>,
    pub rate_limit_remaining: Option<i64>,
    pub message: String,
}

/// Response payload for `PUT /api/v1/admin/github-pat`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct UpdateGithubPatResponse {
    pub status: GithubPatStatusDto,
    pub verify: Option<GithubPatVerifyResultDto>,
}

impl HealthSnapshotDto {
    /// Convert a live `modorch::ApplicationHandle` snapshot into a JSON-serializable DTO.
    pub fn capture(handle: &modorch::ApplicationHandle, storage: StorageSummaryDto) -> Self {
        let health = handle.health();
        let captured = modorch::observe::ApplicationMetrics::capture(handle);
        let metrics = captured.0;

        let components = health
            .components
            .into_iter()
            .map(|(cref, chealth)| ComponentHealthDto {
                id: cref.id,
                kind: format!("{:?}", cref.kind),
                state: format!("{:?}", chealth.state),
                generation: chealth.generation,
                restarts: chealth.restarts,
                last_failure: chealth.last_failure.map(|e| e.to_string()),
            })
            .collect();

        let mailboxes = metrics
            .mailboxes
            .into_iter()
            .map(|mb| MailboxHealthDto {
                target: mb.target.id,
                active_lanes: mb.active_lanes,
                preparing_lanes: mb.preparing_lanes,
                shard_capacity: mb.shard_capacity,
                total_queued: mb.shard_queue_depths.into_iter().sum(),
            })
            .collect();

        Self {
            application_id: health.application_id,
            name: health.name,
            state: format!("{:?}", health.state),
            live: health.live,
            ready: health.ready,
            draining: false,
            active_jobs: 0,
            active_runs: 0,
            pending_operations: health.pending.operations,
            hub_accepted: metrics.hub.accepted,
            hub_rejected: metrics.hub.rejected,
            hub_queued: metrics.hub.queued,
            worker_tasks: metrics.hub.worker_tasks,
            cpu_queued: metrics.tasks.cpu.queued,
            cpu_running: metrics.tasks.cpu.running,
            blocking_io_queued: metrics.tasks.blocking_io.queued,
            blocking_io_running: metrics.tasks.blocking_io.running,
            drain_started: metrics.drain.started,
            drain_completed: metrics.drain.completed,
            drain_interrupted: metrics.drain.interrupted,
            components,
            mailboxes,
            storage,
        }
    }
}
