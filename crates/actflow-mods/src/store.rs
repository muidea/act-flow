use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use actflow_proto::{
    ApprovalStatus, ArtifactRecord, BackendKind, CacheEntryRecord, EnvironmentApprovalRecord,
    EventName, ForkPrPolicy, JobRunRecord, JobRunStatus, ManagedProjectRecord, ProjectConfig,
    RunJobSummaryDto, StepPhase, StepRunRecord, TakeoverConfig, TriggerSource,
    UpsertProjectRequest, WorkflowRunRecord, WorkflowRunStatus, component_id, normalize_repo_slug,
    validate_secret_refs,
};
use modorch::prelude::*;
use modorch::{FrameworkError, FrameworkResult, ServicePublisher};
use rusqlite::{Connection, OptionalExtension, params};
use thiserror::Error;

pub const SERVICE_NAME: &str = "state_store";

#[derive(Debug, Error)]
pub enum StoreError {
    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("serialization error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("validation error: {0}")]
    Validation(String),
    #[error("version conflict for '{0}'")]
    VersionConflict(String),
    #[error("not found: {0}")]
    NotFound(String),
}

const SCHEMA_SQL: &str = r#"
PRAGMA journal_mode = WAL;
PRAGMA foreign_keys = ON;
PRAGMA busy_timeout = 5000;

CREATE TABLE IF NOT EXISTS repo_watch_cursors (
    repo            TEXT NOT NULL,
    resource_key    TEXT NOT NULL,
    etag            TEXT,
    last_seen_sha   TEXT,
    updated_at_ms   INTEGER NOT NULL,
    PRIMARY KEY (repo, resource_key)
);

CREATE TABLE IF NOT EXISTS workflow_runs (
    run_id              TEXT PRIMARY KEY,
    repo                TEXT NOT NULL,
    workflow_path       TEXT NOT NULL,
    workflow_name       TEXT NOT NULL,
    trigger_source      TEXT NOT NULL,
    event_name          TEXT NOT NULL,
    ref_name            TEXT NOT NULL,
    head_sha            TEXT NOT NULL,
    checkout_sha        TEXT NOT NULL,
    run_attempt         INTEGER NOT NULL DEFAULT 1,
    concurrency_group   TEXT NOT NULL,
    cancel_in_progress  INTEGER NOT NULL DEFAULT 1,
    event_payload_json  TEXT NOT NULL,
    status              TEXT NOT NULL,
    report_status       INTEGER NOT NULL DEFAULT 1,
    created_at_ms       INTEGER NOT NULL,
    started_at_ms       INTEGER,
    finished_at_ms      INTEGER,
    UNIQUE (repo, workflow_path, event_name, head_sha, run_attempt)
);
CREATE INDEX IF NOT EXISTS idx_runs_status ON workflow_runs(status);
CREATE INDEX IF NOT EXISTS idx_runs_concurrency ON workflow_runs(concurrency_group, status);
CREATE INDEX IF NOT EXISTS idx_runs_repo_concurrency ON workflow_runs(repo, concurrency_group, status);
CREATE INDEX IF NOT EXISTS idx_runs_poller_dedup ON workflow_runs(repo, workflow_path, event_name, head_sha, trigger_source);

CREATE TABLE IF NOT EXISTS job_runs (
    job_run_id          TEXT PRIMARY KEY,
    run_id              TEXT NOT NULL REFERENCES workflow_runs(run_id) ON DELETE CASCADE,
    logical_job_id      TEXT NOT NULL,
    display_name        TEXT NOT NULL,
    needs_json          TEXT NOT NULL,
    matrix_values_json  TEXT,
    fail_fast           INTEGER NOT NULL DEFAULT 1,
    max_parallel        INTEGER,
    runs_on_label       TEXT NOT NULL,
    resolved_backend    TEXT NOT NULL,
    status              TEXT NOT NULL,
    outputs_json        TEXT NOT NULL DEFAULT '{}',
    log_rel_path        TEXT,
    summary_rel_path    TEXT,
    error_message       TEXT,
    environment_name    TEXT,
    started_at_ms       INTEGER,
    finished_at_ms      INTEGER
);
CREATE INDEX IF NOT EXISTS idx_jobs_run_id ON job_runs(run_id);

CREATE TABLE IF NOT EXISTS step_runs (
    job_run_id          TEXT NOT NULL REFERENCES job_runs(job_run_id) ON DELETE CASCADE,
    step_seq            INTEGER NOT NULL,
    phase               TEXT NOT NULL,
    step_id             TEXT,
    step_name           TEXT NOT NULL,
    status              TEXT NOT NULL,
    exit_code           INTEGER,
    log_byte_offset     INTEGER NOT NULL DEFAULT 0,
    log_byte_len        INTEGER NOT NULL DEFAULT 0,
    started_at_ms       INTEGER,
    finished_at_ms      INTEGER,
    PRIMARY KEY (job_run_id, phase, step_seq)
);

CREATE TABLE IF NOT EXISTS cache_entries (
    cache_id            INTEGER PRIMARY KEY AUTOINCREMENT,
    repo                TEXT NOT NULL,
    scope_branch        TEXT NOT NULL,
    cache_key           TEXT NOT NULL,
    version_hash        TEXT NOT NULL,
    blob_sha256         TEXT,
    blob_rel_path       TEXT NOT NULL,
    size_bytes          INTEGER NOT NULL DEFAULT 0,
    committed           INTEGER NOT NULL DEFAULT 0,
    last_hit_at_ms      INTEGER NOT NULL,
    created_at_ms       INTEGER NOT NULL,
    UNIQUE (repo, scope_branch, cache_key, version_hash)
);
CREATE INDEX IF NOT EXISTS idx_cache_lookup ON cache_entries(repo, version_hash, committed);

CREATE TABLE IF NOT EXISTS artifacts (
    artifact_id         INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id              TEXT NOT NULL REFERENCES workflow_runs(run_id) ON DELETE CASCADE,
    job_run_id          TEXT NOT NULL REFERENCES job_runs(job_run_id) ON DELETE CASCADE,
    name                TEXT NOT NULL,
    rel_path            TEXT NOT NULL,
    size_bytes          INTEGER NOT NULL DEFAULT 0,
    digest_sha256       TEXT,
    finalized           INTEGER NOT NULL DEFAULT 0,
    expires_at_ms       INTEGER,
    created_at_ms       INTEGER NOT NULL,
    UNIQUE (run_id, name)
);
CREATE INDEX IF NOT EXISTS idx_artifacts_run_id ON artifacts(run_id, finalized);

CREATE TABLE IF NOT EXISTS managed_projects (
    repo                TEXT PRIMARY KEY,
    source              TEXT NOT NULL,
    enabled             INTEGER NOT NULL DEFAULT 1,
    branches_json       TEXT NOT NULL DEFAULT '["main","master"]',
    tags_json           TEXT NOT NULL DEFAULT '[]',
    poll_prs            INTEGER NOT NULL DEFAULT 1,
    fork_pr_policy      TEXT NOT NULL DEFAULT 'skip',
    workflows_json      TEXT NOT NULL DEFAULT '[]',
    cancel_in_progress  INTEGER NOT NULL DEFAULT 1,
    secret_refs_json    TEXT NOT NULL DEFAULT '{}',
    vars_json           TEXT NOT NULL DEFAULT '{}',
    environments_json   TEXT NOT NULL DEFAULT '{}',
    config_version      INTEGER NOT NULL DEFAULT 1,
    deleted_tombstone   INTEGER NOT NULL DEFAULT 0,
    updated_at_ms       INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS environment_approvals (
    approval_id         TEXT PRIMARY KEY,
    run_id              TEXT NOT NULL REFERENCES workflow_runs(run_id) ON DELETE CASCADE,
    job_run_id          TEXT NOT NULL UNIQUE REFERENCES job_runs(job_run_id) ON DELETE CASCADE,
    repo                TEXT NOT NULL,
    workflow_name       TEXT NOT NULL,
    job_display_name    TEXT NOT NULL,
    environment_name    TEXT NOT NULL,
    status              TEXT NOT NULL DEFAULT 'Pending',
    reviewer_note       TEXT,
    created_at_ms       INTEGER NOT NULL,
    decided_at_ms       INTEGER
);
CREATE INDEX IF NOT EXISTS idx_approvals_status ON environment_approvals(status, created_at_ms DESC);

CREATE TABLE IF NOT EXISTS webhook_deliveries (
    delivery_id      TEXT PRIMARY KEY,
    webhook_id       TEXT NOT NULL,
    adapter          TEXT NOT NULL,
    event_type       TEXT NOT NULL,
    repo             TEXT NOT NULL,
    run_id           TEXT NOT NULL,
    job_run_id       TEXT,
    idempotency_key  TEXT NOT NULL,
    target_url       TEXT NOT NULL,
    payload_json     TEXT NOT NULL,
    status           TEXT NOT NULL,
    attempts         INTEGER NOT NULL DEFAULT 0,
    max_attempts     INTEGER NOT NULL DEFAULT 5,
    next_retry_at_ms INTEGER NOT NULL,
    last_http_status INTEGER,
    last_error       TEXT,
    created_at_ms    INTEGER NOT NULL,
    updated_at_ms    INTEGER NOT NULL,
    UNIQUE (webhook_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_webhook_deliveries_due
    ON webhook_deliveries(status, next_retry_at_ms);

CREATE TABLE IF NOT EXISTS approval_todo_links (
    job_run_id      TEXT PRIMARY KEY,
    webhook_id      TEXT NOT NULL,
    workspace_id    TEXT NOT NULL,
    todo_id         TEXT NOT NULL,
    created_at_ms   INTEGER NOT NULL
);
"#;

/// Cursor snapshot `(etag, last_seen_sha, updated_at_ms)`.
pub type WatchCursor = (Option<String>, Option<String>, i64);

/// Shared SQLite WAL state store service exported by `ci.store`.
pub struct StateStoreService {
    conn: Mutex<Connection>,
    db_path: PathBuf,
}

impl StateStoreService {
    /// Open or create the SQLite WAL database at `db_path` and run migrations.
    pub fn open(db_path: &Path) -> Result<Self, StoreError> {
        if let Some(parent) = db_path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let conn = Connection::open(db_path)?;
        conn.execute_batch(SCHEMA_SQL)?;
        run_rolling_migrations(&conn)?;
        Ok(Self {
            conn: Mutex::new(conn),
            db_path: db_path.to_path_buf(),
        })
    }

    /// Open an in-memory SQLite database (useful for tests or ephemeral `--local` runs).
    pub fn open_in_memory() -> Result<Self, StoreError> {
        let conn = Connection::open_in_memory()?;
        conn.execute_batch(SCHEMA_SQL)?;
        run_rolling_migrations(&conn)?;
        Ok(Self {
            conn: Mutex::new(conn),
            db_path: PathBuf::from(":memory:"),
        })
    }

    pub fn db_path(&self) -> &Path {
        &self.db_path
    }

    /// Sync bootstrap projects from `takeover.toml` into `managed_projects` without resurrecting
    /// tombstoned projects or overwriting web-edited rows.
    pub fn sync_bootstrap_projects(&self, projects: &[ProjectConfig]) -> Result<(), StoreError> {
        let now = now_ms();
        let conn = self.conn.lock().unwrap();
        for p in projects {
            let canonical_repo =
                normalize_repo_slug(&p.repo).map_err(|e| StoreError::Validation(e.to_string()))?;
            validate_secret_refs(&p.secrets).map_err(|e| StoreError::Validation(e.to_string()))?;
            for env_cfg in p.environments.values() {
                validate_secret_refs(&env_cfg.secrets)
                    .map_err(|e| StoreError::Validation(e.to_string()))?;
            }
            let existing: Option<i64> = conn
                .query_row(
                    "SELECT deleted_tombstone FROM managed_projects WHERE repo = ?1",
                    params![canonical_repo],
                    |row| row.get(0),
                )
                .optional()?;
            if existing.is_some() {
                continue;
            }
            conn.execute(
                "INSERT INTO managed_projects (
                    repo, source, enabled, branches_json, tags_json, poll_prs, fork_pr_policy,
                    workflows_json, cancel_in_progress, secret_refs_json, vars_json,
                    environments_json, config_version, deleted_tombstone, updated_at_ms
                 ) VALUES (?1, 'bootstrap', ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, 1, 0, ?12)",
                params![
                    canonical_repo,
                    bool_to_int(p.enabled),
                    serde_json::to_string(&p.branches)?,
                    serde_json::to_string(&p.tags)?,
                    bool_to_int(p.poll_prs),
                    p.fork_pr_policy.as_str(),
                    serde_json::to_string(&p.workflows)?,
                    bool_to_int(p.cancel_in_progress),
                    serde_json::to_string(&p.secrets)?,
                    serde_json::to_string(&p.vars)?,
                    serde_json::to_string(&p.environments)?,
                    now,
                ],
            )?;
        }
        Ok(())
    }

    /// List all non-deleted managed projects ordered by repo name.
    pub fn list_projects(&self) -> Result<Vec<ManagedProjectRecord>, StoreError> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT repo, source, enabled, branches_json, tags_json, poll_prs, fork_pr_policy,
                    workflows_json, cancel_in_progress, secret_refs_json, vars_json,
                    environments_json, config_version, deleted_tombstone, updated_at_ms
             FROM managed_projects
             WHERE deleted_tombstone = 0
             ORDER BY repo ASC",
        )?;
        let rows = stmt.query_map([], map_project_row)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    pub fn get_project(&self, repo: &str) -> Result<Option<ManagedProjectRecord>, StoreError> {
        let conn = self.conn.lock().unwrap();
        conn.query_row(
            "SELECT repo, source, enabled, branches_json, tags_json, poll_prs, fork_pr_policy,
                    workflows_json, cancel_in_progress, secret_refs_json, vars_json,
                    environments_json, config_version, deleted_tombstone, updated_at_ms
             FROM managed_projects
             WHERE repo = ?1 AND deleted_tombstone = 0",
            params![repo],
            map_project_row,
        )
        .optional()
        .map_err(StoreError::from)
    }

    /// Create a new Web-managed project (or revive a tombstoned repo).
    pub fn create_project(
        &self,
        req: &UpsertProjectRequest,
    ) -> Result<ManagedProjectRecord, StoreError> {
        let canonical_repo =
            normalize_repo_slug(&req.repo).map_err(|e| StoreError::Validation(e.to_string()))?;
        validate_secret_refs(&req.secret_refs)
            .map_err(|e| StoreError::Validation(e.to_string()))?;
        for env_cfg in req.environments.values() {
            validate_secret_refs(&env_cfg.secrets)
                .map_err(|e| StoreError::Validation(e.to_string()))?;
        }
        if req.branches.is_empty() && req.tags.is_empty() && !req.poll_prs {
            return Err(StoreError::Validation(
                "at least one of branches, tags, or poll_prs must be enabled".to_string(),
            ));
        }
        let now = now_ms();
        let conn = self.conn.lock().unwrap();
        let existing: Option<(i64, i64)> = conn
            .query_row(
                "SELECT deleted_tombstone, config_version FROM managed_projects WHERE repo = ?1",
                params![canonical_repo],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        match existing {
            Some((0, _)) => {
                return Err(StoreError::Validation(format!(
                    "project '{canonical_repo}' already exists"
                )));
            }
            Some((_, prev_ver)) => {
                let next_ver = prev_ver + 1;
                conn.execute(
                    "UPDATE managed_projects
                     SET source = 'web', enabled = ?2, branches_json = ?3, tags_json = ?4,
                         poll_prs = ?5, fork_pr_policy = ?6, workflows_json = ?7,
                         cancel_in_progress = ?8, secret_refs_json = ?9, vars_json = ?10,
                         environments_json = ?11, config_version = ?12, deleted_tombstone = 0,
                         updated_at_ms = ?13
                     WHERE repo = ?1",
                    params![
                        canonical_repo,
                        bool_to_int(req.enabled),
                        serde_json::to_string(&req.branches)?,
                        serde_json::to_string(&req.tags)?,
                        bool_to_int(req.poll_prs),
                        req.fork_pr_policy.as_str(),
                        serde_json::to_string(&req.workflows)?,
                        bool_to_int(req.cancel_in_progress),
                        serde_json::to_string(&req.secret_refs)?,
                        serde_json::to_string(&req.vars)?,
                        serde_json::to_string(&req.environments)?,
                        next_ver,
                        now,
                    ],
                )?;
            }
            None => {
                conn.execute(
                    "INSERT INTO managed_projects (
                        repo, source, enabled, branches_json, tags_json, poll_prs, fork_pr_policy,
                        workflows_json, cancel_in_progress, secret_refs_json, vars_json,
                        environments_json, config_version, deleted_tombstone, updated_at_ms
                     ) VALUES (?1, 'web', ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, 1, 0, ?12)",
                    params![
                        canonical_repo,
                        bool_to_int(req.enabled),
                        serde_json::to_string(&req.branches)?,
                        serde_json::to_string(&req.tags)?,
                        bool_to_int(req.poll_prs),
                        req.fork_pr_policy.as_str(),
                        serde_json::to_string(&req.workflows)?,
                        bool_to_int(req.cancel_in_progress),
                        serde_json::to_string(&req.secret_refs)?,
                        serde_json::to_string(&req.vars)?,
                        serde_json::to_string(&req.environments)?,
                        now,
                    ],
                )?;
            }
        }
        drop(conn);
        self.get_project(&canonical_repo)?
            .ok_or_else(|| StoreError::NotFound(canonical_repo))
    }

    /// Update an existing managed project with optimistic locking on `config_version`.
    pub fn update_project(
        &self,
        repo: &str,
        req: &UpsertProjectRequest,
    ) -> Result<ManagedProjectRecord, StoreError> {
        validate_secret_refs(&req.secret_refs)
            .map_err(|e| StoreError::Validation(e.to_string()))?;
        for env_cfg in req.environments.values() {
            validate_secret_refs(&env_cfg.secrets)
                .map_err(|e| StoreError::Validation(e.to_string()))?;
        }
        if req.branches.is_empty() && req.tags.is_empty() && !req.poll_prs {
            return Err(StoreError::Validation(
                "at least one of branches, tags, or poll_prs must be enabled".to_string(),
            ));
        }
        let now = now_ms();
        let conn = self.conn.lock().unwrap();
        let current_ver: Option<i64> = conn
            .query_row(
                "SELECT config_version FROM managed_projects WHERE repo = ?1 AND deleted_tombstone = 0",
                params![repo],
                |row| row.get(0),
            )
            .optional()?;
        let Some(ver) = current_ver else {
            return Err(StoreError::NotFound(repo.to_string()));
        };
        if req.config_version > 0 && req.config_version != ver {
            return Err(StoreError::VersionConflict(repo.to_string()));
        }
        let next_ver = ver + 1;
        conn.execute(
            "UPDATE managed_projects
             SET enabled = ?2, branches_json = ?3, tags_json = ?4, poll_prs = ?5,
                 fork_pr_policy = ?6, workflows_json = ?7, cancel_in_progress = ?8,
                 secret_refs_json = ?9, vars_json = ?10, environments_json = ?11,
                 config_version = ?12, updated_at_ms = ?13
             WHERE repo = ?1 AND deleted_tombstone = 0",
            params![
                repo,
                bool_to_int(req.enabled),
                serde_json::to_string(&req.branches)?,
                serde_json::to_string(&req.tags)?,
                bool_to_int(req.poll_prs),
                req.fork_pr_policy.as_str(),
                serde_json::to_string(&req.workflows)?,
                bool_to_int(req.cancel_in_progress),
                serde_json::to_string(&req.secret_refs)?,
                serde_json::to_string(&req.vars)?,
                serde_json::to_string(&req.environments)?,
                next_ver,
                now,
            ],
        )?;
        drop(conn);
        self.get_project(repo)?
            .ok_or_else(|| StoreError::NotFound(repo.to_string()))
    }

    pub fn toggle_project(&self, repo: &str) -> Result<ManagedProjectRecord, StoreError> {
        let now = now_ms();
        let conn = self.conn.lock().unwrap();
        let updated = conn.execute(
            "UPDATE managed_projects
             SET enabled = CASE WHEN enabled = 1 THEN 0 ELSE 1 END,
                 config_version = config_version + 1,
                 updated_at_ms = ?2
             WHERE repo = ?1 AND deleted_tombstone = 0",
            params![repo, now],
        )?;
        if updated == 0 {
            return Err(StoreError::NotFound(repo.to_string()));
        }
        drop(conn);
        self.get_project(repo)?
            .ok_or_else(|| StoreError::NotFound(repo.to_string()))
    }

    /// Delete a project: bootstrap rows become tombstones; web rows are physically removed.
    pub fn delete_project(&self, repo: &str, purge_cursors: bool) -> Result<(), StoreError> {
        let now = now_ms();
        let conn = self.conn.lock().unwrap();
        let source: Option<String> = conn
            .query_row(
                "SELECT source FROM managed_projects WHERE repo = ?1 AND deleted_tombstone = 0",
                params![repo],
                |row| row.get(0),
            )
            .optional()?;
        let Some(src) = source else {
            return Err(StoreError::NotFound(repo.to_string()));
        };
        if src == "bootstrap" {
            conn.execute(
                "UPDATE managed_projects
                 SET deleted_tombstone = 1, enabled = 0, config_version = config_version + 1, updated_at_ms = ?2
                 WHERE repo = ?1",
                params![repo, now],
            )?;
        } else {
            conn.execute(
                "DELETE FROM managed_projects WHERE repo = ?1",
                params![repo],
            )?;
        }
        if purge_cursors {
            conn.execute(
                "DELETE FROM repo_watch_cursors WHERE repo = ?1",
                params![repo],
            )?;
        }
        Ok(())
    }

    /// Export all active projects as standard `takeover.toml` `[[projects]]` blocks.
    pub fn export_projects_toml(&self) -> Result<String, StoreError> {
        let projects = self.list_projects()?;
        if projects.is_empty() {
            return Ok("# No active managed projects\n".to_string());
        }
        let mut blocks = Vec::new();
        for p in projects {
            let mut lines = vec![
                "[[projects]]".to_string(),
                format!("repo = {:?}", p.repo),
                format!("enabled = {}", p.enabled),
                format!("branches = {:?}", p.branches),
                format!("tags = {:?}", p.tags),
                format!("poll_prs = {}", p.poll_prs),
                format!("fork_pr_policy = {:?}", p.fork_pr_policy.as_str()),
                format!("workflows = {:?}", p.workflows),
                format!("cancel_in_progress = {}", p.cancel_in_progress),
            ];
            if !p.secret_refs.is_empty() {
                lines.push(String::new());
                lines.push("[projects.secrets]".to_string());
                for (k, v) in &p.secret_refs {
                    lines.push(format!("{k} = {v:?}"));
                }
            }
            if !p.vars.is_empty() {
                lines.push(String::new());
                lines.push("[projects.vars]".to_string());
                for (k, v) in &p.vars {
                    lines.push(format!("{k} = {v:?}"));
                }
            }
            for (env_name, env_cfg) in &p.environments {
                lines.push(String::new());
                lines.push(format!("[projects.environments.{env_name}]"));
                lines.push(format!("require_approval = {}", env_cfg.require_approval));
                if !env_cfg.vars.is_empty() {
                    lines.push(format!("[projects.environments.{env_name}.vars]"));
                    for (k, v) in &env_cfg.vars {
                        lines.push(format!("{k} = {v:?}"));
                    }
                }
                if !env_cfg.secrets.is_empty() {
                    lines.push(format!("[projects.environments.{env_name}.secrets]"));
                    for (k, v) in &env_cfg.secrets {
                        lines.push(format!("{k} = {v:?}"));
                    }
                }
            }
            blocks.push(lines.join("\n"));
        }
        Ok(blocks.join("\n\n") + "\n")
    }

    // ---- Watch cursors ----

    pub fn get_cursor(
        &self,
        repo: &str,
        resource_key: &str,
    ) -> Result<Option<WatchCursor>, StoreError> {
        let conn = self.conn.lock().unwrap();
        conn.query_row(
            "SELECT etag, last_seen_sha, updated_at_ms
             FROM repo_watch_cursors WHERE repo = ?1 AND resource_key = ?2",
            params![repo, resource_key],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()
        .map_err(StoreError::from)
    }

    pub fn upsert_cursor(
        &self,
        repo: &str,
        resource_key: &str,
        etag: Option<&str>,
        last_seen_sha: Option<&str>,
    ) -> Result<(), StoreError> {
        let now = now_ms();
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO repo_watch_cursors (repo, resource_key, etag, last_seen_sha, updated_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(repo, resource_key) DO UPDATE SET
               etag = COALESCE(excluded.etag, repo_watch_cursors.etag),
               last_seen_sha = COALESCE(excluded.last_seen_sha, repo_watch_cursors.last_seen_sha),
               updated_at_ms = excluded.updated_at_ms",
            params![repo, resource_key, etag, last_seen_sha, now],
        )?;
        Ok(())
    }

    pub fn latest_repo_cursor_summary(
        &self,
        repo: &str,
    ) -> Result<(Option<i64>, Option<String>), StoreError> {
        let conn = self.conn.lock().unwrap();
        let row = conn
            .query_row(
                "SELECT updated_at_ms, last_seen_sha
                 FROM repo_watch_cursors
                 WHERE repo = ?1
                 ORDER BY updated_at_ms DESC LIMIT 1",
                params![repo],
                |r| Ok((r.get::<_, i64>(0)?, r.get::<_, Option<String>>(1)?)),
            )
            .optional()?;
        Ok(match row {
            Some((ts, sha)) => (Some(ts), sha),
            None => (None, None),
        })
    }

    // ---- Workflow Runs & Job Runs ----

    /// Allocate the next `run_attempt` for `(repo, workflow_path, event_name, head_sha)`.
    pub fn next_run_attempt(
        &self,
        repo: &str,
        workflow_path: &str,
        event_name: EventName,
        head_sha: &str,
    ) -> Result<i64, StoreError> {
        let conn = self.conn.lock().unwrap();
        let max_attempt: Option<i64> = conn.query_row(
            "SELECT MAX(run_attempt) FROM workflow_runs
             WHERE repo = ?1 AND workflow_path = ?2 AND event_name = ?3 AND head_sha = ?4",
            params![repo, workflow_path, event_name.as_str(), head_sha],
            |row| row.get(0),
        )?;
        Ok(max_attempt.unwrap_or(0) + 1)
    }

    pub fn insert_workflow_run(&self, run: &WorkflowRunRecord) -> Result<(), StoreError> {
        let conn = self.conn.lock().unwrap();
        let ext_json = run
            .external_ref
            .as_ref()
            .and_then(|e| serde_json::to_string(e).ok());
        conn.execute(
            "INSERT INTO workflow_runs (
                run_id, repo, workflow_path, workflow_name, trigger_source, event_name,
                ref_name, head_sha, checkout_sha, run_attempt, concurrency_group,
                cancel_in_progress, event_payload_json, status, report_status,
                created_at_ms, started_at_ms, finished_at_ms,
                idempotency_key, external_ref_json
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20)",
            params![
                run.run_id,
                run.repo,
                run.workflow_path,
                run.workflow_name,
                run.trigger_source.as_str(),
                run.event_name.as_str(),
                run.ref_name,
                run.head_sha,
                run.checkout_sha,
                run.run_attempt,
                run.concurrency_group,
                bool_to_int(run.cancel_in_progress),
                run.event_payload_json,
                run.status.as_str(),
                bool_to_int(run.report_status),
                run.created_at_ms,
                run.started_at_ms,
                run.finished_at_ms,
                run.idempotency_key,
                ext_json,
            ],
        )?;
        Ok(())
    }

    pub fn update_workflow_run_status(
        &self,
        run_id: &str,
        status: WorkflowRunStatus,
    ) -> Result<(), StoreError> {
        let now = now_ms();
        let conn = self.conn.lock().unwrap();
        let started = if status == WorkflowRunStatus::Running {
            Some(now)
        } else {
            None
        };
        let finished = if status.is_terminal() {
            Some(now)
        } else {
            None
        };
        conn.execute(
            "UPDATE workflow_runs
             SET status = ?2,
                 started_at_ms = COALESCE(started_at_ms, ?3),
                 finished_at_ms = COALESCE(?4, finished_at_ms)
             WHERE run_id = ?1",
            params![run_id, status.as_str(), started, finished],
        )?;
        Ok(())
    }

    pub fn get_workflow_run(&self, run_id: &str) -> Result<Option<WorkflowRunRecord>, StoreError> {
        let conn = self.conn.lock().unwrap();
        conn.query_row(
            "SELECT run_id, repo, workflow_path, workflow_name, trigger_source, event_name,
                    ref_name, head_sha, checkout_sha, run_attempt, concurrency_group,
                    cancel_in_progress, event_payload_json, status, report_status,
                    created_at_ms, started_at_ms, finished_at_ms,
                    idempotency_key, external_ref_json
             FROM workflow_runs WHERE run_id = ?1",
            params![run_id],
            map_run_row,
        )
        .optional()
        .map_err(StoreError::from)
    }

    pub fn find_workflow_run_by_idempotency_key(
        &self,
        repo: &str,
        idempotency_key: &str,
    ) -> Result<Option<WorkflowRunRecord>, StoreError> {
        let conn = self.conn.lock().unwrap();
        conn.query_row(
            "SELECT run_id, repo, workflow_path, workflow_name, trigger_source, event_name,
                    ref_name, head_sha, checkout_sha, run_attempt, concurrency_group,
                    cancel_in_progress, event_payload_json, status, report_status,
                    created_at_ms, started_at_ms, finished_at_ms,
                    idempotency_key, external_ref_json
             FROM workflow_runs
             WHERE repo = ?1 AND idempotency_key = ?2
             LIMIT 1",
            params![repo, idempotency_key],
            map_run_row,
        )
        .optional()
        .map_err(StoreError::from)
    }

    pub fn list_workflow_runs(
        &self,
        repo: Option<&str>,
        status: Option<WorkflowRunStatus>,
        trigger_source: Option<TriggerSource>,
        limit: usize,
    ) -> Result<Vec<WorkflowRunRecord>, StoreError> {
        self.list_workflow_runs_filtered(
            repo,
            None,
            status,
            trigger_source,
            None,
            None,
            None,
            limit,
            0,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn list_workflow_runs_filtered(
        &self,
        repo: Option<&str>,
        head_sha_prefix: Option<&str>,
        status: Option<WorkflowRunStatus>,
        trigger_source: Option<TriggerSource>,
        external_ref_source: Option<&str>,
        workspace_id: Option<&str>,
        task_id: Option<&str>,
        limit: usize,
        offset: usize,
    ) -> Result<Vec<WorkflowRunRecord>, StoreError> {
        let conn = self.conn.lock().unwrap();
        let mut sql = String::from(
            "SELECT run_id, repo, workflow_path, workflow_name, trigger_source, event_name,
                    ref_name, head_sha, checkout_sha, run_attempt, concurrency_group,
                    cancel_in_progress, event_payload_json, status, report_status,
                    created_at_ms, started_at_ms, finished_at_ms,
                    idempotency_key, external_ref_json
             FROM workflow_runs WHERE 1=1",
        );
        let mut bound: Vec<String> = Vec::new();
        if let Some(r) = repo.filter(|s| !s.is_empty()) {
            sql.push_str(&format!(" AND repo = ?{}", bound.len() + 1));
            bound.push(r.to_string());
        }
        if let Some(sha) = head_sha_prefix.filter(|s| !s.is_empty()) {
            sql.push_str(&format!(" AND head_sha LIKE ?{}", bound.len() + 1));
            bound.push(format!("{sha}%"));
        }
        if let Some(s) = status {
            sql.push_str(&format!(" AND status = ?{}", bound.len() + 1));
            bound.push(s.as_str().to_string());
        }
        if let Some(t) = trigger_source {
            sql.push_str(&format!(" AND trigger_source = ?{}", bound.len() + 1));
            bound.push(t.as_str().to_string());
        }
        if let Some(src) = external_ref_source.filter(|s| !s.is_empty()) {
            sql.push_str(&format!(
                " AND json_extract(external_ref_json, '$.source') = ?{}",
                bound.len() + 1
            ));
            bound.push(src.to_string());
        }
        if let Some(ws) = workspace_id.filter(|s| !s.is_empty()) {
            sql.push_str(&format!(
                " AND json_extract(external_ref_json, '$.workspace_id') = ?{}",
                bound.len() + 1
            ));
            bound.push(ws.to_string());
        }
        if let Some(tid) = task_id.filter(|s| !s.is_empty()) {
            sql.push_str(&format!(
                " AND json_extract(external_ref_json, '$.task_id') = ?{}",
                bound.len() + 1
            ));
            bound.push(tid.to_string());
        }
        sql.push_str(&format!(
            " ORDER BY created_at_ms DESC LIMIT {} OFFSET {}",
            limit.clamp(1, 200),
            offset
        ));

        let mut stmt = conn.prepare(&sql)?;
        let params_refs: Vec<&dyn rusqlite::ToSql> =
            bound.iter().map(|s| s as &dyn rusqlite::ToSql).collect();
        let rows = stmt.query_map(params_refs.as_slice(), map_run_row)?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    pub fn latest_run_status_for_repo(
        &self,
        repo: &str,
    ) -> Result<Option<WorkflowRunStatus>, StoreError> {
        let conn = self.conn.lock().unwrap();
        let s: Option<String> = conn
            .query_row(
                "SELECT status FROM workflow_runs WHERE repo = ?1 ORDER BY created_at_ms DESC LIMIT 1",
                params![repo],
                |row| row.get(0),
            )
            .optional()?;
        Ok(s.and_then(|v| WorkflowRunStatus::parse_str(&v)))
    }

    /// Find active runs in the same repository concurrency group for preemption.
    pub fn find_active_runs_in_group(
        &self,
        repo: &str,
        concurrency_group: &str,
        exclude_run_id: &str,
    ) -> Result<Vec<String>, StoreError> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT run_id FROM workflow_runs
             WHERE repo = ?1 AND concurrency_group = ?2 AND run_id != ?3 AND status IN ('Queued', 'Running')",
        )?;
        let rows = stmt.query_map(params![repo, concurrency_group, exclude_run_id], |row| {
            row.get(0)
        })?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    /// Scan dangling non-terminal runs & jobs on startup for crash reconciliation.
    pub fn list_dangling_runs(&self) -> Result<Vec<WorkflowRunRecord>, StoreError> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT run_id, repo, workflow_path, workflow_name, trigger_source, event_name,
                    ref_name, head_sha, checkout_sha, run_attempt, concurrency_group,
                    cancel_in_progress, event_payload_json, status, report_status,
                    created_at_ms, started_at_ms, finished_at_ms,
                    idempotency_key, external_ref_json
             FROM workflow_runs WHERE status IN ('Queued', 'Running')",
        )?;
        let rows = stmt.query_map([], map_run_row)?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    pub fn insert_job_run(&self, job: &JobRunRecord) -> Result<(), StoreError> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO job_runs (
                job_run_id, run_id, logical_job_id, display_name, needs_json, matrix_values_json,
                fail_fast, max_parallel, runs_on_label, resolved_backend, status, outputs_json,
                log_rel_path, summary_rel_path, error_message, environment_name, started_at_ms, finished_at_ms
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18)",
            params![
                job.job_run_id,
                job.run_id,
                job.logical_job_id,
                job.display_name,
                serde_json::to_string(&job.needs)?,
                serde_json::to_string(&job.matrix_values)?,
                bool_to_int(job.fail_fast),
                job.max_parallel.map(|v| v as i64),
                job.runs_on_label,
                job.resolved_backend.as_str(),
                job.status.as_str(),
                serde_json::to_string(&job.outputs)?,
                job.log_rel_path,
                job.summary_rel_path,
                job.error_message,
                job.environment_name,
                job.started_at_ms,
                job.finished_at_ms,
            ],
        )?;
        Ok(())
    }

    pub fn update_job_run_status(
        &self,
        job_run_id: &str,
        status: JobRunStatus,
        outputs: Option<&BTreeMap<String, String>>,
        error_message: Option<&str>,
    ) -> Result<(), StoreError> {
        let now = now_ms();
        let conn = self.conn.lock().unwrap();
        let started = if matches!(status, JobRunStatus::Preparing | JobRunStatus::Running) {
            Some(now)
        } else {
            None
        };
        let finished = if status.is_terminal() {
            Some(now)
        } else {
            None
        };
        let outputs_json = outputs.map(serde_json::to_string).transpose()?;
        conn.execute(
            "UPDATE job_runs
             SET status = ?2,
                 outputs_json = COALESCE(?3, outputs_json),
                 error_message = COALESCE(?4, error_message),
                 started_at_ms = COALESCE(started_at_ms, ?5),
                 finished_at_ms = COALESCE(?6, finished_at_ms)
             WHERE job_run_id = ?1",
            params![
                job_run_id,
                status.as_str(),
                outputs_json,
                error_message,
                started,
                finished,
            ],
        )?;
        Ok(())
    }

    pub fn list_job_runs_for_run(&self, run_id: &str) -> Result<Vec<JobRunRecord>, StoreError> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT job_run_id, run_id, logical_job_id, display_name, needs_json, matrix_values_json,
                    fail_fast, max_parallel, runs_on_label, resolved_backend, status, outputs_json,
                    log_rel_path, summary_rel_path, error_message, environment_name, started_at_ms, finished_at_ms
             FROM job_runs WHERE run_id = ?1 ORDER BY rowid ASC",
        )?;
        let rows = stmt.query_map(params![run_id], map_job_row)?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    /// Aggregate job counts and first failure reason per `run_id` in a single query.
    pub fn summarize_jobs_for_runs(
        &self,
        run_ids: &[String],
    ) -> Result<BTreeMap<String, RunJobSummaryDto>, StoreError> {
        let mut out = BTreeMap::new();
        if run_ids.is_empty() {
            return Ok(out);
        }
        let conn = self.conn.lock().unwrap();
        let placeholders = (1..=run_ids.len())
            .map(|i| format!("?{i}"))
            .collect::<Vec<_>>()
            .join(", ");
        let sql = format!(
            "SELECT run_id, status, error_message
             FROM job_runs
             WHERE run_id IN ({placeholders})
             ORDER BY rowid ASC"
        );
        let params_refs: Vec<&dyn rusqlite::ToSql> =
            run_ids.iter().map(|s| s as &dyn rusqlite::ToSql).collect();
        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt.query_map(params_refs.as_slice(), |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<String>>(2)?,
            ))
        })?;
        for r in rows {
            let (run_id, status_str, err_msg) = r?;
            let summary = out.entry(run_id).or_insert_with(RunJobSummaryDto::default);
            summary.total += 1;
            match JobRunStatus::parse_str(&status_str) {
                Some(JobRunStatus::Succeeded) => summary.succeeded += 1,
                Some(JobRunStatus::Failed) => {
                    summary.failed += 1;
                    if summary.first_error.is_none()
                        && let Some(msg) = err_msg.filter(|s| !s.trim().is_empty())
                    {
                        summary.first_error = Some(msg);
                    }
                }
                Some(JobRunStatus::WaitingApproval) => summary.waiting_approval += 1,
                Some(JobRunStatus::Queued | JobRunStatus::Preparing | JobRunStatus::Running) => {
                    summary.running += 1;
                }
                Some(JobRunStatus::Skipped | JobRunStatus::Cancelled) => summary.skipped += 1,
                None => {}
            }
        }
        Ok(out)
    }

    /// Create or ensure a pending environment approval gate record for a job.
    pub fn create_approval(&self, rec: &EnvironmentApprovalRecord) -> Result<(), StoreError> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO environment_approvals (
                approval_id, run_id, job_run_id, repo, workflow_name, job_display_name,
                environment_name, status, reviewer_note, created_at_ms, decided_at_ms
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)
             ON CONFLICT(job_run_id) DO NOTHING",
            params![
                rec.approval_id,
                rec.run_id,
                rec.job_run_id,
                rec.repo,
                rec.workflow_name,
                rec.job_display_name,
                rec.environment_name,
                rec.status.as_str(),
                rec.reviewer_note,
                rec.created_at_ms,
                rec.decided_at_ms,
            ],
        )?;
        Ok(())
    }

    pub fn list_approvals(
        &self,
        status_filter: Option<ApprovalStatus>,
    ) -> Result<Vec<EnvironmentApprovalRecord>, StoreError> {
        let conn = self.conn.lock().unwrap();
        let mut out = Vec::new();
        if let Some(st) = status_filter {
            let mut stmt = conn.prepare(
                "SELECT approval_id, run_id, job_run_id, repo, workflow_name, job_display_name,
                        environment_name, status, reviewer_note, created_at_ms, decided_at_ms
                 FROM environment_approvals WHERE status = ?1 ORDER BY created_at_ms DESC",
            )?;
            for r in stmt.query_map(params![st.as_str()], map_approval_row)? {
                out.push(r?);
            }
        } else {
            let mut stmt = conn.prepare(
                "SELECT approval_id, run_id, job_run_id, repo, workflow_name, job_display_name,
                        environment_name, status, reviewer_note, created_at_ms, decided_at_ms
                 FROM environment_approvals ORDER BY created_at_ms DESC LIMIT 200",
            )?;
            for r in stmt.query_map([], map_approval_row)? {
                out.push(r?);
            }
        }
        Ok(out)
    }

    pub fn get_approval_by_job(
        &self,
        job_run_id: &str,
    ) -> Result<Option<EnvironmentApprovalRecord>, StoreError> {
        let conn = self.conn.lock().unwrap();
        conn.query_row(
            "SELECT approval_id, run_id, job_run_id, repo, workflow_name, job_display_name,
                    environment_name, status, reviewer_note, created_at_ms, decided_at_ms
             FROM environment_approvals WHERE job_run_id = ?1",
            params![job_run_id],
            map_approval_row,
        )
        .optional()
        .map_err(StoreError::from)
    }

    pub fn decide_approval(
        &self,
        job_run_id: &str,
        decision: ApprovalStatus,
        note: &str,
    ) -> Result<EnvironmentApprovalRecord, StoreError> {
        if decision == ApprovalStatus::Pending {
            return Err(StoreError::Validation(
                "approval decision must be Approved or Rejected".to_string(),
            ));
        }
        let now = now_ms();
        let conn = self.conn.lock().unwrap();
        let current: Option<String> = conn
            .query_row(
                "SELECT status FROM environment_approvals WHERE job_run_id = ?1",
                params![job_run_id],
                |r| r.get(0),
            )
            .optional()?;
        let Some(cur_st) = current else {
            return Err(StoreError::NotFound(format!(
                "approval for job '{job_run_id}'"
            )));
        };
        if cur_st != ApprovalStatus::Pending.as_str() {
            return Err(StoreError::Validation(format!(
                "approval for job '{job_run_id}' already decided ({cur_st})"
            )));
        }
        let note_opt = if note.trim().is_empty() {
            None
        } else {
            Some(note.trim().to_string())
        };
        conn.execute(
            "UPDATE environment_approvals
             SET status = ?2, reviewer_note = ?3, decided_at_ms = ?4
             WHERE job_run_id = ?1",
            params![job_run_id, decision.as_str(), note_opt, now],
        )?;
        drop(conn);
        self.get_approval_by_job(job_run_id)?
            .ok_or_else(|| StoreError::NotFound(job_run_id.to_string()))
    }

    pub fn cancel_pending_approvals_for_run(
        &self,
        run_id: &str,
        note: &str,
    ) -> Result<(), StoreError> {
        let now = now_ms();
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE environment_approvals
             SET status = 'Rejected', reviewer_note = ?2, decided_at_ms = ?3
             WHERE run_id = ?1 AND status = 'Pending'",
            params![run_id, note, now],
        )?;
        Ok(())
    }

    pub fn upsert_step_run(&self, step: &StepRunRecord) -> Result<(), StoreError> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO step_runs (
                job_run_id, step_seq, phase, step_id, step_name, status, exit_code,
                log_byte_offset, log_byte_len, started_at_ms, finished_at_ms
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)
             ON CONFLICT(job_run_id, phase, step_seq) DO UPDATE SET
                status = excluded.status,
                exit_code = excluded.exit_code,
                log_byte_offset = excluded.log_byte_offset,
                log_byte_len = excluded.log_byte_len,
                started_at_ms = COALESCE(step_runs.started_at_ms, excluded.started_at_ms),
                finished_at_ms = COALESCE(excluded.finished_at_ms, step_runs.finished_at_ms)",
            params![
                step.job_run_id,
                step.step_seq,
                step.phase.as_str(),
                step.step_id,
                step.step_name,
                step.status.as_str(),
                step.exit_code,
                step.log_byte_offset,
                step.log_byte_len,
                step.started_at_ms,
                step.finished_at_ms,
            ],
        )?;
        Ok(())
    }

    pub fn list_step_runs(&self, job_run_id: &str) -> Result<Vec<StepRunRecord>, StoreError> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT job_run_id, step_seq, phase, step_id, step_name, status, exit_code,
                    log_byte_offset, log_byte_len, started_at_ms, finished_at_ms
             FROM step_runs WHERE job_run_id = ?1
             ORDER BY CASE phase WHEN 'pre' THEN 0 WHEN 'main' THEN 1 ELSE 2 END, step_seq ASC",
        )?;
        let rows = stmt.query_map(params![job_run_id], |row| {
            let phase_str: String = row.get(2)?;
            let status_str: String = row.get(5)?;
            Ok(StepRunRecord {
                job_run_id: row.get(0)?,
                step_seq: row.get(1)?,
                phase: match phase_str.as_str() {
                    "pre" => StepPhase::Pre,
                    "post" => StepPhase::Post,
                    _ => StepPhase::Main,
                },
                step_id: row.get(3)?,
                step_name: row.get(4)?,
                status: JobRunStatus::parse_str(&status_str).unwrap_or(JobRunStatus::Queued),
                exit_code: row.get(6)?,
                log_byte_offset: row.get(7)?,
                log_byte_len: row.get(8)?,
                started_at_ms: row.get(9)?,
                finished_at_ms: row.get(10)?,
            })
        })?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    // ---- Cache V2 / V1 metadata (branch-scoped isolation) ----

    pub fn reserve_cache_entry(
        &self,
        repo: &str,
        scope_branch: &str,
        cache_key: &str,
        version_hash: &str,
        blob_rel_path: &str,
    ) -> Result<(i64, Option<String>), StoreError> {
        let now = now_ms();
        let conn = self.conn.lock().unwrap();
        let prev_blob_rel: Option<String> = conn
            .query_row(
                "SELECT blob_rel_path FROM cache_entries
                 WHERE repo = ?1 AND scope_branch = ?2 AND cache_key = ?3 AND version_hash = ?4",
                params![repo, scope_branch, cache_key, version_hash],
                |row| row.get(0),
            )
            .optional()?;
        conn.execute(
            "INSERT INTO cache_entries (
                repo, scope_branch, cache_key, version_hash, blob_rel_path,
                size_bytes, committed, last_hit_at_ms, created_at_ms
             ) VALUES (?1, ?2, ?3, ?4, ?5, 0, 0, ?6, ?6)
             ON CONFLICT(repo, scope_branch, cache_key, version_hash) DO UPDATE SET
                blob_rel_path = excluded.blob_rel_path,
                size_bytes = 0,
                blob_sha256 = NULL,
                committed = 0,
                last_hit_at_ms = excluded.last_hit_at_ms",
            params![
                repo,
                scope_branch,
                cache_key,
                version_hash,
                blob_rel_path,
                now
            ],
        )?;
        let id: i64 = conn.query_row(
            "SELECT cache_id FROM cache_entries
             WHERE repo = ?1 AND scope_branch = ?2 AND cache_key = ?3 AND version_hash = ?4",
            params![repo, scope_branch, cache_key, version_hash],
            |row| row.get(0),
        )?;
        let replaced = prev_blob_rel.filter(|old| old != blob_rel_path);
        Ok((id, replaced))
    }

    /// Return all `blob_rel_path` values currently referenced in `cache_entries`
    /// (including uncommitted in-flight uploads so orphan sweeps never delete active files).
    pub fn all_cache_blob_rel_paths(&self) -> Result<HashSet<String>, StoreError> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare("SELECT blob_rel_path FROM cache_entries")?;
        let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
        let mut set = HashSet::new();
        for r in rows {
            set.insert(r?);
        }
        Ok(set)
    }

    pub fn finalize_cache_entry(
        &self,
        cache_id: i64,
        size_bytes: u64,
        blob_sha256: &str,
    ) -> Result<(), StoreError> {
        let now = now_ms();
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE cache_entries
             SET size_bytes = ?2, blob_sha256 = ?3, committed = 1, last_hit_at_ms = ?4
             WHERE cache_id = ?1",
            params![cache_id, size_bytes as i64, blob_sha256, now],
        )?;
        Ok(())
    }

    /// Scoped lookup:
    /// 1. Exact key in `scope_branch`
    /// 2. Prefix key in `scope_branch`
    /// 3. Read-only fallback exact/prefix in `default_branch` (most recent first)
    pub fn find_cache_entry(
        &self,
        repo: &str,
        scope_branch: &str,
        default_branch: &str,
        primary_key: &str,
        restore_keys: &[String],
        version_hash: &str,
    ) -> Result<Option<CacheEntryRecord>, StoreError> {
        let conn = self.conn.lock().unwrap();
        let scopes = if scope_branch == default_branch {
            vec![scope_branch]
        } else {
            vec![scope_branch, default_branch]
        };
        for branch in scopes {
            // Exact match on primary_key
            let exact = conn
                .query_row(
                    "SELECT cache_id, repo, scope_branch, cache_key, version_hash, blob_sha256,
                            blob_rel_path, size_bytes, committed, last_hit_at_ms, created_at_ms
                     FROM cache_entries
                     WHERE repo = ?1 AND scope_branch = ?2 AND cache_key = ?3
                       AND version_hash = ?4 AND committed = 1
                     ORDER BY created_at_ms DESC LIMIT 1",
                    params![repo, branch, primary_key, version_hash],
                    map_cache_row,
                )
                .optional()?;
            if let Some(entry) = exact {
                let _ = conn.execute(
                    "UPDATE cache_entries SET last_hit_at_ms = ?2 WHERE cache_id = ?1",
                    params![entry.cache_id, now_ms()],
                );
                return Ok(Some(entry));
            }
            // Prefix restore keys in declared order
            for prefix in restore_keys {
                let like_pat = format!("{prefix}%");
                let hit = conn
                    .query_row(
                        "SELECT cache_id, repo, scope_branch, cache_key, version_hash, blob_sha256,
                                blob_rel_path, size_bytes, committed, last_hit_at_ms, created_at_ms
                         FROM cache_entries
                         WHERE repo = ?1 AND scope_branch = ?2 AND cache_key LIKE ?3
                           AND version_hash = ?4 AND committed = 1
                         ORDER BY created_at_ms DESC LIMIT 1",
                        params![repo, branch, like_pat, version_hash],
                        map_cache_row,
                    )
                    .optional()?;
                if let Some(entry) = hit {
                    let _ = conn.execute(
                        "UPDATE cache_entries SET last_hit_at_ms = ?2 WHERE cache_id = ?1",
                        params![entry.cache_id, now_ms()],
                    );
                    return Ok(Some(entry));
                }
            }
        }
        Ok(None)
    }

    pub fn get_cache_by_id(&self, cache_id: i64) -> Result<Option<CacheEntryRecord>, StoreError> {
        let conn = self.conn.lock().unwrap();
        conn.query_row(
            "SELECT cache_id, repo, scope_branch, cache_key, version_hash, blob_sha256,
                    blob_rel_path, size_bytes, committed, last_hit_at_ms, created_at_ms
             FROM cache_entries WHERE cache_id = ?1",
            params![cache_id],
            map_cache_row,
        )
        .optional()
        .map_err(StoreError::from)
    }

    pub fn list_cache_entries(&self) -> Result<Vec<CacheEntryRecord>, StoreError> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT cache_id, repo, scope_branch, cache_key, version_hash, blob_sha256,
                    blob_rel_path, size_bytes, committed, last_hit_at_ms, created_at_ms
             FROM cache_entries WHERE committed = 1 ORDER BY last_hit_at_ms DESC",
        )?;
        let rows = stmt.query_map([], map_cache_row)?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    /// Locate a cache entry regardless of `committed` status (for `FinalizeCacheEntryUpload`).
    pub fn find_cache_entry_any_state(
        &self,
        repo: &str,
        scope_branch: &str,
        cache_key: &str,
        version_hash: &str,
    ) -> Result<Option<CacheEntryRecord>, StoreError> {
        let conn = self.conn.lock().unwrap();
        if version_hash.is_empty() {
            conn.query_row(
                "SELECT cache_id, repo, scope_branch, cache_key, version_hash, blob_sha256,
                        blob_rel_path, size_bytes, committed, last_hit_at_ms, created_at_ms
                 FROM cache_entries
                 WHERE repo = ?1 AND scope_branch = ?2 AND cache_key = ?3
                 ORDER BY cache_id DESC LIMIT 1",
                params![repo, scope_branch, cache_key],
                map_cache_row,
            )
            .optional()
            .map_err(StoreError::from)
        } else {
            conn.query_row(
                "SELECT cache_id, repo, scope_branch, cache_key, version_hash, blob_sha256,
                        blob_rel_path, size_bytes, committed, last_hit_at_ms, created_at_ms
                 FROM cache_entries
                 WHERE repo = ?1 AND scope_branch = ?2 AND cache_key = ?3 AND version_hash = ?4
                 ORDER BY cache_id DESC LIMIT 1",
                params![repo, scope_branch, cache_key, version_hash],
                map_cache_row,
            )
            .optional()
            .map_err(StoreError::from)
        }
    }

    /// Evict least-recently-hit cache entries until total committed bytes <= `max_bytes`.
    /// Returns evicted blob relative paths for physical disk removal.
    pub fn evict_caches_lru(&self, max_bytes: u64) -> Result<Vec<(String, u64)>, StoreError> {
        let conn = self.conn.lock().unwrap();
        let mut total: u64 = conn
            .query_row(
                "SELECT COALESCE(SUM(size_bytes), 0) FROM cache_entries WHERE committed = 1",
                [],
                |r| r.get::<_, i64>(0),
            )?
            .max(0) as u64;
        if total <= max_bytes {
            return Ok(Vec::new());
        }
        let mut stmt = conn.prepare(
            "SELECT cache_id, blob_rel_path, size_bytes FROM cache_entries
             WHERE committed = 1 ORDER BY last_hit_at_ms ASC",
        )?;
        let candidates: Vec<(i64, String, u64)> = stmt
            .query_map([], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get::<_, i64>(2)?.max(0) as u64))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        drop(stmt);

        let mut evicted = Vec::new();
        for (id, rel, size) in candidates {
            if total <= max_bytes {
                break;
            }
            conn.execute("DELETE FROM cache_entries WHERE cache_id = ?1", params![id])?;
            total = total.saturating_sub(size);
            evicted.push((rel, size));
        }
        Ok(evicted)
    }

    pub fn prune_caches(
        &self,
        repo: Option<&str>,
        max_age_days: Option<u64>,
        all: bool,
    ) -> Result<Vec<(String, u64)>, StoreError> {
        let conn = self.conn.lock().unwrap();
        let cutoff = max_age_days.map(|d| now_ms() - (d as i64) * 86_400_000);
        let mut stmt = conn.prepare(
            "SELECT cache_id, repo, blob_rel_path, size_bytes, last_hit_at_ms FROM cache_entries",
        )?;
        let rows: Vec<(i64, String, String, u64, i64)> = stmt
            .query_map([], |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get::<_, i64>(3)?.max(0) as u64,
                    r.get(4)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        drop(stmt);

        let mut removed = Vec::new();
        for (id, r_repo, rel, size, last_hit) in rows {
            let match_repo = repo.is_none_or(|target| target == r_repo);
            let match_age = all || cutoff.is_some_and(|c| last_hit < c) || repo.is_some();
            if match_repo && match_age {
                conn.execute("DELETE FROM cache_entries WHERE cache_id = ?1", params![id])?;
                removed.push((rel, size));
            }
        }
        Ok(removed)
    }

    // ---- Artifacts V4 metadata ----

    pub fn create_artifact(
        &self,
        run_id: &str,
        job_run_id: &str,
        name: &str,
        rel_path: &str,
        expires_at_ms: Option<i64>,
    ) -> Result<i64, StoreError> {
        let now = now_ms();
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO artifacts (
                run_id, job_run_id, name, rel_path, size_bytes, finalized, expires_at_ms, created_at_ms
             ) VALUES (?1, ?2, ?3, ?4, 0, 0, ?5, ?6)
             ON CONFLICT(run_id, name) DO UPDATE SET
                rel_path = excluded.rel_path,
                finalized = 0,
                expires_at_ms = excluded.expires_at_ms",
            params![run_id, job_run_id, name, rel_path, expires_at_ms, now],
        )?;
        let id: i64 = conn.query_row(
            "SELECT artifact_id FROM artifacts WHERE run_id = ?1 AND name = ?2",
            params![run_id, name],
            |r| r.get(0),
        )?;
        Ok(id)
    }

    pub fn finalize_artifact(
        &self,
        artifact_id: i64,
        size_bytes: u64,
        digest_sha256: &str,
    ) -> Result<(), StoreError> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE artifacts SET size_bytes = ?2, digest_sha256 = ?3, finalized = 1 WHERE artifact_id = ?1",
            params![artifact_id, size_bytes as i64, digest_sha256],
        )?;
        Ok(())
    }

    pub fn get_artifact(&self, artifact_id: i64) -> Result<Option<ArtifactRecord>, StoreError> {
        let conn = self.conn.lock().unwrap();
        conn.query_row(
            "SELECT artifact_id, run_id, job_run_id, name, rel_path, size_bytes,
                    digest_sha256, finalized, expires_at_ms, created_at_ms
             FROM artifacts WHERE artifact_id = ?1",
            params![artifact_id],
            map_artifact_row,
        )
        .optional()
        .map_err(StoreError::from)
    }

    pub fn list_artifacts(&self, run_id: Option<&str>) -> Result<Vec<ArtifactRecord>, StoreError> {
        let conn = self.conn.lock().unwrap();
        let mut out = Vec::new();
        if let Some(rid) = run_id {
            let mut stmt = conn.prepare(
                "SELECT artifact_id, run_id, job_run_id, name, rel_path, size_bytes,
                        digest_sha256, finalized, expires_at_ms, created_at_ms
                 FROM artifacts WHERE run_id = ?1 AND finalized = 1 ORDER BY created_at_ms DESC",
            )?;
            for r in stmt.query_map(params![rid], map_artifact_row)? {
                out.push(r?);
            }
        } else {
            let mut stmt = conn.prepare(
                "SELECT artifact_id, run_id, job_run_id, name, rel_path, size_bytes,
                        digest_sha256, finalized, expires_at_ms, created_at_ms
                 FROM artifacts WHERE finalized = 1 ORDER BY created_at_ms DESC",
            )?;
            for r in stmt.query_map([], map_artifact_row)? {
                out.push(r?);
            }
        }
        Ok(out)
    }

    /// Locate an artifact by `(run_id, name)` regardless of `finalized` status (for `FinalizeArtifact`).
    pub fn find_artifact_by_name_any_state(
        &self,
        run_id: &str,
        name: &str,
    ) -> Result<Option<ArtifactRecord>, StoreError> {
        let conn = self.conn.lock().unwrap();
        conn.query_row(
            "SELECT artifact_id, run_id, job_run_id, name, rel_path, size_bytes,
                    digest_sha256, finalized, expires_at_ms, created_at_ms
             FROM artifacts WHERE run_id = ?1 AND name = ?2",
            params![run_id, name],
            map_artifact_row,
        )
        .optional()
        .map_err(StoreError::from)
    }

    /// Prune expired (or all / age-exceeded) artifacts and return `(rel_path, size_bytes)` to delete from disk.
    pub fn prune_artifacts(
        &self,
        max_age_days: Option<u64>,
        all: bool,
    ) -> Result<Vec<(String, u64)>, StoreError> {
        let conn = self.conn.lock().unwrap();
        let now = now_ms();
        let cutoff = max_age_days.map(|d| now.saturating_sub((d as i64) * 86_400_000));
        let mut to_remove: Vec<(i64, String, u64)> = Vec::new();
        {
            let mut stmt = conn.prepare(
                "SELECT artifact_id, rel_path, size_bytes, expires_at_ms, created_at_ms FROM artifacts",
            )?;
            let rows = stmt.query_map([], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, i64>(2)?.max(0) as u64,
                    r.get::<_, Option<i64>>(3)?,
                    r.get::<_, i64>(4)?,
                ))
            })?;
            for row in rows {
                let (id, rel, sz, expires_at, created_at) = row?;
                let expired = expires_at.is_some_and(|exp| exp <= now);
                let aged = cutoff.is_some_and(|c| created_at < c);
                if all || expired || aged {
                    to_remove.push((id, rel, sz));
                }
            }
        }
        let mut removed = Vec::new();
        for (id, rel, sz) in to_remove {
            conn.execute("DELETE FROM artifacts WHERE artifact_id = ?1", params![id])?;
            removed.push((rel, sz));
        }
        Ok(removed)
    }

    pub fn storage_byte_totals(&self) -> Result<(u64, u64), StoreError> {
        let conn = self.conn.lock().unwrap();
        let cache_bytes: i64 = conn.query_row(
            "SELECT COALESCE(SUM(size_bytes), 0) FROM cache_entries WHERE committed = 1",
            [],
            |r| r.get(0),
        )?;
        let artifact_bytes: i64 = conn.query_row(
            "SELECT COALESCE(SUM(size_bytes), 0) FROM artifacts WHERE finalized = 1",
            [],
            |r| r.get(0),
        )?;
        Ok((cache_bytes.max(0) as u64, artifact_bytes.max(0) as u64))
    }

    /// Return the set of currently non-terminal `run_id`s (Queued / Running).
    pub fn active_run_ids(&self) -> Result<HashSet<String>, StoreError> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT run_id FROM workflow_runs WHERE status NOT IN ('Succeeded', 'Failed', 'Cancelled', 'Skipped')",
        )?;
        let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
        let mut out = HashSet::new();
        for row in rows {
            out.insert(row?);
        }
        Ok(out)
    }

    /// Return `(active_runs, active_jobs)` counts for `/healthz`, `/_health`, and `/api/v1/admin/drain`.
    pub fn active_counts(&self) -> Result<(usize, usize), StoreError> {
        let conn = self.conn.lock().unwrap();
        let active_runs: i64 = conn.query_row(
            "SELECT COUNT(*) FROM workflow_runs WHERE status NOT IN ('Succeeded', 'Failed', 'Cancelled', 'Skipped')",
            [],
            |r| r.get(0),
        )?;
        let active_jobs: i64 = conn.query_row(
            "SELECT COUNT(*) FROM job_runs WHERE status IN ('Preparing', 'Running')",
            [],
            |r| r.get(0),
        )?;
        Ok((active_runs.max(0) as usize, active_jobs.max(0) as usize))
    }

    /// Count workflow runs grouped by status for Prometheus `/metrics`.
    pub fn run_status_counts(&self) -> Result<BTreeMap<String, u64>, StoreError> {
        let conn = self.conn.lock().unwrap();
        let mut stmt =
            conn.prepare("SELECT status, COUNT(*) FROM workflow_runs GROUP BY status")?;
        let rows = stmt.query_map([], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?.max(0) as u64))
        })?;
        let mut out = BTreeMap::new();
        for row in rows {
            let (k, v) = row?;
            out.insert(k, v);
        }
        Ok(out)
    }

    /// Count outbound webhook deliveries grouped by status for Prometheus `/metrics`.
    pub fn webhook_delivery_status_counts(&self) -> Result<BTreeMap<String, u64>, StoreError> {
        let conn = self.conn.lock().unwrap();
        let mut stmt =
            conn.prepare("SELECT status, COUNT(*) FROM webhook_deliveries GROUP BY status")?;
        let rows = stmt.query_map([], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?.max(0) as u64))
        })?;
        let mut out = BTreeMap::new();
        for row in rows {
            let (k, v) = row?;
            out.insert(k, v);
        }
        Ok(out)
    }

    /// Delete terminal workflow runs older than `max_age_days` (when > 0) or outside the newest
    /// `max_run_history` terminal runs (when > 0), cascading child tables in a transaction.
    /// Returns `(deleted_run_ids, artifact_rel_paths)`.
    pub fn prune_old_runs(
        &self,
        max_age_days: u64,
        max_run_history: usize,
    ) -> Result<(Vec<String>, Vec<String>), StoreError> {
        if max_age_days == 0 && max_run_history == 0 {
            return Ok((Vec::new(), Vec::new()));
        }
        let mut conn = self.conn.lock().unwrap();
        let now = now_ms();
        let cutoff = if max_age_days > 0 {
            Some(now.saturating_sub((max_age_days as i64) * 86_400_000))
        } else {
            None
        };

        let mut stmt = conn.prepare(
            "SELECT run_id, COALESCE(finished_at_ms, created_at_ms) AS ts
             FROM workflow_runs
             WHERE status IN ('Succeeded', 'Failed', 'Cancelled', 'Skipped')
             ORDER BY ts DESC",
        )?;
        let rows: Vec<(String, i64)> = stmt
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<Result<Vec<_>, _>>()?;
        drop(stmt);

        let mut to_delete = Vec::new();
        for (idx, (rid, ts)) in rows.into_iter().enumerate() {
            let over_count = max_run_history > 0 && idx >= max_run_history;
            let over_age = cutoff.is_some_and(|c| ts < c);
            if over_count || over_age {
                to_delete.push(rid);
            }
        }
        if to_delete.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }

        let tx = conn.transaction()?;
        let mut artifact_rels = Vec::new();
        for rid in &to_delete {
            {
                let mut astmt = tx.prepare("SELECT rel_path FROM artifacts WHERE run_id = ?1")?;
                let rels: Vec<String> = astmt
                    .query_map(params![rid], |r| r.get(0))?
                    .collect::<Result<Vec<_>, _>>()?;
                artifact_rels.extend(rels);
            }
            tx.execute(
                "DELETE FROM step_runs WHERE job_run_id IN (SELECT job_run_id FROM job_runs WHERE run_id = ?1)",
                params![rid],
            )?;
            tx.execute(
                "DELETE FROM environment_approvals WHERE run_id = ?1",
                params![rid],
            )?;
            tx.execute("DELETE FROM artifacts WHERE run_id = ?1", params![rid])?;
            tx.execute("DELETE FROM job_runs WHERE run_id = ?1", params![rid])?;
            tx.execute("DELETE FROM workflow_runs WHERE run_id = ?1", params![rid])?;
        }
        tx.commit()?;
        Ok((to_delete, artifact_rels))
    }

    // -----------------------------------------------------------------
    // Outbound Webhook Delivery Outbox & Approval Todo Links
    // -----------------------------------------------------------------

    pub fn enqueue_webhook_delivery(
        &self,
        rec: &actflow_proto::WebhookDeliveryRecord,
    ) -> Result<bool, StoreError> {
        let conn = self.conn.lock().unwrap();
        let inserted = conn.execute(
            "INSERT OR IGNORE INTO webhook_deliveries (
                delivery_id, webhook_id, adapter, event_type, repo, run_id, job_run_id,
                idempotency_key, target_url, payload_json, status, attempts, max_attempts,
                next_retry_at_ms, last_http_status, last_error, created_at_ms, updated_at_ms
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18)",
            params![
                rec.delivery_id,
                rec.webhook_id,
                rec.adapter,
                rec.event_type,
                rec.repo,
                rec.run_id,
                rec.job_run_id,
                rec.idempotency_key,
                rec.target_url,
                rec.payload_json,
                rec.status,
                rec.attempts as i64,
                rec.max_attempts as i64,
                rec.next_retry_at_ms,
                rec.last_http_status.map(i64::from),
                rec.last_error,
                rec.created_at_ms,
                rec.updated_at_ms,
            ],
        )?;
        Ok(inserted > 0)
    }

    /// Reset any rows left in `Delivering` after an unclean shutdown back to `RetryWait`.
    pub fn recover_inflight_webhook_deliveries(&self) -> Result<usize, StoreError> {
        let now = now_ms();
        let conn = self.conn.lock().unwrap();
        let n = conn.execute(
            "UPDATE webhook_deliveries
             SET status = 'RetryWait', next_retry_at_ms = ?1, updated_at_ms = ?1,
                 last_error = COALESCE(last_error, 'interrupted by daemon restart')
             WHERE status = 'Delivering'",
            params![now],
        )?;
        Ok(n)
    }

    /// Atomically claim up to `limit` due webhook deliveries by moving them to `Delivering`.
    pub fn claim_due_webhook_deliveries(
        &self,
        now_ms_val: i64,
        limit: usize,
    ) -> Result<Vec<actflow_proto::WebhookDeliveryRecord>, StoreError> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        let ids: Vec<String> = {
            let mut stmt = tx.prepare(
                "SELECT delivery_id FROM webhook_deliveries
                 WHERE status IN ('Pending', 'RetryWait') AND next_retry_at_ms <= ?1
                 ORDER BY next_retry_at_ms ASC, created_at_ms ASC
                 LIMIT ?2",
            )?;
            let rows = stmt.query_map(params![now_ms_val, limit.max(1) as i64], |r| r.get(0))?;
            let mut v = Vec::new();
            for r in rows {
                v.push(r?);
            }
            v
        };
        let mut claimed = Vec::with_capacity(ids.len());
        for id in ids {
            tx.execute(
                "UPDATE webhook_deliveries
                 SET status = 'Delivering', attempts = attempts + 1, updated_at_ms = ?2
                 WHERE delivery_id = ?1",
                params![id, now_ms_val],
            )?;
            let rec = tx.query_row(
                "SELECT delivery_id, webhook_id, adapter, event_type, repo, run_id, job_run_id,
                        idempotency_key, target_url, payload_json, status, attempts, max_attempts,
                        next_retry_at_ms, last_http_status, last_error, created_at_ms, updated_at_ms
                 FROM webhook_deliveries WHERE delivery_id = ?1",
                params![id],
                map_webhook_delivery_row,
            )?;
            claimed.push(rec);
        }
        tx.commit()?;
        Ok(claimed)
    }

    pub fn mark_webhook_delivery_succeeded(
        &self,
        delivery_id: &str,
        http_status: u16,
    ) -> Result<(), StoreError> {
        let now = now_ms();
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE webhook_deliveries
             SET status = 'Succeeded', last_http_status = ?2, last_error = NULL, updated_at_ms = ?3
             WHERE delivery_id = ?1",
            params![delivery_id, i64::from(http_status), now],
        )?;
        Ok(())
    }

    pub fn mark_webhook_delivery_retry_or_dead(
        &self,
        delivery_id: &str,
        dead_letter: bool,
        http_status: Option<u16>,
        error_msg: &str,
        next_retry_at_ms: i64,
    ) -> Result<(), StoreError> {
        let now = now_ms();
        let next_status = if dead_letter {
            "DeadLetter"
        } else {
            "RetryWait"
        };
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE webhook_deliveries
             SET status = ?2, last_http_status = ?3, last_error = ?4,
                 next_retry_at_ms = ?5, updated_at_ms = ?6
             WHERE delivery_id = ?1",
            params![
                delivery_id,
                next_status,
                http_status.map(i64::from),
                error_msg,
                next_retry_at_ms,
                now,
            ],
        )?;
        Ok(())
    }

    pub fn list_webhook_deliveries(
        &self,
        webhook_id: Option<&str>,
        status: Option<&str>,
        limit: usize,
    ) -> Result<Vec<actflow_proto::WebhookDeliveryRecord>, StoreError> {
        let conn = self.conn.lock().unwrap();
        let mut sql = String::from(
            "SELECT delivery_id, webhook_id, adapter, event_type, repo, run_id, job_run_id,
                    idempotency_key, target_url, payload_json, status, attempts, max_attempts,
                    next_retry_at_ms, last_http_status, last_error, created_at_ms, updated_at_ms
             FROM webhook_deliveries WHERE 1=1",
        );
        let mut bound: Vec<String> = Vec::new();
        if let Some(wid) = webhook_id.filter(|s| !s.is_empty()) {
            sql.push_str(&format!(" AND webhook_id = ?{}", bound.len() + 1));
            bound.push(wid.to_string());
        }
        if let Some(st) = status.filter(|s| !s.is_empty()) {
            sql.push_str(&format!(" AND status = ?{}", bound.len() + 1));
            bound.push(st.to_string());
        }
        sql.push_str(&format!(
            " ORDER BY created_at_ms DESC LIMIT {}",
            limit.clamp(1, 200)
        ));
        let mut stmt = conn.prepare(&sql)?;
        let refs: Vec<&dyn rusqlite::ToSql> =
            bound.iter().map(|s| s as &dyn rusqlite::ToSql).collect();
        let rows = stmt.query_map(refs.as_slice(), map_webhook_delivery_row)?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    pub fn replay_webhook_delivery(&self, delivery_id: &str) -> Result<bool, StoreError> {
        let now = now_ms();
        let conn = self.conn.lock().unwrap();
        let updated = conn.execute(
            "UPDATE webhook_deliveries
             SET status = 'Pending', attempts = 0, next_retry_at_ms = ?2,
                 last_error = NULL, updated_at_ms = ?2
             WHERE delivery_id = ?1 AND status IN ('DeadLetter', 'RetryWait', 'Succeeded')",
            params![delivery_id, now],
        )?;
        Ok(updated > 0)
    }

    pub fn upsert_approval_todo_link(
        &self,
        job_run_id: &str,
        webhook_id: &str,
        workspace_id: &str,
        todo_id: &str,
    ) -> Result<(), StoreError> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO approval_todo_links (job_run_id, webhook_id, workspace_id, todo_id, created_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(job_run_id) DO UPDATE SET
               webhook_id = excluded.webhook_id,
               workspace_id = excluded.workspace_id,
               todo_id = excluded.todo_id",
            params![job_run_id, webhook_id, workspace_id, todo_id, now_ms()],
        )?;
        Ok(())
    }

    pub fn get_approval_todo_link(
        &self,
        job_run_id: &str,
    ) -> Result<Option<(String, String, String)>, StoreError> {
        let conn = self.conn.lock().unwrap();
        conn.query_row(
            "SELECT webhook_id, workspace_id, todo_id FROM approval_todo_links WHERE job_run_id = ?1",
            params![job_run_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()
        .map_err(StoreError::from)
    }
}

fn run_rolling_migrations(conn: &Connection) -> Result<(), StoreError> {
    let has_col = |table: &str, col: &str| -> Result<bool, StoreError> {
        let mut stmt = conn.prepare(&format!("PRAGMA table_info({table})"))?;
        let cols = stmt.query_map([], |r| r.get::<_, String>(1))?;
        for c in cols {
            if c? == col {
                return Ok(true);
            }
        }
        Ok(false)
    };
    if !has_col("managed_projects", "environments_json")? {
        conn.execute(
            "ALTER TABLE managed_projects ADD COLUMN environments_json TEXT NOT NULL DEFAULT '{}'",
            [],
        )?;
    }
    if !has_col("job_runs", "environment_name")? {
        conn.execute("ALTER TABLE job_runs ADD COLUMN environment_name TEXT", [])?;
    }
    if !has_col("workflow_runs", "external_ref_json")? {
        conn.execute(
            "ALTER TABLE workflow_runs ADD COLUMN external_ref_json TEXT",
            [],
        )?;
    }
    if !has_col("workflow_runs", "idempotency_key")? {
        conn.execute(
            "ALTER TABLE workflow_runs ADD COLUMN idempotency_key TEXT",
            [],
        )?;
    }
    conn.execute_batch(
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_workflow_runs_repo_idem
           ON workflow_runs(repo, idempotency_key)
           WHERE idempotency_key IS NOT NULL AND idempotency_key != '';
         CREATE INDEX IF NOT EXISTS idx_workflow_runs_created
           ON workflow_runs(created_at_ms DESC);",
    )?;
    Ok(())
}

fn map_project_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<ManagedProjectRecord> {
    let branches_s: String = row.get(3)?;
    let tags_s: String = row.get(4)?;
    let fork_s: String = row.get(6)?;
    let wf_s: String = row.get(7)?;
    let sec_s: String = row.get(9)?;
    let vars_s: String = row.get(10)?;
    let envs_s: String = row.get(11)?;
    Ok(ManagedProjectRecord {
        repo: row.get(0)?,
        source: row.get(1)?,
        enabled: row.get::<_, i64>(2)? != 0,
        branches: serde_json::from_str(&branches_s).unwrap_or_default(),
        tags: serde_json::from_str(&tags_s).unwrap_or_default(),
        poll_prs: row.get::<_, i64>(5)? != 0,
        fork_pr_policy: ForkPrPolicy::parse_str(&fork_s).unwrap_or(ForkPrPolicy::Skip),
        workflows: serde_json::from_str(&wf_s).unwrap_or_default(),
        cancel_in_progress: row.get::<_, i64>(8)? != 0,
        secret_refs: serde_json::from_str(&sec_s).unwrap_or_default(),
        vars: serde_json::from_str(&vars_s).unwrap_or_default(),
        environments: serde_json::from_str(&envs_s).unwrap_or_default(),
        config_version: row.get(12)?,
        deleted_tombstone: row.get::<_, i64>(13)? != 0,
        updated_at_ms: row.get(14)?,
    })
}

fn map_run_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<WorkflowRunRecord> {
    let src_s: String = row.get(4)?;
    let ev_s: String = row.get(5)?;
    let st_s: String = row.get(13)?;
    Ok(WorkflowRunRecord {
        run_id: row.get(0)?,
        repo: row.get(1)?,
        workflow_path: row.get(2)?,
        workflow_name: row.get(3)?,
        trigger_source: match src_s.as_str() {
            "manual" => TriggerSource::Manual,
            "local" => TriggerSource::Local,
            _ => TriggerSource::Poller,
        },
        event_name: EventName::parse_str(&ev_s).unwrap_or(EventName::Push),
        ref_name: row.get(6)?,
        head_sha: row.get(7)?,
        checkout_sha: row.get(8)?,
        run_attempt: row.get(9)?,
        concurrency_group: row.get(10)?,
        cancel_in_progress: row.get::<_, i64>(11)? != 0,
        event_payload_json: row.get(12)?,
        status: WorkflowRunStatus::parse_str(&st_s).unwrap_or(WorkflowRunStatus::Queued),
        report_status: row.get::<_, i64>(14)? != 0,
        created_at_ms: row.get(15)?,
        started_at_ms: row.get(16)?,
        finished_at_ms: row.get(17)?,
        idempotency_key: row.get(18)?,
        external_ref: row
            .get::<_, Option<String>>(19)?
            .and_then(|s| serde_json::from_str(&s).ok()),
    })
}

fn map_webhook_delivery_row(
    row: &rusqlite::Row<'_>,
) -> rusqlite::Result<actflow_proto::WebhookDeliveryRecord> {
    Ok(actflow_proto::WebhookDeliveryRecord {
        delivery_id: row.get(0)?,
        webhook_id: row.get(1)?,
        adapter: row.get(2)?,
        event_type: row.get(3)?,
        repo: row.get(4)?,
        run_id: row.get(5)?,
        job_run_id: row.get(6)?,
        idempotency_key: row.get(7)?,
        target_url: row.get(8)?,
        payload_json: row.get(9)?,
        status: row.get(10)?,
        attempts: row.get::<_, i64>(11)?.max(0) as u32,
        max_attempts: row.get::<_, i64>(12)?.max(1) as u32,
        next_retry_at_ms: row.get(13)?,
        last_http_status: row.get::<_, Option<i64>>(14)?.map(|v| v as u16),
        last_error: row.get(15)?,
        created_at_ms: row.get(16)?,
        updated_at_ms: row.get(17)?,
    })
}

fn map_job_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<JobRunRecord> {
    let needs_s: String = row.get(4)?;
    let matrix_s: Option<String> = row.get(5)?;
    let backend_s: String = row.get(9)?;
    let st_s: String = row.get(10)?;
    let out_s: String = row.get(11)?;
    Ok(JobRunRecord {
        job_run_id: row.get(0)?,
        run_id: row.get(1)?,
        logical_job_id: row.get(2)?,
        display_name: row.get(3)?,
        needs: serde_json::from_str(&needs_s).unwrap_or_default(),
        matrix_values: matrix_s
            .and_then(|s| serde_json::from_str(&s).ok())
            .unwrap_or_default(),
        fail_fast: row.get::<_, i64>(6)? != 0,
        max_parallel: row.get::<_, Option<i64>>(7)?.map(|v| v.max(1) as usize),
        runs_on_label: row.get(8)?,
        resolved_backend: match backend_s.as_str() {
            "docker" => BackendKind::Docker,
            "skip" => BackendKind::Skip,
            _ => BackendKind::Host,
        },
        status: JobRunStatus::parse_str(&st_s).unwrap_or(JobRunStatus::Queued),
        outputs: serde_json::from_str(&out_s).unwrap_or_default(),
        log_rel_path: row.get(12)?,
        summary_rel_path: row.get(13)?,
        error_message: row.get(14)?,
        environment_name: row.get(15)?,
        started_at_ms: row.get(16)?,
        finished_at_ms: row.get(17)?,
    })
}

fn map_approval_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<EnvironmentApprovalRecord> {
    let st_s: String = row.get(7)?;
    Ok(EnvironmentApprovalRecord {
        approval_id: row.get(0)?,
        run_id: row.get(1)?,
        job_run_id: row.get(2)?,
        repo: row.get(3)?,
        workflow_name: row.get(4)?,
        job_display_name: row.get(5)?,
        environment_name: row.get(6)?,
        status: ApprovalStatus::parse_str(&st_s).unwrap_or(ApprovalStatus::Pending),
        reviewer_note: row.get(8)?,
        created_at_ms: row.get(9)?,
        decided_at_ms: row.get(10)?,
    })
}

/// Remove unreferenced `*.bin` files under `<data_dir>/cache/blobs` while preserving
/// staged `*.part` files and any path present in `referenced_rel_paths`.
pub fn sweep_orphan_cache_blobs(
    data_dir: &Path,
    referenced_rel_paths: &HashSet<String>,
) -> (usize, u64) {
    let blobs_dir = data_dir.join("cache").join("blobs");
    let Ok(entries) = std::fs::read_dir(&blobs_dir) else {
        return (0, 0);
    };
    let mut removed = 0usize;
    let mut freed = 0u64;
    for entry in entries.flatten() {
        let Ok(ft) = entry.file_type() else {
            continue;
        };
        if !ft.is_file() {
            continue;
        }
        let name = entry.file_name().to_string_lossy().to_string();
        if !name.ends_with(".bin") {
            continue;
        }
        let rel = format!("cache/blobs/{name}");
        if referenced_rel_paths.contains(&rel) {
            continue;
        }
        let sz = entry.metadata().map(|m| m.len()).unwrap_or(0);
        if std::fs::remove_file(entry.path()).is_ok() {
            removed += 1;
            freed = freed.saturating_add(sz);
        }
    }
    (removed, freed)
}

fn map_cache_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<CacheEntryRecord> {
    Ok(CacheEntryRecord {
        cache_id: row.get(0)?,
        repo: row.get(1)?,
        scope_branch: row.get(2)?,
        cache_key: row.get(3)?,
        version_hash: row.get(4)?,
        blob_sha256: row.get(5)?,
        blob_rel_path: row.get(6)?,
        size_bytes: row.get::<_, i64>(7)?.max(0) as u64,
        committed: row.get::<_, i64>(8)? != 0,
        last_hit_at_ms: row.get(9)?,
        created_at_ms: row.get(10)?,
    })
}

fn map_artifact_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<ArtifactRecord> {
    Ok(ArtifactRecord {
        artifact_id: row.get(0)?,
        run_id: row.get(1)?,
        job_run_id: row.get(2)?,
        name: row.get(3)?,
        rel_path: row.get(4)?,
        size_bytes: row.get::<_, i64>(5)?.max(0) as u64,
        digest_sha256: row.get(6)?,
        finalized: row.get::<_, i64>(7)? != 0,
        expires_at_ms: row.get(8)?,
        created_at_ms: row.get(9)?,
    })
}

fn bool_to_int(v: bool) -> i64 {
    if v { 1 } else { 0 }
}

pub fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

// ---- Modorch Initiator & Factory ----

pub struct SqliteStoreFactory {
    config: Arc<TakeoverConfig>,
    in_memory: bool,
}

impl SqliteStoreFactory {
    pub fn new(config: Arc<TakeoverConfig>, in_memory: bool) -> Self {
        Self { config, in_memory }
    }
}

impl InitiatorFactory for SqliteStoreFactory {
    fn descriptor(&self) -> ComponentDescriptor {
        ComponentDescriptor::new(ComponentRef::initiator(component_id::STORE))
    }

    fn validate_config(&self, _config: &modorch::ComponentConfig) -> FrameworkResult<()> {
        self.config
            .validate()
            .map_err(|e| FrameworkError::InvalidConfig(e.to_string()))
    }

    fn create(&self, _config: &modorch::ComponentConfig) -> FrameworkResult<Box<dyn Initiator>> {
        Ok(Box::new(SqliteStoreInitiator {
            config: self.config.clone(),
            in_memory: self.in_memory,
            service: None,
        }))
    }
}

pub struct SqliteStoreInitiator {
    config: Arc<TakeoverConfig>,
    in_memory: bool,
    service: Option<Arc<StateStoreService>>,
}

#[async_trait]
impl Lifecycle for SqliteStoreInitiator {
    async fn setup(&mut self, _ctx: &SetupContext) -> FrameworkResult<()> {
        let store = if self.in_memory {
            StateStoreService::open_in_memory()
        } else {
            let db_path = self.config.resolved_data_dir().join("state.db");
            StateStoreService::open(&db_path)
        }
        .map_err(|e| {
            FrameworkError::InvalidConfig(format!("failed to initialize ci.store: {e}"))
        })?;

        store
            .sync_bootstrap_projects(&self.config.projects)
            .map_err(|e| FrameworkError::InvalidConfig(format!("bootstrap sync failed: {e}")))?;

        self.service = Some(Arc::new(store));
        Ok(())
    }

    async fn teardown(&mut self, _ctx: &ShutdownContext) -> FrameworkResult<()> {
        self.service = None;
        Ok(())
    }
}

impl Initiator for SqliteStoreInitiator {
    fn descriptor(&self) -> ComponentDescriptor {
        ComponentDescriptor::new(ComponentRef::initiator(component_id::STORE))
    }

    fn export_services(&self, publisher: &mut ServicePublisher) -> FrameworkResult<()> {
        let svc = self
            .service
            .clone()
            .ok_or_else(|| FrameworkError::ServiceUnavailable(SERVICE_NAME.to_string()))?;
        publisher.publish(SERVICE_NAME, svc)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn managed_projects_optimistic_lock_and_tombstone() {
        let store = StateStoreService::open_in_memory().unwrap();
        let boot = ProjectConfig {
            repo: "example-org/boot".to_string(),
            branches: vec!["main".to_string()],
            ..Default::default()
        };
        store
            .sync_bootstrap_projects(std::slice::from_ref(&boot))
            .unwrap();

        let list = store.list_projects().unwrap();
        assert_eq!(list.len(), 1);
        assert_eq!(list[0].config_version, 1);

        let mut upd = UpsertProjectRequest {
            repo: "example-org/boot".to_string(),
            enabled: false,
            branches: vec!["main".to_string()],
            config_version: 99,
            ..Default::default()
        };
        assert!(matches!(
            store.update_project("example-org/boot", &upd),
            Err(StoreError::VersionConflict(_))
        ));

        upd.config_version = 1;
        let saved = store.update_project("example-org/boot", &upd).unwrap();
        assert_eq!(saved.config_version, 2);
        assert!(!saved.enabled);

        // Delete creates tombstone so bootstrap re-sync does not resurrect it
        store.delete_project("example-org/boot", true).unwrap();
        store.sync_bootstrap_projects(&[boot]).unwrap();
        assert!(store.list_projects().unwrap().is_empty());
    }

    #[test]
    fn cache_branch_scope_isolation_and_fallback() {
        let store = StateStoreService::open_in_memory().unwrap();
        let (id_main, _) = store
            .reserve_cache_entry(
                "org/r",
                "refs/heads/main",
                "cargo-v1",
                "ver1",
                "blobs/a.bin",
            )
            .unwrap();
        store.finalize_cache_entry(id_main, 1024, "sha-a").unwrap();

        let (id_pr, _) = store
            .reserve_cache_entry(
                "org/r",
                "refs/pull/7/merge",
                "cargo-v1",
                "ver1",
                "blobs/pr.bin",
            )
            .unwrap();
        store.finalize_cache_entry(id_pr, 2048, "sha-pr").unwrap();

        // Main branch must NEVER read PR branch cache
        let main_hit = store
            .find_cache_entry(
                "org/r",
                "refs/heads/main",
                "refs/heads/main",
                "cargo-v1",
                &[],
                "ver1",
            )
            .unwrap()
            .unwrap();
        assert_eq!(main_hit.cache_id, id_main);

        // Another PR falls back read-only to main branch, never reading PR #7
        let other_pr = store
            .find_cache_entry(
                "org/r",
                "refs/pull/8/merge",
                "refs/heads/main",
                "cargo-v1",
                &[],
                "ver1",
            )
            .unwrap()
            .unwrap();
        assert_eq!(other_pr.cache_id, id_main);
    }

    #[test]
    fn export_projects_toml_includes_protected_environments_roundtrip() {
        let store = StateStoreService::open_in_memory().unwrap();
        let mut envs = BTreeMap::new();
        envs.insert(
            "production".to_string(),
            actflow_proto::EnvironmentConfig {
                require_approval: true,
                vars: BTreeMap::from([("RING".to_string(), "prod".to_string())]),
                secrets: BTreeMap::from([(
                    "DEPLOY_KEY".to_string(),
                    "env:LOCAL_DEPLOY_KEY".to_string(),
                )]),
            },
        );
        store
            .create_project(&UpsertProjectRequest {
                repo: "example-org/env-export".to_string(),
                enabled: true,
                branches: vec!["main".to_string()],
                tags: vec![],
                poll_prs: true,
                fork_pr_policy: ForkPrPolicy::Skip,
                workflows: vec![],
                cancel_in_progress: true,
                secret_refs: BTreeMap::new(),
                vars: BTreeMap::new(),
                environments: envs,
                config_version: 0,
            })
            .unwrap();

        let toml_text = store.export_projects_toml().unwrap();
        assert!(toml_text.contains("[projects.environments.production]"));
        assert!(toml_text.contains("require_approval = true"));
        let tmp =
            std::env::temp_dir().join(format!("actflow-toml-rt-{}.toml", uuid::Uuid::new_v4()));
        std::fs::write(&tmp, &toml_text).unwrap();
        let parsed = TakeoverConfig::load_from_path(&tmp).unwrap();
        let _ = std::fs::remove_file(&tmp);
        assert_eq!(parsed.projects.len(), 1);
        let prod = parsed.projects[0]
            .environments
            .get("production")
            .expect("production environment exported");
        assert!(prod.require_approval);
        assert_eq!(prod.vars.get("RING").map(String::as_str), Some("prod"));
        assert_eq!(
            prod.secrets.get("DEPLOY_KEY").map(String::as_str),
            Some("env:LOCAL_DEPLOY_KEY")
        );
    }

    #[test]
    fn create_project_normalizes_ssh_url_and_deduplicates_https_url() {
        let store = StateStoreService::open_in_memory().unwrap();
        let saved = store
            .create_project(&UpsertProjectRequest {
                repo: "git@github.com:muidea/magicDataHub.git".to_string(),
                enabled: true,
                branches: vec!["master".to_string()],
                tags: vec![],
                poll_prs: true,
                fork_pr_policy: ForkPrPolicy::Skip,
                workflows: vec![],
                cancel_in_progress: true,
                secret_refs: BTreeMap::new(),
                vars: BTreeMap::new(),
                environments: BTreeMap::new(),
                config_version: 0,
            })
            .unwrap();
        assert_eq!(saved.repo, "muidea/magicDataHub");

        let dup_err = store
            .create_project(&UpsertProjectRequest {
                repo: "https://github.com/muidea/magicDataHub.git".to_string(),
                enabled: true,
                branches: vec!["master".to_string()],
                tags: vec![],
                poll_prs: true,
                fork_pr_policy: ForkPrPolicy::Skip,
                workflows: vec![],
                cancel_in_progress: true,
                secret_refs: BTreeMap::new(),
                vars: BTreeMap::new(),
                environments: BTreeMap::new(),
                config_version: 0,
            })
            .unwrap_err();
        assert!(
            dup_err.to_string().contains("muidea/magicDataHub"),
            "unexpected dup error: {dup_err}"
        );
    }

    #[test]
    fn reserve_cache_entry_overwrite_returns_replaced_blob_and_orphan_sweep_reclaims_unreferenced_bins()
     {
        let tmp = std::env::temp_dir().join(format!("actflow-cache-gc-{}", uuid::Uuid::new_v4()));
        let blobs = tmp.join("cache").join("blobs");
        std::fs::create_dir_all(&blobs).unwrap();
        std::fs::write(blobs.join("old.bin"), vec![1u8; 100]).unwrap();
        std::fs::write(blobs.join("new.bin"), vec![2u8; 50]).unwrap();
        std::fs::write(blobs.join("active.bin"), vec![3u8; 75]).unwrap();
        std::fs::write(blobs.join(".blk-inflight.part"), vec![4u8; 25]).unwrap();

        let store = StateStoreService::open_in_memory().unwrap();
        let (id1, repl1) = store
            .reserve_cache_entry("org/r", "refs/heads/main", "k", "v1", "cache/blobs/old.bin")
            .unwrap();
        assert!(repl1.is_none());
        store.finalize_cache_entry(id1, 100, "sha-old").unwrap();

        let (active_id, _) = store
            .reserve_cache_entry(
                "org/r",
                "refs/heads/main",
                "k-active",
                "v1",
                "cache/blobs/active.bin",
            )
            .unwrap();
        store
            .finalize_cache_entry(active_id, 75, "sha-active")
            .unwrap();

        let (id2, repl2) = store
            .reserve_cache_entry("org/r", "refs/heads/main", "k", "v1", "cache/blobs/new.bin")
            .unwrap();
        assert_eq!(id2, id1);
        assert_eq!(repl2.as_deref(), Some("cache/blobs/old.bin"));

        let rec = store.get_cache_by_id(id2).unwrap().unwrap();
        assert!(!rec.committed);
        assert_eq!(rec.size_bytes, 0);
        assert!(rec.blob_sha256.is_none());

        let refs = store.all_cache_blob_rel_paths().unwrap();
        let (removed, freed) = sweep_orphan_cache_blobs(&tmp, &refs);
        assert_eq!((removed, freed), (1, 100));
        assert!(!blobs.join("old.bin").exists());
        assert!(blobs.join("new.bin").exists());
        assert!(blobs.join("active.bin").exists());
        assert!(blobs.join(".blk-inflight.part").exists());

        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn find_active_runs_in_group_is_scoped_by_repo() {
        let store = StateStoreService::open_in_memory().unwrap();
        let group = "Build Image and Publish to Dockerhub:refs/heads/master";
        for (run_id, repo) in [
            ("run-a", "muidea/magicBase"),
            ("run-b", "muidea/magicWebPortal"),
        ] {
            store
                .insert_workflow_run(&WorkflowRunRecord {
                    run_id: run_id.to_string(),
                    repo: repo.to_string(),
                    workflow_path: ".github/workflows/docker-build-release.yml".to_string(),
                    workflow_name: "Build Image and Publish to Dockerhub".to_string(),
                    trigger_source: TriggerSource::Poller,
                    event_name: EventName::Push,
                    ref_name: "refs/heads/master".to_string(),
                    head_sha: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_string(),
                    checkout_sha: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_string(),
                    run_attempt: 1,
                    concurrency_group: group.to_string(),
                    cancel_in_progress: true,
                    event_payload_json: "{}".to_string(),
                    status: WorkflowRunStatus::Running,
                    report_status: false,
                    created_at_ms: 1,
                    started_at_ms: Some(1),
                    finished_at_ms: None,
                    idempotency_key: None,
                    external_ref: None,
                })
                .unwrap();
        }

        assert_eq!(
            store
                .find_active_runs_in_group("muidea/magicWebPortal", group, "run-new")
                .unwrap(),
            vec!["run-b".to_string()]
        );
        assert_eq!(
            store
                .find_active_runs_in_group("muidea/magicBase", group, "run-new")
                .unwrap(),
            vec!["run-a".to_string()]
        );
        assert!(
            store
                .find_active_runs_in_group("muidea/magicWebPortal", group, "run-b")
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn workflow_runs_idempotency_external_ref_filter_and_webhook_outbox_lifecycle() {
        let store = StateStoreService::open_in_memory().unwrap();
        let ext = actflow_proto::ExternalRunRef {
            source: "taskflow".to_string(),
            workspace_id: Some("WS-1".to_string()),
            task_id: Some("TSK-42".to_string()),
            item_id: Some("ITM-7".to_string()),
            extra: BTreeMap::new(),
        };
        store
            .insert_workflow_run(&WorkflowRunRecord {
                run_id: "run-idem-1".to_string(),
                repo: "muidea/act-flow".to_string(),
                workflow_path: ".github/workflows/ci.yml".to_string(),
                workflow_name: "CI".to_string(),
                trigger_source: TriggerSource::Manual,
                event_name: EventName::WorkflowDispatch,
                ref_name: "refs/heads/master".to_string(),
                head_sha: "deadbeef1234567890abcdef1234567890abcdef".to_string(),
                checkout_sha: "deadbeef1234567890abcdef1234567890abcdef".to_string(),
                run_attempt: 1,
                concurrency_group: "g".to_string(),
                cancel_in_progress: true,
                event_payload_json: "{}".to_string(),
                status: WorkflowRunStatus::Queued,
                report_status: false,
                idempotency_key: Some("idem-key-1".to_string()),
                external_ref: Some(ext.clone()),
                created_at_ms: 100,
                started_at_ms: None,
                finished_at_ms: None,
            })
            .unwrap();

        let hit = store
            .find_workflow_run_by_idempotency_key("muidea/act-flow", "idem-key-1")
            .unwrap()
            .expect("should find run");
        assert_eq!(hit.run_id, "run-idem-1");
        assert_eq!(hit.external_ref.as_ref(), Some(&ext));

        let filtered = store
            .list_workflow_runs_filtered(
                Some("muidea/act-flow"),
                Some("deadbeef"),
                None,
                None,
                Some("taskflow"),
                Some("WS-1"),
                Some("TSK-42"),
                10,
                0,
            )
            .unwrap();
        assert_eq!(filtered.len(), 1);
        assert!(
            store
                .list_workflow_runs_filtered(
                    None,
                    None,
                    None,
                    None,
                    None,
                    Some("WS-OTHER"),
                    None,
                    10,
                    0
                )
                .unwrap()
                .is_empty()
        );

        let rec = actflow_proto::WebhookDeliveryRecord {
            delivery_id: "del-1".to_string(),
            webhook_id: "tf-draft".to_string(),
            adapter: "taskflow_draft".to_string(),
            event_type: "run.failed".to_string(),
            repo: "muidea/act-flow".to_string(),
            run_id: "run-idem-1".to_string(),
            job_run_id: None,
            idempotency_key: "actflow:run-idem-1:run.failed".to_string(),
            target_url: "http://127.0.0.1:8080/api/v1/ingest/drafts".to_string(),
            payload_json: "{}".to_string(),
            status: "Pending".to_string(),
            attempts: 0,
            max_attempts: 3,
            next_retry_at_ms: 0,
            last_http_status: None,
            last_error: None,
            created_at_ms: 100,
            updated_at_ms: 100,
        };
        assert!(store.enqueue_webhook_delivery(&rec).unwrap());
        // Duplicate (webhook_id, idempotency_key) ignored cleanly
        let mut dup = rec.clone();
        dup.delivery_id = "del-2".to_string();
        assert!(!store.enqueue_webhook_delivery(&dup).unwrap());

        let claimed = store.claim_due_webhook_deliveries(1000, 10).unwrap();
        assert_eq!(claimed.len(), 1);
        assert_eq!(claimed[0].status, "Delivering");
        assert_eq!(claimed[0].attempts, 1);

        // Recovering inflight rows moves Delivering -> RetryWait
        assert_eq!(store.recover_inflight_webhook_deliveries().unwrap(), 1);
        let claimed2 = store
            .claim_due_webhook_deliveries(now_ms() + 1000, 10)
            .unwrap();
        assert_eq!(claimed2.len(), 1);
        assert_eq!(claimed2[0].attempts, 2);

        store
            .mark_webhook_delivery_retry_or_dead("del-1", true, Some(400), "bad request", 0)
            .unwrap();
        let listed = store
            .list_webhook_deliveries(Some("tf-draft"), Some("DeadLetter"), 10)
            .unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].last_http_status, Some(400));

        assert!(store.replay_webhook_delivery("del-1").unwrap());
        let replayed = store
            .claim_due_webhook_deliveries(now_ms() + 1000, 10)
            .unwrap();
        assert_eq!(replayed.len(), 1);
        assert_eq!(replayed[0].attempts, 1);
        store.mark_webhook_delivery_succeeded("del-1", 201).unwrap();
        let done = store
            .list_webhook_deliveries(Some("tf-draft"), Some("Succeeded"), 10)
            .unwrap();
        assert_eq!(done.len(), 1);

        store
            .upsert_approval_todo_link("jr-1", "tf-todo", "WS-1", "TODO-9")
            .unwrap();
        assert_eq!(
            store.get_approval_todo_link("jr-1").unwrap(),
            Some((
                "tf-todo".to_string(),
                "WS-1".to_string(),
                "TODO-9".to_string()
            ))
        );
    }

    #[test]
    fn prune_old_runs_preserves_active_and_removes_aged_and_excess_terminal() {
        let store = StateStoreService::open_in_memory().unwrap();
        let now = now_ms();
        let mk = |rid: &str, sha_char: &str, status: WorkflowRunStatus, age_days: i64| {
            WorkflowRunRecord {
                run_id: rid.to_string(),
                repo: "a/b".to_string(),
                workflow_path: "ci.yml".to_string(),
                workflow_name: "CI".to_string(),
                trigger_source: TriggerSource::Manual,
                event_name: EventName::Push,
                ref_name: "refs/heads/main".to_string(),
                head_sha: sha_char.repeat(40),
                checkout_sha: sha_char.repeat(40),
                run_attempt: 1,
                status,
                created_at_ms: now - age_days * 86_400_000,
                finished_at_ms: if status.is_terminal() {
                    Some(now - age_days * 86_400_000)
                } else {
                    None
                },
                ..Default::default()
            }
        };

        store
            .insert_workflow_run(&mk("active-1", "1", WorkflowRunStatus::Running, 90))
            .unwrap();
        store
            .insert_workflow_run(&mk("term-newest", "2", WorkflowRunStatus::Succeeded, 1))
            .unwrap();
        store
            .insert_workflow_run(&mk("term-excess", "3", WorkflowRunStatus::Failed, 2))
            .unwrap();
        store
            .insert_workflow_run(&mk("term-aged", "4", WorkflowRunStatus::Cancelled, 20))
            .unwrap();
        store
            .insert_job_run(&JobRunRecord {
                job_run_id: "jr-aged".to_string(),
                run_id: "term-aged".to_string(),
                logical_job_id: "build".to_string(),
                display_name: "build".to_string(),
                runs_on_label: "ubuntu-latest".to_string(),
                resolved_backend: BackendKind::Host,
                status: JobRunStatus::Failed,
                ..Default::default()
            })
            .unwrap();
        store
            .insert_job_run(&JobRunRecord {
                job_run_id: "jr-active".to_string(),
                run_id: "active-1".to_string(),
                logical_job_id: "build".to_string(),
                display_name: "build".to_string(),
                runs_on_label: "ubuntu-latest".to_string(),
                resolved_backend: BackendKind::Host,
                status: JobRunStatus::Running,
                ..Default::default()
            })
            .unwrap();
        store
            .create_artifact("term-aged", "jr-aged", "dist", "artifacts/dist.zip", None)
            .unwrap();

        assert_eq!(store.active_counts().unwrap(), (1, 1));
        assert!(store.active_run_ids().unwrap().contains("active-1"));

        let (deleted, art_rels) = store.prune_old_runs(14, 1).unwrap();
        assert_eq!(deleted.len(), 2);
        assert!(deleted.contains(&"term-aged".to_string()));
        assert!(deleted.contains(&"term-excess".to_string()));
        assert_eq!(art_rels, vec!["artifacts/dist.zip".to_string()]);
        assert!(store.get_workflow_run("active-1").unwrap().is_some());
        assert!(store.get_workflow_run("term-newest").unwrap().is_some());
        assert!(store.get_workflow_run("term-aged").unwrap().is_none());
        assert!(store.list_job_runs_for_run("term-aged").unwrap().is_empty());
    }
}
