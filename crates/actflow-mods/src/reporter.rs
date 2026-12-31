use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Duration, Instant};

use actflow_proto::{
    StatusReportMsg, TakeoverConfig, WebhookAdapter, WebhookDeliveryRecord, WebhookEvent,
    WebhookNotifyMsg, WebhookTestResponse, component_id, topic,
};
use hmac::{Hmac, KeyInit, Mac};
use modorch::prelude::*;
use modorch::{
    ExecutionPolicy, FrameworkError, FrameworkResult, HandlerFactory, HandlerReply, IntervalSpec,
    SubscriptionSpec, TaskFactory, TickPolicy, TimerHandle,
};
use serde_json::{Value, json};
use sha2::Sha256;
use uuid::Uuid;

use crate::github::{self, GithubApiService};
use crate::http_client;
use crate::store::{self, StateStoreService};
use crate::webhook_store::{self, EffectiveWebhook};

const SHARDS: usize = 4;
const OUTBOX_POLL_INTERVAL: Duration = Duration::from_secs(2);
const OUTBOX_CLAIM_BATCH: usize = 8;

type HmacSha256 = Hmac<Sha256>;

pub struct ReporterFactory {
    config: Arc<TakeoverConfig>,
}

impl ReporterFactory {
    pub fn new(config: Arc<TakeoverConfig>) -> Self {
        Self { config }
    }
}

impl ModuleFactory for ReporterFactory {
    fn descriptor(&self) -> ComponentDescriptor {
        reporter_descriptor()
    }

    fn create(&self, _config: &modorch::ComponentConfig) -> FrameworkResult<Box<dyn Module>> {
        Ok(Box::new(ReporterModule {
            config: self.config.clone(),
            store: None,
            github: None,
            tasks: None,
            outbox_timer: None,
        }))
    }
}

fn reporter_descriptor() -> ComponentDescriptor {
    let mut desc = ComponentDescriptor::new(ComponentRef::module(component_id::REPORTER));
    desc.requires = vec![
        ComponentRef::initiator(component_id::STORE),
        ComponentRef::initiator(component_id::GITHUB),
    ];
    desc.execution = ExecutionPolicy::Partitioned {
        shards: NonZeroUsize::new(SHARDS).expect("nonzero"),
    };
    desc
}

pub struct ReporterModule {
    config: Arc<TakeoverConfig>,
    store: Option<ServiceHandle<StateStoreService>>,
    github: Option<ServiceHandle<GithubApiService>>,
    tasks: Option<TaskScheduler>,
    outbox_timer: Option<TimerHandle>,
}

#[async_trait]
impl Lifecycle for ReporterModule {
    async fn setup(&mut self, ctx: &SetupContext) -> FrameworkResult<()> {
        self.store = Some(ctx.services.get(
            &ComponentRef::initiator(component_id::STORE),
            store::SERVICE_NAME,
        )?);
        self.github = Some(ctx.services.get(
            &ComponentRef::initiator(component_id::GITHUB),
            github::SERVICE_NAME,
        )?);
        self.tasks = Some(ctx.tasks.clone());
        Ok(())
    }

    async fn begin_shutdown(&mut self, _ctx: &ShutdownContext) -> FrameworkResult<()> {
        if let Some(timer) = self.outbox_timer.take() {
            timer.cancel();
            let _ = timer.wait().await;
        }
        Ok(())
    }
}

#[async_trait]
impl Module for ReporterModule {
    fn descriptor(&self) -> ComponentDescriptor {
        reporter_descriptor()
    }

    fn handlers(&mut self) -> FrameworkResult<Option<HandlerRegistration>> {
        let config = self.config.clone();
        let store = self
            .store
            .clone()
            .ok_or_else(|| FrameworkError::ServiceUnavailable(store::SERVICE_NAME.to_string()))?;
        let github = self
            .github
            .clone()
            .ok_or_else(|| FrameworkError::ServiceUnavailable(github::SERVICE_NAME.to_string()))?;
        let tasks = self.tasks.clone().ok_or_else(|| {
            FrameworkError::InvalidConfig("missing reporter scheduler".to_string())
        })?;
        let target = ComponentRef::module(component_id::REPORTER);

        let factory: Box<dyn HandlerFactory> = Box::new(move |_shard: usize| {
            Ok(Box::new(ReporterShardHandler {
                config: config.clone(),
                store: store.clone(),
                github: github.clone(),
                tasks: tasks.clone(),
            }) as Box<dyn SerialHandler>)
        });

        Ok(Some(HandlerRegistration::Partitioned {
            shards: NonZeroUsize::new(SHARDS).expect("nonzero"),
            factory,
            subscriptions: vec![
                SubscriptionSpec::new(301, target.clone(), topic::STATUS_REPORT),
                SubscriptionSpec::new(302, target, topic::WEBHOOK_NOTIFY),
            ],
        }))
    }

    async fn activate_ingress(&mut self, ctx: &RuntimeContext) -> FrameworkResult<()> {
        let store = self
            .store
            .clone()
            .ok_or_else(|| FrameworkError::ServiceUnavailable(store::SERVICE_NAME.to_string()))?;
        if let Ok(lease) = store.acquire() {
            match lease.recover_inflight_webhook_deliveries() {
                Ok(n) if n > 0 => {
                    tracing::info!(recovered = n, "recovered inflight webhook deliveries");
                }
                Ok(_) => {}
                Err(e) => {
                    tracing::warn!(error = %e, "failed to recover inflight webhook deliveries");
                }
            }
        }

        let config = self.config.clone();
        let tasks = ctx.tasks.clone();
        let factory: TaskFactory = Arc::new(move |cancel| {
            let store = store.clone();
            let config = config.clone();
            let tasks = tasks.clone();
            Box::pin(async move {
                if cancel.is_cancelled() {
                    return Ok(());
                }
                let Ok(store_lease) = store.acquire() else {
                    return Ok(());
                };
                let now = chrono::Utc::now().timestamp_millis();
                let due = match store_lease.claim_due_webhook_deliveries(now, OUTBOX_CLAIM_BATCH) {
                    Ok(items) => items,
                    Err(e) => {
                        tracing::warn!(error = %e, "failed to claim due webhook deliveries");
                        return Ok(());
                    }
                };
                if due.is_empty() {
                    return Ok(());
                }
                drop(store_lease);

                let data_dir = config.resolved_data_dir();
                let effective =
                    match webhook_store::resolve_effective_webhooks(&data_dir, &config.webhooks) {
                        Ok(v) => v,
                        Err(e) => {
                            tracing::warn!(error = %e, "failed to resolve webhooks.store.json");
                            if let Ok(sl) = store.acquire() {
                                for d in due {
                                    let next_ms = chrono::Utc::now().timestamp_millis()
                                        + backoff_ms(d.attempts);
                                    let _ = sl.mark_webhook_delivery_retry_or_dead(
                                        &d.delivery_id,
                                        d.attempts >= d.max_attempts,
                                        None,
                                        &e,
                                        next_ms,
                                    );
                                }
                            }
                            return Ok(());
                        }
                    };

                for delivery in due {
                    if cancel.is_cancelled() {
                        break;
                    }
                    let wh_opt = effective
                        .iter()
                        .find(|w| w.id == delivery.webhook_id)
                        .cloned();
                    let store_for_task = store.clone();
                    let io_task = tasks.spawn_blocking_io(move |_c| {
                        deliver_single_outbox(&store_for_task, &delivery, wh_opt.as_ref());
                        Ok(())
                    });
                    if let Ok(handle) = io_task {
                        let _ = handle.wait().await;
                    }
                }
                Ok(())
            })
        });

        let timer = ctx.tasks.interval(
            IntervalSpec {
                period: OUTBOX_POLL_INTERVAL,
                policy: TickPolicy::SkipIfRunning,
            },
            factory,
        )?;
        self.outbox_timer = Some(timer);
        Ok(())
    }
}

struct ReporterShardHandler {
    config: Arc<TakeoverConfig>,
    store: ServiceHandle<StateStoreService>,
    github: ServiceHandle<GithubApiService>,
    tasks: TaskScheduler,
}

#[async_trait]
impl SerialHandler for ReporterShardHandler {
    async fn handle(
        &mut self,
        _ctx: &HandlerContext,
        message: MessageEnvelope,
    ) -> FrameworkResult<HandlerReply> {
        match message.topic.as_str() {
            topic::STATUS_REPORT => {
                let msg = message.payload::<StatusReportMsg>()?;
                let gh_lease = self.github.acquire()?;
                let state_str = msg.state.to_github_status_state().to_string();
                let context = format!(
                    "{} / {} / {}",
                    gh_lease.status_context_prefix(),
                    msg.workflow_name,
                    msg.job_display_name
                );
                let target_url = self.config.global.public_base_url.as_ref().map(|base| {
                    format!(
                        "{}/runs/{}#job-{}",
                        base.trim_end_matches('/'),
                        msg.run_id,
                        msg.job_run_id
                    )
                });
                let repo = msg.repo.clone();
                let sha = msg.status_target_sha.clone();
                let desc = msg.description.clone();

                let io_task = self.tasks.spawn_blocking_io(move |_cancel| {
                    if let Err(err) = gh_lease.post_commit_status(
                        &repo,
                        &sha,
                        &state_str,
                        &context,
                        &desc,
                        target_url.as_deref(),
                    ) {
                        tracing::warn!(repo = %repo, sha = %sha, error = %err, "GitHub Commit Status report failed after retries");
                    }
                    Ok(())
                });
                if let Ok(handle) = io_task {
                    let _ = handle.wait().await;
                }
            }
            topic::WEBHOOK_NOTIFY => {
                let msg = message.payload::<WebhookNotifyMsg>()?;
                self.enqueue_matching_webhooks(&msg);
            }
            other => return Err(FrameworkError::Unroutable(other.to_string())),
        }
        Ok(Arc::new(()))
    }
}

impl ReporterShardHandler {
    fn enqueue_matching_webhooks(&self, msg: &WebhookNotifyMsg) {
        let data_dir = self.config.resolved_data_dir();
        let hooks =
            match webhook_store::resolve_effective_webhooks(&data_dir, &self.config.webhooks) {
                Ok(v) => v,
                Err(e) => {
                    tracing::warn!(error = %e, "failed to load webhooks for notify event");
                    return;
                }
            };
        let Ok(store_lease) = self.store.acquire() else {
            tracing::warn!("store unavailable; cannot enqueue webhook delivery");
            return;
        };
        let share_url = self
            .config
            .global
            .public_base_url
            .as_deref()
            .map(|base| format!("{}/runs/{}", base.trim_end_matches('/'), msg.run_id));
        let now = chrono::Utc::now().timestamp_millis();

        for wh in hooks {
            if !wh.matches(&msg.repo, msg.event) {
                continue;
            }
            let idem_key = match &msg.job_run_id {
                Some(jid) => format!("actflow:{}:{jid}:{}", msg.run_id, msg.event.as_str()),
                None => format!("actflow:{}:{}", msg.run_id, msg.event.as_str()),
            };
            let (target_url, payload_opt) = build_webhook_request(
                &wh,
                msg,
                share_url.as_deref(),
                store_lease
                    .get_approval_todo_link(msg.job_run_id.as_deref().unwrap_or(""))
                    .ok()
                    .flatten(),
            );
            let Some((url, payload)) = target_url.zip(payload_opt) else {
                // Skip non-applicable events (e.g., taskflow_todo on run.failed or unlinked resolve)
                continue;
            };
            let payload_json = match serde_json::to_string(&payload) {
                Ok(s) => s,
                Err(e) => {
                    tracing::warn!(webhook_id = %wh.id, error = %e, "failed to serialize webhook payload");
                    continue;
                }
            };
            let rec = WebhookDeliveryRecord {
                delivery_id: Uuid::now_v7().to_string(),
                webhook_id: wh.id.clone(),
                adapter: wh.adapter.as_str().to_string(),
                event_type: msg.event.as_str().to_string(),
                repo: msg.repo.clone(),
                run_id: msg.run_id.clone(),
                job_run_id: msg.job_run_id.clone(),
                idempotency_key: idem_key,
                target_url: url,
                payload_json,
                status: "Pending".to_string(),
                attempts: 0,
                max_attempts: wh.max_attempts,
                next_retry_at_ms: now,
                last_http_status: None,
                last_error: None,
                created_at_ms: now,
                updated_at_ms: now,
            };
            if let Err(e) = store_lease.enqueue_webhook_delivery(&rec) {
                tracing::warn!(webhook_id = %wh.id, run_id = %msg.run_id, error = %e, "failed to enqueue webhook delivery");
            }
        }
    }
}

fn backoff_ms(attempts: u32) -> i64 {
    let exp = attempts.saturating_sub(1).min(8);
    let secs = (5u64.saturating_mul(1u64 << exp)).min(300);
    let jitter = (chrono::Utc::now().timestamp_subsec_millis() as u64 % 1000) * secs / 5000;
    ((secs * 1000) + jitter) as i64
}

fn is_non_retryable_status(code: u16) -> bool {
    matches!(code, 400 | 401 | 403 | 404 | 405 | 422)
}

fn truncate_utf8_bytes(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

fn compute_hmac_header(secret: &str, body: &[u8]) -> Option<String> {
    let mut mac = HmacSha256::new_from_slice(secret.as_bytes()).ok()?;
    mac.update(body);
    let digest = mac.finalize().into_bytes();
    Some(format!("sha256={}", hex::encode(digest)))
}

fn build_webhook_request(
    wh: &EffectiveWebhook,
    msg: &WebhookNotifyMsg,
    share_url: Option<&str>,
    existing_todo_link: Option<(String, String, String)>,
) -> (Option<String>, Option<Value>) {
    match wh.adapter {
        WebhookAdapter::Generic => {
            let payload = json!({
                "event": msg.event.as_str(),
                "timestamp": chrono::Utc::now().to_rfc3339(),
                "run": {
                    "run_id": msg.run_id,
                    "repo": msg.repo,
                    "workflow_name": msg.workflow_name,
                    "workflow_path": msg.workflow_path,
                    "ref_name": msg.ref_name,
                    "head_sha": msg.head_sha,
                    "duration_ms": msg.duration_ms,
                },
                "job": msg.job_run_id.as_ref().map(|jid| json!({
                    "job_run_id": jid,
                    "display_name": msg.job_display_name,
                    "environment_name": msg.environment_name,
                    "approved": msg.approval_approved,
                    "note": msg.approval_note,
                })),
                "external_ref": msg.external_ref,
                "share_url": share_url,
                "failure_excerpt": msg.failure_excerpt,
            });
            (Some(wh.url.clone()), Some(payload))
        }
        WebhookAdapter::TaskflowDraft => {
            let short_sha = &msg.head_sha[..msg.head_sha.len().min(8)];
            let status_label = match msg.event {
                WebhookEvent::RunFailed => "CI Failed",
                WebhookEvent::RunCancelled => "CI Cancelled",
                WebhookEvent::RunSucceeded => "CI Succeeded",
                WebhookEvent::JobWaitingApproval => "CI Approval",
                WebhookEvent::JobApprovalDecided => "CI Approval Decided",
            };
            let title = format!(
                "[{status_label}] {} — {} ({short_sha})",
                msg.repo, msg.workflow_name
            );
            let mut content = format!(
                "ActFlow 工作流事件 `{}`。\n\n- 仓库：`{}`\n- 工作流：`{}` (`{}`)\n- 分支/提交：`{}` (`{}`)",
                msg.event.as_str(),
                msg.repo,
                msg.workflow_name,
                msg.workflow_path,
                msg.ref_name,
                msg.head_sha,
            );
            if let Some(jname) = &msg.job_display_name {
                content.push_str(&format!("\n- Job：`{jname}`"));
            }
            if let Some(dur) = msg.duration_ms {
                content.push_str(&format!("\n- 耗时：`{:.1}s`", dur as f64 / 1000.0));
            }
            if let Some(url) = share_url {
                content.push_str(&format!("\n- 只读日志：{url}"));
            }
            if let Some(excerpt) = msg.failure_excerpt.as_deref().filter(|s| !s.is_empty()) {
                content.push_str(&format!("\n- 失败摘要：{excerpt}"));
            }
            if let Some(tail) = msg.tail_log.as_deref().filter(|s| !s.is_empty()) {
                let capped = truncate_utf8_bytes(tail, 4096);
                content.push_str(&format!("\n\n### 脱敏尾部日志\n```text\n{capped}\n```"));
            }

            let domain = wh
                .options
                .get("domain")
                .map(String::as_str)
                .filter(|s| !s.is_empty())
                .unwrap_or("Work");
            let kind = wh
                .options
                .get("kind")
                .map(String::as_str)
                .filter(|s| !s.is_empty())
                .unwrap_or(if msg.event == WebhookEvent::RunFailed {
                    "Issue"
                } else {
                    "Note"
                });
            let dispatch_immediately = wh
                .options
                .get("dispatch_immediately")
                .is_some_and(|v| v.eq_ignore_ascii_case("true"));
            let mut tags: Vec<String> = wh
                .options
                .get("tags")
                .map(|s| {
                    s.split(',')
                        .map(str::trim)
                        .filter(|t| !t.is_empty())
                        .map(ToString::to_string)
                        .collect()
                })
                .unwrap_or_else(|| vec!["ci".to_string(), "actflow".to_string()]);
            if !tags.iter().any(|t| t == &msg.repo) {
                tags.push(msg.repo.clone());
            }

            let mut payload = json!({
                "title": title,
                "content": content,
                "domain": domain,
                "kind": kind,
                "tags": tags,
                "workspace_hint": wh
                    .options
                    .get("workspace_hint")
                    .filter(|s| !s.trim().is_empty())
                    .cloned()
                    .unwrap_or_else(|| msg.repo.clone()),
                "dispatch_immediately": dispatch_immediately,
                "external_ref": format!("actflow:{}", msg.run_id),
            });
            if let Some(ws_id) = msg
                .external_ref
                .as_ref()
                .and_then(|e| e.workspace_id.as_deref())
                .filter(|s| !s.trim().is_empty())
            {
                payload["workspace_id"] = Value::String(ws_id.to_string());
            }
            (Some(wh.url.clone()), Some(payload))
        }
        WebhookAdapter::TaskflowTodo => {
            let base = wh.url.trim_end_matches('/');
            match msg.event {
                WebhookEvent::JobWaitingApproval => {
                    let ws_id = msg
                        .external_ref
                        .as_ref()
                        .and_then(|e| e.workspace_id.as_deref())
                        .or_else(|| wh.options.get("default_workspace_id").map(String::as_str))
                        .map(str::trim)
                        .filter(|s| !s.is_empty());
                    let Some(ws_id) = ws_id else {
                        // Still enqueue a sentinel target URL so dispatcher marks explicit DeadLetter instead of swallowing.
                        return (
                            Some(format!("{base}/api/v1/workspaces/<missing>/todos")),
                            Some(json!({ "_actflow_error": "missing target workspace_id" })),
                        );
                    };
                    let env_name = msg.environment_name.as_deref().unwrap_or("default");
                    let short_sha = &msg.head_sha[..msg.head_sha.len().min(8)];
                    let mut summary = format!(
                        "工作流 `{}` 的 Job `{}` 正在等待受保护环境 `{env_name}` 人工审批。\n- 分支/提交：`{}` (`{short_sha}`)",
                        msg.workflow_path,
                        msg.job_display_name.as_deref().unwrap_or("-"),
                        msg.ref_name,
                    );
                    if let Some(url) = share_url {
                        summary.push_str(&format!("\n- 只读详情：{url}"));
                    }
                    let mut payload = json!({
                        "kind": "PlanConfirm",
                        "title": format!("[CI 审批] {} — {env_name} 部署待放行", msg.repo),
                        "summary": summary,
                        "options": [
                            "前往 ActFlow 批准 (approve)",
                            "前往 ActFlow 拒绝 (reject)"
                        ],
                        "priority": wh.options.get("priority").map(String::as_str).unwrap_or("P1"),
                        "dedup_key": format!("actflow:approval:{}", msg.job_run_id.as_deref().unwrap_or(&msg.run_id)),
                    });
                    if let Some(ext) = &msg.external_ref {
                        if let Some(tid) = &ext.task_id {
                            payload["task_id"] = Value::String(tid.clone());
                        }
                        if let Some(iid) = &ext.item_id {
                            payload["item_id"] = Value::String(iid.clone());
                        }
                    }
                    (
                        Some(format!("{base}/api/v1/workspaces/{ws_id}/todos")),
                        Some(payload),
                    )
                }
                WebhookEvent::JobApprovalDecided => {
                    let auto_resolve = wh
                        .options
                        .get("auto_resolve_on_decision")
                        .is_none_or(|v| !v.eq_ignore_ascii_case("false"));
                    if !auto_resolve {
                        return (None, None);
                    }
                    let Some((_link_wh, ws_id, todo_id)) = existing_todo_link else {
                        return (None, None);
                    };
                    let verdict = if msg.approval_approved.unwrap_or(false) {
                        "Approved"
                    } else {
                        "Rejected"
                    };
                    let note = match msg
                        .approval_note
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    {
                        Some(n) => format!("ActFlow approval decided: {verdict} ({n})"),
                        None => format!("ActFlow approval decided: {verdict}"),
                    };
                    (
                        Some(format!(
                            "{base}/api/v1/workspaces/{ws_id}/todos/{todo_id}/resolve"
                        )),
                        Some(json!({ "note": note })),
                    )
                }
                _ => (None, None),
            }
        }
    }
}

fn deliver_single_outbox(
    store: &ServiceHandle<StateStoreService>,
    delivery: &WebhookDeliveryRecord,
    wh_opt: Option<&EffectiveWebhook>,
) {
    let Some(wh) = wh_opt else {
        if let Ok(sl) = store.acquire() {
            let _ = sl.mark_webhook_delivery_retry_or_dead(
                &delivery.delivery_id,
                true,
                None,
                &format!("webhook '{}' no longer configured", delivery.webhook_id),
                0,
            );
        }
        return;
    };
    if delivery.payload_json.contains("\"_actflow_error\"") {
        if let Ok(sl) = store.acquire() {
            let _ = sl.mark_webhook_delivery_retry_or_dead(
                &delivery.delivery_id,
                true,
                None,
                "missing target workspace_id for taskflow_todo",
                0,
            );
        }
        return;
    }

    let timeout = Duration::from_secs(wh.timeout_secs.clamp(1, 120));
    let agent = http_client::build_agent(&delivery.target_url, timeout);
    let raw_body = delivery.payload_json.as_bytes();
    let mut req = agent
        .post(&delivery.target_url)
        .header("Content-Type", "application/json")
        .header("X-ActFlow-Event", &delivery.event_type)
        .header("X-ActFlow-Delivery", &delivery.delivery_id)
        .header("Idempotency-Key", &delivery.idempotency_key);
    if let Some(tok) = &wh.bearer_token {
        req = req.header("Authorization", &format!("Bearer {}", tok.as_str()));
    }
    if let Some(hmac_sec) = &wh.hmac_secret
        && let Some(sig) = compute_hmac_header(hmac_sec.as_str(), raw_body)
    {
        req = req.header("X-ActFlow-Signature-256", &sig);
    }

    match req.send(raw_body) {
        Ok(mut resp) => {
            let status = resp.status().as_u16();
            let resp_text = resp.body_mut().read_to_string().unwrap_or_default();
            if (200..300).contains(&status) {
                if let Ok(sl) = store.acquire() {
                    let _ = sl.mark_webhook_delivery_succeeded(&delivery.delivery_id, status);
                    if delivery.adapter == "taskflow_todo"
                        && delivery.event_type == WebhookEvent::JobWaitingApproval.as_str()
                        && let Some(jid) = delivery.job_run_id.as_deref()
                        && let Some(ws_id) = delivery
                            .target_url
                            .split("/api/v1/workspaces/")
                            .nth(1)
                            .and_then(|s| s.split('/').next())
                        && let Ok(val) = serde_json::from_str::<Value>(&resp_text)
                        && let Some(todo_id) = val
                            .get("todo_id")
                            .or_else(|| val.get("id"))
                            .or_else(|| val.get("todo").and_then(|t| t.get("todo_id")))
                            .and_then(|v| v.as_str())
                    {
                        let _ = sl.upsert_approval_todo_link(jid, &wh.id, ws_id, todo_id);
                    }
                }
            } else {
                let snippet = truncate_utf8_bytes(resp_text.trim(), 300).to_string();
                let dead =
                    is_non_retryable_status(status) || delivery.attempts >= delivery.max_attempts;
                let next_ms = chrono::Utc::now().timestamp_millis() + backoff_ms(delivery.attempts);
                tracing::warn!(
                    webhook_id = %delivery.webhook_id,
                    delivery_id = %delivery.delivery_id,
                    status,
                    dead_letter = dead,
                    "outbound webhook delivery returned non-2xx"
                );
                if let Ok(sl) = store.acquire() {
                    let msg = if snippet.is_empty() {
                        format!("HTTP {status}")
                    } else {
                        format!("HTTP {status}: {snippet}")
                    };
                    let _ = sl.mark_webhook_delivery_retry_or_dead(
                        &delivery.delivery_id,
                        dead,
                        Some(status),
                        &msg,
                        next_ms,
                    );
                }
            }
        }
        Err(err) => {
            let dead = delivery.attempts >= delivery.max_attempts;
            let next_ms = chrono::Utc::now().timestamp_millis() + backoff_ms(delivery.attempts);
            let msg = format!("network error: {err}");
            tracing::warn!(
                webhook_id = %delivery.webhook_id,
                delivery_id = %delivery.delivery_id,
                dead_letter = dead,
                error = %msg,
                "outbound webhook delivery failed"
            );
            if let Ok(sl) = store.acquire() {
                let _ = sl.mark_webhook_delivery_retry_or_dead(
                    &delivery.delivery_id,
                    dead,
                    None,
                    &msg,
                    next_ms,
                );
            }
        }
    }
}

/// Send an immediate diagnostic test ping for `POST /api/v1/admin/webhooks/{id}/test`.
pub(crate) fn send_test_webhook(
    wh: &EffectiveWebhook,
    public_base_url: Option<&str>,
) -> WebhookTestResponse {
    let started = Instant::now();
    let test_id = Uuid::now_v7().to_string();
    let payload = match wh.adapter {
        WebhookAdapter::TaskflowDraft => json!({
            "title": "[ActFlow Test] Webhook connectivity check",
            "content": format!(
                "这是一条来自 ActFlow 的 Webhook 连通性测试消息（id=`{}`）。\n- 控制台：{}",
                wh.id,
                public_base_url.unwrap_or("(未配置)")
            ),
            "domain": wh.options.get("domain").map(String::as_str).unwrap_or("Work"),
            "kind": "Note",
            "tags": ["actflow", "test"],
            "dispatch_immediately": false,
            "external_ref": format!("actflow:test:{test_id}"),
        }),
        WebhookAdapter::TaskflowTodo => json!({
            "kind": "InfoSupplement",
            "title": "[ActFlow Test] Webhook connectivity check",
            "summary": format!("来自 ActFlow 的测试消息（id=`{}`）。", wh.id),
            "options": [],
            "priority": "P2",
            "dedup_key": format!("actflow:test:{test_id}"),
        }),
        WebhookAdapter::Generic => json!({
            "event": "webhook.test",
            "test": true,
            "webhook_id": wh.id,
            "delivery_id": test_id,
            "timestamp": chrono::Utc::now().to_rfc3339(),
            "public_base_url": public_base_url,
        }),
    };
    let target_url = if wh.adapter == WebhookAdapter::TaskflowTodo {
        let ws = wh
            .options
            .get("default_workspace_id")
            .map(String::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        match ws {
            Some(ws_id) => format!(
                "{}/api/v1/workspaces/{ws_id}/todos",
                wh.url.trim_end_matches('/')
            ),
            None => {
                return WebhookTestResponse {
                    ok: false,
                    status_code: None,
                    elapsed_ms: started.elapsed().as_millis() as u64,
                    message: "taskflow_todo 测试需要配置 options.default_workspace_id".to_string(),
                };
            }
        }
    } else {
        wh.url.clone()
    };

    let body = serde_json::to_vec(&payload).unwrap_or_default();
    let agent = http_client::build_agent(
        &target_url,
        Duration::from_secs(wh.timeout_secs.clamp(1, 30)),
    );
    let mut req = agent
        .post(&target_url)
        .header("Content-Type", "application/json")
        .header("X-ActFlow-Event", "webhook.test")
        .header("X-ActFlow-Delivery", &test_id)
        .header("Idempotency-Key", &format!("actflow:test:{test_id}"));
    if let Some(tok) = &wh.bearer_token {
        req = req.header("Authorization", &format!("Bearer {}", tok.as_str()));
    }
    if let Some(hmac_sec) = &wh.hmac_secret
        && let Some(sig) = compute_hmac_header(hmac_sec.as_str(), &body)
    {
        req = req.header("X-ActFlow-Signature-256", &sig);
    }

    match req.send(&body[..]) {
        Ok(mut resp) => {
            let status = resp.status().as_u16();
            let text = resp.body_mut().read_to_string().unwrap_or_default();
            let ok = (200..300).contains(&status);
            let msg = if ok {
                format!("HTTP {status} 测试投递成功")
            } else {
                let snip = truncate_utf8_bytes(text.trim(), 200);
                if snip.is_empty() {
                    format!("HTTP {status}")
                } else {
                    format!("HTTP {status}: {snip}")
                }
            };
            WebhookTestResponse {
                ok,
                status_code: Some(status),
                elapsed_ms: started.elapsed().as_millis() as u64,
                message: msg,
            }
        }
        Err(err) => WebhookTestResponse {
            ok: false,
            status_code: None,
            elapsed_ms: started.elapsed().as_millis() as u64,
            message: format!("网络请求失败: {err}"),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use actflow_proto::ExternalRunRef;
    use std::collections::BTreeMap;

    #[test]
    fn hmac_signature_and_taskflow_draft_payload_match_contract() {
        let sig = compute_hmac_header("top-secret", br#"{"ok":true}"#).unwrap();
        assert!(sig.starts_with("sha256="));
        assert_eq!(sig.len(), 7 + 64);

        let wh = EffectiveWebhook {
            id: "tf-draft".to_string(),
            enabled: true,
            adapter: WebhookAdapter::TaskflowDraft,
            url: "http://127.0.0.1:8080/api/v1/ingest/drafts".to_string(),
            repos: vec![],
            events: vec![WebhookEvent::RunFailed],
            bearer_token: None,
            hmac_secret: None,
            timeout_secs: 10,
            max_attempts: 5,
            options: BTreeMap::new(),
        };
        let msg = WebhookNotifyMsg {
            event: WebhookEvent::RunFailed,
            repo: "muidea/magicDataHub".to_string(),
            run_id: "run-1".to_string(),
            job_run_id: Some("job-1".to_string()),
            job_display_name: Some("package-and-verify".to_string()),
            workflow_name: "Release".to_string(),
            workflow_path: ".github/workflows/release.yml".to_string(),
            ref_name: "refs/heads/master".to_string(),
            head_sha: "abcdef1234567890".to_string(),
            duration_ms: Some(12500),
            environment_name: None,
            approval_approved: None,
            approval_note: None,
            failure_excerpt: Some("exit code 1".to_string()),
            tail_log: Some("line1\nline2".to_string()),
            external_ref: Some(ExternalRunRef {
                source: "taskflow".to_string(),
                workspace_id: Some("WS-123".to_string()),
                task_id: Some("TSK-1".to_string()),
                item_id: None,
                extra: BTreeMap::new(),
            }),
        };
        let (url, payload) =
            build_webhook_request(&wh, &msg, Some("http://af:9420/runs/run-1"), None);
        assert_eq!(
            url.as_deref(),
            Some("http://127.0.0.1:8080/api/v1/ingest/drafts")
        );
        let p = payload.unwrap();
        assert_eq!(p["kind"], "Issue");
        assert_eq!(p["domain"], "Work");
        assert_eq!(p["dispatch_immediately"], false);
        assert_eq!(p["workspace_id"], "WS-123");
        assert_eq!(p["external_ref"], "actflow:run-1");
        assert!(
            p["content"]
                .as_str()
                .unwrap()
                .contains("http://af:9420/runs/run-1")
        );
        assert!(is_non_retryable_status(401));
        assert!(!is_non_retryable_status(429));
        assert!(!is_non_retryable_status(503));
    }
}
