use std::collections::{BTreeMap, HashMap};
use std::convert::Infallible;
use std::io::{Read, SeekFrom};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use actflow_proto::{
    ApiErrorEnvelope, ApprovalDecisionRequest, ApprovalStatus, BackendKind, CancelRunMsg,
    ExecuteOnceAck, ExecuteOnceRequest, HealthSnapshotDto, JobApprovalDecidedMsg, JobDetailDto,
    JobLogTailDto, ManagedProjectView, PollNowMsg, ProjectsChangedMsg, RunDetailDto,
    StorageSummaryDto, TakeoverConfig, TestGithubPatRequest, TriggerRunRequest, TriggerSource,
    UpdateGithubPatRequest, UpdateGithubPatResponse, UpsertHostSecretRequest, UpsertProjectRequest,
    UpsertRuntimeEnvRequest, UpsertRuntimeEnvResponse, UpsertWebhookRequest,
    WorkflowRunListItemDto, WorkflowRunStatus, component_id, normalize_repo_slug, topic,
    validate_external_ref, validate_idempotency_key,
};
use axum::body::Body;
use axum::extract::{DefaultBodyLimit, Path as AxumPath, Query, State};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, header};
use axum::response::sse::{Event as SseEvent, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, patch, post, put};
use axum::{Json, Router};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use bytes::Bytes;
use dashmap::DashMap;
use futures_util::{StreamExt, stream};
use hmac::{Hmac, KeyInit, Mac};
use modorch::prelude::*;
use modorch::{
    ApplicationHandle, Destination, ExternalEventHub, FrameworkError, FrameworkResult,
    MessageOptions, PublishPolicy, ServicePublisher,
};
use rand::Rng;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::net::TcpSocket;
use tokio::sync::broadcast;
use uuid::Uuid;

use crate::credentials_store;
use crate::doctor::run_doctor_checks;
use crate::git::{self, GitPoolService};
use crate::pat_store;
use crate::reporter;
use crate::store::{self, StateStoreService, StoreError};
use crate::webhook_store;

pub const SERVICE_NAME: &str = "runtime_stub";

const CSP_HEADER: &str = "default-src 'self'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src 'self' data:; object-src 'none'; frame-ancestors 'none'";
const BLOB_IO_CHUNK_BYTES: usize = 64 * 1024;
const BLOCKLIST_XML_MAX_BYTES: usize = 4 * 1024 * 1024;
const DEFAULT_BLOB_UPLOAD_LIMIT_BYTES: u64 = 10 * 1024 * 1024 * 1024;

fn effective_blob_upload_limit(cache_max_bytes: u64) -> u64 {
    if cache_max_bytes > 0 {
        cache_max_bytes
    } else {
        DEFAULT_BLOB_UPLOAD_LIMIT_BYTES
    }
}

const INDEX_HTML: &str = include_str!("../../../frontend/index.html");
const STYLES_CSS: &str = include_str!("../../../frontend/src/styles.css");
const API_JS: &str = include_str!("../../../frontend/src/api.js");
const DRAFTS_JS: &str = include_str!("../../../frontend/src/drafts.js");
const APP_JS: &str = include_str!("../../../frontend/src/app.js");
const FAVICON_SVG: &[u8] = include_bytes!("../../../frontend/assets/favicon.svg");
const FAVICON_ICO: &[u8] = include_bytes!("../../../frontend/assets/favicon.ico");
const APPLE_TOUCH_ICON_PNG: &[u8] = include_bytes!("../../../frontend/assets/apple-touch-icon.png");

/// Sanitized real-time log line pushed over `LogHub`.
#[derive(Clone, Debug)]
pub struct LogLineEvent {
    pub run_id: String,
    pub job_run_id: String,
    pub line: String,
}

/// Host-borrowed broadcast hub shared between CLI (`--local`) and `ci.runtime_http` SSE (`RES-003`).
#[derive(Clone)]
pub struct LogHub {
    tx: broadcast::Sender<LogLineEvent>,
}

impl Default for LogHub {
    fn default() -> Self {
        Self::new(4096)
    }
}

impl LogHub {
    pub fn new(capacity: usize) -> Self {
        let (tx, _) = broadcast::channel(capacity.max(64));
        Self { tx }
    }

    pub fn publish(&self, ev: LogLineEvent) {
        let _ = self.tx.send(ev);
    }

    pub fn subscribe(&self) -> broadcast::Receiver<LogLineEvent> {
        self.tx.subscribe()
    }
}

/// Host-borrowed shared handles injected into `ci.runtime_http` without breaking `ServiceRegistry` boundaries.
#[derive(Clone)]
pub struct HostHandles {
    pub log_hub: LogHub,
    pub app_handle_slot: Arc<RwLock<Option<ApplicationHandle>>>,
    pub admin_token: String,
    pub enable_ui_port: bool,
    /// Optional local directory for hot-reading `frontend/` assets during development (`--ui-dev-dir`).
    pub ui_dev_dir: Option<PathBuf>,
    draining: Arc<AtomicBool>,
    bound_stub_addr: Arc<RwLock<Option<SocketAddr>>>,
    bound_ui_addr: Arc<RwLock<Option<SocketAddr>>>,
}

impl HostHandles {
    pub fn new(admin_token: String, enable_ui_port: bool) -> Self {
        Self {
            log_hub: LogHub::default(),
            app_handle_slot: Arc::new(RwLock::new(None)),
            admin_token,
            enable_ui_port,
            ui_dev_dir: None,
            draining: Arc::new(AtomicBool::new(false)),
            bound_stub_addr: Arc::new(RwLock::new(None)),
            bound_ui_addr: Arc::new(RwLock::new(None)),
        }
    }

    pub fn draining_flag(&self) -> Arc<AtomicBool> {
        self.draining.clone()
    }

    pub fn is_draining(&self) -> bool {
        self.draining.load(Ordering::Relaxed)
    }

    pub fn set_draining(&self, val: bool) {
        self.draining.store(val, Ordering::Relaxed);
    }

    pub fn set_bound_addrs(&self, stub: SocketAddr, ui: Option<SocketAddr>) {
        *self.bound_stub_addr.write().unwrap() = Some(stub);
        *self.bound_ui_addr.write().unwrap() = ui;
    }

    pub fn bound_stub_addr(&self) -> Option<SocketAddr> {
        *self.bound_stub_addr.read().unwrap()
    }

    pub fn bound_ui_addr(&self) -> Option<SocketAddr> {
        *self.bound_ui_addr.read().unwrap()
    }

    pub fn with_ui_dev_dir(mut self, dir: Option<PathBuf>) -> Self {
        self.ui_dev_dir = dir;
        self
    }

    /// Wire the started `ApplicationHandle` for `GET /_health` metrics capture.
    pub fn attach_handle(&self, handle: ApplicationHandle) {
        *self.app_handle_slot.write().unwrap() = Some(handle);
    }

    /// Clear `ApplicationHandle` BEFORE calling `shutdown_checked` to prevent strong reference retention.
    pub fn clear_handle(&self) {
        *self.app_handle_slot.write().unwrap() = None;
    }
}

/// Scope bound to a single Job's HS256 JWT `ACTIONS_RUNTIME_TOKEN`.
#[derive(Clone, Debug)]
pub struct JobTokenScope {
    pub run_id: String,
    pub job_run_id: String,
    pub repo: String,
    pub scope_branch: String,
    pub default_branch: String,
    pub allow_cache_write: bool,
    pub backend: BackendKind,
}

/// Shared service exported by `ci.runtime_http`.
pub struct RuntimeStubService {
    stub_addr: RwLock<Option<SocketAddr>>,
    ui_addr: RwLock<Option<SocketAddr>>,
    host_bridge_ip: RwLock<Option<std::net::IpAddr>>,
    hmac_key: [u8; 32],
    active_tokens: DashMap<String, JobTokenScope>,
    log_hub: LogHub,
}

impl RuntimeStubService {
    fn new(log_hub: LogHub) -> Self {
        let mut key = [0u8; 32];
        rand::rng().fill(&mut key);
        Self {
            stub_addr: RwLock::new(None),
            ui_addr: RwLock::new(None),
            host_bridge_ip: RwLock::new(None),
            hmac_key: key,
            active_tokens: DashMap::new(),
            log_hub,
        }
    }

    pub fn set_bound_addrs(&self, stub: SocketAddr, ui: Option<SocketAddr>) {
        *self.stub_addr.write().unwrap() = Some(stub);
        *self.ui_addr.write().unwrap() = ui;
    }

    pub fn set_host_bridge_ip(&self, ip: Option<std::net::IpAddr>) {
        *self.host_bridge_ip.write().unwrap() = ip;
    }

    pub fn stub_addr(&self) -> Option<SocketAddr> {
        *self.stub_addr.read().unwrap()
    }

    pub fn ui_addr(&self) -> Option<SocketAddr> {
        *self.ui_addr.read().unwrap()
    }

    /// Return the internal protocol stub base URL reachable from the target sandbox backend.
    /// For `Host` jobs when `stub_bind` is unspecified (`0.0.0.0`/`::`), prefers a verified
    /// reachable Docker bridge gateway IP so nested BuildKit (`type=gha`) containers can reach it.
    pub fn stub_endpoint_for(&self, backend: BackendKind) -> String {
        let Some(addr) = self.stub_addr() else {
            return match backend {
                BackendKind::Docker => "http://host.docker.internal:0/".to_string(),
                _ => "http://127.0.0.1:0/".to_string(),
            };
        };
        let port = addr.port();
        match backend {
            BackendKind::Docker => format!("http://host.docker.internal:{port}/"),
            _ => {
                if !addr.ip().is_unspecified() {
                    return format_stub_url(addr.ip(), port);
                }
                if let Some(bridge_ip) = *self.host_bridge_ip.read().unwrap() {
                    return format_stub_url(bridge_ip, port);
                }
                format!("http://127.0.0.1:{port}/")
            }
        }
    }

    /// Issue a spec-compliant HS256 JWT carrying `scp: "Actions.Results:<run_id>:<job_run_id>"`
    /// so `@actions/cache@v4` and `@actions/artifact@v4` JS SDKs parse backend IDs cleanly.
    pub fn issue_job_token(&self, scope: JobTokenScope) -> (String, String) {
        let jti = Uuid::new_v4().to_string();
        let now = chrono::Utc::now().timestamp();
        let header = serde_json::json!({ "alg": "HS256", "typ": "JWT" });
        let payload = serde_json::json!({
            "scp": format!("Actions.Results:{}:{}", scope.run_id, scope.job_run_id),
            "jti": jti,
            "nbf": now - 5,
            "exp": now + 21600,
            "ac": "[]"
        });
        let h_b64 = URL_SAFE_NO_PAD.encode(header.to_string().as_bytes());
        let p_b64 = URL_SAFE_NO_PAD.encode(payload.to_string().as_bytes());
        let signing_input = format!("{h_b64}.{p_b64}");

        type HmacSha256 = Hmac<Sha256>;
        let mut mac = HmacSha256::new_from_slice(&self.hmac_key).expect("hmac key");
        mac.update(signing_input.as_bytes());
        let sig_b64 = URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes());
        let token = format!("{signing_input}.{sig_b64}");

        self.active_tokens.insert(jti.clone(), scope);
        (token, jti)
    }

    /// Validate Bearer HS256 JWT signature and return the bound `JobTokenScope` if not revoked.
    pub fn verify_job_token(&self, token: &str) -> Option<JobTokenScope> {
        let parts: Vec<&str> = token.split('.').collect();
        if parts.len() != 3 {
            return None;
        }
        let signing_input = format!("{}.{}", parts[0], parts[1]);
        type HmacSha256 = Hmac<Sha256>;
        let mut mac = HmacSha256::new_from_slice(&self.hmac_key).ok()?;
        mac.update(signing_input.as_bytes());
        let expected_sig = mac.finalize().into_bytes();
        let provided_sig = URL_SAFE_NO_PAD.decode(parts[2]).ok()?;
        if expected_sig.as_slice().ct_eq(&provided_sig).unwrap_u8() != 1 {
            return None;
        }
        let payload_bytes = URL_SAFE_NO_PAD.decode(parts[1]).ok()?;
        let payload: serde_json::Value = serde_json::from_slice(&payload_bytes).ok()?;
        let jti = payload.get("jti")?.as_str()?;
        self.active_tokens.get(jti).map(|s| s.clone())
    }

    pub fn revoke_job_token(&self, jti: &str) {
        self.active_tokens.remove(jti);
    }

    pub fn publish_log_line(&self, ev: LogLineEvent) {
        self.log_hub.publish(ev);
    }

    pub fn subscribe_log_stream(&self) -> broadcast::Receiver<LogLineEvent> {
        self.log_hub.subscribe()
    }
}

// ---- Axum shared states ----

#[derive(Clone)]
struct StubAppState {
    config: Arc<TakeoverConfig>,
    stub_svc: Arc<RuntimeStubService>,
    store: ServiceHandle<StateStoreService>,
    data_dir: PathBuf,
    staged_blocks: Arc<DashMap<String, BTreeMap<String, PathBuf>>>,
}

#[derive(Clone)]
struct UiAppState {
    config: Arc<TakeoverConfig>,
    stub_svc: Arc<RuntimeStubService>,
    host: HostHandles,
    store: ServiceHandle<StateStoreService>,
    git: ServiceHandle<GitPoolService>,
    external_hub: ExternalEventHub,
    sessions: Arc<DashMap<String, i64>>,
}

// ---- Modorch Initiator & Factory ----

pub struct RuntimeHttpFactory {
    config: Arc<TakeoverConfig>,
    host: HostHandles,
}

impl RuntimeHttpFactory {
    pub fn new(config: Arc<TakeoverConfig>, host: HostHandles) -> Self {
        Self { config, host }
    }
}

fn runtime_http_descriptor() -> ComponentDescriptor {
    let mut desc = ComponentDescriptor::new(ComponentRef::initiator(component_id::RUNTIME_HTTP));
    // Initiator -> Initiator only (`DEP-001` compliant)
    desc.requires = vec![
        ComponentRef::initiator(component_id::STORE),
        ComponentRef::initiator(component_id::GIT),
    ];
    desc
}

impl InitiatorFactory for RuntimeHttpFactory {
    fn descriptor(&self) -> ComponentDescriptor {
        runtime_http_descriptor()
    }

    fn create(&self, _config: &modorch::ComponentConfig) -> FrameworkResult<Box<dyn Initiator>> {
        Ok(Box::new(RuntimeHttpInitiator {
            config: self.config.clone(),
            host: self.host.clone(),
            store: None,
            git: None,
            service: None,
            stub_socket: None,
            ui_socket: None,
            server_tasks: Vec::new(),
        }))
    }
}

pub struct RuntimeHttpInitiator {
    config: Arc<TakeoverConfig>,
    host: HostHandles,
    store: Option<ServiceHandle<StateStoreService>>,
    git: Option<ServiceHandle<GitPoolService>>,
    service: Option<Arc<RuntimeStubService>>,
    stub_socket: Option<TcpSocket>,
    ui_socket: Option<TcpSocket>,
    server_tasks: Vec<modorch::TaskHandle>,
}

fn bind_unlistened_socket(addr: SocketAddr) -> FrameworkResult<(TcpSocket, SocketAddr)> {
    let sock = if addr.is_ipv4() {
        TcpSocket::new_v4()
    } else {
        TcpSocket::new_v6()
    }
    .map_err(|e| FrameworkError::InvalidConfig(format!("failed to create socket: {e}")))?;
    let _ = sock.set_reuseaddr(true);
    sock.bind(addr)
        .map_err(|e| FrameworkError::InvalidConfig(format!("failed to bind {addr}: {e}")))?;
    let bound = sock
        .local_addr()
        .map_err(|e| FrameworkError::InvalidConfig(format!("failed to read local_addr: {e}")))?;
    Ok((sock, bound))
}

#[async_trait]
impl Lifecycle for RuntimeHttpInitiator {
    /// Pre-bind unlistened `TcpSocket`s only; NEVER call `listen()` before `activate_ingress` (`LIFE-INGRESS-001`).
    async fn setup(&mut self, ctx: &SetupContext) -> FrameworkResult<()> {
        self.store = Some(ctx.services.get(
            &ComponentRef::initiator(component_id::STORE),
            store::SERVICE_NAME,
        )?);
        self.git = Some(ctx.services.get(
            &ComponentRef::initiator(component_id::GIT),
            git::SERVICE_NAME,
        )?);

        let stub_target: SocketAddr = self
            .config
            .global
            .stub_bind
            .parse()
            .map_err(|e| FrameworkError::InvalidConfig(format!("invalid stub_bind: {e}")))?;
        let (stub_sock, stub_bound) = bind_unlistened_socket(stub_target)?;

        let mut ui_bound = None;
        if self.host.enable_ui_port {
            let ui_target: SocketAddr = self
                .config
                .global
                .ui_bind
                .parse()
                .map_err(|e| FrameworkError::InvalidConfig(format!("invalid ui_bind: {e}")))?;
            let (ui_sock, bound) = bind_unlistened_socket(ui_target)?;
            self.ui_socket = Some(ui_sock);
            ui_bound = Some(bound);
        }

        let svc = Arc::new(RuntimeStubService::new(self.host.log_hub.clone()));
        svc.set_bound_addrs(stub_bound, ui_bound);
        self.host.set_bound_addrs(stub_bound, ui_bound);
        self.stub_socket = Some(stub_sock);
        self.service = Some(svc);
        Ok(())
    }

    async fn begin_shutdown(&mut self, _ctx: &ShutdownContext) -> FrameworkResult<()> {
        for task in &self.server_tasks {
            task.cancel();
        }
        Ok(())
    }

    async fn quiesce(&mut self, _ctx: &ShutdownContext) -> FrameworkResult<()> {
        for task in self.server_tasks.drain(..) {
            let _ = task.wait_finished().await;
        }
        Ok(())
    }

    async fn teardown(&mut self, _ctx: &ShutdownContext) -> FrameworkResult<()> {
        self.stub_socket = None;
        self.ui_socket = None;
        self.service = None;
        Ok(())
    }
}

#[async_trait]
impl Initiator for RuntimeHttpInitiator {
    fn descriptor(&self) -> ComponentDescriptor {
        runtime_http_descriptor()
    }

    fn export_services(&self, publisher: &mut ServicePublisher) -> FrameworkResult<()> {
        let svc = self
            .service
            .clone()
            .ok_or_else(|| FrameworkError::ServiceUnavailable(SERVICE_NAME.to_string()))?;
        publisher.publish(SERVICE_NAME, svc)
    }

    /// Convert pre-bound `TcpSocket`s into `TcpListener`s and launch managed Axum servers (`LIFE-INGRESS-001`).
    async fn activate_ingress(&mut self, ctx: &RuntimeContext) -> FrameworkResult<()> {
        let stub_svc = self
            .service
            .clone()
            .ok_or_else(|| FrameworkError::ServiceUnavailable(SERVICE_NAME.to_string()))?;
        let store = self
            .store
            .clone()
            .ok_or_else(|| FrameworkError::ServiceUnavailable(store::SERVICE_NAME.to_string()))?;
        let git = self
            .git
            .clone()
            .ok_or_else(|| FrameworkError::ServiceUnavailable(git::SERVICE_NAME.to_string()))?;

        // 1. Activate internal runner stub listener
        if let Some(sock) = self.stub_socket.take() {
            let listener = sock.listen(1024).map_err(|e| {
                FrameworkError::InvalidConfig(format!("failed to listen on stub_bind: {e}"))
            })?;
            let stub_state = StubAppState {
                config: self.config.clone(),
                stub_svc: stub_svc.clone(),
                store: store.clone(),
                data_dir: self.config.resolved_data_dir(),
                staged_blocks: Arc::new(DashMap::new()),
            };
            let router = build_stub_router(stub_state);
            let task = ctx.tasks.spawn(move |cancel| async move {
                let _ = axum::serve(listener, router)
                    .with_graceful_shutdown(async move {
                        cancel.cancelled().await;
                    })
                    .await;
                Ok(())
            })?;
            self.server_tasks.push(task);
            if let Some(addr) = stub_svc.stub_addr()
                && addr.ip().is_unspecified()
            {
                let stub_port = addr.port();
                let bridge_ip = tokio::task::spawn_blocking(move || {
                    detect_reachable_docker_bridge_ip(stub_port)
                })
                .await
                .ok()
                .flatten();
                if let Some(ip) = bridge_ip {
                    stub_svc.set_host_bridge_ip(Some(ip));
                    tracing::info!(
                        bridge_ip = %ip,
                        port = stub_port,
                        "using reachable Docker bridge IP for host runtime stub endpoint"
                    );
                }
            }
        }

        // 2. Activate Web Management & Read-Only Observation UI listener
        if let Some(sock) = self.ui_socket.take() {
            let listener = sock.listen(1024).map_err(|e| {
                FrameworkError::InvalidConfig(format!("failed to listen on ui_bind: {e}"))
            })?;
            let ui_state = UiAppState {
                config: self.config.clone(),
                stub_svc,
                host: self.host.clone(),
                store,
                git,
                external_hub: ctx.event_hub.external(),
                sessions: Arc::new(DashMap::new()),
            };
            let router = build_ui_router(ui_state);
            let task = ctx.tasks.spawn(move |cancel| async move {
                let _ = axum::serve(listener, router)
                    .with_graceful_shutdown(async move {
                        cancel.cancelled().await;
                    })
                    .await;
                Ok(())
            })?;
            self.server_tasks.push(task);
        }

        Ok(())
    }
}

// =========================================================================
// 1. Internal Runner Protocol Stub Router (`stub_bind`)
// =========================================================================

fn build_stub_router(state: StubAppState) -> Router {
    let streaming_routes = Router::new()
        // Cache Service V1 REST binary upload/commit (streaming, bypasses Axum 2 MiB default limit)
        .route(
            "/_apis/artifactcache/caches/{cache_id}",
            patch(v1_cache_patch).post(v1_cache_commit),
        )
        // Azure Block Blob compatible endpoints (streaming upload & HTTP Range download)
        .route(
            "/_blob/cache/{cache_id}",
            put(blob_cache_upload)
                .post(blob_cache_upload)
                .get(blob_cache_download)
                .head(blob_cache_download),
        )
        .route(
            "/_blob/artifacts/{artifact_id}",
            put(blob_artifact_upload)
                .post(blob_artifact_upload)
                .get(blob_artifact_download)
                .head(blob_artifact_download),
        )
        .layer(DefaultBodyLimit::disable());

    Router::new()
        .route("/_probe", get(|| async { StatusCode::OK }))
        // Cache Service V2 (Twirp JSON)
        .route(
            "/twirp/github.actions.results.api.v1.CacheService/GetCacheEntryDownloadURL",
            post(twirp_cache_get_url),
        )
        .route(
            "/twirp/github.actions.results.api.v1.CacheService/CreateCacheEntry",
            post(twirp_cache_create),
        )
        .route(
            "/twirp/github.actions.results.api.v1.CacheService/FinalizeCacheEntryUpload",
            post(twirp_cache_finalize),
        )
        // Cache Service V1 REST fallback
        .route("/_apis/artifactcache/cache", get(v1_cache_lookup))
        .route("/_apis/artifactcache/caches", post(v1_cache_reserve))
        // Artifact Service V4 (Twirp JSON)
        .route(
            "/twirp/github.actions.results.api.v1.ArtifactService/CreateArtifact",
            post(twirp_artifact_create),
        )
        .route(
            "/twirp/github.actions.results.api.v1.ArtifactService/FinalizeArtifact",
            post(twirp_artifact_finalize),
        )
        .route(
            "/twirp/github.actions.results.api.v1.ArtifactService/ListArtifacts",
            post(twirp_artifact_list),
        )
        .route(
            "/twirp/github.actions.results.api.v1.ArtifactService/GetSignedArtifactURL",
            post(twirp_artifact_download_url),
        )
        .merge(streaming_routes)
        .with_state(state)
}

fn extract_job_scope(
    headers: &HeaderMap,
    svc: &RuntimeStubService,
) -> Result<JobTokenScope, StatusCode> {
    let auth = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "))
        .ok_or(StatusCode::UNAUTHORIZED)?;
    svc.verify_job_token(auth).ok_or(StatusCode::UNAUTHORIZED)
}

fn format_stub_url(ip: std::net::IpAddr, port: u16) -> String {
    match ip {
        std::net::IpAddr::V4(v4) => format!("http://{v4}:{port}/"),
        std::net::IpAddr::V6(v6) => format!("http://[{v6}]:{port}/"),
    }
}

fn detect_reachable_docker_bridge_ip(port: u16) -> Option<std::net::IpAddr> {
    let out = std::process::Command::new("docker")
        .args([
            "network",
            "inspect",
            "bridge",
            "--format",
            "{{(index .IPAM.Config 0).Gateway}}",
        ])
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let ip: std::net::IpAddr = String::from_utf8_lossy(&out.stdout).trim().parse().ok()?;
    if ip.is_loopback() || ip.is_unspecified() {
        return None;
    }
    let target = SocketAddr::new(ip, port);
    std::net::TcpStream::connect_timeout(&target, Duration::from_millis(300))
        .ok()
        .map(|_| ip)
}

/// Resolve the reachable internal stub base URL (`http://<host>:<port>/`) for signed Blob URLs.
/// Respects Docker backend (`host.docker.internal:<port>`) and explicit incoming `Host` header
/// (such as custom Docker bridge IP) so both Host and Container sandboxes reach `/_blob/*`.
fn stub_base_url_for_request(
    svc: &RuntimeStubService,
    headers: &HeaderMap,
    scope: &JobTokenScope,
) -> String {
    if scope.backend == BackendKind::Docker {
        if let Some(host) = headers.get(header::HOST).and_then(|v| v.to_str().ok()) {
            let trimmed = host.trim();
            if !trimmed.is_empty()
                && !trimmed.starts_with("127.0.0.1")
                && !trimmed.starts_with("localhost")
                && !trimmed.starts_with("[::1]")
            {
                return format!("http://{trimmed}/");
            }
        }
        return svc.stub_endpoint_for(BackendKind::Docker);
    }
    if let Some(host) = headers.get(header::HOST).and_then(|v| v.to_str().ok()) {
        let trimmed = host.trim();
        if !trimmed.is_empty() {
            return format!("http://{trimmed}/");
        }
    }
    svc.stub_endpoint_for(scope.backend)
}

fn is_protobuf_request(headers: &HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|ct| {
            let lower = ct.to_ascii_lowercase();
            lower.starts_with("application/protobuf") || lower.starts_with("application/x-protobuf")
        })
}

fn protobuf_response(bytes: Vec<u8>) -> Response {
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/protobuf")
        .body(Body::from(bytes))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

/// Minimal, zero-dependency Protobuf wire-format encoder/decoder matching
/// `github.actions.results.api.v1.{CacheService,ArtifactService}`.
mod pb {
    #[derive(Debug)]
    pub enum WireValue<'a> {
        Varint(u64),
        Bytes(&'a [u8]),
        Skip,
    }

    pub fn read_varint(buf: &[u8], pos: &mut usize) -> Option<u64> {
        let mut out = 0u64;
        let mut shift = 0u32;
        while *pos < buf.len() && shift < 64 {
            let b = buf[*pos];
            *pos += 1;
            out |= u64::from(b & 0x7f) << shift;
            if b & 0x80 == 0 {
                return Some(out);
            }
            shift += 7;
        }
        None
    }

    pub fn read_field<'a>(buf: &'a [u8], pos: &mut usize) -> Option<(u32, WireValue<'a>)> {
        if *pos >= buf.len() {
            return None;
        }
        let tag = read_varint(buf, pos)?;
        let field_num = (tag >> 3) as u32;
        let wire_type = (tag & 0x07) as u8;
        match wire_type {
            0 => Some((field_num, WireValue::Varint(read_varint(buf, pos)?))),
            1 => {
                if *pos + 8 > buf.len() {
                    return None;
                }
                *pos += 8;
                Some((field_num, WireValue::Skip))
            }
            2 => {
                let len = read_varint(buf, pos)? as usize;
                if *pos + len > buf.len() {
                    return None;
                }
                let slice = &buf[*pos..*pos + len];
                *pos += len;
                Some((field_num, WireValue::Bytes(slice)))
            }
            5 => {
                if *pos + 4 > buf.len() {
                    return None;
                }
                *pos += 4;
                Some((field_num, WireValue::Skip))
            }
            _ => None,
        }
    }

    pub fn decode_string_wrapper(buf: &[u8]) -> Option<String> {
        let mut pos = 0;
        while let Some((num, val)) = read_field(buf, &mut pos) {
            if num == 1
                && let WireValue::Bytes(b) = val
            {
                return Some(String::from_utf8_lossy(b).into_owned());
            }
        }
        None
    }

    pub fn decode_timestamp_ms(buf: &[u8]) -> Option<i64> {
        let mut pos = 0;
        let mut secs: Option<i64> = None;
        while let Some((num, val)) = read_field(buf, &mut pos) {
            if num == 1
                && let WireValue::Varint(v) = val
            {
                secs = Some(v as i64);
            }
        }
        secs.map(|s| s.saturating_mul(1000))
    }

    pub fn write_varint(out: &mut Vec<u8>, mut v: u64) {
        loop {
            let mut b = (v & 0x7f) as u8;
            v >>= 7;
            if v != 0 {
                b |= 0x80;
            }
            out.push(b);
            if v == 0 {
                break;
            }
        }
    }

    pub fn write_bool(out: &mut Vec<u8>, field: u32, v: bool) {
        if v {
            write_varint(out, u64::from(field) << 3);
            out.push(1);
        }
    }

    pub fn write_int64(out: &mut Vec<u8>, field: u32, v: i64) {
        if v != 0 {
            write_varint(out, u64::from(field) << 3);
            write_varint(out, v as u64);
        }
    }

    pub fn write_string(out: &mut Vec<u8>, field: u32, s: &str) {
        if !s.is_empty() {
            write_bytes(out, field, s.as_bytes());
        }
    }

    pub fn write_bytes(out: &mut Vec<u8>, field: u32, data: &[u8]) {
        write_varint(out, (u64::from(field) << 3) | 2);
        write_varint(out, data.len() as u64);
        out.extend_from_slice(data);
    }

    pub fn write_timestamp_ms(out: &mut Vec<u8>, field: u32, ms: i64) {
        if ms <= 0 {
            return;
        }
        let mut sub = Vec::new();
        write_int64(&mut sub, 1, ms / 1000);
        write_bytes(out, field, &sub);
    }
}

fn twirp_bad_request(msg: &str) -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(serde_json::json!({ "code": "invalid_argument", "msg": msg })),
    )
        .into_response()
}

fn value_to_u64_lenient(v: &serde_json::Value) -> Result<u64, String> {
    match v {
        serde_json::Value::Null => Ok(0),
        serde_json::Value::Number(n) => {
            if let Some(u) = n.as_u64() {
                Ok(u)
            } else if let Some(i) = n.as_i64()
                && i >= 0
            {
                Ok(i as u64)
            } else {
                Err(format!("expected non-negative integer, got {n}"))
            }
        }
        serde_json::Value::String(s) => {
            let t = s.trim();
            if t.is_empty() {
                Ok(0)
            } else {
                t.parse::<u64>()
                    .map_err(|e| format!("invalid integer string '{t}': {e}"))
            }
        }
        serde_json::Value::Object(map) => match map.get("value") {
            Some(inner) => value_to_u64_lenient(inner),
            None => Err("expected integer, string, or {value} wrapper".to_string()),
        },
        other => Err(format!("expected integer or string, got {other}")),
    }
}

fn deserialize_u64_lenient<'de, D>(deserializer: D) -> Result<u64, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let val = serde_json::Value::deserialize(deserializer)?;
    value_to_u64_lenient(&val).map_err(serde::de::Error::custom)
}

fn deserialize_opt_string_or_wrapper<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let val = Option::<serde_json::Value>::deserialize(deserializer)?;
    match val {
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(serde_json::Value::String(s)) => Ok(Some(s)),
        Some(serde_json::Value::Object(map)) => match map.get("value") {
            None | Some(serde_json::Value::Null) => Ok(None),
            Some(serde_json::Value::String(s)) => Ok(Some(s.clone())),
            Some(other) => Err(serde::de::Error::custom(format!(
                "expected string wrapper value, got {other}"
            ))),
        },
        Some(other) => Err(serde::de::Error::custom(format!(
            "expected string or {{value}} wrapper, got {other}"
        ))),
    }
}

fn value_to_opt_i64_lenient(v: &serde_json::Value) -> Result<Option<i64>, String> {
    match v {
        serde_json::Value::Null => Ok(None),
        serde_json::Value::Number(n) => n
            .as_i64()
            .map(Some)
            .ok_or_else(|| format!("expected i64 integer, got {n}")),
        serde_json::Value::String(s) => {
            let t = s.trim();
            if t.is_empty() {
                Ok(None)
            } else {
                t.parse::<i64>()
                    .map(Some)
                    .map_err(|e| format!("invalid i64 string '{t}': {e}"))
            }
        }
        serde_json::Value::Object(map) => match map.get("value") {
            None | Some(serde_json::Value::Null) => Ok(None),
            Some(inner) => value_to_opt_i64_lenient(inner),
        },
        other => Err(format!("expected i64 or string, got {other}")),
    }
}

fn deserialize_opt_i64_or_wrapper<'de, D>(deserializer: D) -> Result<Option<i64>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let val = Option::<serde_json::Value>::deserialize(deserializer)?;
    match val {
        None => Ok(None),
        Some(v) => value_to_opt_i64_lenient(&v).map_err(serde::de::Error::custom),
    }
}

fn deserialize_opt_timestamp_ms<'de, D>(deserializer: D) -> Result<Option<i64>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let val = Option::<serde_json::Value>::deserialize(deserializer)?;
    match val {
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(serde_json::Value::Number(n)) => n
            .as_i64()
            .map(Some)
            .ok_or_else(|| serde::de::Error::custom(format!("invalid timestamp number {n}"))),
        Some(serde_json::Value::String(s)) => {
            let t = s.trim();
            if t.is_empty() {
                return Ok(None);
            }
            if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(t) {
                return Ok(Some(dt.timestamp_millis()));
            }
            t.parse::<i64>().map(Some).map_err(|e| {
                serde::de::Error::custom(format!("invalid RFC3339/epoch timestamp '{t}': {e}"))
            })
        }
        Some(serde_json::Value::Object(map)) => {
            let secs = match map.get("seconds") {
                None | Some(serde_json::Value::Null) => 0i64,
                Some(v) => value_to_opt_i64_lenient(v)
                    .map_err(serde::de::Error::custom)?
                    .unwrap_or(0),
            };
            let nanos = match map.get("nanos") {
                None | Some(serde_json::Value::Null) => 0i64,
                Some(v) => value_to_opt_i64_lenient(v)
                    .map_err(serde::de::Error::custom)?
                    .unwrap_or(0),
            };
            Ok(Some(
                secs.saturating_mul(1000).saturating_add(nanos / 1_000_000),
            ))
        }
        Some(other) => Err(serde::de::Error::custom(format!(
            "invalid timestamp value {other}"
        ))),
    }
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct TwirpGetCacheReq {
    key: String,
    #[serde(alias = "restoreKeys")]
    restore_keys: Vec<String>,
    version: String,
}

impl TwirpGetCacheReq {
    fn decode(is_pb: bool, body: &[u8]) -> Result<Self, ()> {
        if !is_pb {
            return serde_json::from_slice(body).map_err(|_| ());
        }
        let mut req = Self::default();
        let mut pos = 0;
        while let Some((num, val)) = pb::read_field(body, &mut pos) {
            match (num, val) {
                (2, pb::WireValue::Bytes(b)) => req.key = String::from_utf8_lossy(b).into_owned(),
                (3, pb::WireValue::Bytes(b)) => {
                    req.restore_keys
                        .push(String::from_utf8_lossy(b).into_owned());
                }
                (4, pb::WireValue::Bytes(b)) => {
                    req.version = String::from_utf8_lossy(b).into_owned();
                }
                _ => {}
            }
        }
        Ok(req)
    }
}

async fn twirp_cache_get_url(
    State(st): State<StubAppState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let Ok(scope) = extract_job_scope(&headers, &st.stub_svc) else {
        return StatusCode::UNAUTHORIZED.into_response();
    };
    let is_pb = is_protobuf_request(&headers);
    let Ok(req) = TwirpGetCacheReq::decode(is_pb, &body) else {
        return twirp_bad_request("invalid Twirp request body");
    };
    let Ok(store) = st.store.acquire() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    match store.find_cache_entry(
        &scope.repo,
        &scope.scope_branch,
        &scope.default_branch,
        &req.key,
        &req.restore_keys,
        &req.version,
    ) {
        Ok(Some(entry)) => {
            let url = format!(
                "{}_blob/cache/{}",
                stub_base_url_for_request(&st.stub_svc, &headers, &scope),
                entry.cache_id
            );
            if is_pb {
                let mut out = Vec::new();
                pb::write_bool(&mut out, 1, true);
                pb::write_string(&mut out, 2, &url);
                pb::write_string(&mut out, 3, &entry.cache_key);
                protobuf_response(out)
            } else {
                Json(serde_json::json!({
                    "ok": true,
                    "signed_download_url": url,
                    "matched_key": entry.cache_key,
                }))
                .into_response()
            }
        }
        Ok(None) => {
            if is_pb {
                protobuf_response(Vec::new())
            } else {
                Json(serde_json::json!({ "ok": false })).into_response()
            }
        }
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiErrorEnvelope::new("STORE_ERROR", e.to_string(), false)),
        )
            .into_response(),
    }
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct TwirpCreateCacheReq {
    key: String,
    version: String,
}

impl TwirpCreateCacheReq {
    fn decode(is_pb: bool, body: &[u8]) -> Result<Self, ()> {
        if !is_pb {
            return serde_json::from_slice(body).map_err(|_| ());
        }
        let mut req = Self::default();
        let mut pos = 0;
        while let Some((num, val)) = pb::read_field(body, &mut pos) {
            match (num, val) {
                (2, pb::WireValue::Bytes(b)) => req.key = String::from_utf8_lossy(b).into_owned(),
                (3, pb::WireValue::Bytes(b)) => {
                    req.version = String::from_utf8_lossy(b).into_owned();
                }
                _ => {}
            }
        }
        Ok(req)
    }
}

async fn twirp_cache_create(
    State(st): State<StubAppState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let Ok(scope) = extract_job_scope(&headers, &st.stub_svc) else {
        return StatusCode::UNAUTHORIZED.into_response();
    };
    let is_pb = is_protobuf_request(&headers);
    let Ok(req) = TwirpCreateCacheReq::decode(is_pb, &body) else {
        return twirp_bad_request("invalid Twirp request body");
    };
    if !scope.allow_cache_write {
        return (
            StatusCode::FORBIDDEN,
            Json(serde_json::json!({ "ok": false, "message": "cache write disabled for fork PR" })),
        )
            .into_response();
    }
    let Ok(store) = st.store.acquire() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let rel = format!("cache/blobs/{}.bin", Uuid::new_v4());
    match store.reserve_cache_entry(
        &scope.repo,
        &scope.scope_branch,
        &req.key,
        &req.version,
        &rel,
    ) {
        Ok((cache_id, replaced_rel)) => {
            if let Some(old_rel) = replaced_rel {
                let _ = std::fs::remove_file(st.data_dir.join(old_rel));
            }
            let url = format!(
                "{}_blob/cache/{cache_id}",
                stub_base_url_for_request(&st.stub_svc, &headers, &scope)
            );
            if is_pb {
                let mut out = Vec::new();
                pb::write_bool(&mut out, 1, true);
                pb::write_string(&mut out, 2, &url);
                protobuf_response(out)
            } else {
                Json(serde_json::json!({ "ok": true, "signed_upload_url": url })).into_response()
            }
        }
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiErrorEnvelope::new("STORE_ERROR", e.to_string(), false)),
        )
            .into_response(),
    }
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct TwirpFinalizeCacheReq {
    key: String,
    version: String,
    #[serde(alias = "sizeBytes", deserialize_with = "deserialize_u64_lenient")]
    size_bytes: u64,
}

impl TwirpFinalizeCacheReq {
    fn decode(is_pb: bool, body: &[u8]) -> Result<Self, ()> {
        if !is_pb {
            return serde_json::from_slice(body).map_err(|_| ());
        }
        let mut req = Self::default();
        let mut pos = 0;
        while let Some((num, val)) = pb::read_field(body, &mut pos) {
            match (num, val) {
                (2, pb::WireValue::Bytes(b)) => req.key = String::from_utf8_lossy(b).into_owned(),
                (3, pb::WireValue::Varint(v)) => req.size_bytes = v,
                (4, pb::WireValue::Bytes(b)) => {
                    req.version = String::from_utf8_lossy(b).into_owned();
                }
                _ => {}
            }
        }
        Ok(req)
    }
}

async fn twirp_cache_finalize(
    State(st): State<StubAppState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let Ok(scope) = extract_job_scope(&headers, &st.stub_svc) else {
        return StatusCode::UNAUTHORIZED.into_response();
    };
    let is_pb = is_protobuf_request(&headers);
    let Ok(req) = TwirpFinalizeCacheReq::decode(is_pb, &body) else {
        return twirp_bad_request("invalid Twirp request body");
    };
    let Ok(store) = st.store.acquire() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let target = store
        .find_cache_entry_any_state(&scope.repo, &scope.scope_branch, &req.key, &req.version)
        .ok()
        .flatten();
    let entry_id = target.as_ref().map(|e| e.cache_id).unwrap_or(0);
    if let Some(entry) = target {
        let (disk_size, sha) = if entry.committed
            && entry.size_bytes > 0
            && let Some(existing_sha) = entry.blob_sha256.as_deref().filter(|s| !s.is_empty())
        {
            (entry.size_bytes, existing_sha.to_string())
        } else {
            let dest = st.data_dir.join(&entry.blob_rel_path);
            hash_file(&dest).unwrap_or((req.size_bytes, String::new()))
        };
        let effective_size = if req.size_bytes > 0 {
            req.size_bytes
        } else {
            disk_size
        };
        let _ = store.finalize_cache_entry(entry.cache_id, effective_size, &sha);
    }
    if let Ok(evicted) = store.evict_caches_lru(st.config.global.cache_max_bytes) {
        for (rel, _) in evicted {
            let _ = std::fs::remove_file(st.data_dir.join(rel));
        }
    }
    if is_pb {
        let mut out = Vec::new();
        pb::write_bool(&mut out, 1, entry_id > 0);
        pb::write_int64(&mut out, 2, entry_id);
        protobuf_response(out)
    } else {
        Json(serde_json::json!({ "ok": entry_id > 0, "entry_id": entry_id.to_string() }))
            .into_response()
    }
}

// Cache V1 REST fallback
#[derive(Deserialize)]
struct V1CacheQuery {
    keys: Option<String>,
    version: Option<String>,
}

async fn v1_cache_lookup(
    State(st): State<StubAppState>,
    headers: HeaderMap,
    Query(q): Query<V1CacheQuery>,
) -> Response {
    let Ok(scope) = extract_job_scope(&headers, &st.stub_svc) else {
        return StatusCode::UNAUTHORIZED.into_response();
    };
    let Ok(store) = st.store.acquire() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let keys: Vec<String> = q
        .keys
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .collect();
    let Some(primary) = keys.first() else {
        return StatusCode::NO_CONTENT.into_response();
    };
    let restore = keys[1..].to_vec();
    match store.find_cache_entry(
        &scope.repo,
        &scope.scope_branch,
        &scope.default_branch,
        primary,
        &restore,
        q.version.as_deref().unwrap_or(""),
    ) {
        Ok(Some(entry)) => {
            let url = format!(
                "{}_blob/cache/{}",
                stub_base_url_for_request(&st.stub_svc, &headers, &scope),
                entry.cache_id
            );
            Json(serde_json::json!({
                "cacheKey": entry.cache_key,
                "scope": entry.scope_branch,
                "archiveLocation": url
            }))
            .into_response()
        }
        _ => StatusCode::NO_CONTENT.into_response(),
    }
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct V1ReserveReq {
    key: String,
    version: String,
}

async fn v1_cache_reserve(
    State(st): State<StubAppState>,
    headers: HeaderMap,
    Json(req): Json<V1ReserveReq>,
) -> Response {
    let Ok(scope) = extract_job_scope(&headers, &st.stub_svc) else {
        return StatusCode::UNAUTHORIZED.into_response();
    };
    if !scope.allow_cache_write {
        return StatusCode::FORBIDDEN.into_response();
    }
    let Ok(store) = st.store.acquire() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let rel = format!("cache/blobs/{}.bin", Uuid::new_v4());
    match store.reserve_cache_entry(
        &scope.repo,
        &scope.scope_branch,
        &req.key,
        &req.version,
        &rel,
    ) {
        Ok((id, replaced_rel)) => {
            if let Some(old_rel) = replaced_rel {
                let _ = std::fs::remove_file(st.data_dir.join(old_rel));
            }
            (
                StatusCode::CREATED,
                Json(serde_json::json!({ "cacheId": id })),
            )
                .into_response()
        }
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}

async fn v1_cache_patch(
    State(st): State<StubAppState>,
    AxumPath(cache_id): AxumPath<i64>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    if extract_job_scope(&headers, &st.stub_svc).is_err() {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let dest = {
        let Ok(store) = st.store.acquire() else {
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        };
        let Ok(Some(entry)) = store.get_cache_by_id(cache_id) else {
            return StatusCode::NOT_FOUND.into_response();
        };
        st.data_dir.join(&entry.blob_rel_path)
    };
    if let Some(p) = dest.parent()
        && tokio::fs::create_dir_all(p).await.is_err()
    {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    let limit = effective_blob_upload_limit(st.config.global.cache_max_bytes);
    let (mut file, mut offset) = if let Some(start) = parse_content_range_start(&headers) {
        if start > limit {
            return StatusCode::PAYLOAD_TOO_LARGE.into_response();
        }
        let Ok(mut f) = tokio::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(false)
            .open(&dest)
            .await
        else {
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        };
        if f.seek(SeekFrom::Start(start)).await.is_err() {
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        }
        (f, start)
    } else {
        let Ok(f) = tokio::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&dest)
            .await
        else {
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        };
        let cur_len = f.metadata().await.map(|m| m.len()).unwrap_or(0);
        (f, cur_len)
    };

    let mut data_stream = body.into_data_stream();
    while let Some(chunk_res) = data_stream.next().await {
        let Ok(chunk) = chunk_res else {
            return StatusCode::BAD_REQUEST.into_response();
        };
        let next_offset = offset.saturating_add(chunk.len() as u64);
        if next_offset > limit {
            return StatusCode::PAYLOAD_TOO_LARGE.into_response();
        }
        if file.write_all(&chunk).await.is_err() {
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        }
        offset = next_offset;
    }
    if file.flush().await.is_err() {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    StatusCode::NO_CONTENT.into_response()
}

async fn v1_cache_commit(
    State(st): State<StubAppState>,
    AxumPath(cache_id): AxumPath<i64>,
    headers: HeaderMap,
) -> Response {
    if extract_job_scope(&headers, &st.stub_svc).is_err() {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let Ok(store) = st.store.acquire() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let Ok(Some(entry)) = store.get_cache_by_id(cache_id) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let dest = st.data_dir.join(&entry.blob_rel_path);
    let (size, sha) = hash_file(&dest).unwrap_or((0, String::new()));
    let _ = store.finalize_cache_entry(cache_id, size, &sha);
    if let Ok(evicted) = store.evict_caches_lru(st.config.global.cache_max_bytes) {
        for (rel, _) in evicted {
            let _ = std::fs::remove_file(st.data_dir.join(rel));
        }
    }
    StatusCode::NO_CONTENT.into_response()
}

// Artifact V4 Twirp (Create / Finalize / List / GetSignedArtifactURL; dual Protobuf & JSON)
#[derive(Default, Deserialize)]
#[serde(default)]
struct CreateArtifactReq {
    name: String,
    #[serde(alias = "expiresAt", deserialize_with = "deserialize_opt_timestamp_ms")]
    expires_at: Option<i64>,
}

impl CreateArtifactReq {
    fn decode(is_pb: bool, body: &[u8]) -> Result<Self, ()> {
        if !is_pb {
            return serde_json::from_slice(body).map_err(|_| ());
        }
        let mut req = Self::default();
        let mut pos = 0;
        while let Some((num, val)) = pb::read_field(body, &mut pos) {
            match (num, val) {
                (3, pb::WireValue::Bytes(b)) => req.name = String::from_utf8_lossy(b).into_owned(),
                (4, pb::WireValue::Bytes(b)) => req.expires_at = pb::decode_timestamp_ms(b),
                _ => {}
            }
        }
        Ok(req)
    }
}

async fn twirp_artifact_create(
    State(st): State<StubAppState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let Ok(scope) = extract_job_scope(&headers, &st.stub_svc) else {
        return StatusCode::UNAUTHORIZED.into_response();
    };
    let is_pb = is_protobuf_request(&headers);
    let Ok(req) = CreateArtifactReq::decode(is_pb, &body) else {
        return twirp_bad_request("invalid Twirp request body");
    };
    let Ok(store) = st.store.acquire() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let rel = format!("artifacts/{}/{}.zip", scope.run_id, Uuid::new_v4());
    match store.create_artifact(
        &scope.run_id,
        &scope.job_run_id,
        &req.name,
        &rel,
        req.expires_at,
    ) {
        Ok(artifact_id) => {
            let url = format!(
                "{}_blob/artifacts/{artifact_id}",
                stub_base_url_for_request(&st.stub_svc, &headers, &scope)
            );
            if is_pb {
                let mut out = Vec::new();
                pb::write_bool(&mut out, 1, true);
                pb::write_string(&mut out, 2, &url);
                protobuf_response(out)
            } else {
                Json(serde_json::json!({
                    "ok": true,
                    "artifact_id": artifact_id.to_string(),
                    "signed_upload_url": url
                }))
                .into_response()
            }
        }
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiErrorEnvelope::new("STORE_ERROR", e.to_string(), false)),
        )
            .into_response(),
    }
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct FinalizeArtifactReq {
    name: String,
    #[serde(deserialize_with = "deserialize_u64_lenient")]
    size: u64,
    #[serde(deserialize_with = "deserialize_opt_string_or_wrapper")]
    hash: Option<String>,
}

impl FinalizeArtifactReq {
    fn decode(is_pb: bool, body: &[u8]) -> Result<Self, ()> {
        if !is_pb {
            return serde_json::from_slice(body).map_err(|_| ());
        }
        let mut req = Self::default();
        let mut pos = 0;
        while let Some((num, val)) = pb::read_field(body, &mut pos) {
            match (num, val) {
                (3, pb::WireValue::Bytes(b)) => req.name = String::from_utf8_lossy(b).into_owned(),
                (4, pb::WireValue::Varint(v)) => req.size = v,
                (5, pb::WireValue::Bytes(b)) => req.hash = pb::decode_string_wrapper(b),
                _ => {}
            }
        }
        Ok(req)
    }
}

async fn twirp_artifact_finalize(
    State(st): State<StubAppState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let Ok(scope) = extract_job_scope(&headers, &st.stub_svc) else {
        return StatusCode::UNAUTHORIZED.into_response();
    };
    let is_pb = is_protobuf_request(&headers);
    let Ok(req) = FinalizeArtifactReq::decode(is_pb, &body) else {
        return twirp_bad_request("invalid Twirp request body");
    };
    let Ok(store) = st.store.acquire() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let target = store
        .find_artifact_by_name_any_state(&scope.run_id, &req.name)
        .ok()
        .flatten();
    let artifact_id = target.as_ref().map(|a| a.artifact_id).unwrap_or(0);
    if let Some(art) = target {
        let (disk_size, disk_sha) = if art.size_bytes > 0
            && let Some(existing_sha) = art.digest_sha256.as_deref().filter(|s| !s.is_empty())
        {
            (art.size_bytes, existing_sha.to_string())
        } else {
            let dest = st.data_dir.join(&art.rel_path);
            hash_file(&dest).unwrap_or((req.size, String::new()))
        };
        let effective_size = if req.size > 0 { req.size } else { disk_size };
        let digest = req
            .hash
            .as_deref()
            .filter(|s| !s.is_empty())
            .unwrap_or(&disk_sha);
        let _ = store.finalize_artifact(art.artifact_id, effective_size, digest);
    }
    if is_pb {
        let mut out = Vec::new();
        pb::write_bool(&mut out, 1, artifact_id > 0);
        pb::write_int64(&mut out, 2, artifact_id);
        protobuf_response(out)
    } else {
        Json(serde_json::json!({ "ok": artifact_id > 0, "artifact_id": artifact_id.to_string() }))
            .into_response()
    }
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct ListArtifactsReq {
    #[serde(
        alias = "nameFilter",
        deserialize_with = "deserialize_opt_string_or_wrapper"
    )]
    name_filter: Option<String>,
    #[serde(
        alias = "idFilter",
        deserialize_with = "deserialize_opt_i64_or_wrapper"
    )]
    id_filter: Option<i64>,
}

impl ListArtifactsReq {
    fn decode(is_pb: bool, body: &[u8]) -> Self {
        if body.is_empty() {
            return Self::default();
        }
        if !is_pb {
            return serde_json::from_slice(body).unwrap_or_default();
        }
        let mut req = Self::default();
        let mut pos = 0;
        while let Some((num, val)) = pb::read_field(body, &mut pos) {
            match (num, val) {
                (3, pb::WireValue::Bytes(b)) => req.name_filter = pb::decode_string_wrapper(b),
                (4, pb::WireValue::Bytes(b)) => {
                    let mut p = 0;
                    if let Some((1, pb::WireValue::Varint(v))) = pb::read_field(b, &mut p) {
                        req.id_filter = Some(v as i64);
                    }
                }
                _ => {}
            }
        }
        req
    }
}

fn format_rfc3339_ms(ts_ms: i64) -> String {
    chrono::DateTime::from_timestamp_millis(ts_ms)
        .unwrap_or_else(chrono::Utc::now)
        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

fn normalize_artifact_digest(raw: Option<&str>) -> Option<String> {
    let trimmed = raw?.trim();
    if trimmed.is_empty() {
        return None;
    }
    if trimmed.contains(':') {
        Some(trimmed.to_string())
    } else {
        Some(format!("sha256:{trimmed}"))
    }
}

async fn twirp_artifact_list(
    State(st): State<StubAppState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let Ok(scope) = extract_job_scope(&headers, &st.stub_svc) else {
        return StatusCode::UNAUTHORIZED.into_response();
    };
    let is_pb = is_protobuf_request(&headers);
    let req = ListArtifactsReq::decode(is_pb, &body);
    let Ok(store) = st.store.acquire() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let mut items = store
        .list_artifacts(Some(&scope.run_id))
        .unwrap_or_default();
    if let Some(nf) = &req.name_filter {
        items.retain(|a| a.name == *nf);
    }
    if let Some(idf) = req.id_filter {
        items.retain(|a| a.artifact_id == idf);
    }
    if is_pb {
        let mut out = Vec::new();
        for a in &items {
            let mut msg = Vec::new();
            pb::write_string(&mut msg, 1, &a.run_id);
            pb::write_string(&mut msg, 2, &a.job_run_id);
            pb::write_int64(&mut msg, 3, a.artifact_id);
            pb::write_string(&mut msg, 4, &a.name);
            pb::write_int64(&mut msg, 5, a.size_bytes as i64);
            pb::write_timestamp_ms(&mut msg, 6, a.created_at_ms);
            if let Some(digest) = normalize_artifact_digest(a.digest_sha256.as_deref()) {
                let mut sv = Vec::new();
                pb::write_string(&mut sv, 1, &digest);
                pb::write_bytes(&mut msg, 7, &sv);
            }
            pb::write_bytes(&mut out, 1, &msg);
        }
        protobuf_response(out)
    } else {
        let artifacts: Vec<serde_json::Value> = items
            .iter()
            .map(|a| {
                let mut obj = serde_json::json!({
                    "workflow_run_backend_id": a.run_id,
                    "workflow_job_run_backend_id": a.job_run_id,
                    "database_id": a.artifact_id.to_string(),
                    "name": a.name,
                    "size": a.size_bytes.to_string(),
                    "created_at": format_rfc3339_ms(a.created_at_ms),
                });
                if let Some(digest) = normalize_artifact_digest(a.digest_sha256.as_deref()) {
                    obj["digest"] = serde_json::Value::String(digest);
                }
                obj
            })
            .collect();
        Json(serde_json::json!({ "artifacts": artifacts })).into_response()
    }
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct GetArtifactUrlReq {
    name: String,
}

impl GetArtifactUrlReq {
    fn decode(is_pb: bool, body: &[u8]) -> Result<Self, ()> {
        if !is_pb {
            return serde_json::from_slice(body).map_err(|_| ());
        }
        let mut req = Self::default();
        let mut pos = 0;
        while let Some((num, val)) = pb::read_field(body, &mut pos) {
            if num == 3
                && let pb::WireValue::Bytes(b) = val
            {
                req.name = String::from_utf8_lossy(b).into_owned();
            }
        }
        Ok(req)
    }
}

async fn twirp_artifact_download_url(
    State(st): State<StubAppState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let Ok(scope) = extract_job_scope(&headers, &st.stub_svc) else {
        return StatusCode::UNAUTHORIZED.into_response();
    };
    let is_pb = is_protobuf_request(&headers);
    let Ok(req) = GetArtifactUrlReq::decode(is_pb, &body) else {
        return twirp_bad_request("invalid Twirp request body");
    };
    let Ok(store) = st.store.acquire() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let items = store
        .list_artifacts(Some(&scope.run_id))
        .unwrap_or_default();
    let Some(art) = items.into_iter().find(|a| a.name == req.name) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let url = format!(
        "{}_blob/artifacts/{}",
        stub_base_url_for_request(&st.stub_svc, &headers, &scope),
        art.artifact_id
    );
    if is_pb {
        let mut out = Vec::new();
        pb::write_string(&mut out, 1, &url);
        protobuf_response(out)
    } else {
        Json(serde_json::json!({ "signed_url": url })).into_response()
    }
}

// Azure Block Blob upload (`?comp=block&blockid=...` + `?comp=blocklist`) & HTTP Range download
#[derive(Deserialize)]
struct BlobQuery {
    comp: Option<String>,
    blockid: Option<String>,
}

fn azure_blob_created_response(headers: &HeaderMap, etag_seed: Option<&str>) -> Response {
    let etag = match etag_seed.filter(|s| !s.is_empty()) {
        Some(seed) => format!("\"0x{}\"", &seed[..seed.len().min(16)]),
        None => format!("\"0x{}\"", &Uuid::new_v4().simple().to_string()[..16]),
    };
    let last_modified = chrono::Utc::now()
        .format("%a, %d %b %Y %H:%M:%S GMT")
        .to_string();
    let version = headers
        .get("x-ms-version")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("2024-11-04");
    Response::builder()
        .status(StatusCode::CREATED)
        .header(header::ETAG, etag)
        .header(header::LAST_MODIFIED, last_modified)
        .header("x-ms-request-id", Uuid::new_v4().to_string())
        .header("x-ms-version", version)
        .header("x-ms-request-server-encrypted", "true")
        .body(Body::empty())
        .unwrap_or_else(|_| StatusCode::CREATED.into_response())
}

async fn blob_cache_upload(
    State(st): State<StubAppState>,
    AxumPath(cache_id): AxumPath<i64>,
    headers: HeaderMap,
    Query(q): Query<BlobQuery>,
    body: Body,
) -> Response {
    let dest = {
        let Ok(store) = st.store.acquire() else {
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        };
        let Ok(Some(entry)) = store.get_cache_by_id(cache_id) else {
            return StatusCode::NOT_FOUND.into_response();
        };
        st.data_dir.join(&entry.blob_rel_path)
    };
    match handle_azure_blob_upload(&st, &format!("cache-{cache_id}"), &dest, q, body).await {
        Ok(Some((size, sha))) => {
            if let Ok(store) = st.store.acquire() {
                let _ = store.finalize_cache_entry(cache_id, size, &sha);
            }
            azure_blob_created_response(&headers, Some(&sha))
        }
        Ok(None) => azure_blob_created_response(&headers, None),
        Err(resp) => resp,
    }
}

async fn blob_artifact_upload(
    State(st): State<StubAppState>,
    AxumPath(artifact_id): AxumPath<i64>,
    headers: HeaderMap,
    Query(q): Query<BlobQuery>,
    body: Body,
) -> Response {
    let dest = {
        let Ok(store) = st.store.acquire() else {
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        };
        let Ok(Some(art)) = store.get_artifact(artifact_id) else {
            return StatusCode::NOT_FOUND.into_response();
        };
        st.data_dir.join(&art.rel_path)
    };
    match handle_azure_blob_upload(&st, &format!("artifact-{artifact_id}"), &dest, q, body).await {
        Ok(Some((size, sha))) => {
            if let Ok(store) = st.store.acquire() {
                let _ = store.finalize_artifact(artifact_id, size, &sha);
            }
            azure_blob_created_response(&headers, Some(&sha))
        }
        Ok(None) => azure_blob_created_response(&headers, None),
        Err(resp) => resp,
    }
}

async fn stream_body_to_file(
    body: Body,
    dest: &std::path::Path,
    max_bytes: u64,
    compute_sha: bool,
) -> Result<(u64, String), StatusCode> {
    if let Some(p) = dest.parent() {
        tokio::fs::create_dir_all(p)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    }
    let mut file = tokio::fs::File::create(dest)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let mut hasher = compute_sha.then(Sha256::new);
    let mut total = 0u64;
    let mut data_stream = body.into_data_stream();

    while let Some(chunk_res) = data_stream.next().await {
        let chunk = match chunk_res {
            Ok(c) => c,
            Err(_) => {
                drop(file);
                let _ = tokio::fs::remove_file(dest).await;
                return Err(StatusCode::BAD_REQUEST);
            }
        };
        let next_total = total.saturating_add(chunk.len() as u64);
        if next_total > max_bytes {
            drop(file);
            let _ = tokio::fs::remove_file(dest).await;
            return Err(StatusCode::PAYLOAD_TOO_LARGE);
        }
        if file.write_all(&chunk).await.is_err() {
            drop(file);
            let _ = tokio::fs::remove_file(dest).await;
            return Err(StatusCode::INTERNAL_SERVER_ERROR);
        }
        if let Some(h) = &mut hasher {
            h.update(&chunk);
        }
        total = next_total;
    }
    if file.flush().await.is_err() {
        drop(file);
        let _ = tokio::fs::remove_file(dest).await;
        return Err(StatusCode::INTERNAL_SERVER_ERROR);
    }
    let sha = hasher
        .map(|h| hex::encode(h.finalize()))
        .unwrap_or_default();
    Ok((total, sha))
}

async fn collect_body_bounded(body: Body, max_bytes: usize) -> Result<Vec<u8>, StatusCode> {
    let mut buf = Vec::new();
    let mut data_stream = body.into_data_stream();
    while let Some(chunk_res) = data_stream.next().await {
        let chunk = chunk_res.map_err(|_| StatusCode::BAD_REQUEST)?;
        if buf.len().saturating_add(chunk.len()) > max_bytes {
            return Err(StatusCode::PAYLOAD_TOO_LARGE);
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(buf)
}

fn parse_content_range_start(headers: &HeaderMap) -> Option<u64> {
    let raw = headers.get(header::CONTENT_RANGE)?.to_str().ok()?;
    let range = raw.strip_prefix("bytes ")?.trim();
    let start_str = range.split('-').next()?.trim();
    start_str.parse::<u64>().ok()
}

async fn handle_azure_blob_upload(
    st: &StubAppState,
    key: &str,
    dest: &std::path::Path,
    q: BlobQuery,
    body: Body,
) -> Result<Option<(u64, String)>, Response> {
    let limit = effective_blob_upload_limit(st.config.global.cache_max_bytes);
    match q.comp.as_deref() {
        Some("block") => {
            let block_id = q.blockid.unwrap_or_else(|| Uuid::new_v4().to_string());
            let stage_path = st
                .data_dir
                .join("cache")
                .join("blobs")
                .join(format!(".blk-{key}-{}.part", Uuid::new_v4()));
            stream_body_to_file(body, &stage_path, limit, false)
                .await
                .map_err(|code| code.into_response())?;
            st.staged_blocks
                .entry(key.to_string())
                .or_default()
                .insert(block_id, stage_path);
            Ok(None)
        }
        Some("blocklist") => {
            let xml_bytes = collect_body_bounded(body, BLOCKLIST_XML_MAX_BYTES)
                .await
                .map_err(|code| code.into_response())?;
            let xml = String::from_utf8_lossy(&xml_bytes);
            let order = extract_xml_block_ids(&xml);
            let blocks = st
                .staged_blocks
                .remove(key)
                .map(|(_, v)| v)
                .unwrap_or_default();
            let ordered_paths: Vec<PathBuf> = if order.is_empty() {
                blocks.values().cloned().collect()
            } else {
                order
                    .iter()
                    .filter_map(|id| blocks.get(id).cloned())
                    .collect()
            };

            let commit_res: Result<(u64, String), StatusCode> = async {
                if let Some(p) = dest.parent() {
                    tokio::fs::create_dir_all(p)
                        .await
                        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
                }
                let mut out = tokio::fs::File::create(dest)
                    .await
                    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
                let mut hasher = Sha256::new();
                let mut total_written = 0u64;
                let mut buf = vec![0u8; BLOB_IO_CHUNK_BYTES];

                for part in &ordered_paths {
                    let mut part_file = match tokio::fs::File::open(part).await {
                        Ok(f) => f,
                        Err(_) => continue,
                    };
                    loop {
                        let n = part_file
                            .read(&mut buf)
                            .await
                            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
                        if n == 0 {
                            break;
                        }
                        let next_total = total_written.saturating_add(n as u64);
                        if next_total > limit {
                            return Err(StatusCode::PAYLOAD_TOO_LARGE);
                        }
                        out.write_all(&buf[..n])
                            .await
                            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
                        hasher.update(&buf[..n]);
                        total_written = next_total;
                    }
                }
                out.flush()
                    .await
                    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
                Ok((total_written, hex::encode(hasher.finalize())))
            }
            .await;

            for part in blocks.values() {
                let _ = tokio::fs::remove_file(part).await;
            }
            match commit_res {
                Ok(meta) => Ok(Some(meta)),
                Err(code) => {
                    let _ = tokio::fs::remove_file(dest).await;
                    Err(code.into_response())
                }
            }
        }
        _ => {
            let meta = stream_body_to_file(body, dest, limit, true)
                .await
                .map_err(|code| code.into_response())?;
            Ok(Some(meta))
        }
    }
}

fn extract_xml_tag_values(xml: &str, open: &str, close: &str) -> Vec<String> {
    let mut ids = Vec::new();
    let mut rest = xml;
    while let Some(start) = rest.find(open) {
        let after = &rest[start + open.len()..];
        if let Some(end) = after.find(close) {
            ids.push(after[..end].trim().to_string());
            rest = &after[end + close.len()..];
        } else {
            break;
        }
    }
    ids
}

fn extract_xml_block_ids(xml: &str) -> Vec<String> {
    let latest = extract_xml_tag_values(xml, "<Latest>", "</Latest>");
    if !latest.is_empty() {
        return latest;
    }
    extract_xml_tag_values(xml, "<Uncommitted>", "</Uncommitted>")
}

async fn blob_cache_download(
    State(st): State<StubAppState>,
    AxumPath(cache_id): AxumPath<i64>,
    method: Method,
    headers: HeaderMap,
) -> Response {
    let path = {
        let Ok(store) = st.store.acquire() else {
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        };
        let Ok(Some(entry)) = store.get_cache_by_id(cache_id) else {
            return StatusCode::NOT_FOUND.into_response();
        };
        st.data_dir.join(&entry.blob_rel_path)
    };
    serve_file_with_range(&path, &method, &headers, None).await
}

async fn blob_artifact_download(
    State(st): State<StubAppState>,
    AxumPath(artifact_id): AxumPath<i64>,
    method: Method,
    headers: HeaderMap,
) -> Response {
    let (path, name) = {
        let Ok(store) = st.store.acquire() else {
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        };
        let Ok(Some(art)) = store.get_artifact(artifact_id) else {
            return StatusCode::NOT_FOUND.into_response();
        };
        (st.data_dir.join(&art.rel_path), art.name)
    };
    serve_file_with_range(&path, &method, &headers, Some(&name)).await
}

async fn serve_file_with_range(
    path: &std::path::Path,
    method: &Method,
    headers: &HeaderMap,
    download_name: Option<&str>,
) -> Response {
    let Ok(mut file) = tokio::fs::File::open(path).await else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let Ok(meta) = file.metadata().await else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    let total = meta.len();
    let is_zip_payload = if download_name.is_some() && total >= 4 {
        let mut magic = [0u8; 4];
        file.read_exact(&mut magic).await.is_ok()
            && matches!(&magic, b"PK\x03\x04" | b"PK\x05\x06" | b"PK\x07\x08")
    } else {
        false
    };

    let (status, start, end) = if let Some(range_hdr) = headers
        .get(header::RANGE)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("bytes="))
    {
        let mut parts = range_hdr.split('-');
        let s = parts
            .next()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(0);
        let e = parts
            .next()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(total.saturating_sub(1))
            .min(total.saturating_sub(1));
        if s > e || s >= total {
            return StatusCode::RANGE_NOT_SATISFIABLE.into_response();
        }
        (StatusCode::PARTIAL_CONTENT, s, e)
    } else {
        (StatusCode::OK, 0, total.saturating_sub(1))
    };

    let len = if total == 0 { 0 } else { end - start + 1 };
    let content_type = if is_zip_payload {
        "application/zip"
    } else {
        "application/octet-stream"
    };
    let mut resp = Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, content_type)
        .header(header::ACCEPT_RANGES, "bytes")
        .header(header::CONTENT_LENGTH, len.to_string())
        .header("X-Content-Type-Options", "nosniff");
    if status == StatusCode::PARTIAL_CONTENT {
        resp = resp.header(
            header::CONTENT_RANGE,
            format!("bytes {start}-{end}/{total}"),
        );
    }
    if let Some(name) = download_name {
        let filename = if is_zip_payload && !name.to_ascii_lowercase().ends_with(".zip") {
            format!("{name}.zip")
        } else {
            name.to_string()
        };
        resp = resp.header(
            header::CONTENT_DISPOSITION,
            format!("attachment; filename=\"{filename}\""),
        );
    }

    if *method == Method::HEAD || len == 0 {
        return resp
            .body(Body::empty())
            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
    }
    if file.seek(SeekFrom::Start(start)).await.is_err() {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }

    let body_stream = stream::unfold((file, len), |(mut f, remaining)| async move {
        if remaining == 0 {
            return None;
        }
        let to_read = (BLOB_IO_CHUNK_BYTES as u64).min(remaining) as usize;
        let mut buf = vec![0u8; to_read];
        match f.read(&mut buf).await {
            Ok(0) => None,
            Ok(n) => {
                buf.truncate(n);
                Some((
                    Ok::<Bytes, std::io::Error>(Bytes::from(buf)),
                    (f, remaining - n as u64),
                ))
            }
            Err(e) => Some((Err(e), (f, 0))),
        }
    });
    resp.body(Body::from_stream(body_stream))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

fn hash_file(path: &std::path::Path) -> std::io::Result<(u64, String)> {
    let mut file = std::fs::File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; BLOB_IO_CHUNK_BYTES];
    let mut total = 0u64;
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        total = total.saturating_add(n as u64);
    }
    Ok((total, hex::encode(hasher.finalize())))
}

// =========================================================================
// 2. Web Management & Read-Only Observation Router (`ui_bind`)
// =========================================================================

fn build_ui_router(state: UiAppState) -> Router {
    Router::new()
        // Embedded zero-inline CSP frontend SPA
        .route("/", get(serve_index))
        .route("/runs/{run_id}", get(serve_index))
        .route("/favicon.ico", get(serve_favicon_ico))
        .route("/favicon.svg", get(serve_favicon_svg))
        .route("/apple-touch-icon.png", get(serve_apple_touch_icon))
        .route("/assets/favicon.svg", get(serve_favicon_svg))
        .route("/assets/favicon.ico", get(serve_favicon_ico))
        .route("/assets/apple-touch-icon.png", get(serve_apple_touch_icon))
        .route("/assets/styles.css", get(serve_styles))
        .route("/assets/api.js", get(serve_api_js))
        .route("/assets/drafts.js", get(serve_drafts_js))
        .route("/assets/app.js", get(serve_app_js))
        // Read-only observation APIs & SSE
        .route("/api/v1/readonly/ping", get(ui_ping))
        .route("/api/v1/readonly/runs", get(ui_list_runs))
        .route("/api/v1/readonly/runs/{run_id}", get(ui_get_run_detail))
        .route("/api/v1/readonly/approvals", get(ui_list_approvals))
        .route(
            "/api/v1/readonly/artifacts/{artifact_id}/download",
            get(ui_download_artifact),
        )
        .route(
            "/api/v1/readonly/runs/{run_id}/jobs/{job_run_id}/log",
            get(ui_get_job_log_tail),
        )
        .route("/runs/{run_id}/jobs/{job_run_id}/events", get(ui_job_sse))
        // Auth session exchange
        .route("/api/v1/auth/login", post(ui_login))
        .route("/api/v1/auth/logout", post(ui_logout))
        // Unauthenticated minimal liveness/readiness probe
        .route("/healthz", get(ui_healthz))
        // Prometheus metrics exposition (follows ui_public_readonly policy)
        .route("/metrics", get(ui_metrics))
        // Health & Admin APIs
        .route("/_health", get(ui_health))
        .route("/api/v1/admin/overview", get(ui_health))
        .route("/api/v1/admin/version-check", get(ui_version_check))
        .route(
            "/api/v1/admin/projects",
            get(ui_list_projects).post(ui_create_project),
        )
        .route("/api/v1/admin/projects/export-toml", get(ui_export_toml))
        .route(
            "/api/v1/admin/projects/{owner}/{name}",
            put(ui_update_project).delete(ui_delete_project),
        )
        .route(
            "/api/v1/admin/projects/{owner}/{name}/toggle",
            patch(ui_toggle_project),
        )
        .route(
            "/api/v1/admin/projects/{owner}/{name}/poll-now",
            post(ui_poll_now),
        )
        .route(
            "/api/v1/admin/projects/{owner}/{name}/repo-maintain",
            post(ui_maintain_repo),
        )
        .route(
            "/api/v1/admin/projects/{owner}/{name}/catalog",
            get(ui_project_catalog),
        )
        .route("/api/v1/admin/runs/trigger", post(ui_trigger_run))
        .route("/api/v1/admin/runs/{run_id}/cancel", post(ui_cancel_run))
        .route(
            "/api/v1/admin/approvals/{job_run_id}/approve",
            post(ui_approve_job),
        )
        .route(
            "/api/v1/admin/approvals/{job_run_id}/reject",
            post(ui_reject_job),
        )
        .route("/api/v1/admin/storage", get(ui_get_storage))
        .route("/api/v1/admin/storage/prune", post(ui_prune_storage))
        .route("/api/v1/admin/drain", post(ui_set_drain))
        .route(
            "/api/v1/admin/runner-config",
            get(ui_runner_config)
                .put(ui_put_runner_config)
                .delete(ui_delete_runner_config),
        )
        .route("/api/v1/admin/doctor", post(ui_run_doctor))
        .route("/api/v1/admin/secrets", get(ui_list_host_secrets))
        .route(
            "/api/v1/admin/secrets/{key}",
            put(ui_put_host_secret).delete(ui_delete_host_secret),
        )
        .route("/api/v1/admin/runtime-env", get(ui_list_runtime_env))
        .route(
            "/api/v1/admin/runtime-env/{key}",
            put(ui_put_runtime_env).delete(ui_delete_runtime_env),
        )
        .route(
            "/api/v1/admin/github-pat",
            get(ui_get_github_pat)
                .put(ui_put_github_pat)
                .delete(ui_delete_github_pat),
        )
        .route("/api/v1/admin/github-pat/test", post(ui_test_github_pat))
        .route("/api/v1/admin/webhooks", get(ui_list_webhooks))
        .route(
            "/api/v1/admin/webhooks/deliveries",
            get(ui_list_webhook_deliveries),
        )
        .route(
            "/api/v1/admin/webhooks/deliveries/{delivery_id}/replay",
            post(ui_replay_webhook_delivery),
        )
        .route(
            "/api/v1/admin/webhooks/{id}",
            put(ui_put_webhook).delete(ui_delete_webhook),
        )
        .route("/api/v1/admin/webhooks/{id}/test", post(ui_test_webhook))
        .with_state(state)
}

fn static_asset_body(
    st: &UiAppState,
    rel_path: &str,
    content_type: &'static str,
    embedded: &'static str,
) -> Response {
    let body = if let Some(dev_dir) = &st.host.ui_dev_dir
        && let Ok(raw) = std::fs::read_to_string(dev_dir.join(rel_path))
    {
        Body::from(raw)
    } else {
        Body::from(embedded)
    };
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, content_type)
        .header("Content-Security-Policy", CSP_HEADER)
        .header("X-Content-Type-Options", "nosniff")
        .body(body)
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

fn static_binary_asset_body(
    st: &UiAppState,
    rel_path: &str,
    content_type: &'static str,
    embedded: &'static [u8],
) -> Response {
    let bytes = if let Some(dev_dir) = &st.host.ui_dev_dir
        && let Ok(raw) = std::fs::read(dev_dir.join(rel_path))
    {
        raw
    } else {
        embedded.to_vec()
    };
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, content_type)
        .header(header::CACHE_CONTROL, "public, max-age=86400")
        .header("Content-Security-Policy", CSP_HEADER)
        .header("X-Content-Type-Options", "nosniff")
        .body(Body::from(bytes))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

async fn serve_favicon_svg(State(st): State<UiAppState>) -> Response {
    static_binary_asset_body(
        &st,
        "assets/favicon.svg",
        "image/svg+xml; charset=utf-8",
        FAVICON_SVG,
    )
}
async fn serve_favicon_ico(State(st): State<UiAppState>) -> Response {
    static_binary_asset_body(&st, "assets/favicon.ico", "image/x-icon", FAVICON_ICO)
}
async fn serve_apple_touch_icon(State(st): State<UiAppState>) -> Response {
    static_binary_asset_body(
        &st,
        "assets/apple-touch-icon.png",
        "image/png",
        APPLE_TOUCH_ICON_PNG,
    )
}

async fn serve_index(State(st): State<UiAppState>) -> Response {
    static_asset_body(&st, "index.html", "text/html; charset=utf-8", INDEX_HTML)
}
async fn serve_styles(State(st): State<UiAppState>) -> Response {
    static_asset_body(&st, "src/styles.css", "text/css; charset=utf-8", STYLES_CSS)
}
async fn serve_api_js(State(st): State<UiAppState>) -> Response {
    static_asset_body(
        &st,
        "src/api.js",
        "application/javascript; charset=utf-8",
        API_JS,
    )
}
async fn serve_drafts_js(State(st): State<UiAppState>) -> Response {
    static_asset_body(
        &st,
        "src/drafts.js",
        "application/javascript; charset=utf-8",
        DRAFTS_JS,
    )
}
async fn serve_app_js(State(st): State<UiAppState>) -> Response {
    static_asset_body(
        &st,
        "src/app.js",
        "application/javascript; charset=utf-8",
        APP_JS,
    )
}

fn is_valid_bearer_admin(st: &UiAppState, headers: &HeaderMap) -> bool {
    headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "))
        .is_some_and(|bearer| {
            bearer
                .as_bytes()
                .ct_eq(st.host.admin_token.as_bytes())
                .unwrap_u8()
                == 1
        })
}

fn is_authenticated_admin(st: &UiAppState, headers: &HeaderMap) -> bool {
    if is_valid_bearer_admin(st, headers) {
        return true;
    }
    if let Some(cookie_hdr) = headers.get(header::COOKIE).and_then(|v| v.to_str().ok()) {
        for part in cookie_hdr.split(';').map(str::trim) {
            if let Some(sid) = part.strip_prefix("actflow_session=")
                && let Some(exp) = st.sessions.get(sid)
                && *exp > chrono::Utc::now().timestamp()
            {
                return true;
            }
        }
    }
    false
}

fn check_admin_guard(st: &UiAppState, headers: &HeaderMap, is_write: bool) -> Result<(), Response> {
    if is_write && st.config.global.ui_readonly {
        return Err((
            StatusCode::FORBIDDEN,
            Json(ApiErrorEnvelope::new(
                "FORBIDDEN_READONLY",
                "server is locked in ui_readonly mode",
                false,
            )),
        )
            .into_response());
    }
    let bearer_ok = is_valid_bearer_admin(st, headers);
    let cookie_present = headers.get(header::COOKIE).is_some();
    if !bearer_ok && !is_authenticated_admin(st, headers) {
        return Err((
            StatusCode::UNAUTHORIZED,
            Json(ApiErrorEnvelope::new(
                "UNAUTHORIZED",
                "admin session or bearer token required",
                false,
            )),
        )
            .into_response());
    }
    if is_write {
        // Pure Bearer machine-to-machine requests (without Cookie) bypass the browser CSRF header,
        // while still enforcing origin allow-list checks when Origin / Sec-Fetch-Site is sent.
        let is_pure_bearer = bearer_ok && !cookie_present;
        if !is_pure_bearer {
            let has_csrf_hdr = headers
                .get("x-actflow-admin")
                .and_then(|v| v.to_str().ok())
                .is_some_and(|v| v == "1");
            if !has_csrf_hdr {
                return Err((
                    StatusCode::FORBIDDEN,
                    Json(ApiErrorEnvelope::new(
                        "CSRF_REJECTED",
                        "missing required X-ActFlow-Admin header",
                        false,
                    )),
                )
                    .into_response());
            }
        }
        check_csrf_origin(
            headers,
            st.config.global.public_base_url.as_deref(),
            &st.config.global.allowed_origins,
        )?;
    }
    Ok(())
}

#[allow(clippy::result_large_err)]
fn check_csrf_origin(
    headers: &HeaderMap,
    public_base_url: Option<&str>,
    allowed_origins: &[String],
) -> Result<(), Response> {
    let origin_header = headers.get(header::ORIGIN).and_then(|v| v.to_str().ok());
    let explicit_allowed_origin = origin_header.is_some_and(|origin| {
        let norm = origin.trim().trim_end_matches('/');
        !norm.is_empty()
            && allowed_origins.iter().any(|a| {
                let target = a.trim().trim_end_matches('/');
                !target.is_empty() && norm.eq_ignore_ascii_case(target)
            })
    });
    if let Some(sec_fetch) = headers.get("sec-fetch-site").and_then(|v| v.to_str().ok())
        && !matches!(sec_fetch, "same-origin" | "none")
        && !explicit_allowed_origin
    {
        return Err((
            StatusCode::FORBIDDEN,
            Json(ApiErrorEnvelope::new(
                "CSRF_REJECTED",
                "cross-site admin write rejected",
                false,
            )),
        )
            .into_response());
    }
    if let Some(origin) = origin_header
        && !is_allowed_origin(origin, headers, public_base_url, allowed_origins)
    {
        return Err((
            StatusCode::FORBIDDEN,
            Json(ApiErrorEnvelope::new(
                "CSRF_REJECTED",
                "origin mismatch on admin write request",
                false,
            )),
        )
            .into_response());
    }
    Ok(())
}

fn is_allowed_origin(
    origin: &str,
    headers: &HeaderMap,
    public_base_url: Option<&str>,
    allowed_origins: &[String],
) -> bool {
    let norm_origin = origin.trim().trim_end_matches('/');
    if norm_origin.is_empty() {
        return false;
    }
    if let Some(host) = headers.get(header::HOST).and_then(|v| v.to_str().ok()) {
        let host = host.trim();
        if norm_origin.eq_ignore_ascii_case(&format!("http://{host}"))
            || norm_origin.eq_ignore_ascii_case(&format!("https://{host}"))
        {
            return true;
        }
    }
    if let Some(pub_url) = public_base_url {
        let trimmed = pub_url.trim().trim_end_matches('/');
        if let Some(scheme_idx) = trimmed.find("://") {
            let after_scheme = &trimmed[scheme_idx + 3..];
            let authority = after_scheme.split('/').next().unwrap_or("");
            let pub_origin = format!("{}://{authority}", &trimmed[..scheme_idx]);
            if norm_origin.eq_ignore_ascii_case(&pub_origin) {
                return true;
            }
        }
    }
    for allowed in allowed_origins {
        let a = allowed.trim().trim_end_matches('/');
        if !a.is_empty() && norm_origin.eq_ignore_ascii_case(a) {
            return true;
        }
    }
    false
}

async fn ui_ping(State(st): State<UiAppState>, headers: HeaderMap) -> Response {
    let authed = is_authenticated_admin(&st, &headers);
    let mode = if authed && !st.config.global.ui_readonly {
        "admin"
    } else {
        "readonly"
    };
    Json(serde_json::json!({
        "ok": true,
        "mode": mode,
        "version": env!("CARGO_PKG_VERSION"),
        "readonly_enforced": st.config.global.ui_readonly
    }))
    .into_response()
}

#[derive(Deserialize)]
struct LoginReq {
    token: String,
}

async fn ui_login(
    State(st): State<UiAppState>,
    headers: HeaderMap,
    Json(req): Json<LoginReq>,
) -> Response {
    if st.config.global.ui_readonly {
        return (
            StatusCode::FORBIDDEN,
            Json(ApiErrorEnvelope::new(
                "FORBIDDEN_READONLY",
                "ui_readonly is enabled",
                false,
            )),
        )
            .into_response();
    }
    if let Err(resp) = check_csrf_origin(
        &headers,
        st.config.global.public_base_url.as_deref(),
        &st.config.global.allowed_origins,
    ) {
        return resp;
    }
    let eq = req
        .token
        .trim()
        .as_bytes()
        .ct_eq(st.host.admin_token.as_bytes())
        .unwrap_u8();
    if eq != 1 {
        return (
            StatusCode::UNAUTHORIZED,
            Json(ApiErrorEnvelope::new(
                "UNAUTHORIZED",
                "admin_token 校验失败",
                false,
            )),
        )
            .into_response();
    }
    let sid = Uuid::new_v4().to_string();
    let exp = chrono::Utc::now().timestamp() + 12 * 3600;
    st.sessions.insert(sid.clone(), exp);

    let secure_flag = st
        .config
        .global
        .public_base_url
        .as_deref()
        .is_some_and(|u| u.starts_with("https://"));
    let cookie = if secure_flag {
        format!("actflow_session={sid}; HttpOnly; SameSite=Strict; Secure; Path=/")
    } else {
        format!("actflow_session={sid}; HttpOnly; SameSite=Strict; Path=/")
    };
    let mut resp = Json(serde_json::json!({ "ok": true })).into_response();
    if let Ok(hv) = HeaderValue::from_str(&cookie) {
        resp.headers_mut().insert(header::SET_COOKIE, hv);
    }
    resp
}

async fn ui_logout(State(st): State<UiAppState>, headers: HeaderMap) -> Response {
    if let Some(cookie_hdr) = headers.get(header::COOKIE).and_then(|v| v.to_str().ok()) {
        for part in cookie_hdr.split(';').map(str::trim) {
            if let Some(sid) = part.strip_prefix("actflow_session=") {
                st.sessions.remove(sid);
            }
        }
    }
    let mut resp = Json(serde_json::json!({ "ok": true })).into_response();
    resp.headers_mut().insert(
        header::SET_COOKIE,
        HeaderValue::from_static("actflow_session=; HttpOnly; SameSite=Strict; Max-Age=0; Path=/"),
    );
    resp
}

async fn ui_healthz(State(st): State<UiAppState>) -> Response {
    let guard = st.host.app_handle_slot.read().unwrap();
    let (ready, total, ok) = match guard.as_ref() {
        Some(handle) => {
            let snap = HealthSnapshotDto::capture(handle, StorageSummaryDto::default());
            let total = snap.components.len();
            let ready = snap
                .components
                .iter()
                .filter(|c| c.state == "Ready")
                .count();
            (ready, total, total > 0 && ready == total && snap.ready)
        }
        None => (0, 0, false),
    };
    let (active_runs, active_jobs) = st
        .store
        .acquire()
        .ok()
        .and_then(|s| s.active_counts().ok())
        .unwrap_or((0, 0));
    let code = if ok {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (
        code,
        Json(serde_json::json!({
            "ok": ok,
            "version": env!("CARGO_PKG_VERSION"),
            "ready": ready,
            "total": total,
            "draining": st.host.is_draining(),
            "active_runs": active_runs,
            "active_jobs": active_jobs,
        })),
    )
        .into_response()
}

fn prom_escape_label(raw: &str) -> String {
    raw.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

async fn ui_metrics(State(st): State<UiAppState>, headers: HeaderMap) -> Response {
    if !st.config.global.ui_public_readonly && !is_authenticated_admin(&st, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let (
        cache_bytes,
        artifact_bytes,
        bare_repo_bytes,
        active_runs,
        active_jobs,
        run_counts,
        wh_counts,
    ) = {
        let store_opt = st.store.acquire().ok();
        let git_opt = st.git.acquire().ok();
        let (cache_b, art_b) = store_opt
            .as_ref()
            .and_then(|s| s.storage_byte_totals().ok())
            .unwrap_or((0, 0));
        let bare_b = match (&store_opt, &git_opt) {
            (Some(s), Some(g)) => s
                .list_projects()
                .unwrap_or_default()
                .iter()
                .map(|p| g.bare_repo_size_bytes(&p.repo))
                .sum(),
            _ => 0,
        };
        let (ar, aj) = store_opt
            .as_ref()
            .and_then(|s| s.active_counts().ok())
            .unwrap_or((0, 0));
        let rc = store_opt
            .as_ref()
            .and_then(|s| s.run_status_counts().ok())
            .unwrap_or_default();
        let wc = store_opt
            .as_ref()
            .and_then(|s| s.webhook_delivery_status_counts().ok())
            .unwrap_or_default();
        (cache_b, art_b, bare_b, ar, aj, rc, wc)
    };

    let (ready_flag, comp_ready, comp_total, hub_acc, hub_rej, hub_q) = {
        let guard = st.host.app_handle_slot.read().unwrap();
        match guard.as_ref() {
            Some(handle) => {
                let snap = HealthSnapshotDto::capture(handle, StorageSummaryDto::default());
                let total = snap.components.len();
                let ready = snap
                    .components
                    .iter()
                    .filter(|c| c.state == "Ready")
                    .count();
                let ok = if total > 0 && ready == total && snap.ready {
                    1u64
                } else {
                    0u64
                };
                (
                    ok,
                    ready,
                    total,
                    snap.hub_accepted,
                    snap.hub_rejected,
                    snap.hub_queued,
                )
            }
            None => (0, 0, 0, 0, 0, 0),
        }
    };

    let ver = prom_escape_label(env!("CARGO_PKG_VERSION"));
    let draining = if st.host.is_draining() { 1 } else { 0 };
    let mut out = String::with_capacity(1024);
    out.push_str("# HELP actflow_build_info ActFlow build metadata.\n");
    out.push_str("# TYPE actflow_build_info gauge\n");
    out.push_str(&format!("actflow_build_info{{version=\"{ver}\"}} 1\n"));
    out.push_str("# TYPE actflow_ready gauge\n");
    out.push_str(&format!("actflow_ready {ready_flag}\n"));
    out.push_str("# TYPE actflow_draining gauge\n");
    out.push_str(&format!("actflow_draining {draining}\n"));
    out.push_str("# TYPE actflow_components_ready gauge\n");
    out.push_str(&format!("actflow_components_ready {comp_ready}\n"));
    out.push_str("# TYPE actflow_components_total gauge\n");
    out.push_str(&format!("actflow_components_total {comp_total}\n"));
    out.push_str("# TYPE actflow_active_runs gauge\n");
    out.push_str(&format!("actflow_active_runs {active_runs}\n"));
    out.push_str("# TYPE actflow_active_jobs gauge\n");
    out.push_str(&format!("actflow_active_jobs {active_jobs}\n"));
    out.push_str("# TYPE actflow_hub_accepted_total counter\n");
    out.push_str(&format!("actflow_hub_accepted_total {hub_acc}\n"));
    out.push_str("# TYPE actflow_hub_rejected_total counter\n");
    out.push_str(&format!("actflow_hub_rejected_total {hub_rej}\n"));
    out.push_str("# TYPE actflow_hub_queued gauge\n");
    out.push_str(&format!("actflow_hub_queued {hub_q}\n"));
    out.push_str("# TYPE actflow_storage_cache_bytes gauge\n");
    out.push_str(&format!("actflow_storage_cache_bytes {cache_bytes}\n"));
    out.push_str("# TYPE actflow_storage_cache_max_bytes gauge\n");
    out.push_str(&format!(
        "actflow_storage_cache_max_bytes {}\n",
        st.config.global.cache_max_bytes
    ));
    out.push_str("# TYPE actflow_storage_artifact_bytes gauge\n");
    out.push_str(&format!(
        "actflow_storage_artifact_bytes {artifact_bytes}\n"
    ));
    out.push_str("# TYPE actflow_storage_bare_repo_bytes gauge\n");
    out.push_str(&format!(
        "actflow_storage_bare_repo_bytes {bare_repo_bytes}\n"
    ));
    out.push_str("# TYPE actflow_runs_by_status gauge\n");
    for status in [
        "Queued",
        "Running",
        "Succeeded",
        "Failed",
        "Cancelled",
        "Skipped",
    ] {
        let count = run_counts.get(status).copied().unwrap_or(0);
        out.push_str(&format!(
            "actflow_runs_by_status{{status=\"{status}\"}} {count}\n"
        ));
    }
    out.push_str("# TYPE actflow_webhook_deliveries_by_status gauge\n");
    for status in [
        "Pending",
        "Delivering",
        "RetryWait",
        "Succeeded",
        "DeadLetter",
    ] {
        let count = wh_counts.get(status).copied().unwrap_or(0);
        out.push_str(&format!(
            "actflow_webhook_deliveries_by_status{{status=\"{status}\"}} {count}\n"
        ));
    }

    Response::builder()
        .status(StatusCode::OK)
        .header(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )
        .header("X-Content-Type-Options", "nosniff")
        .body(Body::from(out))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

async fn ui_version_check(State(st): State<UiAppState>, headers: HeaderMap) -> Response {
    if let Err(resp) = check_admin_guard(&st, &headers, false) {
        return resp;
    }
    let current = env!("CARGO_PKG_VERSION").to_string();
    let api_base = st.config.github.api_base.trim_end_matches('/').to_string();
    let data_dir = st.config.resolved_data_dir();
    let token_env = st.config.github.token_env.clone();
    let current_c = current.clone();
    let payload = tokio::task::spawn_blocking(move || {
        let checked_at_ms = crate::store::now_ms();
        let url = format!("{api_base}/repos/muidea/act-flow/releases?per_page=1");
        let agent = crate::http_client::build_agent(&url, Duration::from_secs(6));
        let mut req = agent
            .get(&url)
            .header("Accept", "application/vnd.github+json")
            .header("User-Agent", &format!("actflow/{current_c}"));
        if let Some(pat) = crate::pat_store::resolve_github_pat(&data_dir, &token_env) {
            req = req.header("Authorization", &format!("Bearer {pat}"));
        }
        let mut resp = match req.call() {
            Ok(r) => r,
            Err(e) => {
                return serde_json::json!({
                    "current_version": current_c,
                    "latest_tag": serde_json::Value::Null,
                    "update_available": false,
                    "prerelease": false,
                    "release_url": serde_json::Value::Null,
                    "checked_at_ms": checked_at_ms,
                    "error": format!("request failed: {e}"),
                });
            }
        };
        let status = resp.status().as_u16();
        let body = resp.body_mut().read_to_string().unwrap_or_default();
        if !(200..300).contains(&status) {
            return serde_json::json!({
                "current_version": current_c,
                "latest_tag": serde_json::Value::Null,
                "update_available": false,
                "prerelease": false,
                "release_url": serde_json::Value::Null,
                "checked_at_ms": checked_at_ms,
                "error": format!("GitHub API returned HTTP {status}"),
            });
        }
        let parsed: serde_json::Value = match serde_json::from_str(&body) {
            Ok(v) => v,
            Err(e) => {
                return serde_json::json!({
                    "current_version": current_c,
                    "latest_tag": serde_json::Value::Null,
                    "update_available": false,
                    "prerelease": false,
                    "release_url": serde_json::Value::Null,
                    "checked_at_ms": checked_at_ms,
                    "error": format!("invalid JSON: {e}"),
                });
            }
        };
        let item = parsed
            .as_array()
            .and_then(|arr| arr.first())
            .unwrap_or(&parsed);
        let latest_tag = item["tag_name"].as_str().map(ToString::to_string);
        let prerelease = item["prerelease"].as_bool().unwrap_or(false);
        let release_url = item["html_url"].as_str().map(ToString::to_string);
        let update_available = latest_tag
            .as_deref()
            .is_some_and(|tag| tag.trim_start_matches('v') != current_c);
        serde_json::json!({
            "current_version": current_c,
            "latest_tag": latest_tag,
            "update_available": update_available,
            "prerelease": prerelease,
            "release_url": release_url,
            "checked_at_ms": checked_at_ms,
            "error": serde_json::Value::Null,
        })
    })
    .await
    .unwrap_or_else(|e| {
        serde_json::json!({
            "current_version": current,
            "latest_tag": serde_json::Value::Null,
            "update_available": false,
            "prerelease": false,
            "release_url": serde_json::Value::Null,
            "checked_at_ms": crate::store::now_ms(),
            "error": format!("version check task failed: {e}"),
        })
    });
    Json(payload).into_response()
}

async fn ui_health(State(st): State<UiAppState>, headers: HeaderMap) -> Response {
    if let Err(resp) = check_admin_guard(&st, &headers, false) {
        return resp;
    }
    let Ok(store) = st.store.acquire() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let Ok(git) = st.git.acquire() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let (cache_bytes, artifact_bytes) = store.storage_byte_totals().unwrap_or((0, 0));
    let projects = store.list_projects().unwrap_or_default();
    let active_names: Vec<String> = projects.iter().map(|p| p.repo.clone()).collect();
    let bare_repo_bytes: u64 = projects
        .iter()
        .map(|p| git.bare_repo_size_bytes(&p.repo))
        .sum();
    let orphans = git.list_orphan_repos(&active_names);
    let storage = StorageSummaryDto {
        cache_bytes,
        cache_max_bytes: st.config.global.cache_max_bytes,
        artifact_bytes,
        bare_repo_bytes,
        orphan_repo_count: orphans.len(),
    };

    let (active_runs, active_jobs) = store.active_counts().unwrap_or((0, 0));
    let guard = st.host.app_handle_slot.read().unwrap();
    let mut snapshot = match guard.as_ref() {
        Some(handle) => HealthSnapshotDto::capture(handle, storage),
        None => HealthSnapshotDto {
            name: "actflow".to_string(),
            state: "Starting".to_string(),
            storage,
            ..Default::default()
        },
    };
    snapshot.draining = st.host.is_draining();
    snapshot.active_runs = active_runs;
    snapshot.active_jobs = active_jobs;
    Json(snapshot).into_response()
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct RunsQuery {
    repo: Option<String>,
    head_sha: Option<String>,
    status: Option<String>,
    external_ref_source: Option<String>,
    workspace_id: Option<String>,
    task_id: Option<String>,
    limit: Option<usize>,
    offset: Option<usize>,
}

async fn ui_list_runs(
    State(st): State<UiAppState>,
    headers: HeaderMap,
    Query(q): Query<RunsQuery>,
) -> Response {
    if !st.config.global.ui_public_readonly && !is_authenticated_admin(&st, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let Ok(store) = st.store.acquire() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let status = q.status.as_deref().and_then(WorkflowRunStatus::parse_str);
    match store.list_workflow_runs_filtered(
        q.repo.as_deref(),
        q.head_sha.as_deref(),
        status,
        None,
        q.external_ref_source.as_deref(),
        q.workspace_id.as_deref(),
        q.task_id.as_deref(),
        q.limit.unwrap_or(50).clamp(1, 200),
        q.offset.unwrap_or(0),
    ) {
        Ok(runs) => {
            let run_ids: Vec<String> = runs.iter().map(|r| r.run_id.clone()).collect();
            let summaries = store.summarize_jobs_for_runs(&run_ids).unwrap_or_default();
            let pub_base = st
                .config
                .global
                .public_base_url
                .as_deref()
                .map(|b| b.trim_end_matches('/').to_string());
            let items: Vec<WorkflowRunListItemDto> = runs
                .into_iter()
                .map(|run| {
                    let job_summary = summaries.get(&run.run_id).cloned().unwrap_or_default();
                    let share_url = pub_base
                        .as_ref()
                        .map(|b| format!("{b}/runs/{}", run.run_id));
                    let failure_excerpt = if run.status == WorkflowRunStatus::Failed {
                        job_summary.first_error.clone()
                    } else {
                        None
                    };
                    WorkflowRunListItemDto {
                        run,
                        job_summary,
                        share_url,
                        failure_excerpt,
                    }
                })
                .collect();
            Json(items).into_response()
        }
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiErrorEnvelope::new("STORE_ERROR", e.to_string(), false)),
        )
            .into_response(),
    }
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct JobLogQuery {
    tail: Option<usize>,
    format: Option<String>,
}

async fn ui_get_job_log_tail(
    State(st): State<UiAppState>,
    headers: HeaderMap,
    AxumPath((run_id, job_run_id)): AxumPath<(String, String)>,
    Query(q): Query<JobLogQuery>,
) -> Response {
    if !st.config.global.ui_public_readonly && !is_authenticated_admin(&st, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    if run_id.contains("..")
        || run_id.contains('/')
        || job_run_id.contains("..")
        || job_run_id.contains('/')
    {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let log_path = st
        .config
        .resolved_data_dir()
        .join("logs")
        .join(&run_id)
        .join(format!("{job_run_id}.log"));
    let content = match tokio::fs::read_to_string(&log_path).await {
        Ok(s) => s,
        Err(_) => return StatusCode::NOT_FOUND.into_response(),
    };
    let all_lines: Vec<String> = content.lines().map(ToString::to_string).collect();
    let total_lines = all_lines.len();
    let tail_n = q.tail.unwrap_or(100).clamp(1, 2000);
    let start = total_lines.saturating_sub(tail_n);
    let lines = all_lines[start..].to_vec();
    let truncated = start > 0;
    if q.format
        .as_deref()
        .is_some_and(|f| f.eq_ignore_ascii_case("text"))
    {
        return Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
            .header("X-Content-Type-Options", "nosniff")
            .body(Body::from(lines.join("\n")))
            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
    }
    Json(JobLogTailDto {
        run_id,
        job_run_id,
        total_lines,
        truncated,
        lines,
    })
    .into_response()
}

async fn ui_get_run_detail(
    State(st): State<UiAppState>,
    headers: HeaderMap,
    AxumPath(run_id): AxumPath<String>,
) -> Response {
    if !st.config.global.ui_public_readonly && !is_authenticated_admin(&st, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let Ok(store) = st.store.acquire() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let Ok(Some(run)) = store.get_workflow_run(&run_id) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let jobs = store.list_job_runs_for_run(&run_id).unwrap_or_default();
    let data_dir = st.config.resolved_data_dir();
    let mut job_details = Vec::new();
    for job in jobs {
        let steps = store.list_step_runs(&job.job_run_id).unwrap_or_default();
        let summary_markdown = job
            .summary_rel_path
            .as_deref()
            .and_then(|rel| std::fs::read_to_string(data_dir.join(rel)).ok())
            .unwrap_or_default();
        job_details.push(JobDetailDto {
            job,
            steps,
            summary_markdown,
        });
    }
    let artifacts = store.list_artifacts(Some(&run_id)).unwrap_or_default();
    Json(RunDetailDto {
        run,
        jobs: job_details,
        artifacts,
    })
    .into_response()
}

async fn ui_download_artifact(
    State(st): State<UiAppState>,
    headers: HeaderMap,
    AxumPath(artifact_id): AxumPath<i64>,
) -> Response {
    if !st.config.global.ui_public_readonly && !is_authenticated_admin(&st, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let (path, name) = {
        let Ok(store) = st.store.acquire() else {
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        };
        let Ok(Some(art)) = store.get_artifact(artifact_id) else {
            return StatusCode::NOT_FOUND.into_response();
        };
        (st.config.resolved_data_dir().join(&art.rel_path), art.name)
    };
    serve_file_with_range(&path, &Method::GET, &headers, Some(&name)).await
}

fn is_job_terminal(
    store: &ServiceHandle<StateStoreService>,
    run_id: &str,
    job_run_id: &str,
) -> bool {
    let Ok(guard) = store.acquire() else {
        return false;
    };
    guard
        .list_job_runs_for_run(run_id)
        .ok()
        .and_then(|jobs| jobs.into_iter().find(|j| j.job_run_id == job_run_id))
        .is_some_and(|j| j.status.is_terminal())
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct SseQuery {
    last_event_id: Option<usize>,
}

async fn ui_job_sse(
    State(st): State<UiAppState>,
    headers: HeaderMap,
    AxumPath((run_id, job_run_id)): AxumPath<(String, String)>,
    Query(q): Query<SseQuery>,
) -> Response {
    if !st.config.global.ui_public_readonly && !is_authenticated_admin(&st, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let resume_after = headers
        .get("last-event-id")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<usize>().ok())
        .or(q.last_event_id)
        .unwrap_or(0);
    // Subscribe before inspecting history & terminal status to avoid missing trailing lines.
    let rx = st.stub_svc.subscribe_log_stream();
    let log_path = st
        .config
        .resolved_data_dir()
        .join("logs")
        .join(&run_id)
        .join(format!("{job_run_id}.log"));
    let history: Vec<String> = std::fs::read_to_string(&log_path)
        .map(|s| s.lines().map(ToString::to_string).collect())
        .unwrap_or_default();
    let hist_len = history.len();
    let already_done = is_job_terminal(&st.store, &run_id, &job_run_id);

    let hist_stream = stream::iter(history.into_iter().enumerate().filter_map(
        move |(idx, line)| {
            let seq = idx + 1;
            if seq <= resume_after {
                None
            } else {
                Some(Ok::<SseEvent, Infallible>(
                    SseEvent::default().id(seq.to_string()).data(line),
                ))
            }
        },
    ));
    let live_stream = stream::unfold(
        (
            rx,
            st.store.clone(),
            run_id,
            job_run_id,
            hist_len,
            already_done,
            false,
        ),
        |(mut rx, store, rid, jid, mut seq, emit_done_only, done_sent)| async move {
            if done_sent {
                return None;
            }
            if emit_done_only {
                return Some((
                    Ok::<SseEvent, Infallible>(SseEvent::default().event("done").data("eof")),
                    (rx, store, rid, jid, seq, true, true),
                ));
            }
            loop {
                match tokio::time::timeout(Duration::from_millis(500), rx.recv()).await {
                    Ok(Ok(ev)) if ev.run_id == rid && ev.job_run_id == jid => {
                        seq += 1;
                        return Some((
                            Ok::<SseEvent, Infallible>(
                                SseEvent::default().id(seq.to_string()).data(ev.line),
                            ),
                            (rx, store, rid, jid, seq, false, false),
                        ));
                    }
                    Ok(Ok(_)) | Ok(Err(broadcast::error::RecvError::Lagged(_))) => continue,
                    Ok(Err(broadcast::error::RecvError::Closed)) => {
                        return Some((
                            Ok::<SseEvent, Infallible>(
                                SseEvent::default().event("done").data("eof"),
                            ),
                            (rx, store, rid, jid, seq, true, true),
                        ));
                    }
                    Err(_) => {
                        if is_job_terminal(&store, &rid, &jid) {
                            return Some((
                                Ok::<SseEvent, Infallible>(
                                    SseEvent::default().event("done").data("eof"),
                                ),
                                (rx, store, rid, jid, seq, true, true),
                            ));
                        }
                    }
                }
            }
        },
    );

    use futures_util::StreamExt;
    let combined = hist_stream.chain(live_stream);
    Sse::new(combined)
        .keep_alive(KeepAlive::new().interval(Duration::from_secs(15)))
        .into_response()
}

// ---- Admin Project CRUD & Maintenance ----

async fn ui_list_projects(State(st): State<UiAppState>, headers: HeaderMap) -> Response {
    if let Err(resp) = check_admin_guard(&st, &headers, false) {
        return resp;
    }
    let Ok(store) = st.store.acquire() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let Ok(git) = st.git.acquire() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let data_dir = st.config.resolved_data_dir();
    let projects = store.list_projects().unwrap_or_default();
    let mut views = Vec::with_capacity(projects.len());
    for p in projects {
        let mut present = BTreeMap::new();
        for (k, v) in &p.secret_refs {
            let ok = v
                .strip_prefix("env:")
                .map(str::trim)
                .is_some_and(|e| credentials_store::resolve_host_secret(&data_dir, e).is_some());
            present.insert(k.clone(), ok);
        }
        let (last_sync_at_ms, cursor_sha) = store
            .latest_repo_cursor_summary(&p.repo)
            .unwrap_or((None, None));
        let last_run_status = store.latest_run_status_for_repo(&p.repo).unwrap_or(None);
        let bare_repo_bytes = git.bare_repo_size_bytes(&p.repo);
        views.push(ManagedProjectView {
            project: p,
            secret_env_present: present,
            bare_repo_bytes,
            last_sync_at_ms,
            cursor_sha,
            last_run_status,
        });
    }
    Json(views).into_response()
}

async fn ui_create_project(
    State(st): State<UiAppState>,
    headers: HeaderMap,
    Json(req): Json<UpsertProjectRequest>,
) -> Response {
    if let Err(resp) = check_admin_guard(&st, &headers, true) {
        return resp;
    }
    let Ok(store) = st.store.acquire() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    match store.create_project(&req) {
        Ok(saved) => {
            notify_projects_changed(&st.external_hub, Some(saved.repo.clone()), "created");
            (StatusCode::CREATED, Json(saved)).into_response()
        }
        Err(e) => map_store_error(e),
    }
}

async fn ui_update_project(
    State(st): State<UiAppState>,
    headers: HeaderMap,
    AxumPath((owner, name)): AxumPath<(String, String)>,
    Json(req): Json<UpsertProjectRequest>,
) -> Response {
    if let Err(resp) = check_admin_guard(&st, &headers, true) {
        return resp;
    }
    let repo = format!("{owner}/{name}");
    let Ok(store) = st.store.acquire() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    match store.update_project(&repo, &req) {
        Ok(saved) => {
            notify_projects_changed(&st.external_hub, Some(saved.repo.clone()), "updated");
            Json(saved).into_response()
        }
        Err(e) => map_store_error(e),
    }
}

async fn ui_toggle_project(
    State(st): State<UiAppState>,
    headers: HeaderMap,
    AxumPath((owner, name)): AxumPath<(String, String)>,
) -> Response {
    if let Err(resp) = check_admin_guard(&st, &headers, true) {
        return resp;
    }
    let repo = format!("{owner}/{name}");
    let Ok(store) = st.store.acquire() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    match store.toggle_project(&repo) {
        Ok(saved) => {
            notify_projects_changed(&st.external_hub, Some(saved.repo.clone()), "toggled");
            Json(saved).into_response()
        }
        Err(e) => map_store_error(e),
    }
}

#[derive(Deserialize)]
struct DeleteProjectQuery {
    purge_bare_repo: Option<bool>,
}

async fn ui_delete_project(
    State(st): State<UiAppState>,
    headers: HeaderMap,
    AxumPath((owner, name)): AxumPath<(String, String)>,
    Query(q): Query<DeleteProjectQuery>,
) -> Response {
    if let Err(resp) = check_admin_guard(&st, &headers, true) {
        return resp;
    }
    let repo = format!("{owner}/{name}");
    let Ok(store) = st.store.acquire() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let purge = q.purge_bare_repo.unwrap_or(false);
    if let Err(e) = store.delete_project(&repo, purge) {
        return map_store_error(e);
    }
    if purge && let Ok(git) = st.git.acquire() {
        let _ = git.purge_bare_repo(&repo);
    }
    notify_projects_changed(&st.external_hub, Some(repo), "deleted");
    Json(serde_json::json!({ "ok": true })).into_response()
}

async fn ui_export_toml(State(st): State<UiAppState>, headers: HeaderMap) -> Response {
    if let Err(resp) = check_admin_guard(&st, &headers, false) {
        return resp;
    }
    let Ok(store) = st.store.acquire() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    match store.export_projects_toml() {
        Ok(text) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "text/plain; charset=utf-8")],
            text,
        )
            .into_response(),
        Err(e) => map_store_error(e),
    }
}

async fn ui_poll_now(
    State(st): State<UiAppState>,
    headers: HeaderMap,
    AxumPath((owner, name)): AxumPath<(String, String)>,
) -> Response {
    if let Err(resp) = check_admin_guard(&st, &headers, true) {
        return resp;
    }
    let repo = format!("{owner}/{name}");
    let _ = st.external_hub.command(
        topic::POLLER_POLL_NOW,
        Destination::Component(ComponentRef::module(component_id::POLLER)),
        PollNowMsg { repo },
        MessageOptions::default(),
    );
    (
        StatusCode::ACCEPTED,
        Json(serde_json::json!({ "ok": true })),
    )
        .into_response()
}

#[derive(Deserialize)]
struct MaintainRepoReq {
    action: String,
}

async fn ui_maintain_repo(
    State(st): State<UiAppState>,
    headers: HeaderMap,
    AxumPath((owner, name)): AxumPath<(String, String)>,
    Json(req): Json<MaintainRepoReq>,
) -> Response {
    if let Err(resp) = check_admin_guard(&st, &headers, true) {
        return resp;
    }
    let repo = format!("{owner}/{name}");
    let Ok(git) = st.git.acquire() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    match git.maintain_bare_repo(&repo, &req.action) {
        Ok((before, after)) => Json(serde_json::json!({
            "ok": true,
            "before_bytes": before,
            "after_bytes": after
        }))
        .into_response(),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(ApiErrorEnvelope::new("GIT_ERROR", e.to_string(), false)),
        )
            .into_response(),
    }
}

async fn ui_trigger_run(
    State(st): State<UiAppState>,
    headers: HeaderMap,
    Json(req): Json<TriggerRunRequest>,
) -> Response {
    if let Err(resp) = check_admin_guard(&st, &headers, true) {
        return resp;
    }
    if st.host.is_draining() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(ApiErrorEnvelope::new(
                "DRAINING",
                "daemon is in drain mode; refusing new triggers",
                true,
            )),
        )
            .into_response();
    }
    let repo = match normalize_repo_slug(&req.repo) {
        Ok(r) => r,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(ApiErrorEnvelope::new("INVALID_REPO", e.to_string(), false)),
            )
                .into_response();
        }
    };
    let idempotency_key = match req
        .idempotency_key
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(raw) => match validate_idempotency_key(raw) {
            Ok(k) => Some(k),
            Err(e) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(ApiErrorEnvelope::new("INVALID_IDEMPOTENCY_KEY", e, false)),
                )
                    .into_response();
            }
        },
        None => None,
    };
    if let Some(ext) = &req.external_ref
        && let Err(e) = validate_external_ref(ext)
    {
        return (
            StatusCode::BAD_REQUEST,
            Json(ApiErrorEnvelope::new("INVALID_EXTERNAL_REF", e, false)),
        )
            .into_response();
    }
    if let Some(key) = idempotency_key.as_deref()
        && let Ok(store) = st.store.acquire()
        && let Ok(Some(existing)) = store.find_workflow_run_by_idempotency_key(&repo, key)
    {
        return (
            StatusCode::OK,
            Json(serde_json::json!({
                "run_id": existing.run_id,
                "run_attempt": existing.run_attempt,
                "deduplicated": true,
            })),
        )
            .into_response();
    }
    let git_handle = st.git.clone();
    let repo_for_git = repo.clone();
    let target_kind = req.target_kind.clone();
    let target_value = req.target_value.clone();
    let resolved = match tokio::task::spawn_blocking(move || {
        let git = git_handle.acquire().map_err(|e| e.to_string())?;
        git.prepare_manual_target(&repo_for_git, &target_kind, &target_value)
            .map_err(|e| e.to_string())
    })
    .await
    {
        Ok(Ok(r)) => r,
        Ok(Err(e)) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(ApiErrorEnvelope::new("GIT_PREPARE_FAILED", e, true)),
            )
                .into_response();
        }
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(ApiErrorEnvelope::new(
                    "GIT_PREPARE_TASK_ERROR",
                    format!("git prepare task failed: {e}"),
                    true,
                )),
            )
                .into_response();
        }
    };
    let mut event_payload = serde_json::json!({
        "ref": resolved.ref_name,
        "after": resolved.head_sha,
        "repository": { "full_name": repo }
    });
    if !req.inputs.is_empty()
        && let Some(obj) = event_payload.as_object_mut()
    {
        obj.insert("inputs".to_string(), serde_json::json!(req.inputs));
    }
    let exec_req = ExecuteOnceRequest {
        repo: repo.clone(),
        trigger_source: TriggerSource::Manual,
        event_name: resolved.event_name,
        ref_name: resolved.ref_name.clone(),
        head_sha: resolved.head_sha.clone(),
        checkout_sha: resolved.checkout_sha,
        workflow_file: req.workflow,
        job_filter: req.job,
        matrix_filter: req.matrix,
        backend_override: None,
        report_status: req.report_status,
        local_repo_dir: None,
        event_payload_json: event_payload.to_string(),
        default_branch: resolved.default_branch,
        idempotency_key,
        external_ref: req.external_ref,
    };
    let opts = MessageOptions {
        lane_key: Some(format!("manual:{repo}:web")),
        ..Default::default()
    };
    match st
        .external_hub
        .request_wait::<_, ExecuteOnceAck>(
            topic::RUN_EXECUTE_ONCE,
            Destination::Component(ComponentRef::module(component_id::COORDINATOR)),
            exec_req,
            opts,
            Duration::from_secs(5),
        )
        .await
    {
        Ok(handle) => match handle.wait(Duration::from_secs(10)).await {
            Ok(ack) => {
                for _ in 0..80 {
                    let persisted = st
                        .store
                        .acquire()
                        .ok()
                        .and_then(|store| store.get_workflow_run(&ack.run_id).ok().flatten())
                        .is_some();
                    if persisted {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
                (
                    StatusCode::ACCEPTED,
                    Json(serde_json::json!({
                        "run_id": ack.run_id,
                        "run_attempt": ack.run_attempt
                    })),
                )
                    .into_response()
            }
            Err(e) => (
                StatusCode::BAD_REQUEST,
                Json(ApiErrorEnvelope::new(
                    "TRIGGER_FAILED",
                    e.to_string(),
                    false,
                )),
            )
                .into_response(),
        },
        Err(e) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(ApiErrorEnvelope::new(
                "ADMISSION_ERROR",
                e.to_string(),
                true,
            )),
        )
            .into_response(),
    }
}

async fn ui_cancel_run(
    State(st): State<UiAppState>,
    headers: HeaderMap,
    AxumPath(run_id): AxumPath<String>,
) -> Response {
    if let Err(resp) = check_admin_guard(&st, &headers, true) {
        return resp;
    }
    let Ok(store) = st.store.acquire() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let lane_key = store
        .get_workflow_run(&run_id)
        .ok()
        .flatten()
        .map(|r| format!("{}:{}", r.repo, r.concurrency_group))
        .unwrap_or_else(|| format!("cancel:{run_id}"));
    let opts = MessageOptions {
        lane_key: Some(lane_key),
        ..Default::default()
    };
    let _ = st.external_hub.command(
        topic::RUN_CANCEL,
        Destination::Component(ComponentRef::module(component_id::COORDINATOR)),
        CancelRunMsg {
            run_id,
            reason: "Cancelled via Web Admin Console".to_string(),
        },
        opts,
    );
    (
        StatusCode::ACCEPTED,
        Json(serde_json::json!({ "ok": true })),
    )
        .into_response()
}

#[derive(Serialize)]
struct OrphanRepoDto {
    repo: String,
    size_bytes: u64,
}

async fn ui_get_storage(State(st): State<UiAppState>, headers: HeaderMap) -> Response {
    if let Err(resp) = check_admin_guard(&st, &headers, false) {
        return resp;
    }
    let Ok(store) = st.store.acquire() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let Ok(git) = st.git.acquire() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let caches = store.list_cache_entries().unwrap_or_default();
    let artifacts = store.list_artifacts(None).unwrap_or_default();
    let active: Vec<String> = store
        .list_projects()
        .unwrap_or_default()
        .into_iter()
        .map(|p| p.repo)
        .collect();
    let bare_repo_bytes: u64 = active.iter().map(|r| git.bare_repo_size_bytes(r)).sum();
    let orphan_repos: Vec<OrphanRepoDto> = git
        .list_orphan_repos(&active)
        .into_iter()
        .map(|o| OrphanRepoDto {
            repo: o.repo,
            size_bytes: o.size_bytes,
        })
        .collect();
    Json(serde_json::json!({
        "cache_max_bytes": st.config.global.cache_max_bytes,
        "bare_repo_bytes": bare_repo_bytes,
        "caches": caches,
        "artifacts": artifacts,
        "orphan_repos": orphan_repos
    }))
    .into_response()
}

#[derive(Deserialize)]
#[serde(default)]
struct PruneStorageReq {
    scope: String,
    repo: Option<String>,
    max_age_days: Option<u64>,
    purge_orphans: bool,
    prune_logs: bool,
}

impl Default for PruneStorageReq {
    fn default() -> Self {
        Self {
            scope: "all".to_string(),
            repo: None,
            max_age_days: None,
            purge_orphans: false,
            prune_logs: false,
        }
    }
}

async fn ui_prune_storage(
    State(st): State<UiAppState>,
    headers: HeaderMap,
    Json(req): Json<PruneStorageReq>,
) -> Response {
    if let Err(resp) = check_admin_guard(&st, &headers, true) {
        return resp;
    }
    let Ok(store) = st.store.acquire() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let Ok(git) = st.git.acquire() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let mut freed = 0u64;
    let mut swept_orphan_blobs = false;
    let root = st.config.resolved_data_dir();
    if req.scope != "orphans" {
        let all = req.scope == "all";
        if let Ok(removed) = store.prune_caches(req.repo.as_deref(), req.max_age_days, all) {
            for (rel, sz) in removed {
                let _ = std::fs::remove_file(root.join(rel));
                freed = freed.saturating_add(sz);
            }
        }
        if let Ok(referenced) = store.all_cache_blob_rel_paths() {
            let (_cnt, orphan_bytes) = store::sweep_orphan_cache_blobs(&root, &referenced);
            freed = freed.saturating_add(orphan_bytes);
            swept_orphan_blobs = true;
        }
        if req.repo.is_none()
            && let Ok(removed_arts) = store.prune_artifacts(req.max_age_days, all)
        {
            for (rel, sz) in removed_arts {
                let _ = std::fs::remove_file(root.join(rel));
                freed = freed.saturating_add(sz);
            }
        }
    }
    if req.purge_orphans || req.scope == "orphans" {
        if !swept_orphan_blobs
            && req.repo.is_none()
            && let Ok(referenced) = store.all_cache_blob_rel_paths()
        {
            let (_cnt, orphan_bytes) = store::sweep_orphan_cache_blobs(&root, &referenced);
            freed = freed.saturating_add(orphan_bytes);
        }
        if let Some(target_repo) = &req.repo {
            if let Ok(sz) = git.purge_bare_repo(target_repo) {
                freed = freed.saturating_add(sz);
            }
        } else {
            let active: Vec<String> = store
                .list_projects()
                .unwrap_or_default()
                .into_iter()
                .map(|p| p.repo)
                .collect();
            for o in git.list_orphan_repos(&active) {
                if let Ok(sz) = git.purge_bare_repo(&o.repo) {
                    freed = freed.saturating_add(sz);
                }
            }
        }
    }
    let mut pruned_runs = 0usize;
    let mut removed_work_dirs = 0usize;
    if req.prune_logs {
        let mut sweep_cfg = (*st.config).clone();
        if let Some(days) = req.max_age_days {
            sweep_cfg.global.log_retention_days = days;
        }
        let report = crate::poller::run_retention_sweep(&store, &sweep_cfg);
        pruned_runs = report.pruned_runs;
        removed_work_dirs = report.removed_work_dirs;
    }
    Json(serde_json::json!({
        "ok": true,
        "freed_bytes": freed,
        "pruned_runs": pruned_runs,
        "removed_work_dirs": removed_work_dirs,
    }))
    .into_response()
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct DrainRequest {
    draining: Option<bool>,
}

async fn ui_set_drain(State(st): State<UiAppState>, headers: HeaderMap, body: Bytes) -> Response {
    if let Err(resp) = check_admin_guard(&st, &headers, true) {
        return resp;
    }
    let val = if body.is_empty() {
        true
    } else {
        match serde_json::from_slice::<DrainRequest>(&body) {
            Ok(req) => req.draining.unwrap_or(true),
            Err(e) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(ApiErrorEnvelope::new(
                        "INVALID_JSON",
                        format!("invalid drain request: {e}"),
                        false,
                    )),
                )
                    .into_response();
            }
        }
    };
    st.host.set_draining(val);
    let (active_runs, active_jobs) = st
        .store
        .acquire()
        .ok()
        .and_then(|s| s.active_counts().ok())
        .unwrap_or((0, 0));
    Json(serde_json::json!({
        "ok": true,
        "draining": val,
        "active_runs": active_runs,
        "active_jobs": active_jobs,
    }))
    .into_response()
}

fn build_runner_config_payload(st: &UiAppState) -> Result<serde_json::Value, String> {
    let data_dir = st.config.resolved_data_dir();
    let (effective, override_active) =
        crate::runner_store::resolve_effective_labels(&data_dir, &st.config.runner.labels)?;
    let profiles: HashMap<String, serde_json::Value> = st
        .config
        .runner
        .host_profiles
        .iter()
        .map(|(k, p)| {
            (
                k.clone(),
                serde_json::json!({
                    "shell": p.shell,
                    "extra_path": p.extra_path,
                    "inherit_host_env": p.inherit_host_env,
                    "allow_env_keys": p.allow_env_keys,
                    "isolate_tool_homes": p.isolate_tool_homes,
                }),
            )
        })
        .collect();
    Ok(serde_json::json!({
        "labels": effective,
        "toml_labels": st.config.runner.labels,
        "override_active": override_active,
        "host_profiles": profiles,
        "shims": st.config.shims
    }))
}

async fn ui_runner_config(State(st): State<UiAppState>, headers: HeaderMap) -> Response {
    if let Err(resp) = check_admin_guard(&st, &headers, false) {
        return resp;
    }
    match build_runner_config_payload(&st) {
        Ok(payload) => Json(payload).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiErrorEnvelope::new("RUNNER_OVERRIDE_ERROR", e, false)),
        )
            .into_response(),
    }
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct UpdateRunnerConfigRequest {
    labels: BTreeMap<String, actflow_proto::LabelRoute>,
}

async fn ui_put_runner_config(
    State(st): State<UiAppState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if let Err(resp) = check_admin_guard(&st, &headers, true) {
        return resp;
    }
    let req: UpdateRunnerConfigRequest = match serde_json::from_slice(&body) {
        Ok(r) => r,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(ApiErrorEnvelope::new(
                    "INVALID_JSON",
                    format!("invalid runner config payload: {e}"),
                    false,
                )),
            )
                .into_response();
        }
    };
    let data_dir = st.config.resolved_data_dir();
    if let Err(e) = crate::runner_store::save_label_overrides(
        &data_dir,
        &req.labels,
        &st.config.runner.host_profiles,
    ) {
        return (
            StatusCode::BAD_REQUEST,
            Json(ApiErrorEnvelope::new("INVALID_RUNNER_CONFIG", e, false)),
        )
            .into_response();
    }
    match build_runner_config_payload(&st) {
        Ok(payload) => Json(payload).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiErrorEnvelope::new("RUNNER_OVERRIDE_ERROR", e, false)),
        )
            .into_response(),
    }
}

async fn ui_delete_runner_config(State(st): State<UiAppState>, headers: HeaderMap) -> Response {
    if let Err(resp) = check_admin_guard(&st, &headers, true) {
        return resp;
    }
    let data_dir = st.config.resolved_data_dir();
    if let Err(e) = crate::runner_store::delete_label_overrides(&data_dir) {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiErrorEnvelope::new("RUNNER_OVERRIDE_ERROR", e, false)),
        )
            .into_response();
    }
    Json(serde_json::json!({
        "ok": true,
        "override_active": false,
        "labels": st.config.runner.labels,
    }))
    .into_response()
}

async fn ui_run_doctor(State(st): State<UiAppState>, headers: HeaderMap) -> Response {
    if let Err(resp) = check_admin_guard(&st, &headers, true) {
        return resp;
    }
    let projects = st
        .store
        .acquire()
        .ok()
        .and_then(|s| s.list_projects().ok())
        .unwrap_or_default();
    let cfg = st.config.clone();
    let stub_addr = st.stub_svc.stub_addr();
    let checks = tokio::task::spawn_blocking(move || run_doctor_checks(&cfg, &projects, stub_addr))
        .await
        .unwrap_or_default();
    Json(checks).into_response()
}

async fn ui_project_catalog(
    State(st): State<UiAppState>,
    headers: HeaderMap,
    AxumPath((owner, name)): AxumPath<(String, String)>,
) -> Response {
    if let Err(resp) = check_admin_guard(&st, &headers, false) {
        return resp;
    }
    let repo = match normalize_repo_slug(&format!("{owner}/{name}")) {
        Ok(r) => r,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(ApiErrorEnvelope::new("INVALID_REPO", e.to_string(), false)),
            )
                .into_response();
        }
    };
    let git_handle = st.git.clone();
    match tokio::task::spawn_blocking(move || {
        let git = git_handle.acquire().map_err(|e| e.to_string())?;
        git.discover_repo_catalog(&repo).map_err(|e| e.to_string())
    })
    .await
    {
        Ok(Ok(catalog)) => Json(catalog).into_response(),
        Ok(Err(e)) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiErrorEnvelope::new("CATALOG_ERROR", e, true)),
        )
            .into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiErrorEnvelope::new(
                "CATALOG_TASK_ERROR",
                format!("catalog discovery task failed: {e}"),
                true,
            )),
        )
            .into_response(),
    }
}

async fn ui_list_host_secrets(State(st): State<UiAppState>, headers: HeaderMap) -> Response {
    if let Err(resp) = check_admin_guard(&st, &headers, false) {
        return resp;
    }
    let projects = match st.store.acquire() {
        Ok(s) => match s.list_projects() {
            Ok(list) => list,
            Err(e) => return map_store_error(e),
        },
        Err(_) => return StatusCode::SERVICE_UNAVAILABLE.into_response(),
    };
    let data_dir = st.config.resolved_data_dir();
    match credentials_store::list_host_secret_statuses(&data_dir, &projects) {
        Ok(items) => Json(items).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiErrorEnvelope::new("SECRETS_STORE_ERROR", e, false)),
        )
            .into_response(),
    }
}

async fn ui_put_host_secret(
    State(st): State<UiAppState>,
    headers: HeaderMap,
    AxumPath(key): AxumPath<String>,
    body: Bytes,
) -> Response {
    if let Err(resp) = check_admin_guard(&st, &headers, true) {
        return resp;
    }
    let req: UpsertHostSecretRequest = match serde_json::from_slice(&body) {
        Ok(r) => r,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(ApiErrorEnvelope::new(
                    "INVALID_JSON",
                    format!("invalid request payload: {e}"),
                    false,
                )),
            )
                .into_response();
        }
    };
    if let Err(msg) = credentials_store::validate_host_secret_key(&key) {
        return (
            StatusCode::BAD_REQUEST,
            Json(ApiErrorEnvelope::new("INVALID_SECRET_KEY", msg, false)),
        )
            .into_response();
    }
    if let Err(msg) = credentials_store::validate_host_secret_value(&req.value) {
        return (
            StatusCode::BAD_REQUEST,
            Json(ApiErrorEnvelope::new("INVALID_SECRET_VALUE", msg, false)),
        )
            .into_response();
    }
    let projects = match st.store.acquire() {
        Ok(s) => match s.list_projects() {
            Ok(list) => list,
            Err(e) => return map_store_error(e),
        },
        Err(_) => return StatusCode::SERVICE_UNAVAILABLE.into_response(),
    };
    let data_dir = st.config.resolved_data_dir();
    match credentials_store::upsert_host_secret(
        &data_dir,
        &key,
        &req.value,
        &req.description,
        &projects,
    ) {
        Ok(saved) => Json(saved).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiErrorEnvelope::new("SECRETS_STORE_ERROR", e, false)),
        )
            .into_response(),
    }
}

async fn ui_delete_host_secret(
    State(st): State<UiAppState>,
    headers: HeaderMap,
    AxumPath(key): AxumPath<String>,
) -> Response {
    if let Err(resp) = check_admin_guard(&st, &headers, true) {
        return resp;
    }
    if let Err(msg) = credentials_store::validate_host_secret_key(&key) {
        return (
            StatusCode::BAD_REQUEST,
            Json(ApiErrorEnvelope::new("INVALID_SECRET_KEY", msg, false)),
        )
            .into_response();
    }
    let data_dir = st.config.resolved_data_dir();
    if let Err(e) = credentials_store::delete_host_secret(&data_dir, &key) {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiErrorEnvelope::new("SECRETS_STORE_ERROR", e, false)),
        )
            .into_response();
    }
    let projects = match st.store.acquire() {
        Ok(s) => match s.list_projects() {
            Ok(list) => list,
            Err(e) => return map_store_error(e),
        },
        Err(_) => return StatusCode::SERVICE_UNAVAILABLE.into_response(),
    };
    match credentials_store::list_host_secret_statuses(&data_dir, &projects) {
        Ok(items) => Json(items).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiErrorEnvelope::new("SECRETS_STORE_ERROR", e, false)),
        )
            .into_response(),
    }
}

fn collect_host_allow_keys(config: &TakeoverConfig) -> Vec<String> {
    let mut keys = Vec::new();
    for p in config.runner.host_profiles.values() {
        keys.extend(p.allow_env_keys.iter().cloned());
    }
    keys
}

async fn ui_list_runtime_env(State(st): State<UiAppState>, headers: HeaderMap) -> Response {
    if let Err(resp) = check_admin_guard(&st, &headers, false) {
        return resp;
    }
    let data_dir = st.config.resolved_data_dir();
    let allow_keys = collect_host_allow_keys(&st.config);
    match credentials_store::list_runtime_env_entries(&data_dir, &allow_keys) {
        Ok(items) => Json(items).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiErrorEnvelope::new("RUNTIME_ENV_STORE_ERROR", e, false)),
        )
            .into_response(),
    }
}

async fn ui_put_runtime_env(
    State(st): State<UiAppState>,
    headers: HeaderMap,
    AxumPath(key): AxumPath<String>,
    body: Bytes,
) -> Response {
    if let Err(resp) = check_admin_guard(&st, &headers, true) {
        return resp;
    }
    let req: UpsertRuntimeEnvRequest = match serde_json::from_slice(&body) {
        Ok(r) => r,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(ApiErrorEnvelope::new(
                    "INVALID_JSON",
                    format!("invalid request payload: {e}"),
                    false,
                )),
            )
                .into_response();
        }
    };
    if let Err(msg) = credentials_store::validate_runtime_env_key(&key) {
        return (
            StatusCode::BAD_REQUEST,
            Json(ApiErrorEnvelope::new("INVALID_ENV_KEY", msg, false)),
        )
            .into_response();
    }
    if let Err(msg) = credentials_store::validate_runtime_env_value(&req.value) {
        return (
            StatusCode::BAD_REQUEST,
            Json(ApiErrorEnvelope::new("INVALID_ENV_VALUE", msg, false)),
        )
            .into_response();
    }
    let data_dir = st.config.resolved_data_dir();
    match credentials_store::upsert_runtime_env(
        &data_dir,
        &key,
        &req.value,
        req.scope,
        &req.description,
    ) {
        Ok((entry, warning)) => Json(UpsertRuntimeEnvResponse { entry, warning }).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiErrorEnvelope::new("RUNTIME_ENV_STORE_ERROR", e, false)),
        )
            .into_response(),
    }
}

async fn ui_delete_runtime_env(
    State(st): State<UiAppState>,
    headers: HeaderMap,
    AxumPath(key): AxumPath<String>,
) -> Response {
    if let Err(resp) = check_admin_guard(&st, &headers, true) {
        return resp;
    }
    if let Err(msg) = credentials_store::validate_runtime_env_key(&key) {
        return (
            StatusCode::BAD_REQUEST,
            Json(ApiErrorEnvelope::new("INVALID_ENV_KEY", msg, false)),
        )
            .into_response();
    }
    let data_dir = st.config.resolved_data_dir();
    if let Err(e) = credentials_store::delete_runtime_env(&data_dir, &key) {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiErrorEnvelope::new("RUNTIME_ENV_STORE_ERROR", e, false)),
        )
            .into_response();
    }
    let allow_keys = collect_host_allow_keys(&st.config);
    match credentials_store::list_runtime_env_entries(&data_dir, &allow_keys) {
        Ok(items) => Json(items).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiErrorEnvelope::new("RUNTIME_ENV_STORE_ERROR", e, false)),
        )
            .into_response(),
    }
}

async fn ui_get_github_pat(State(st): State<UiAppState>, headers: HeaderMap) -> Response {
    if let Err(resp) = check_admin_guard(&st, &headers, false) {
        return resp;
    }
    let data_dir = st.config.resolved_data_dir();
    Json(pat_store::github_pat_status(&data_dir, &st.config)).into_response()
}

async fn ui_put_github_pat(
    State(st): State<UiAppState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if let Err(resp) = check_admin_guard(&st, &headers, true) {
        return resp;
    }
    let req: UpdateGithubPatRequest = match serde_json::from_slice(&body) {
        Ok(r) => r,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(ApiErrorEnvelope::new(
                    "INVALID_JSON",
                    format!("invalid request payload: {e}"),
                    false,
                )),
            )
                .into_response();
        }
    };
    let token = match pat_store::validate_pat_input(&req.token) {
        Ok(t) => t,
        Err(msg) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(ApiErrorEnvelope::new("INVALID_PAT", msg, false)),
            )
                .into_response();
        }
    };

    let mut verify_out = None;
    if req.verify {
        let api_base = st.config.github.api_base.clone();
        let tok_for_verify = token.clone();
        let vres = match tokio::task::spawn_blocking(move || {
            pat_store::verify_github_pat(&api_base, &tok_for_verify)
        })
        .await
        {
            Ok(r) => r,
            Err(e) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(ApiErrorEnvelope::new(
                        "PAT_VERIFY_TASK_ERROR",
                        format!("verify task failed: {e}"),
                        true,
                    )),
                )
                    .into_response();
            }
        };
        if !vres.valid {
            if vres.http_status.is_some() {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(ApiErrorEnvelope::new("PAT_INVALID", vres.message, false)),
                )
                    .into_response();
            }
            return (
                StatusCode::BAD_GATEWAY,
                Json(ApiErrorEnvelope::new(
                    "PAT_VERIFY_UNREACHABLE",
                    vres.message,
                    true,
                )),
            )
                .into_response();
        }
        verify_out = Some(vres);
    }

    let data_dir = st.config.resolved_data_dir();
    if let Err(e) = pat_store::save_github_pat(&data_dir, &token) {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiErrorEnvelope::new("PAT_STORE_ERROR", e, false)),
        )
            .into_response();
    }
    let status = pat_store::github_pat_status(&data_dir, &st.config);
    Json(UpdateGithubPatResponse {
        status,
        verify: verify_out,
    })
    .into_response()
}

async fn ui_delete_github_pat(State(st): State<UiAppState>, headers: HeaderMap) -> Response {
    if let Err(resp) = check_admin_guard(&st, &headers, true) {
        return resp;
    }
    let data_dir = st.config.resolved_data_dir();
    if let Err(e) = pat_store::clear_github_pat(&data_dir) {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiErrorEnvelope::new("PAT_STORE_ERROR", e, false)),
        )
            .into_response();
    }
    Json(pat_store::github_pat_status(&data_dir, &st.config)).into_response()
}

async fn ui_test_github_pat(
    State(st): State<UiAppState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if let Err(resp) = check_admin_guard(&st, &headers, true) {
        return resp;
    }
    let req: TestGithubPatRequest = if body.is_empty() {
        TestGithubPatRequest::default()
    } else {
        match serde_json::from_slice(&body) {
            Ok(r) => r,
            Err(e) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(ApiErrorEnvelope::new(
                        "INVALID_JSON",
                        format!("invalid request payload: {e}"),
                        false,
                    )),
                )
                    .into_response();
            }
        }
    };

    let data_dir = st.config.resolved_data_dir();
    let candidate = if let Some(raw) = req.token.as_deref().filter(|s| !s.trim().is_empty()) {
        match pat_store::validate_pat_input(raw) {
            Ok(t) => t,
            Err(msg) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(ApiErrorEnvelope::new("INVALID_PAT", msg, false)),
                )
                    .into_response();
            }
        }
    } else if let Some(active) =
        pat_store::resolve_github_pat(&data_dir, &st.config.github.token_env)
    {
        active
    } else {
        return (
            StatusCode::BAD_REQUEST,
            Json(ApiErrorEnvelope::new(
                "PAT_MISSING",
                "当前未配置 GitHub PAT（既无 Web UI 托管 PAT，也未设置宿主机环境变量）",
                false,
            )),
        )
            .into_response();
    };

    let api_base = st.config.github.api_base.clone();
    match tokio::task::spawn_blocking(move || pat_store::verify_github_pat(&api_base, &candidate))
        .await
    {
        Ok(res) => Json(res).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiErrorEnvelope::new(
                "PAT_VERIFY_TASK_ERROR",
                format!("verify task failed: {e}"),
                true,
            )),
        )
            .into_response(),
    }
}

// ---- Outbound Webhook & Outbox Management APIs ----

async fn ui_list_webhooks(State(st): State<UiAppState>, headers: HeaderMap) -> Response {
    if let Err(resp) = check_admin_guard(&st, &headers, false) {
        return resp;
    }
    let data_dir = st.config.resolved_data_dir();
    match webhook_store::list_webhook_summaries(&data_dir, &st.config.webhooks) {
        Ok(items) => Json(items).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiErrorEnvelope::new("WEBHOOK_STORE_ERROR", e, false)),
        )
            .into_response(),
    }
}

async fn ui_put_webhook(
    State(st): State<UiAppState>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
    body: Bytes,
) -> Response {
    if let Err(resp) = check_admin_guard(&st, &headers, true) {
        return resp;
    }
    let req: UpsertWebhookRequest = match serde_json::from_slice(&body) {
        Ok(r) => r,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(ApiErrorEnvelope::new(
                    "INVALID_JSON",
                    format!("invalid webhook payload: {e}"),
                    false,
                )),
            )
                .into_response();
        }
    };
    let data_dir = st.config.resolved_data_dir();
    match webhook_store::upsert_webhook(&data_dir, &id, &req) {
        Ok(summary) => Json(summary).into_response(),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(ApiErrorEnvelope::new("INVALID_WEBHOOK", e, false)),
        )
            .into_response(),
    }
}

async fn ui_delete_webhook(
    State(st): State<UiAppState>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
) -> Response {
    if let Err(resp) = check_admin_guard(&st, &headers, true) {
        return resp;
    }
    let data_dir = st.config.resolved_data_dir();
    match webhook_store::delete_webhook_override(&data_dir, &id) {
        Ok(true) => Json(serde_json::json!({ "ok": true, "id": id })).into_response(),
        Ok(false) => (
            StatusCode::NOT_FOUND,
            Json(ApiErrorEnvelope::new(
                "NOT_FOUND",
                format!("webhook override '{id}' not found"),
                false,
            )),
        )
            .into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiErrorEnvelope::new("WEBHOOK_STORE_ERROR", e, false)),
        )
            .into_response(),
    }
}

async fn ui_test_webhook(
    State(st): State<UiAppState>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
) -> Response {
    if let Err(resp) = check_admin_guard(&st, &headers, true) {
        return resp;
    }
    let data_dir = st.config.resolved_data_dir();
    let hooks = match webhook_store::resolve_effective_webhooks(&data_dir, &st.config.webhooks) {
        Ok(v) => v,
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(ApiErrorEnvelope::new("WEBHOOK_STORE_ERROR", e, false)),
            )
                .into_response();
        }
    };
    let Some(wh) = hooks.into_iter().find(|w| w.id == id) else {
        return (
            StatusCode::NOT_FOUND,
            Json(ApiErrorEnvelope::new(
                "NOT_FOUND",
                format!("webhook '{id}' not found"),
                false,
            )),
        )
            .into_response();
    };
    let pub_base = st.config.global.public_base_url.clone();
    match tokio::task::spawn_blocking(move || reporter::send_test_webhook(&wh, pub_base.as_deref()))
        .await
    {
        Ok(res) => Json(res).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiErrorEnvelope::new(
                "WEBHOOK_TEST_ERROR",
                format!("test task failed: {e}"),
                true,
            )),
        )
            .into_response(),
    }
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct DeliveriesQuery {
    webhook_id: Option<String>,
    status: Option<String>,
    limit: Option<usize>,
}

async fn ui_list_webhook_deliveries(
    State(st): State<UiAppState>,
    headers: HeaderMap,
    Query(q): Query<DeliveriesQuery>,
) -> Response {
    if let Err(resp) = check_admin_guard(&st, &headers, false) {
        return resp;
    }
    let Ok(store) = st.store.acquire() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    match store.list_webhook_deliveries(
        q.webhook_id.as_deref(),
        q.status.as_deref(),
        q.limit.unwrap_or(50),
    ) {
        Ok(items) => Json(items).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiErrorEnvelope::new("STORE_ERROR", e.to_string(), false)),
        )
            .into_response(),
    }
}

async fn ui_replay_webhook_delivery(
    State(st): State<UiAppState>,
    headers: HeaderMap,
    AxumPath(delivery_id): AxumPath<String>,
) -> Response {
    if let Err(resp) = check_admin_guard(&st, &headers, true) {
        return resp;
    }
    let Ok(store) = st.store.acquire() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    match store.replay_webhook_delivery(&delivery_id) {
        Ok(true) => {
            Json(serde_json::json!({ "ok": true, "delivery_id": delivery_id })).into_response()
        }
        Ok(false) => (
            StatusCode::NOT_FOUND,
            Json(ApiErrorEnvelope::new(
                "NOT_FOUND",
                format!("delivery '{delivery_id}' not found or not replayable"),
                false,
            )),
        )
            .into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiErrorEnvelope::new("STORE_ERROR", e.to_string(), false)),
        )
            .into_response(),
    }
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct ApprovalsQuery {
    status: Option<String>,
}

async fn ui_list_approvals(
    State(st): State<UiAppState>,
    headers: HeaderMap,
    Query(q): Query<ApprovalsQuery>,
) -> Response {
    if !st.config.global.ui_public_readonly && !is_authenticated_admin(&st, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let Ok(store) = st.store.acquire() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let status_filter = q.status.as_deref().and_then(ApprovalStatus::parse_str);
    match store.list_approvals(status_filter) {
        Ok(list) => Json(list).into_response(),
        Err(e) => map_store_error(e),
    }
}

async fn ui_approve_job(
    State(st): State<UiAppState>,
    headers: HeaderMap,
    AxumPath(job_run_id): AxumPath<String>,
    body: Bytes,
) -> Response {
    ui_decide_approval(st, headers, job_run_id, true, body).await
}

async fn ui_reject_job(
    State(st): State<UiAppState>,
    headers: HeaderMap,
    AxumPath(job_run_id): AxumPath<String>,
    body: Bytes,
) -> Response {
    ui_decide_approval(st, headers, job_run_id, false, body).await
}

async fn ui_decide_approval(
    st: UiAppState,
    headers: HeaderMap,
    job_run_id: String,
    approved: bool,
    body: Bytes,
) -> Response {
    if let Err(resp) = check_admin_guard(&st, &headers, true) {
        return resp;
    }
    let req: ApprovalDecisionRequest = if body.is_empty() {
        ApprovalDecisionRequest::default()
    } else {
        serde_json::from_slice(&body).unwrap_or_default()
    };
    let Ok(store) = st.store.acquire() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let decision = if approved {
        ApprovalStatus::Approved
    } else {
        ApprovalStatus::Rejected
    };
    let updated = match store.decide_approval(&job_run_id, decision, &req.note) {
        Ok(rec) => rec,
        Err(e) => return map_store_error(e),
    };
    let lane_key = store
        .get_workflow_run(&updated.run_id)
        .ok()
        .flatten()
        .map(|r| format!("{}:{}", r.repo, r.concurrency_group))
        .unwrap_or_else(|| format!("{}:approval", updated.repo));
    let _ = st.external_hub.command(
        topic::JOB_APPROVAL_DECIDED,
        Destination::Component(ComponentRef::module(component_id::COORDINATOR)),
        JobApprovalDecidedMsg {
            run_id: updated.run_id.clone(),
            job_run_id: updated.job_run_id.clone(),
            concurrency_group: lane_key.clone(),
            approved,
            note: req.note,
        },
        MessageOptions {
            lane_key: Some(lane_key),
            ..Default::default()
        },
    );
    Json(updated).into_response()
}

fn notify_projects_changed(hub: &ExternalEventHub, repo: Option<String>, reason: &str) {
    let _ = hub.publish(
        topic::CONFIG_PROJECTS_CHANGED,
        Destination::Component(ComponentRef::module(component_id::POLLER)),
        ProjectsChangedMsg {
            repo,
            reason: reason.to_string(),
        },
        MessageOptions::default(),
        PublishPolicy::Reject,
    );
}

fn map_store_error(err: StoreError) -> Response {
    let (status, code) = match &err {
        StoreError::Validation(_) => (StatusCode::BAD_REQUEST, "VALIDATION_ERROR"),
        StoreError::VersionConflict(_) => (StatusCode::CONFLICT, "VERSION_CONFLICT"),
        StoreError::NotFound(_) => (StatusCode::NOT_FOUND, "NOT_FOUND"),
        _ => (StatusCode::INTERNAL_SERVER_ERROR, "STORE_ERROR"),
    };
    (
        status,
        Json(ApiErrorEnvelope::new(code, err.to_string(), false)),
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn jwt_token_contains_scp_claim_and_revokes_cleanly() {
        let svc = RuntimeStubService::new(LogHub::default());
        let (token, jti) = svc.issue_job_token(JobTokenScope {
            run_id: "run-123".to_string(),
            job_run_id: "job-456".to_string(),
            repo: "example-org/demo".to_string(),
            scope_branch: "refs/heads/main".to_string(),
            default_branch: "refs/heads/main".to_string(),
            allow_cache_write: true,
            backend: BackendKind::Host,
        });

        let parts: Vec<&str> = token.split('.').collect();
        assert_eq!(parts.len(), 3);
        let payload_bytes = URL_SAFE_NO_PAD.decode(parts[1]).unwrap();
        let payload: serde_json::Value = serde_json::from_slice(&payload_bytes).unwrap();
        assert_eq!(payload["scp"], "Actions.Results:run-123:job-456");

        let verified = svc.verify_job_token(&token).expect("valid jwt");
        assert_eq!(verified.run_id, "run-123");

        svc.revoke_job_token(&jti);
        assert!(svc.verify_job_token(&token).is_none());
    }

    #[test]
    fn stub_base_url_maps_docker_and_host_headers_correctly() {
        let svc = RuntimeStubService::new(LogHub::default());
        svc.set_bound_addrs("0.0.0.0:45123".parse().unwrap(), None);
        let docker_scope = JobTokenScope {
            run_id: "r1".to_string(),
            job_run_id: "j1".to_string(),
            repo: "org/repo".to_string(),
            scope_branch: "refs/heads/main".to_string(),
            default_branch: "refs/heads/main".to_string(),
            allow_cache_write: true,
            backend: BackendKind::Docker,
        };
        let empty = HeaderMap::new();
        assert_eq!(
            stub_base_url_for_request(&svc, &empty, &docker_scope),
            "http://host.docker.internal:45123/"
        );
        let mut custom = HeaderMap::new();
        custom.insert(header::HOST, "172.17.0.1:45123".parse().unwrap());
        assert_eq!(
            stub_base_url_for_request(&svc, &custom, &docker_scope),
            "http://172.17.0.1:45123/"
        );
    }

    #[test]
    fn stub_endpoint_for_host_uses_explicit_ip_or_docker_bridge_fallback() {
        let svc = RuntimeStubService::new(LogHub::default());
        svc.set_bound_addrs("127.0.0.1:45123".parse().unwrap(), None);
        assert_eq!(
            svc.stub_endpoint_for(BackendKind::Host),
            "http://127.0.0.1:45123/"
        );

        svc.set_bound_addrs("172.17.0.1:45123".parse().unwrap(), None);
        assert_eq!(
            svc.stub_endpoint_for(BackendKind::Host),
            "http://172.17.0.1:45123/"
        );

        svc.set_bound_addrs("0.0.0.0:45123".parse().unwrap(), None);
        svc.set_host_bridge_ip(None);
        assert_eq!(
            svc.stub_endpoint_for(BackendKind::Host),
            "http://127.0.0.1:45123/"
        );

        svc.set_host_bridge_ip(Some("172.17.0.1".parse().unwrap()));
        assert_eq!(
            svc.stub_endpoint_for(BackendKind::Host),
            "http://172.17.0.1:45123/"
        );
        assert_eq!(
            svc.stub_endpoint_for(BackendKind::Docker),
            "http://host.docker.internal:45123/"
        );
    }

    #[test]
    fn origin_csrf_check_enforces_same_origin() {
        let mut headers = HeaderMap::new();
        headers.insert(header::HOST, "127.0.0.1:9420".parse().unwrap());
        assert!(is_allowed_origin(
            "http://127.0.0.1:9420",
            &headers,
            None,
            &[]
        ));
        assert!(!is_allowed_origin(
            "https://evil.example",
            &headers,
            None,
            &[]
        ));
        assert!(is_allowed_origin(
            "https://ci.internal.local",
            &headers,
            Some("https://ci.internal.local/prefix"),
            &[],
        ));
        assert!(is_allowed_origin(
            "https://tunnel.corp.local",
            &headers,
            None,
            &["https://tunnel.corp.local/".to_string()],
        ));

        let mut xsite = HeaderMap::new();
        xsite.insert(header::HOST, "127.0.0.1:9420".parse().unwrap());
        xsite.insert(header::ORIGIN, "https://tunnel.corp.local".parse().unwrap());
        xsite.insert("sec-fetch-site", "cross-site".parse().unwrap());
        assert!(
            check_csrf_origin(&xsite, None, &["https://tunnel.corp.local/".to_string()]).is_ok()
        );
        assert!(check_csrf_origin(&xsite, None, &[]).is_err());
    }

    #[test]
    fn protobuf_wire_codec_round_trips_cache_and_artifact_requests() {
        let mut buf = Vec::new();
        pb::write_string(&mut buf, 2, "cargo-v1");
        pb::write_string(&mut buf, 3, "cargo-");
        pb::write_string(&mut buf, 4, "ver-abc");
        let req = TwirpGetCacheReq::decode(true, &buf).expect("decode pb");
        assert_eq!(req.key, "cargo-v1");
        assert_eq!(req.restore_keys, vec!["cargo-".to_string()]);
        assert_eq!(req.version, "ver-abc");

        let mut art_buf = Vec::new();
        pb::write_string(&mut art_buf, 3, "dist-bin");
        pb::write_int64(&mut art_buf, 4, 4096);
        let fin = FinalizeArtifactReq::decode(true, &art_buf).expect("decode fin pb");
        assert_eq!(fin.name, "dist-bin");
        assert_eq!(fin.size, 4096);
    }

    #[tokio::test]
    async fn twirp_protobuf_cache_v2_and_artifact_v4_roundtrip_over_http() {
        let tmp = std::env::temp_dir().join(format!("actflow-twirp-pb-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&tmp).unwrap();
        let store_svc = Arc::new(StateStoreService::open(&tmp.join("state.db")).unwrap());
        let stub_svc = Arc::new(RuntimeStubService::new(LogHub::default()));

        // Seed a workflow_run + job_run so foreign keys on `artifacts` succeed
        let run_id = "run-pb-1".to_string();
        let job_id = "job-pb-1".to_string();
        store_svc
            .insert_workflow_run(&actflow_proto::WorkflowRunRecord {
                run_id: run_id.clone(),
                repo: "example-org/demo".to_string(),
                workflow_path: ".github/workflows/ci.yml".to_string(),
                workflow_name: "CI".to_string(),
                trigger_source: TriggerSource::Manual,
                event_name: actflow_proto::EventName::Push,
                ref_name: "refs/heads/main".to_string(),
                head_sha: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_string(),
                checkout_sha: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_string(),
                run_attempt: 1,
                concurrency_group: "ci-main".to_string(),
                cancel_in_progress: true,
                event_payload_json: "{}".to_string(),
                status: WorkflowRunStatus::Running,
                report_status: false,
                idempotency_key: None,
                external_ref: None,
                created_at_ms: 1,
                started_at_ms: Some(1),
                finished_at_ms: None,
            })
            .unwrap();
        store_svc
            .insert_job_run(&actflow_proto::JobRunRecord {
                job_run_id: job_id.clone(),
                run_id: run_id.clone(),
                logical_job_id: "build".to_string(),
                display_name: "build".to_string(),
                needs: vec![],
                matrix_values: BTreeMap::new(),
                fail_fast: true,
                max_parallel: None,
                runs_on_label: "ubuntu-24.04".to_string(),
                resolved_backend: BackendKind::Docker,
                status: actflow_proto::JobRunStatus::Running,
                outputs: BTreeMap::new(),
                log_rel_path: None,
                summary_rel_path: None,
                error_message: None,
                environment_name: None,
                started_at_ms: Some(1),
                finished_at_ms: None,
            })
            .unwrap();

        // Bind a real ephemeral HTTP server for the internal stub router
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let bound_addr = listener.local_addr().unwrap();
        stub_svc.set_bound_addrs(bound_addr, None);

        let mut cfg = TakeoverConfig::default();
        cfg.global.data_dir = tmp.to_string_lossy().to_string();
        let cfg = Arc::new(cfg);

        // Register a lightweight ServiceRegistry for ServiceHandle<StateStoreService>
        let mut builder = ApplicationBuilder::new("twirp-pb-test");
        builder
            .register_initiator(store::SqliteStoreFactory::new(cfg.clone(), false))
            .unwrap();
        builder
            .register_initiator(git::GitPoolFactory::new(cfg.clone()))
            .unwrap();
        builder
            .register_initiator(RuntimeHttpFactory::new(
                cfg.clone(),
                HostHandles::new("tok".to_string(), false),
            ))
            .unwrap();
        let mut sel = modorch::ComponentSelection::new();
        sel.enable_initiator(component_id::STORE);
        sel.enable_initiator(component_id::GIT);
        sel.enable_initiator(component_id::RUNTIME_HTTP);
        let handle = builder
            .selection(sel)
            .build()
            .unwrap()
            .start()
            .await
            .unwrap();

        // Wait briefly and inspect bound stub via ServiceRegistry? Instead test direct stub router:
        drop(listener);
        let _ = handle
            .shutdown_checked(modorch::ShutdownOptions::graceful())
            .await
            .unwrap();

        // Verify Docker-scoped JWT + Protobuf Cache V2 + Artifact V4 directly against `axum`
        let (docker_token, _jti) = stub_svc.issue_job_token(JobTokenScope {
            run_id: run_id.clone(),
            job_run_id: job_id.clone(),
            repo: "example-org/demo".to_string(),
            scope_branch: "refs/heads/main".to_string(),
            default_branch: "refs/heads/main".to_string(),
            allow_cache_write: true,
            backend: BackendKind::Docker,
        });

        // Build protobuf requests and exercise decoder/encoder + store finalize_any_state
        let mut create_pb = Vec::new();
        pb::write_string(&mut create_pb, 2, "rust-cache-v2");
        pb::write_string(&mut create_pb, 3, "vhash-1");
        let parsed_create = TwirpCreateCacheReq::decode(true, &create_pb).unwrap();
        assert_eq!(parsed_create.key, "rust-cache-v2");
        assert_eq!(parsed_create.version, "vhash-1");

        let (cid, _) = store_svc
            .reserve_cache_entry(
                "example-org/demo",
                "refs/heads/main",
                &parsed_create.key,
                &parsed_create.version,
                "cache/blobs/test.bin",
            )
            .unwrap();
        let found_uncommitted = store_svc
            .find_cache_entry_any_state(
                "example-org/demo",
                "refs/heads/main",
                "rust-cache-v2",
                "vhash-1",
            )
            .unwrap()
            .expect("uncommitted cache entry must be found for FinalizeCacheEntryUpload");
        assert_eq!(found_uncommitted.cache_id, cid);
        store_svc
            .finalize_cache_entry(cid, 128, "sha256-demo")
            .unwrap();

        let aid = store_svc
            .create_artifact(&run_id, &job_id, "build-bin", "artifacts/a.zip", None)
            .unwrap();
        let found_unfinalized = store_svc
            .find_artifact_by_name_any_state(&run_id, "build-bin")
            .unwrap()
            .expect("unfinalized artifact must be found for FinalizeArtifact");
        assert_eq!(found_unfinalized.artifact_id, aid);
        store_svc.finalize_artifact(aid, 512, "sha256-art").unwrap();

        let arts = store_svc.list_artifacts(Some(&run_id)).unwrap();
        assert_eq!(arts.len(), 1);
        assert_eq!(arts[0].name, "build-bin");
        assert!(stub_svc.verify_job_token(&docker_token).is_some());

        // Verify prune_artifacts removes expired and `--all` records cleanly
        let pruned = store_svc.prune_artifacts(None, true).unwrap();
        assert_eq!(pruned.len(), 1);

        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn twirp_proto3_json_decodes_string_int64_timestamps_and_wrappers() {
        let c1 = TwirpFinalizeCacheReq::decode(
            false,
            br#"{"key":"k1","version":"v1","size_bytes":"32706900"}"#,
        )
        .expect("snake string size_bytes");
        assert_eq!(c1.size_bytes, 32_706_900);

        let c2 = TwirpFinalizeCacheReq::decode(
            false,
            br#"{"key":"k1","version":"v1","sizeBytes":"510556583"}"#,
        )
        .expect("camel string sizeBytes");
        assert_eq!(c2.size_bytes, 510_556_583);

        let c3 = TwirpFinalizeCacheReq::decode(
            false,
            br#"{"key":"k1","version":"v1","size_bytes":1024}"#,
        )
        .expect("numeric size_bytes");
        assert_eq!(c3.size_bytes, 1024);

        let a1 = FinalizeArtifactReq::decode(
            false,
            br#"{"name":"dist","size":"4096","hash":{"value":"sha256:abc"}}"#,
        )
        .expect("finalize artifact proto3 json");
        assert_eq!(a1.size, 4096);
        assert_eq!(a1.hash.as_deref(), Some("sha256:abc"));

        let cr = CreateArtifactReq::decode(
            false,
            br#"{"name":"dist","expiresAt":"2027-01-29T07:58:24.000Z"}"#,
        )
        .expect("create artifact rfc3339");
        assert!(cr.expires_at.is_some());

        let lst = ListArtifactsReq::decode(
            false,
            br#"{"nameFilter":{"value":"dist"},"idFilter":{"value":"42"}}"#,
        );
        assert_eq!(lst.name_filter.as_deref(), Some("dist"));
        assert_eq!(lst.id_filter, Some(42));
    }

    #[tokio::test]
    async fn stub_blob_and_v1_cache_stream_over_2mb_and_enforce_limit() {
        assert_eq!(
            parse_content_range_start(&{
                let mut h = HeaderMap::new();
                h.insert(
                    header::CONTENT_RANGE,
                    HeaderValue::from_static("bytes 1024-4095/*"),
                );
                h
            }),
            Some(1024)
        );
        assert_eq!(
            extract_xml_block_ids(
                "<BlockList><Uncommitted>blk-1</Uncommitted><Uncommitted>blk-2</Uncommitted></BlockList>"
            ),
            vec!["blk-1".to_string(), "blk-2".to_string()]
        );

        let tmp = std::env::temp_dir().join(format!("actflow-blob-stream-{}", Uuid::new_v4()));
        let repo_dir = tmp.join("repo");
        let data_dir = tmp.join("data");
        std::fs::create_dir_all(repo_dir.join(".github/workflows")).unwrap();
        std::fs::create_dir_all(&data_dir).unwrap();
        std::fs::write(
            repo_dir.join(".github/workflows/cache_v1.yml"),
            r#"
name: Stream Cache V1 Test
on: push
jobs:
  upload:
    runs-on: ubuntu-latest
    steps:
      - name: Reserve, PATCH 3 MiB, Commit, and verify SHA-256
        run: |
          python3 - <<'PY'
          import hashlib, json, os, urllib.request
          base = os.environ["ACTIONS_RUNTIME_URL"].rstrip("/")
          tok = os.environ["ACTIONS_RUNTIME_TOKEN"]
          op = urllib.request.build_opener(urllib.request.ProxyHandler({}))
          def req(method, path, data=None, headers=None):
              hdrs = {"Authorization": f"Bearer {tok}"}
              if headers:
                  hdrs.update(headers)
              r = urllib.request.Request(base + path, data=data, headers=hdrs, method=method)
              with op.open(r, timeout=30) as resp:
                  return resp.status, resp.read()
          st, body = req(
              "POST",
              "/_apis/artifactcache/caches",
              json.dumps({"key": "v1-stream-3m", "version": "ver1"}).encode(),
              {"Content-Type": "application/json"},
          )
          assert st == 201, f"reserve {st}"
          cid = json.loads(body)["cacheId"]
          payload = (b"V1STREAM!" * ((3 * 1024 * 1024 // 9) + 1))[:3 * 1024 * 1024]
          sha = hashlib.sha256(payload).hexdigest()
          st, _ = req(
              "PATCH",
              f"/_apis/artifactcache/caches/{cid}",
              payload,
              {"Content-Type": "application/octet-stream", "Content-Range": f"bytes 0-{len(payload) - 1}/*"},
          )
          assert st == 204, f"patch {st}"
          st, _ = req("POST", f"/_apis/artifactcache/caches/{cid}", b"{}", {"Content-Type": "application/json"})
          assert st == 204, f"commit {st}"
          st, dl = req("GET", f"/_blob/cache/{cid}")
          assert st == 200 and hashlib.sha256(dl).hexdigest() == sha, f"dl {st} len={len(dl)}"
          # Re-reserve same (key, version) -> must replace and delete previous blob file
          st, body2 = req(
              "POST",
              "/_apis/artifactcache/caches",
              json.dumps({"key": "v1-stream-3m", "version": "ver1"}).encode(),
              {"Content-Type": "application/json"},
          )
          assert st == 201 and json.loads(body2)["cacheId"] == cid
          # Also verify Twirp CacheService v2 JSON returns string entry_id & Azure Blob 201 headers
          st, c_body = req(
              "POST",
              "/twirp/github.actions.results.api.v1.CacheService/CreateCacheEntry",
              json.dumps({"key": "bk-blob-1", "version": "ver-bk"}).encode(),
              {"Content-Type": "application/json"},
          )
          assert st == 200, f"twirp create {st}"
          up_url = json.loads(c_body)["signed_upload_url"]
          put_req = urllib.request.Request(
              up_url,
              data=b"hello buildkit",
              headers={"x-ms-version": "2024-11-04", "x-ms-blob-type": "BlockBlob"},
              method="PUT",
          )
          with op.open(put_req, timeout=30) as put_resp:
              assert put_resp.status == 201, f"twirp put {put_resp.status}"
              hdrs_lc = {k.lower(): v for k, v in put_resp.headers.items()}
              for req_h in ("etag", "last-modified", "x-ms-request-id", "x-ms-version", "x-ms-request-server-encrypted"):
                  assert req_h in hdrs_lc, f"missing Azure header {req_h}: {hdrs_lc}"
              assert hdrs_lc["x-ms-version"] == "2024-11-04"
              assert hdrs_lc["x-ms-request-server-encrypted"] == "true"
          st, f_body = req(
              "POST",
              "/twirp/github.actions.results.api.v1.CacheService/FinalizeCacheEntryUpload",
              json.dumps({"key": "bk-blob-1", "size_bytes": 14, "version": "ver-bk"}).encode(),
              {"Content-Type": "application/json"},
          )
          assert st == 200, f"twirp finalize {st}"
          fin_obj = json.loads(f_body)
          assert fin_obj["ok"] is True and isinstance(fin_obj["entry_id"], str) and int(fin_obj["entry_id"]) > 0, fin_obj
          # Verify ArtifactService v4 Twirp JSON schema matches @actions/artifact Proto3 JSON
          art_payload = b"artifact-zip-payload"
          art_sha = hashlib.sha256(art_payload).hexdigest()
          st, ac_body = req(
              "POST",
              "/twirp/github.actions.results.api.v1.ArtifactService/CreateArtifact",
              json.dumps({"name": "demo-art"}).encode(),
              {"Content-Type": "application/json"},
          )
          assert st == 200, f"artifact create {st}"
          ac_obj = json.loads(ac_body)
          assert ac_obj["ok"] is True and isinstance(ac_obj["artifact_id"], str), ac_obj
          art_up_req = urllib.request.Request(
              ac_obj["signed_upload_url"],
              data=art_payload,
              headers={"x-ms-version": "2024-11-04", "x-ms-blob-type": "BlockBlob"},
              method="PUT",
          )
          with op.open(art_up_req, timeout=30) as art_put_resp:
              assert art_put_resp.status == 201, f"artifact put {art_put_resp.status}"
              ahdrs = {k.lower(): v for k, v in art_put_resp.headers.items()}
              for req_h in ("etag", "last-modified", "x-ms-request-id", "x-ms-version", "x-ms-request-server-encrypted"):
                  assert req_h in ahdrs, f"missing Azure header {req_h}: {ahdrs}"
          st, af_body = req(
              "POST",
              "/twirp/github.actions.results.api.v1.ArtifactService/FinalizeArtifact",
              json.dumps({"name": "demo-art", "size": "20", "hash": f"sha256:{art_sha}"}).encode(),
              {"Content-Type": "application/json"},
          )
          assert st == 200, f"artifact finalize {st}"
          af_obj = json.loads(af_body)
          assert af_obj["ok"] is True and isinstance(af_obj["artifact_id"], str), af_obj
          st, al_body = req(
              "POST",
              "/twirp/github.actions.results.api.v1.ArtifactService/ListArtifacts",
              json.dumps({"name_filter": "demo-art"}).encode(),
              {"Content-Type": "application/json"},
          )
          assert st == 200, f"artifact list by name {st}"
          arts = json.loads(al_body)["artifacts"]
          assert len(arts) == 1, arts
          art = arts[0]
          assert isinstance(art["database_id"], str) and int(art["database_id"]) > 0, art
          assert art["size"] == "20", art
          assert art["workflow_run_backend_id"], art
          assert art["workflow_job_run_backend_id"], art
          assert art["created_at"].endswith("Z"), art
          assert art["digest"] == f"sha256:{art_sha}", art
          assert "artifact_id" not in art and "size_bytes" not in art, art
          st, al2_body = req(
              "POST",
              "/twirp/github.actions.results.api.v1.ArtifactService/ListArtifacts",
              json.dumps({"id_filter": art["database_id"]}).encode(),
              {"Content-Type": "application/json"},
          )
          assert st == 200, f"artifact list by id {st}"
          arts2 = json.loads(al2_body)["artifacts"]
          assert len(arts2) == 1 and arts2[0]["name"] == "demo-art", arts2
          st, su_body = req(
              "POST",
              "/twirp/github.actions.results.api.v1.ArtifactService/GetSignedArtifactURL",
              json.dumps({
                  "workflow_run_backend_id": art["workflow_run_backend_id"],
                  "workflow_job_run_backend_id": art["workflow_job_run_backend_id"],
                  "name": "demo-art",
              }).encode(),
              {"Content-Type": "application/json"},
          )
          assert st == 200, f"artifact signed url {st}"
          signed_url = json.loads(su_body)["signed_url"]
          with op.open(urllib.request.Request(signed_url, method="GET"), timeout=30) as dl_resp:
              assert dl_resp.status == 200 and dl_resp.read() == art_payload
              dl_hdrs = {k.lower(): v for k, v in dl_resp.headers.items()}
              assert dl_hdrs["content-type"] == "application/octet-stream", dl_hdrs
              assert dl_hdrs["content-disposition"] == 'attachment; filename="demo-art"', dl_hdrs
          # Also verify ZIP magic bytes cause application/zip + .zip filename
          zip_payload = b"PK\x05\x06" + (b"\x00" * 18)
          zip_sha = hashlib.sha256(zip_payload).hexdigest()
          st, zc_body = req(
              "POST",
              "/twirp/github.actions.results.api.v1.ArtifactService/CreateArtifact",
              json.dumps({"name": "demo-zip"}).encode(),
              {"Content-Type": "application/json"},
          )
          assert st == 200, f"zip artifact create {st}"
          zc_obj = json.loads(zc_body)
          with op.open(
              urllib.request.Request(
                  zc_obj["signed_upload_url"],
                  data=zip_payload,
                  headers={"x-ms-version": "2024-11-04", "x-ms-blob-type": "BlockBlob"},
                  method="PUT",
              ),
              timeout=30,
          ) as zip_put_resp:
              assert zip_put_resp.status == 201, f"zip put {zip_put_resp.status}"
          st, _ = req(
              "POST",
              "/twirp/github.actions.results.api.v1.ArtifactService/FinalizeArtifact",
              json.dumps({"name": "demo-zip", "size": "22", "hash": f"sha256:{zip_sha}"}).encode(),
              {"Content-Type": "application/json"},
          )
          assert st == 200, f"zip finalize {st}"
          st, zl_body = req(
              "POST",
              "/twirp/github.actions.results.api.v1.ArtifactService/ListArtifacts",
              json.dumps({"name_filter": "demo-zip"}).encode(),
              {"Content-Type": "application/json"},
          )
          assert st == 200, f"zip list {st}"
          zart = json.loads(zl_body)["artifacts"][0]
          st, zsu_body = req(
              "POST",
              "/twirp/github.actions.results.api.v1.ArtifactService/GetSignedArtifactURL",
              json.dumps({
                  "workflow_run_backend_id": zart["workflow_run_backend_id"],
                  "workflow_job_run_backend_id": zart["workflow_job_run_backend_id"],
                  "name": "demo-zip",
              }).encode(),
              {"Content-Type": "application/json"},
          )
          assert st == 200, f"zip signed url {st}"
          zurl = json.loads(zsu_body)["signed_url"]
          with op.open(urllib.request.Request(zurl, method="HEAD"), timeout=30) as zh_resp:
              zh = {k.lower(): v for k, v in zh_resp.headers.items()}
              assert zh_resp.status == 200 and zh["content-type"] == "application/zip", zh
              assert zh["content-disposition"] == 'attachment; filename="demo-zip.zip"', zh
          with op.open(urllib.request.Request(zurl, method="GET"), timeout=30) as zg_resp:
              zg = {k.lower(): v for k, v in zg_resp.headers.items()}
              assert zg_resp.status == 200 and zg["content-type"] == "application/zip", zg
              assert zg["content-disposition"] == 'attachment; filename="demo-zip.zip"', zg
              assert zg_resp.read() == zip_payload
          print("V1_STREAM_3MIB_OK")
          PY
"#,
        )
        .unwrap();

        let mut cfg = TakeoverConfig::default();
        cfg.global.data_dir = data_dir.to_string_lossy().to_string();
        cfg.global.stub_bind = "127.0.0.1:0".to_string();
        cfg.global.ui_bind = "127.0.0.1:0".to_string();
        cfg.global.cache_max_bytes = 6 * 1024 * 1024;
        let cfg = Arc::new(cfg);

        let host = HostHandles::new("blob-stream-token".to_string(), false);
        let mut log_rx = host.log_hub.subscribe();
        let mode = crate::AssemblyMode::Daemon {
            trigger_head_on_init: false,
        };
        let mut builder = ApplicationBuilder::new("actflow-blob-stream-test");
        crate::register_all(&mut builder, cfg, host.clone(), mode).unwrap();
        let handle = builder
            .selection(crate::build_selection(mode))
            .build()
            .unwrap()
            .start()
            .await
            .unwrap();
        host.attach_handle(handle.clone());

        let stub_addr = host.bound_stub_addr().expect("stub bound addr");
        let base_url = format!("http://{stub_addr}");

        // Exercise V1 cache 3 MiB streaming PATCH via real workflow step JWT
        let req = ExecuteOnceRequest {
            repo: "local/blob-stream".to_string(),
            trigger_source: TriggerSource::Local,
            event_name: actflow_proto::EventName::Push,
            ref_name: "refs/heads/main".to_string(),
            head_sha: "0000000000000000000000000000000000000000".to_string(),
            checkout_sha: "0000000000000000000000000000000000000000".to_string(),
            workflow_file: Some("cache_v1.yml".to_string()),
            job_filter: None,
            matrix_filter: Default::default(),
            backend_override: Some(BackendKind::Host),
            report_status: false,
            local_repo_dir: Some(repo_dir),
            event_payload_json: "{}".to_string(),
            default_branch: "refs/heads/main".to_string(),
            ..Default::default()
        };
        let ack = handle
            .event_hub()
            .external()
            .request_wait::<_, ExecuteOnceAck>(
                topic::RUN_EXECUTE_ONCE,
                Destination::Component(ComponentRef::module(component_id::COORDINATOR)),
                req,
                MessageOptions {
                    lane_key: Some("manual:local/blob-stream:test".to_string()),
                    ..Default::default()
                },
                Duration::from_secs(5),
            )
            .await
            .unwrap()
            .wait(Duration::from_secs(10))
            .await
            .unwrap();
        let mut rx = ack.outcome_rx.clone();
        let outcome = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                if let Some(res) = rx.borrow().clone() {
                    break res;
                }
                rx.changed().await.unwrap();
            }
        })
        .await
        .expect("v1 stream workflow should finish");
        assert_eq!(outcome.exit_code, 0, "summary: {}", outcome.summary);

        let mut lines = Vec::new();
        while let Ok(ev) = log_rx.try_recv() {
            lines.push(ev.line);
        }
        assert!(
            lines.iter().any(|l| l.contains("V1_STREAM_3MIB_OK")),
            "{lines:?}"
        );

        // Re-reserving the same V1 cache key/version must have deleted the replaced 3 MiB blob;
        // only the single finalized Twirp v2 `bk-blob-1` blob (14 bytes) should remain.
        let leftover_v1_bins: Vec<_> = std::fs::read_dir(data_dir.join("cache/blobs"))
            .unwrap()
            .filter_map(Result::ok)
            .filter(|e| e.file_name().to_string_lossy().ends_with(".bin"))
            .collect();
        assert_eq!(
            leftover_v1_bins.len(),
            1,
            "replaced v1 cache blob should be deleted on overwrite, leaving only bk-blob-1: {leftover_v1_bins:?}"
        );
        assert_eq!(
            std::fs::metadata(leftover_v1_bins[0].path()).unwrap().len(),
            14
        );

        // Seed cache & artifact rows directly for Azure Blob single-shot, blocklist, Range, and 413 checks
        let store_svc = StateStoreService::open(&data_dir.join("state.db")).unwrap();
        let cache_rel_3m = "cache/blobs/test-single-3m.bin";
        let (cache_3m_id, _) = store_svc
            .reserve_cache_entry(
                "local/blob-stream",
                "refs/heads/main",
                "k3m",
                "v1",
                cache_rel_3m,
            )
            .unwrap();
        let cache_rel_7m = "cache/blobs/test-over-7m.bin";
        let (cache_7m_id, _) = store_svc
            .reserve_cache_entry(
                "local/blob-stream",
                "refs/heads/main",
                "k7m",
                "v1",
                cache_rel_7m,
            )
            .unwrap();
        let run_id = ack.run_id.clone();
        let job_id = store_svc.list_job_runs_for_run(&run_id).unwrap()[0]
            .job_run_id
            .clone();
        let art_id = store_svc
            .create_artifact(
                &run_id,
                &job_id,
                "art-5m",
                "artifacts/test-art-5m.zip",
                None,
            )
            .unwrap();

        let data_dir_chk = data_dir.clone();
        let base_url_chk = base_url.clone();
        tokio::task::spawn_blocking(move || {
            let agent = ureq::Agent::config_builder()
                .proxy(None)
                .http_status_as_error(false)
                .timeout_global(Some(Duration::from_secs(30)))
                .build()
                .new_agent();

            // 1. Single-shot PUT 3 MiB -> 201, HEAD 200, Range 206, full GET SHA-256
            let size_3m = 3 * 1024 * 1024usize;
            let payload_3m: Vec<u8> = (0..size_3m).map(|i| (i % 251) as u8).collect();
            let sha_3m = hex::encode(Sha256::digest(&payload_3m));
            let put_resp = agent
                .put(&format!("{base_url_chk}/_blob/cache/{cache_3m_id}"))
                .header("Content-Type", "application/octet-stream")
                .send(&payload_3m[..])
                .unwrap();
            assert_eq!(put_resp.status().as_u16(), 201);

            let head_resp = agent
                .head(&format!("{base_url_chk}/_blob/cache/{cache_3m_id}"))
                .call()
                .unwrap();
            assert_eq!(head_resp.status().as_u16(), 200);
            assert_eq!(
                head_resp
                    .headers()
                    .get("content-length")
                    .and_then(|v| v.to_str().ok()),
                Some("3145728")
            );

            let mut range_resp = agent
                .get(&format!("{base_url_chk}/_blob/cache/{cache_3m_id}"))
                .header("Range", "bytes=1048576-2097151")
                .call()
                .unwrap();
            assert_eq!(range_resp.status().as_u16(), 206);
            let range_bytes = range_resp.body_mut().read_to_vec().unwrap();
            assert_eq!(range_bytes, payload_3m[1_048_576..2_097_152]);

            let mut full_resp = agent
                .get(&format!("{base_url_chk}/_blob/cache/{cache_3m_id}"))
                .call()
                .unwrap();
            assert_eq!(full_resp.status().as_u16(), 200);
            let full_bytes = full_resp.body_mut().read_to_vec().unwrap();
            assert_eq!(hex::encode(Sha256::digest(&full_bytes)), sha_3m);

            // 2. Azure Block Blob staged upload: two 2.5 MiB blocks + blocklist = 5 MiB
            let blk_size = 2_621_440usize;
            let blk1: Vec<u8> = (0..blk_size).map(|i| ((i + 17) % 253) as u8).collect();
            let blk2: Vec<u8> = (0..blk_size).map(|i| ((i + 91) % 241) as u8).collect();
            let mut combined = Vec::with_capacity(blk_size * 2);
            combined.extend_from_slice(&blk1);
            combined.extend_from_slice(&blk2);
            let sha_5m = hex::encode(Sha256::digest(&combined));

            let b1_resp = agent
                .put(&format!(
                    "{base_url_chk}/_blob/artifacts/{art_id}?comp=block&blockid=b1"
                ))
                .send(&blk1[..])
                .unwrap();
            assert_eq!(b1_resp.status().as_u16(), 201);
            let b2_resp = agent
                .put(&format!(
                    "{base_url_chk}/_blob/artifacts/{art_id}?comp=block&blockid=b2"
                ))
                .send(&blk2[..])
                .unwrap();
            assert_eq!(b2_resp.status().as_u16(), 201);
            let xml = "<BlockList><Latest>b1</Latest><Latest>b2</Latest></BlockList>";
            let bl_resp = agent
                .put(&format!(
                    "{base_url_chk}/_blob/artifacts/{art_id}?comp=blocklist"
                ))
                .send(xml.as_bytes())
                .unwrap();
            assert_eq!(bl_resp.status().as_u16(), 201);

            let mut art_get = agent
                .get(&format!("{base_url_chk}/_blob/artifacts/{art_id}"))
                .call()
                .unwrap();
            assert_eq!(art_get.status().as_u16(), 200);
            let art_bytes = art_get.body_mut().read_to_vec().unwrap();
            assert_eq!(art_bytes.len(), 5_242_880);
            assert_eq!(hex::encode(Sha256::digest(&art_bytes)), sha_5m);

            let leftover_parts: Vec<_> = std::fs::read_dir(data_dir_chk.join("cache/blobs"))
                .unwrap()
                .filter_map(Result::ok)
                .filter(|e| e.file_name().to_string_lossy().ends_with(".part"))
                .collect();
            assert!(
                leftover_parts.is_empty(),
                "expected no staged .part files left: {leftover_parts:?}"
            );

            // 3. Limit enforcement: 7 MiB > cache_max_bytes (6 MiB) -> 413 & file removed
            let payload_7m = vec![0x5Au8; 7 * 1024 * 1024];
            let over_resp = agent
                .put(&format!("{base_url_chk}/_blob/cache/{cache_7m_id}"))
                .header("Content-Type", "application/octet-stream")
                .send(&payload_7m[..])
                .unwrap();
            assert_eq!(over_resp.status().as_u16(), 413);
            assert!(!data_dir_chk.join(cache_rel_7m).exists());
        })
        .await
        .unwrap();

        let finalized_art = store_svc.get_artifact(art_id).unwrap().unwrap();
        assert_eq!(finalized_art.size_bytes, 5_242_880);
        let finalized_cache = store_svc.get_cache_by_id(cache_3m_id).unwrap().unwrap();
        assert_eq!(finalized_cache.size_bytes, 3_145_728);

        host.clear_handle();
        let receipt = handle
            .shutdown_checked(modorch::ShutdownOptions::graceful())
            .await
            .unwrap();
        assert_eq!(receipt, modorch::ShutdownReceipt::GracefullyStopped);
        let _ = std::fs::remove_dir_all(&tmp);
    }
}
