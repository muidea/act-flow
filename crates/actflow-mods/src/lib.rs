//! Modorch component layer for ActFlow:
//! 5 Initiators (`ci.store`, `ci.git`, `ci.sandbox`, `ci.github`, `ci.runtime_http`)
//! and 4 Modules (`ci.coordinator`, `ci.worker`, `ci.reporter`, `ci.poller`),
//! side-effect-free `register_all`, and explicit `ComponentSelection` builders.

pub mod coordinator;
pub mod credentials_store;
pub mod doctor;
pub mod git;
pub mod github;
pub(crate) mod http_client;
pub mod pat_store;
pub mod poller;
pub mod reporter;
pub mod runner_store;
pub mod runtime_http;
pub mod sandbox;
pub mod store;
pub mod webhook_store;
pub mod worker;

use std::sync::Arc;

use actflow_proto::{TakeoverConfig, component_id};
use modorch::prelude::*;
use modorch::{ComponentSelection, FrameworkResult};

pub use coordinator::SharedCoordinatorState;
pub use doctor::run_doctor_checks;
pub use runtime_http::{HostHandles, LogHub, LogLineEvent};

/// Runtime assembly modes controlling explicit `ComponentSelection`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AssemblyMode {
    Daemon { trigger_head_on_init: bool },
    RunLocal,
    RunRepo { report_status: bool },
}

/// Side-effect-free registration of all 5 Initiator and 4 Module factories into `ApplicationBuilder`.
pub fn register_all(
    builder: &mut ApplicationBuilder,
    config: Arc<TakeoverConfig>,
    host: HostHandles,
    mode: AssemblyMode,
) -> FrameworkResult<Arc<SharedCoordinatorState>> {
    let in_memory_store = matches!(mode, AssemblyMode::RunLocal);
    let trigger_head_on_init = match mode {
        AssemblyMode::Daemon {
            trigger_head_on_init,
        } => trigger_head_on_init,
        _ => false,
    };

    let coord_shared = Arc::new(SharedCoordinatorState::default());

    builder.register_initiator(store::SqliteStoreFactory::new(
        config.clone(),
        in_memory_store,
    ))?;
    builder.register_initiator(git::GitPoolFactory::new(config.clone()))?;
    builder.register_initiator(sandbox::SandboxFactory::new(config.clone()))?;
    builder.register_initiator(github::GithubApiFactory::new(config.clone()))?;
    let draining = host.draining_flag();
    builder.register_initiator(runtime_http::RuntimeHttpFactory::new(config.clone(), host))?;

    builder.register_module(coordinator::CoordinatorFactory::new(
        config.clone(),
        coord_shared.clone(),
    ))?;
    builder.register_module(worker::WorkerFactory::new(
        config.clone(),
        coord_shared.clone(),
    ))?;
    builder.register_module(reporter::ReporterFactory::new(config.clone()))?;
    builder.register_module(poller::PollerFactory::new(
        config,
        trigger_head_on_init,
        draining,
    ))?;

    Ok(coord_shared)
}

/// Build an explicit `ComponentSelection` matching the assembly matrix in Section 3.2.
pub fn build_selection(mode: AssemblyMode) -> ComponentSelection {
    let mut sel = ComponentSelection::new();
    sel.enable_initiator(component_id::STORE);
    sel.enable_initiator(component_id::GIT);
    sel.enable_initiator(component_id::SANDBOX);
    sel.enable_initiator(component_id::RUNTIME_HTTP);
    sel.enable_module(component_id::COORDINATOR);
    sel.enable_module(component_id::WORKER);

    match mode {
        AssemblyMode::Daemon { .. } => {
            sel.enable_initiator(component_id::GITHUB);
            sel.enable_module(component_id::REPORTER);
            sel.enable_module(component_id::POLLER);
        }
        AssemblyMode::RunLocal => {}
        AssemblyMode::RunRepo { report_status } => {
            sel.enable_initiator(component_id::GITHUB);
            if report_status {
                sel.enable_module(component_id::REPORTER);
            }
        }
    }
    sel
}

#[cfg(test)]
mod tests {
    use super::*;
    use actflow_proto::{EventName, ExecuteOnceAck, ExecuteOnceRequest, TriggerSource, topic};
    use modorch::{Destination, MessageOptions, ShutdownOptions, ShutdownReceipt};
    use std::time::Duration;

    #[tokio::test]
    async fn local_mode_assembly_executes_script_workflow_and_shuts_down_gracefully() {
        let tmp = std::env::temp_dir().join(format!("actflow-local-e2e-{}", uuid::Uuid::new_v4()));
        let repo_dir = tmp.join("repo");
        let data_dir = tmp.join("data");
        std::fs::create_dir_all(repo_dir.join(".github/workflows")).unwrap();
        std::fs::write(
            repo_dir.join(".github/workflows/ci.yml"),
            r#"
name: Local Smoke
on: push
jobs:
  hello:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - id: greet
        run: |
          echo "hello from actflow"
          echo "msg=ok" >> "$GITHUB_OUTPUT"
"#,
        )
        .unwrap();

        let mut cfg = TakeoverConfig::default();
        cfg.global.data_dir = data_dir.to_string_lossy().to_string();
        cfg.global.stub_bind = "127.0.0.1:0".to_string();
        cfg.global.ui_bind = "127.0.0.1:0".to_string();
        let cfg = Arc::new(cfg);

        let host = HostHandles::new("test-token".to_string(), false);
        let mut log_rx = host.log_hub.subscribe();
        let mut builder = ApplicationBuilder::new("actflow-test");
        register_all(&mut builder, cfg, host.clone(), AssemblyMode::RunLocal).unwrap();

        let handle = builder
            .selection(build_selection(AssemblyMode::RunLocal))
            .build()
            .unwrap()
            .start()
            .await
            .unwrap();
        host.attach_handle(handle.clone());

        let req = ExecuteOnceRequest {
            repo: "local/smoke".to_string(),
            trigger_source: TriggerSource::Local,
            event_name: EventName::Push,
            ref_name: "refs/heads/main".to_string(),
            head_sha: "0000000000000000000000000000000000000000".to_string(),
            checkout_sha: "0000000000000000000000000000000000000000".to_string(),
            workflow_file: Some("ci.yml".to_string()),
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
                    lane_key: Some("manual:local/smoke:e2e".to_string()),
                    ..Default::default()
                },
                Duration::from_secs(5),
            )
            .await
            .unwrap()
            .wait(Duration::from_secs(5))
            .await
            .unwrap();

        let mut outcome_rx = ack.outcome_rx.clone();
        let outcome = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                if let Some(res) = outcome_rx.borrow().clone() {
                    return res;
                }
                outcome_rx.changed().await.unwrap();
            }
        })
        .await
        .expect("workflow finishes");
        assert_eq!(outcome.exit_code, 0);

        let mut saw_hello = false;
        while let Ok(ev) = log_rx.try_recv() {
            if ev.line.contains("hello from actflow") {
                saw_hello = true;
            }
        }
        assert!(saw_hello, "expected sanitized log line over host LogHub");

        host.clear_handle();
        let receipt = handle
            .shutdown_checked(ShutdownOptions::graceful())
            .await
            .unwrap();
        assert_eq!(receipt, ShutdownReceipt::GracefullyStopped);
        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[tokio::test]
    async fn daemon_mode_web_ui_auth_csp_and_project_crud_end_to_end() {
        let tmp = std::env::temp_dir().join(format!("actflow-daemon-e2e-{}", uuid::Uuid::new_v4()));
        let data_dir = tmp.join("data");
        // Reserve a free local port cleanly for the test
        let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let ui_port = probe.local_addr().unwrap().port();
        drop(probe);

        let mut cfg = TakeoverConfig::default();
        cfg.global.data_dir = data_dir.to_string_lossy().to_string();
        cfg.global.stub_bind = "127.0.0.1:0".to_string();
        cfg.global.ui_bind = format!("127.0.0.1:{ui_port}");
        cfg.global.poll_interval_secs = 3600;
        let cfg = Arc::new(cfg);

        let token = "e2e-secret-admin-token".to_string();
        let host = HostHandles::new(token.clone(), true);
        let mode = AssemblyMode::Daemon {
            trigger_head_on_init: false,
        };
        let mut builder = ApplicationBuilder::new("actflow-daemon-e2e");
        register_all(&mut builder, cfg, host.clone(), mode).unwrap();

        let handle = builder
            .selection(build_selection(mode))
            .build()
            .unwrap()
            .start()
            .await
            .unwrap();
        host.attach_handle(handle.clone());

        let base = format!("http://127.0.0.1:{ui_port}");
        let base_clone = base.clone();
        let token_clone = token.clone();
        tokio::task::spawn_blocking(move || {
            // 1. Index HTML carries zero-inline CSP header and site icon references
            let mut resp = ureq::get(&format!("{base_clone}/")).call().unwrap();
            let csp = resp
                .headers()
                .get("content-security-policy")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .to_string();
            assert!(csp.contains("script-src 'self'"));
            let html = resp.body_mut().read_to_string().unwrap();
            assert!(html.contains("/assets/favicon.svg"));
            assert!(html.contains("/favicon.ico"));

            // 1b. Unauthenticated site icon endpoints serve valid bytes with CSP/nosniff headers
            let mut ico_resp = ureq::get(&format!("{base_clone}/favicon.ico"))
                .call()
                .unwrap();
            assert_eq!(ico_resp.status().as_u16(), 200);
            assert!(
                ico_resp
                    .headers()
                    .get("content-type")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("")
                    .contains("image/x-icon")
            );
            assert_eq!(
                ico_resp
                    .headers()
                    .get("x-content-type-options")
                    .and_then(|v| v.to_str().ok()),
                Some("nosniff")
            );
            assert!(ico_resp.headers().get("content-security-policy").is_some());
            let ico_bytes = ico_resp.body_mut().read_to_vec().unwrap();
            assert!(ico_bytes.starts_with(&[0x00, 0x00, 0x01, 0x00]));

            for svg_path in ["/assets/favicon.svg", "/favicon.svg"] {
                let mut svg_resp = ureq::get(&format!("{base_clone}{svg_path}"))
                    .call()
                    .unwrap();
                assert_eq!(svg_resp.status().as_u16(), 200);
                assert!(
                    svg_resp
                        .headers()
                        .get("content-type")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .contains("image/svg+xml")
                );
                let svg_body = svg_resp.body_mut().read_to_string().unwrap();
                assert!(svg_body.contains("<svg"));
            }

            for png_path in ["/assets/apple-touch-icon.png", "/apple-touch-icon.png"] {
                let mut png_resp = ureq::get(&format!("{base_clone}{png_path}"))
                    .call()
                    .unwrap();
                assert_eq!(png_resp.status().as_u16(), 200);
                assert!(
                    png_resp
                        .headers()
                        .get("content-type")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .contains("image/png")
                );
                let png_bytes = png_resp.body_mut().read_to_vec().unwrap();
                assert!(png_bytes.starts_with(b"\x89PNG\r\n\x1a\n"));
            }

            // 2. Unauthenticated admin write returns 401
            let unauth = ureq::post(&format!("{base_clone}/api/v1/admin/projects"))
                .header("X-ActFlow-Admin", "1")
                .config()
                .http_status_as_error(false)
                .build()
                .send_json(serde_json::json!({ "repo": "example-org/demo" }))
                .unwrap();
            assert_eq!(unauth.status().as_u16(), 401);

            // 2b. Cross-origin login CSRF rejected with 403
            let evil_login = ureq::post(&format!("{base_clone}/api/v1/auth/login"))
                .header("Origin", "https://attacker.invalid")
                .config()
                .http_status_as_error(false)
                .build()
                .send_json(serde_json::json!({ "token": token_clone }))
                .unwrap();
            assert_eq!(evil_login.status().as_u16(), 403);

            // 3. Login exchanges admin_token for HttpOnly SameSite=Strict cookie
            let login = ureq::post(&format!("{base_clone}/api/v1/auth/login"))
                .send_json(serde_json::json!({ "token": token_clone }))
                .unwrap();
            assert_eq!(login.status().as_u16(), 200);
            let set_cookie = login
                .headers()
                .get("set-cookie")
                .and_then(|v| v.to_str().ok())
                .unwrap()
                .to_string();
            assert!(set_cookie.contains("HttpOnly"));
            assert!(set_cookie.contains("SameSite=Strict"));
            let cookie_pair = set_cookie.split(';').next().unwrap().to_string();

            // 4. Missing CSRF header rejected with 403
            let no_csrf = ureq::post(&format!("{base_clone}/api/v1/admin/projects"))
                .header("Cookie", &cookie_pair)
                .config()
                .http_status_as_error(false)
                .build()
                .send_json(serde_json::json!({
                    "repo": "example-org/demo",
                    "enabled": true,
                    "branches": ["main"]
                }))
                .unwrap();
            assert_eq!(no_csrf.status().as_u16(), 403);

            // 4b. Mismatched Origin header rejected with 403
            let bad_origin = ureq::post(&format!("{base_clone}/api/v1/admin/projects"))
                .header("Cookie", &cookie_pair)
                .header("X-ActFlow-Admin", "1")
                .header("Origin", "https://attacker.invalid")
                .config()
                .http_status_as_error(false)
                .build()
                .send_json(serde_json::json!({
                    "repo": "example-org/demo",
                    "enabled": true,
                    "branches": ["main"]
                }))
                .unwrap();
            assert_eq!(bad_origin.status().as_u16(), 403);

            // 5. Authenticated + CSRF header creates project cleanly
            let created = ureq::post(&format!("{base_clone}/api/v1/admin/projects"))
                .header("Cookie", &cookie_pair)
                .header("X-ActFlow-Admin", "1")
                .send_json(serde_json::json!({
                    "repo": "example-org/demo",
                    "enabled": true,
                    "branches": ["main"],
                    "tags": ["v*"],
                    "poll_prs": true,
                    "fork_pr_policy": "skip",
                    "secret_refs": { "TOKEN": "env:DEMO_TOKEN" }
                }))
                .unwrap();
            assert_eq!(created.status().as_u16(), 201);

            // 6. /_health returns serializable HealthSnapshotDto with all 9 components
            let mut health = ureq::get(&format!("{base_clone}/_health"))
                .header("Cookie", &cookie_pair)
                .call()
                .unwrap();
            let snap: actflow_proto::HealthSnapshotDto =
                serde_json::from_str(&health.body_mut().read_to_string().unwrap()).unwrap();
            assert_eq!(snap.components.len(), 9);
            assert!(snap.ready);
        })
        .await
        .unwrap();

        host.clear_handle();
        let receipt = handle
            .shutdown_checked(ShutdownOptions::graceful())
            .await
            .unwrap();
        assert_eq!(receipt, ShutdownReceipt::GracefullyStopped);
        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[tokio::test]
    async fn composite_action_recursive_nested_node_post_outputs_and_env_bubbling_e2e() {
        let tmp = std::env::temp_dir().join(format!("actflow-comp-e2e-{}", uuid::Uuid::new_v4()));
        let repo_dir = tmp.join("repo");
        let data_dir = tmp.join("data");
        std::fs::create_dir_all(repo_dir.join(".github/workflows")).unwrap();
        std::fs::create_dir_all(repo_dir.join(".github/actions/inner-node")).unwrap();
        std::fs::create_dir_all(repo_dir.join(".github/actions/outer-composite")).unwrap();

        // Inner Node20 action with main + post hook
        std::fs::write(
            repo_dir.join(".github/actions/inner-node/action.yml"),
            r#"
name: Inner Node
inputs:
  tag:
    default: default-tag
runs:
  using: node20
  main: main.js
  post: post.js
"#,
        )
        .unwrap();
        std::fs::write(
            repo_dir.join(".github/actions/inner-node/main.js"),
            r#"
const fs = require('fs');
console.log('INNER_NODE_MAIN=' + process.env.INPUT_TAG);
if (process.env.GITHUB_STATE) {
  fs.appendFileSync(process.env.GITHUB_STATE, 'saved_tag=' + process.env.INPUT_TAG + '\n');
}
if (process.env.GITHUB_OUTPUT) {
  fs.appendFileSync(process.env.GITHUB_OUTPUT, 'node_res=' + process.env.INPUT_TAG + '-ok\n');
}
"#,
        )
        .unwrap();
        std::fs::write(
            repo_dir.join(".github/actions/inner-node/post.js"),
            r#"
console.log('INNER_NODE_POST_LIFO=' + (process.env.STATE_saved_tag || 'missing'));
"#,
        )
        .unwrap();

        // Outer Composite action nesting inner-node + bubbling GITHUB_ENV + returning outputs
        std::fs::write(
            repo_dir.join(".github/actions/outer-composite/action.yml"),
            r#"
name: Outer Composite
inputs:
  greeting:
    required: true
outputs:
  combined:
    value: "${{ inputs.greeting }}::${{ steps.inner.outputs.node_res }}"
runs:
  using: composite
  steps:
    - id: prep
      shell: bash
      run: |
        echo "BUBBLED_ENV=from-composite" >> "$GITHUB_ENV"
    - id: inner
      uses: ./.github/actions/inner-node
      with:
        tag: "${{ inputs.greeting }}"
"#,
        )
        .unwrap();

        // Workflow consuming composite output and bubbled env var
        std::fs::write(
            repo_dir.join(".github/workflows/composite.yml"),
            r#"
name: Composite E2E
on: push
jobs:
  verify:
    runs-on: ubuntu-latest
    steps:
      - id: comp
        uses: ./.github/actions/outer-composite
        with:
          greeting: alpha
      - run: |
          echo "DOWNSTREAM_OUT=${{ steps.comp.outputs.combined }}"
          echo "DOWNSTREAM_ENV=$BUBBLED_ENV"
"#,
        )
        .unwrap();

        let mut cfg = TakeoverConfig::default();
        cfg.global.data_dir = data_dir.to_string_lossy().to_string();
        cfg.global.stub_bind = "127.0.0.1:0".to_string();
        cfg.global.ui_bind = "127.0.0.1:0".to_string();
        let cfg = Arc::new(cfg);

        let host = HostHandles::new("test-token".to_string(), false);
        let mut log_rx = host.log_hub.subscribe();
        let mut builder = ApplicationBuilder::new("actflow-comp-e2e");
        register_all(&mut builder, cfg, host.clone(), AssemblyMode::RunLocal).unwrap();

        let handle = builder
            .selection(build_selection(AssemblyMode::RunLocal))
            .build()
            .unwrap()
            .start()
            .await
            .unwrap();

        let req = ExecuteOnceRequest {
            repo: "local/composite".to_string(),
            trigger_source: TriggerSource::Local,
            event_name: EventName::Push,
            ref_name: "refs/heads/main".to_string(),
            head_sha: "0000000000000000000000000000000000000000".to_string(),
            checkout_sha: "0000000000000000000000000000000000000000".to_string(),
            workflow_file: Some("composite.yml".to_string()),
            job_filter: None,
            matrix_filter: Default::default(),
            backend_override: Some(actflow_proto::BackendKind::Host),
            report_status: false,
            local_repo_dir: Some(repo_dir.clone()),
            event_payload_json: "{}".to_string(),
            default_branch: "main".to_string(),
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
                    lane_key: Some("manual:local/composite:test".to_string()),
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
        let outcome = tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                if let Some(res) = rx.borrow().clone() {
                    break res;
                }
                rx.changed().await.unwrap();
            }
        })
        .await
        .expect("composite run should finish promptly");

        assert_eq!(outcome.exit_code, 0, "summary: {}", outcome.summary);

        let mut lines = Vec::new();
        while let Ok(ev) = log_rx.try_recv() {
            lines.push(ev.line);
        }
        assert!(
            lines.iter().any(|l| l.contains("INNER_NODE_MAIN=alpha")),
            "expected nested node main output; got: {lines:?}"
        );
        assert!(
            lines
                .iter()
                .any(|l| l.contains("DOWNSTREAM_OUT=alpha::alpha-ok")),
            "expected composite output to propagate; got: {lines:?}"
        );
        assert!(
            lines
                .iter()
                .any(|l| l.contains("DOWNSTREAM_ENV=from-composite")),
            "expected GITHUB_ENV to bubble to parent job; got: {lines:?}"
        );
        assert!(
            lines
                .iter()
                .any(|l| l.contains("INNER_NODE_POST_LIFO=alpha")),
            "expected nested node post hook to run on parent post_stack with saved state; got: {lines:?}"
        );

        host.clear_handle();
        let receipt = handle
            .shutdown_checked(ShutdownOptions::graceful())
            .await
            .unwrap();
        assert_eq!(receipt, ShutdownReceipt::GracefullyStopped);
        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[tokio::test]
    async fn checked_shutdown_surfaces_stop_incomplete_and_recovers_once_released() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use tokio::sync::Notify;

        struct GateInitiatorFactory {
            release: Arc<Notify>,
            entered: Arc<AtomicBool>,
        }

        struct GateInitiator {
            release: Arc<Notify>,
            entered: Arc<AtomicBool>,
        }

        impl InitiatorFactory for GateInitiatorFactory {
            fn descriptor(&self) -> ComponentDescriptor {
                ComponentDescriptor::new(ComponentRef::initiator("test.gate"))
            }
            fn create(
                &self,
                _config: &modorch::ComponentConfig,
            ) -> FrameworkResult<Box<dyn Initiator>> {
                Ok(Box::new(GateInitiator {
                    release: self.release.clone(),
                    entered: self.entered.clone(),
                }))
            }
        }

        #[async_trait::async_trait]
        impl Lifecycle for GateInitiator {}

        #[async_trait::async_trait]
        impl Initiator for GateInitiator {
            fn descriptor(&self) -> ComponentDescriptor {
                ComponentDescriptor::new(ComponentRef::initiator("test.gate"))
            }

            async fn activate_ingress(&mut self, ctx: &RuntimeContext) -> FrameworkResult<()> {
                let release = self.release.clone();
                let entered = self.entered.clone();
                ctx.tasks.spawn(move |_cancel| async move {
                    entered.store(true, Ordering::SeqCst);
                    release.notified().await;
                    Ok(())
                })?;
                Ok(())
            }
        }

        let release = Arc::new(Notify::new());
        let entered = Arc::new(AtomicBool::new(false));
        let mut builder = ApplicationBuilder::new("actflow-shutdown-incomplete-test");
        builder
            .register_initiator(GateInitiatorFactory {
                release: release.clone(),
                entered: entered.clone(),
            })
            .unwrap();

        let mut sel = ComponentSelection::new();
        sel.enable_initiator("test.gate");
        let handle = builder
            .selection(sel)
            .build()
            .unwrap()
            .start()
            .await
            .unwrap();

        // Wait until the managed task is actively running
        for _ in 0..50 {
            if entered.load(Ordering::SeqCst) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(entered.load(Ordering::SeqCst));

        // Short timeout must NOT report GracefullyStopped while managed task is still blocked
        let first = handle
            .shutdown_checked(ShutdownOptions {
                timeout: Duration::from_millis(60),
            })
            .await;
        assert!(
            !matches!(first, Ok(ShutdownReceipt::GracefullyStopped)),
            "blocked task must not be masked as GracefullyStopped: {first:?}"
        );

        // Release task so shutdown completes cleanly without leaking resources
        release.notify_waiters();
        let second = handle.shutdown_checked(ShutdownOptions::graceful()).await;
        assert!(
            matches!(second, Ok(ShutdownReceipt::GracefullyStopped)),
            "expected clean completion after releasing task: {second:?}"
        );
    }

    #[tokio::test]
    async fn reusable_workflow_local_call_inputs_and_outputs_end_to_end() {
        let tmp =
            std::env::temp_dir().join(format!("actflow-reusable-e2e-{}", uuid::Uuid::new_v4()));
        let repo_dir = tmp.join("repo");
        let data_dir = tmp.join("data");
        std::fs::create_dir_all(repo_dir.join(".github/workflows")).unwrap();

        std::fs::write(
            repo_dir.join(".github/workflows/reusable.yml"),
            r#"
name: Reusable Package
on:
  workflow_call:
    inputs:
      target:
        required: true
      channel:
        default: stable
    outputs:
      pkg_tag:
        value: "${{ jobs.pkg.outputs.tag }}"
jobs:
  pkg:
    runs-on: ubuntu-latest
    outputs:
      tag: "${{ steps.build.outputs.tag }}"
    steps:
      - id: build
        run: |
          echo "CALLEE_INPUT=${{ inputs.target }}-${{ inputs.channel }}"
          echo "tag=release-${{ inputs.target }}-${{ inputs.channel }}" >> "$GITHUB_OUTPUT"
"#,
        )
        .unwrap();

        std::fs::write(
            repo_dir.join(".github/workflows/caller.yml"),
            r#"
name: Caller Pipeline
on: push
jobs:
  call_build:
    uses: ./.github/workflows/reusable.yml
    with:
      target: linux-amd64
  deploy:
    needs: call_build
    runs-on: ubuntu-latest
    steps:
      - run: echo "DEPLOY_GOT=${{ needs.call_build.outputs.pkg_tag }}"
"#,
        )
        .unwrap();

        let mut cfg = TakeoverConfig::default();
        cfg.global.data_dir = data_dir.to_string_lossy().to_string();
        cfg.global.stub_bind = "127.0.0.1:0".to_string();
        cfg.global.ui_bind = "127.0.0.1:0".to_string();
        let cfg = Arc::new(cfg);

        let host = HostHandles::new("test-token".to_string(), false);
        let mut log_rx = host.log_hub.subscribe();
        let mut builder = ApplicationBuilder::new("actflow-reusable-e2e");
        register_all(&mut builder, cfg, host.clone(), AssemblyMode::RunLocal).unwrap();

        let handle = builder
            .selection(build_selection(AssemblyMode::RunLocal))
            .build()
            .unwrap()
            .start()
            .await
            .unwrap();

        let req = ExecuteOnceRequest {
            repo: "local/reusable".to_string(),
            trigger_source: TriggerSource::Local,
            event_name: EventName::Push,
            ref_name: "refs/heads/main".to_string(),
            head_sha: "0000000000000000000000000000000000000000".to_string(),
            checkout_sha: "0000000000000000000000000000000000000000".to_string(),
            workflow_file: Some("caller.yml".to_string()),
            job_filter: None,
            matrix_filter: Default::default(),
            backend_override: Some(actflow_proto::BackendKind::Host),
            report_status: false,
            local_repo_dir: Some(repo_dir.clone()),
            event_payload_json: "{}".to_string(),
            default_branch: "main".to_string(),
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
                    lane_key: Some("manual:local/reusable:test".to_string()),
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
        let outcome = tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                if let Some(res) = rx.borrow().clone() {
                    break res;
                }
                rx.changed().await.unwrap();
            }
        })
        .await
        .expect("reusable workflow run should finish");

        assert_eq!(outcome.exit_code, 0, "summary: {}", outcome.summary);

        let mut lines = Vec::new();
        while let Ok(ev) = log_rx.try_recv() {
            lines.push(ev.line);
        }
        assert!(
            lines
                .iter()
                .any(|l| l.contains("CALLEE_INPUT=linux-amd64-stable")),
            "expected callee inputs; got {lines:?}"
        );
        assert!(
            lines
                .iter()
                .any(|l| l.contains("DEPLOY_GOT=release-linux-amd64-stable")),
            "expected caller downstream job to receive workflow_call output; got {lines:?}"
        );

        host.clear_handle();
        let receipt = handle
            .shutdown_checked(ShutdownOptions::graceful())
            .await
            .unwrap();
        assert_eq!(receipt, ShutdownReceipt::GracefullyStopped);
        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[tokio::test]
    async fn environment_approval_gate_pauses_then_resumes_on_admin_approve_e2e() {
        let tmp =
            std::env::temp_dir().join(format!("actflow-approval-e2e-{}", uuid::Uuid::new_v4()));
        let repo_dir = tmp.join("repo");
        let data_dir = tmp.join("data");
        std::fs::create_dir_all(repo_dir.join(".github/workflows")).unwrap();
        std::fs::write(
            repo_dir.join(".github/workflows/deploy.yml"),
            r#"
name: Prod Deploy
on: push
jobs:
  ship:
    runs-on: ubuntu-latest
    environment: production
    steps:
      - run: |
          echo "PROD_VAR=${{ vars.DEPLOY_TARGET }}"
          echo "GH_ENV=${{ github.environment }}"
"#,
        )
        .unwrap();

        let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let ui_port = probe.local_addr().unwrap().port();
        drop(probe);

        let mut prod_env = actflow_proto::EnvironmentConfig {
            require_approval: true,
            ..Default::default()
        };
        prod_env
            .vars
            .insert("DEPLOY_TARGET".to_string(), "cluster-eu-1".to_string());
        let mut proj = actflow_proto::ProjectConfig {
            repo: "example-org/deploy-demo".to_string(),
            enabled: false,
            ..Default::default()
        };
        proj.environments.insert("production".to_string(), prod_env);

        let mut cfg = TakeoverConfig::default();
        cfg.global.data_dir = data_dir.to_string_lossy().to_string();
        cfg.global.stub_bind = "127.0.0.1:0".to_string();
        cfg.global.ui_bind = format!("127.0.0.1:{ui_port}");
        cfg.global.poll_interval_secs = 3600;
        cfg.projects.push(proj);
        let cfg = Arc::new(cfg);

        let token = "approval-e2e-admin-token".to_string();
        let host = HostHandles::new(token.clone(), true);
        let mut log_rx = host.log_hub.subscribe();
        let mode = AssemblyMode::Daemon {
            trigger_head_on_init: false,
        };
        let mut builder = ApplicationBuilder::new("actflow-approval-e2e");
        register_all(&mut builder, cfg, host.clone(), mode).unwrap();

        let handle = builder
            .selection(build_selection(mode))
            .build()
            .unwrap()
            .start()
            .await
            .unwrap();
        host.attach_handle(handle.clone());

        let req = ExecuteOnceRequest {
            repo: "example-org/deploy-demo".to_string(),
            trigger_source: TriggerSource::Local,
            event_name: EventName::Push,
            ref_name: "refs/heads/main".to_string(),
            head_sha: "0000000000000000000000000000000000000000".to_string(),
            checkout_sha: "0000000000000000000000000000000000000000".to_string(),
            workflow_file: Some("deploy.yml".to_string()),
            job_filter: None,
            matrix_filter: Default::default(),
            backend_override: Some(actflow_proto::BackendKind::Host),
            report_status: false,
            local_repo_dir: Some(repo_dir.clone()),
            event_payload_json: "{}".to_string(),
            default_branch: "main".to_string(),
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
                    lane_key: Some("manual:example-org/deploy-demo:test".to_string()),
                    ..Default::default()
                },
                Duration::from_secs(5),
            )
            .await
            .unwrap()
            .wait(Duration::from_secs(10))
            .await
            .unwrap();

        let base = format!("http://127.0.0.1:{ui_port}");
        let base_for_sse = base.clone();
        let tok_clone = token.clone();
        let approved_job_id = tokio::task::spawn_blocking(move || {
            let mut job_id = String::new();
            for _ in 0..40 {
                let mut resp =
                    ureq::get(&format!("{base}/api/v1/readonly/approvals?status=Pending"))
                        .call()
                        .unwrap();
                let list: Vec<actflow_proto::EnvironmentApprovalRecord> =
                    serde_json::from_str(&resp.body_mut().read_to_string().unwrap()).unwrap();
                if let Some(first) = list.first() {
                    assert_eq!(first.environment_name, "production");
                    job_id = first.job_run_id.clone();
                    break;
                }
                std::thread::sleep(Duration::from_millis(50));
            }
            assert!(
                !job_id.is_empty(),
                "expected pending approval record for production"
            );

            let approve_resp =
                ureq::post(&format!("{base}/api/v1/admin/approvals/{job_id}/approve"))
                    .header("Authorization", &format!("Bearer {tok_clone}"))
                    .header("X-ActFlow-Admin", "1")
                    .send_json(serde_json::json!({ "note": "LGTM ship it" }))
                    .unwrap();
            assert_eq!(approve_resp.status().as_u16(), 200);
            job_id
        })
        .await
        .unwrap();

        let mut rx = ack.outcome_rx.clone();
        let outcome = tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                if let Some(res) = rx.borrow().clone() {
                    break res;
                }
                rx.changed().await.unwrap();
            }
        })
        .await
        .expect("approved production job should complete");

        assert_eq!(outcome.exit_code, 0, "summary: {}", outcome.summary);

        let mut lines = Vec::new();
        while let Ok(ev) = log_rx.try_recv() {
            lines.push(ev.line);
        }
        assert!(
            lines.iter().any(|l| l.contains("PROD_VAR=cluster-eu-1")),
            "expected environment-scoped var injection; got {lines:?}"
        );
        assert!(
            lines.iter().any(|l| l.contains("GH_ENV=production")),
            "expected github.environment context; got {lines:?}"
        );

        // Regression test for Bug #4: SSE log stream on a completed job must emit `event: done` and close promptly.
        let run_id_for_sse = ack.run_id.clone();
        let sse_body = tokio::task::spawn_blocking(move || {
            let url = format!("{base_for_sse}/runs/{run_id_for_sse}/jobs/{approved_job_id}/events");
            let mut resp = ureq::get(&url)
                .header("Accept", "text/event-stream")
                .config()
                .timeout_global(Some(Duration::from_secs(5)))
                .build()
                .call()
                .expect("SSE request on completed job should terminate promptly");
            assert_eq!(resp.status().as_u16(), 200);
            resp.body_mut().read_to_string().unwrap()
        })
        .await
        .unwrap();
        assert!(
            sse_body.contains("PROD_VAR=cluster-eu-1"),
            "expected job log line in SSE stream; got {sse_body:?}"
        );
        assert!(
            sse_body.contains("event: done"),
            "expected `event: done` terminator in SSE stream; got {sse_body:?}"
        );

        host.clear_handle();
        let receipt = handle
            .shutdown_checked(ShutdownOptions::graceful())
            .await
            .unwrap();
        assert_eq!(receipt, ShutdownReceipt::GracefullyStopped);
        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[tokio::test]
    async fn web_ui_github_pat_lifecycle_and_masking_e2e() {
        use actflow_proto::{
            GithubPatStatusDto, GithubPatVerifyResultDto, UpdateGithubPatResponse,
        };

        let valid_pat = "ghp_valid_live_pat_9876543210";
        let invalid_pat = "ghp_invalid_token_0000000000";

        let mock_router = axum::Router::new().route(
            "/rate_limit",
            axum::routing::get(|headers: axum::http::HeaderMap| async move {
                let auth = headers
                    .get(axum::http::header::AUTHORIZATION)
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("");
                if auth == "Bearer ghp_valid_live_pat_9876543210" {
                    axum::response::Response::builder()
                        .status(200)
                        .header("x-oauth-scopes", "repo, workflow")
                        .header("x-ratelimit-remaining", "4999")
                        .body(axum::body::Body::from("{}"))
                        .unwrap()
                } else {
                    axum::response::Response::builder()
                        .status(401)
                        .body(axum::body::Body::from(r#"{"message":"Bad credentials"}"#))
                        .unwrap()
                }
            }),
        );
        let mock_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mock_addr = mock_listener.local_addr().unwrap();
        let mock_task = tokio::spawn(async move {
            let _ = axum::serve(mock_listener, mock_router).await;
        });

        let tmp = std::env::temp_dir().join(format!("actflow-pat-e2e-{}", uuid::Uuid::new_v4()));
        let data_dir = tmp.join("data");
        std::fs::create_dir_all(&data_dir).unwrap();

        let mut cfg = TakeoverConfig::default();
        cfg.global.data_dir = data_dir.to_string_lossy().to_string();
        cfg.global.stub_bind = "127.0.0.1:0".to_string();
        cfg.global.ui_bind = "127.0.0.1:0".to_string();
        cfg.github.api_base = format!("http://127.0.0.1:{}", mock_addr.port());
        cfg.github.token_env = "ACTFLOW_E2E_PAT_UNSET_9F3A".to_string();
        let cfg = Arc::new(cfg);

        let admin_token = "pat-e2e-admin-token".to_string();
        let host = HostHandles::new(admin_token.clone(), true);
        let mode = AssemblyMode::RunLocal;
        let mut builder = ApplicationBuilder::new("actflow-pat-e2e");
        register_all(&mut builder, cfg.clone(), host.clone(), mode).unwrap();
        let handle = builder
            .selection(build_selection(mode))
            .build()
            .unwrap()
            .start()
            .await
            .unwrap();
        host.attach_handle(handle.clone());

        let ui_addr = host.bound_ui_addr().expect("ui_addr must be bound");
        let stub_addr = host.bound_stub_addr();
        let base = format!("http://127.0.0.1:{}", ui_addr.port());
        let pat_file = pat_store::pat_file_path(&data_dir);
        let pat_file_check = pat_file.clone();
        let tok = admin_token.clone();

        tokio::task::spawn_blocking(move || {
            // 1. Unauthenticated GET -> 401
            let r = ureq::get(&format!("{base}/api/v1/admin/github-pat"))
                .config()
                .http_status_as_error(false)
                .proxy(None)
                .build()
                .call()
                .unwrap();
            assert_eq!(r.status().as_u16(), 401);

            // 2. Cookie session missing CSRF header -> 403 CSRF_REJECTED
            let login_r = ureq::post(&format!("{base}/api/v1/auth/login"))
                .config()
                .http_status_as_error(false)
                .proxy(None)
                .build()
                .send_json(serde_json::json!({ "token": tok }))
                .unwrap();
            let cookie = login_r
                .headers()
                .get("set-cookie")
                .and_then(|v| v.to_str().ok())
                .unwrap()
                .split(';')
                .next()
                .unwrap()
                .to_string();
            let mut r = ureq::put(&format!("{base}/api/v1/admin/github-pat"))
                .header("Cookie", &cookie)
                .config()
                .http_status_as_error(false)
                .proxy(None)
                .build()
                .send_json(serde_json::json!({ "token": valid_pat, "verify": false }))
                .unwrap();
            assert_eq!(r.status().as_u16(), 403);
            let body = r.body_mut().read_to_string().unwrap();
            assert!(body.contains("CSRF_REJECTED"), "got {body}");

            // 3. Cross-site Origin -> 403 CSRF_REJECTED
            let mut r = ureq::put(&format!("{base}/api/v1/admin/github-pat"))
                .header("Authorization", &format!("Bearer {tok}"))
                .header("X-ActFlow-Admin", "1")
                .header("Origin", "https://evil.example")
                .config()
                .http_status_as_error(false)
                .proxy(None)
                .build()
                .send_json(serde_json::json!({ "token": valid_pat, "verify": false }))
                .unwrap();
            assert_eq!(r.status().as_u16(), 403);
            let body = r.body_mut().read_to_string().unwrap();
            assert!(body.contains("CSRF_REJECTED"), "got {body}");

            // 4. Initial GET -> unconfigured
            let mut r = ureq::get(&format!("{base}/api/v1/admin/github-pat"))
                .header("Authorization", &format!("Bearer {tok}"))
                .config()
                .http_status_as_error(false)
                .proxy(None)
                .build()
                .call()
                .unwrap();
            assert_eq!(r.status().as_u16(), 200);
            let st: GithubPatStatusDto =
                serde_json::from_str(&r.body_mut().read_to_string().unwrap()).unwrap();
            assert!(!st.configured);
            assert_eq!(st.source, "none");
            assert!(st.masked_preview.is_none());

            // 5. POST /test with empty body when unconfigured -> 400 PAT_MISSING
            let mut r = ureq::post(&format!("{base}/api/v1/admin/github-pat/test"))
                .header("Authorization", &format!("Bearer {tok}"))
                .header("X-ActFlow-Admin", "1")
                .config()
                .http_status_as_error(false)
                .proxy(None)
                .build()
                .send_empty()
                .unwrap();
            assert_eq!(r.status().as_u16(), 400);
            assert!(
                r.body_mut()
                    .read_to_string()
                    .unwrap()
                    .contains("PAT_MISSING")
            );

            // 6. POST /test with candidate valid PAT -> 200 valid, does NOT persist file
            let mut r = ureq::post(&format!("{base}/api/v1/admin/github-pat/test"))
                .header("Authorization", &format!("Bearer {tok}"))
                .header("X-ActFlow-Admin", "1")
                .config()
                .http_status_as_error(false)
                .proxy(None)
                .build()
                .send_json(serde_json::json!({ "token": valid_pat }))
                .unwrap();
            assert_eq!(r.status().as_u16(), 200);
            let raw_test = r.body_mut().read_to_string().unwrap();
            assert!(!raw_test.contains(valid_pat));
            let vres: GithubPatVerifyResultDto = serde_json::from_str(&raw_test).unwrap();
            assert!(vres.valid);
            assert_eq!(vres.scopes.as_deref(), Some("repo, workflow"));
            assert_eq!(vres.rate_limit_remaining, Some(4999));
            assert!(!pat_file_check.exists());

            // 7. PUT with invalid token & verify=true -> 400 PAT_INVALID, does NOT persist
            let mut r = ureq::put(&format!("{base}/api/v1/admin/github-pat"))
                .header("Authorization", &format!("Bearer {tok}"))
                .header("X-ActFlow-Admin", "1")
                .config()
                .http_status_as_error(false)
                .proxy(None)
                .build()
                .send_json(serde_json::json!({ "token": invalid_pat, "verify": true }))
                .unwrap();
            assert_eq!(r.status().as_u16(), 400);
            let raw_err = r.body_mut().read_to_string().unwrap();
            assert!(raw_err.contains("PAT_INVALID"), "got {raw_err}");
            assert!(!raw_err.contains(invalid_pat));
            assert!(!pat_file_check.exists());

            // 8. PUT with valid token & verify=true -> 200, masked response, 0600 file
            let mut r = ureq::put(&format!("{base}/api/v1/admin/github-pat"))
                .header("Authorization", &format!("Bearer {tok}"))
                .header("X-ActFlow-Admin", "1")
                .config()
                .http_status_as_error(false)
                .proxy(None)
                .build()
                .send_json(serde_json::json!({ "token": valid_pat, "verify": true }))
                .unwrap();
            assert_eq!(r.status().as_u16(), 200);
            let raw_put = r.body_mut().read_to_string().unwrap();
            assert!(!raw_put.contains(valid_pat));
            let put_resp: UpdateGithubPatResponse = serde_json::from_str(&raw_put).unwrap();
            assert!(put_resp.status.configured);
            assert_eq!(put_resp.status.source, "ui_override");
            assert_eq!(
                put_resp.status.masked_preview.as_deref(),
                Some("ghp_••••••3210")
            );
            assert!(put_resp.verify.as_ref().is_some_and(|v| v.valid));
            assert!(pat_file_check.exists());
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let mode = std::fs::metadata(&pat_file_check)
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777;
                assert_eq!(mode, 0o600, "expected 0600, got {mode:o}");
            }

            // 9. GET returns masked preview & ui_override without leaking plaintext
            let mut r = ureq::get(&format!("{base}/api/v1/admin/github-pat"))
                .header("Authorization", &format!("Bearer {tok}"))
                .config()
                .http_status_as_error(false)
                .proxy(None)
                .build()
                .call()
                .unwrap();
            assert_eq!(r.status().as_u16(), 200);
            let raw_get = r.body_mut().read_to_string().unwrap();
            assert!(!raw_get.contains(valid_pat));
            let st_get: GithubPatStatusDto = serde_json::from_str(&raw_get).unwrap();
            assert_eq!(st_get.source, "ui_override");
            assert_eq!(st_get.masked_preview.as_deref(), Some("ghp_••••••3210"));

            // 10. POST /test with empty body tests stored PAT directly
            let mut r = ureq::post(&format!("{base}/api/v1/admin/github-pat/test"))
                .header("Authorization", &format!("Bearer {tok}"))
                .header("X-ActFlow-Admin", "1")
                .config()
                .http_status_as_error(false)
                .proxy(None)
                .build()
                .send_empty()
                .unwrap();
            assert_eq!(r.status().as_u16(), 200);
            let vres_stored: GithubPatVerifyResultDto =
                serde_json::from_str(&r.body_mut().read_to_string().unwrap()).unwrap();
            assert!(vres_stored.valid);
        })
        .await
        .unwrap();

        // 11. Doctor check #5 immediately sees Web UI managed PAT without restart or plaintext leak
        let cfg_doc = cfg.clone();
        let checks =
            tokio::task::spawn_blocking(move || run_doctor_checks(&cfg_doc, &[], stub_addr))
                .await
                .unwrap();
        let pat_check = checks
            .iter()
            .find(|c| c.name.contains("GitHub PAT"))
            .expect("doctor must report GitHub PAT check");
        assert_eq!(pat_check.status, "PASS", "detail: {}", pat_check.detail);
        assert!(
            pat_check.detail.contains("Web UI 托管 PAT"),
            "detail: {}",
            pat_check.detail
        );
        assert!(!pat_check.detail.contains(valid_pat));

        // 12. DELETE clears file & reverts to unconfigured
        let base_del = format!("http://127.0.0.1:{}", ui_addr.port());
        let tok_del = admin_token.clone();
        let pat_file_del = pat_file.clone();
        tokio::task::spawn_blocking(move || {
            let mut r = ureq::delete(&format!("{base_del}/api/v1/admin/github-pat"))
                .header("Authorization", &format!("Bearer {tok_del}"))
                .header("X-ActFlow-Admin", "1")
                .config()
                .http_status_as_error(false)
                .proxy(None)
                .build()
                .call()
                .unwrap();
            assert_eq!(r.status().as_u16(), 200);
            let st_after: GithubPatStatusDto =
                serde_json::from_str(&r.body_mut().read_to_string().unwrap()).unwrap();
            assert!(!st_after.configured);
            assert_eq!(st_after.source, "none");
            assert!(!pat_file_del.exists());
        })
        .await
        .unwrap();

        host.clear_handle();
        let receipt = handle
            .shutdown_checked(ShutdownOptions::graceful())
            .await
            .unwrap();
        assert_eq!(receipt, ShutdownReceipt::GracefullyStopped);

        // 13. Read-only mode blocks PUT, DELETE, and POST /test with 403 FORBIDDEN_READONLY
        let mut ro_cfg = (*cfg).clone();
        ro_cfg.global.ui_readonly = true;
        let ro_cfg = Arc::new(ro_cfg);
        let ro_host = HostHandles::new(admin_token.clone(), true);
        let mut ro_builder = ApplicationBuilder::new("actflow-pat-ro-e2e");
        register_all(&mut ro_builder, ro_cfg, ro_host.clone(), mode).unwrap();
        let ro_handle = ro_builder
            .selection(build_selection(mode))
            .build()
            .unwrap()
            .start()
            .await
            .unwrap();
        ro_host.attach_handle(ro_handle.clone());
        let ro_base = format!(
            "http://127.0.0.1:{}",
            ro_host.bound_ui_addr().expect("ro ui_addr").port()
        );
        let ro_tok = admin_token;
        tokio::task::spawn_blocking(move || {
            let mut r = ureq::put(&format!("{ro_base}/api/v1/admin/github-pat"))
                .header("Authorization", &format!("Bearer {ro_tok}"))
                .header("X-ActFlow-Admin", "1")
                .config()
                .http_status_as_error(false)
                .proxy(None)
                .build()
                .send_json(serde_json::json!({ "token": valid_pat, "verify": false }))
                .unwrap();
            assert_eq!(r.status().as_u16(), 403);
            assert!(
                r.body_mut()
                    .read_to_string()
                    .unwrap()
                    .contains("FORBIDDEN_READONLY")
            );

            let mut r = ureq::delete(&format!("{ro_base}/api/v1/admin/github-pat"))
                .header("Authorization", &format!("Bearer {ro_tok}"))
                .header("X-ActFlow-Admin", "1")
                .config()
                .http_status_as_error(false)
                .proxy(None)
                .build()
                .call()
                .unwrap();
            assert_eq!(r.status().as_u16(), 403);
            assert!(
                r.body_mut()
                    .read_to_string()
                    .unwrap()
                    .contains("FORBIDDEN_READONLY")
            );

            let mut r = ureq::post(&format!("{ro_base}/api/v1/admin/github-pat/test"))
                .header("Authorization", &format!("Bearer {ro_tok}"))
                .header("X-ActFlow-Admin", "1")
                .config()
                .http_status_as_error(false)
                .proxy(None)
                .build()
                .send_empty()
                .unwrap();
            assert_eq!(r.status().as_u16(), 403);
            assert!(
                r.body_mut()
                    .read_to_string()
                    .unwrap()
                    .contains("FORBIDDEN_READONLY")
            );
        })
        .await
        .unwrap();

        ro_host.clear_handle();
        let ro_receipt = ro_handle
            .shutdown_checked(ShutdownOptions::graceful())
            .await
            .unwrap();
        assert_eq!(ro_receipt, ShutdownReceipt::GracefullyStopped);

        mock_task.abort();
        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[tokio::test]
    async fn github_path_preserves_base_path_and_github_env_filters_per_entry_e2e() {
        let tmp =
            std::env::temp_dir().join(format!("actflow-path-env-e2e-{}", uuid::Uuid::new_v4()));
        let repo_dir = tmp.join("repo");
        let data_dir = tmp.join("data");
        std::fs::create_dir_all(repo_dir.join(".github/workflows")).unwrap();
        std::fs::write(
            repo_dir.join(".github/workflows/ci.yml"),
            r#"
name: Path and Env Test
on: push
jobs:
  check:
    runs-on: ubuntu-latest
    steps:
      - name: Setup custom tool and env
        run: |
          mkdir -p "$PWD/custom-bin"
          printf '#!/usr/bin/env bash\necho "CUSTOM_TOOL_OK"\n' > "$PWD/custom-bin/mytool"
          chmod +x "$PWD/custom-bin/mytool"
          echo "$PWD/custom-bin" >> "$GITHUB_PATH"
          echo "SAFE_BEFORE=yes" >> "$GITHUB_ENV"
          echo "LD_LIBRARY_PATH=/evil/lib" >> "$GITHUB_ENV"
          echo "SAFE_AFTER=yes" >> "$GITHUB_ENV"
      - name: Run tool with base PATH intact
        run: |
          mytool
          echo "SAFE_BEFORE=$SAFE_BEFORE"
          echo "SAFE_AFTER=$SAFE_AFTER"
          echo "LD_VAL=${LD_LIBRARY_PATH:-unset}"
"#,
        )
        .unwrap();

        let mut cfg = TakeoverConfig::default();
        cfg.global.data_dir = data_dir.to_string_lossy().to_string();
        cfg.global.stub_bind = "127.0.0.1:0".to_string();
        let cfg = Arc::new(cfg);

        let host = HostHandles::new("path-e2e-token".to_string(), false);
        let mut log_rx = host.log_hub.subscribe();
        let mode = AssemblyMode::RunLocal;
        let mut builder = ApplicationBuilder::new("actflow-path-env-e2e");
        register_all(&mut builder, cfg, host.clone(), mode).unwrap();
        let handle = builder
            .selection(build_selection(mode))
            .build()
            .unwrap()
            .start()
            .await
            .unwrap();
        host.attach_handle(handle.clone());

        let req = ExecuteOnceRequest {
            repo: "local/path-env".to_string(),
            trigger_source: TriggerSource::Local,
            event_name: EventName::Push,
            ref_name: "refs/heads/main".to_string(),
            head_sha: "0000000000000000000000000000000000000000".to_string(),
            checkout_sha: "0000000000000000000000000000000000000000".to_string(),
            workflow_file: Some("ci.yml".to_string()),
            job_filter: None,
            matrix_filter: Default::default(),
            backend_override: Some(actflow_proto::BackendKind::Host),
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
                    lane_key: Some("manual:local/path-env:test".to_string()),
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
        .expect("workflow should finish");
        assert_eq!(outcome.exit_code, 0, "summary: {}", outcome.summary);

        let mut lines = Vec::new();
        while let Ok(ev) = log_rx.try_recv() {
            lines.push(ev.line);
        }
        assert!(
            lines.iter().any(|l| l.contains("CUSTOM_TOOL_OK")),
            "{lines:?}"
        );
        assert!(
            lines.iter().any(|l| l.contains("SAFE_BEFORE=yes")),
            "{lines:?}"
        );
        assert!(
            lines.iter().any(|l| l.contains("SAFE_AFTER=yes")),
            "{lines:?}"
        );
        assert!(
            lines.iter().any(|l| l.contains("LD_VAL=unset")),
            "{lines:?}"
        );

        host.clear_handle();
        let receipt = handle
            .shutdown_checked(ShutdownOptions::graceful())
            .await
            .unwrap();
        assert_eq!(receipt, ShutdownReceipt::GracefullyStopped);
        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[tokio::test]
    async fn job_filter_needs_workflow_dispatch_defaults_node12_and_umask_e2e() {
        let tmp = std::env::temp_dir().join(format!("actflow-round5-e2e-{}", uuid::Uuid::new_v4()));
        let repo_dir = tmp.join("repo");
        let data_dir = tmp.join("data");
        std::fs::create_dir_all(repo_dir.join(".github/workflows")).unwrap();
        std::fs::create_dir_all(repo_dir.join(".github/actions/legacy-node12")).unwrap();
        std::fs::write(
            repo_dir.join(".github/actions/legacy-node12/action.yml"),
            r#"
name: Legacy Node12 Action
runs:
  using: node12
  main: index.js
"#,
        )
        .unwrap();
        std::fs::write(
            repo_dir.join(".github/actions/legacy-node12/index.js"),
            "console.log('NODE12_COMPAT_OK');\n",
        )
        .unwrap();
        std::fs::write(
            repo_dir.join(".github/workflows/dispatch.yml"),
            r#"
name: Round5 Closeout
on:
  workflow_dispatch:
    inputs:
      plugins:
        type: string
        default: "sqlserver,oracle"
      push:
        type: boolean
        default: false
jobs:
  upstream:
    runs-on: ubuntu-latest
    steps:
      - name: Should be skipped by job_filter
        run: echo "UPSTREAM_SHOULD_NOT_RUN" && exit 1
  downstream:
    needs: [upstream]
    runs-on: ubuntu-latest
    steps:
      - name: Verify dispatch inputs and umask
        run: |
          echo "INPUTS_PLUGINS=${{ inputs.plugins }}"
          echo "EVENT_PLUGINS=${{ github.event.inputs.plugins }}"
          echo "INPUTS_PUSH=${{ inputs.push }}"
          echo "RUNNER_ARCH_VAL=${{ runner.arch }}"
          mkdir -p "$PWD/umask-sub"
          if command -v stat >/dev/null 2>&1; then
            echo "SUB_MODE=$(stat -c '%a' "$PWD/umask-sub" 2>/dev/null || stat -f '%Lp' "$PWD/umask-sub")"
          fi
      - name: Run legacy node12 action
        uses: ./.github/actions/legacy-node12
"#,
        )
        .unwrap();

        let mut cfg = TakeoverConfig::default();
        cfg.global.data_dir = data_dir.to_string_lossy().to_string();
        cfg.global.stub_bind = "127.0.0.1:0".to_string();
        let cfg = Arc::new(cfg);

        let host = HostHandles::new("round5-e2e-token".to_string(), false);
        let mut log_rx = host.log_hub.subscribe();
        let mode = AssemblyMode::RunLocal;
        let mut builder = ApplicationBuilder::new("actflow-round5-e2e");
        register_all(&mut builder, cfg, host.clone(), mode).unwrap();
        let handle = builder
            .selection(build_selection(mode))
            .build()
            .unwrap()
            .start()
            .await
            .unwrap();
        host.attach_handle(handle.clone());

        let req = ExecuteOnceRequest {
            repo: "local/round5".to_string(),
            trigger_source: TriggerSource::Local,
            event_name: EventName::WorkflowDispatch,
            ref_name: "refs/heads/main".to_string(),
            head_sha: "0000000000000000000000000000000000000000".to_string(),
            checkout_sha: "0000000000000000000000000000000000000000".to_string(),
            workflow_file: Some("dispatch.yml".to_string()),
            job_filter: Some("downstream".to_string()),
            matrix_filter: Default::default(),
            backend_override: Some(actflow_proto::BackendKind::Host),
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
                    lane_key: Some("manual:local/round5:test".to_string()),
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
        .expect("workflow should finish");
        assert_eq!(outcome.exit_code, 0, "summary: {}", outcome.summary);

        let mut lines = Vec::new();
        while let Ok(ev) = log_rx.try_recv() {
            lines.push(ev.line);
        }
        assert!(
            !lines.iter().any(|l| l.contains("UPSTREAM_SHOULD_NOT_RUN")),
            "{lines:?}"
        );
        assert!(
            lines
                .iter()
                .any(|l| l.contains("INPUTS_PLUGINS=sqlserver,oracle")),
            "{lines:?}"
        );
        assert!(
            lines
                .iter()
                .any(|l| l.contains("EVENT_PLUGINS=sqlserver,oracle")),
            "{lines:?}"
        );
        assert!(
            lines.iter().any(|l| l.contains("INPUTS_PUSH=false")),
            "{lines:?}"
        );
        assert!(
            lines.iter().any(|l| l.contains("NODE12_COMPAT_OK")),
            "{lines:?}"
        );
        assert!(
            lines
                .iter()
                .any(|l| l.contains("deprecated runtime 'node12'")),
            "{lines:?}"
        );
        #[cfg(unix)]
        assert!(
            lines.iter().any(|l| l.contains("SUB_MODE=755")),
            "{lines:?}"
        );
        #[cfg(target_arch = "x86_64")]
        assert!(
            lines.iter().any(|l| l.contains("RUNNER_ARCH_VAL=X64")),
            "{lines:?}"
        );

        host.clear_handle();
        let receipt = handle
            .shutdown_checked(ShutdownOptions::graceful())
            .await
            .unwrap();
        assert_eq!(receipt, ShutdownReceipt::GracefullyStopped);
        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[tokio::test]
    async fn daemon_mode_credentials_runtime_env_and_catalog_apis_end_to_end() {
        use actflow_proto::{
            DoctorCheckDto, HostSecretStatusDto, ManagedProjectView, RepoCatalogDto,
            RuntimeEnvEntryDto, RuntimeEnvScope, UpsertRuntimeEnvResponse, WorkflowRunListItemDto,
        };

        let tmp = std::env::temp_dir().join(format!("actflow-creds-e2e-{}", uuid::Uuid::new_v4()));
        let data_dir = tmp.join("data");
        std::fs::create_dir_all(&data_dir).unwrap();

        let mut cfg = TakeoverConfig::default();
        cfg.global.data_dir = data_dir.to_string_lossy().to_string();
        cfg.global.stub_bind = "127.0.0.1:0".to_string();
        cfg.global.ui_bind = "127.0.0.1:0".to_string();
        cfg.global.poll_interval_secs = 3600;
        let cfg = Arc::new(cfg);

        let token = "e2e-creds-admin-token".to_string();
        let host = HostHandles::new(token.clone(), true);
        let mode = AssemblyMode::Daemon {
            trigger_head_on_init: false,
        };
        let mut builder = ApplicationBuilder::new("actflow-creds-e2e");
        register_all(&mut builder, cfg.clone(), host.clone(), mode).unwrap();
        let handle = builder
            .selection(build_selection(mode))
            .build()
            .unwrap()
            .start()
            .await
            .unwrap();
        host.attach_handle(handle.clone());

        let ui_addr = host.bound_ui_addr().expect("ui bound");
        let stub_addr = host.bound_stub_addr().expect("stub bound");
        let base = format!("http://127.0.0.1:{}", ui_addr.port());
        #[cfg(unix)]
        let data_dir_chk = data_dir.clone();
        let tok_clone = token.clone();
        let raw_secret = "super-managed-e2e-secret-9999";

        tokio::task::spawn_blocking(move || {
            let auth = format!("Bearer {tok_clone}");
            let client = || {
                ureq::Agent::config_builder()
                    .http_status_as_error(false)
                    .proxy(None)
                    .build()
                    .new_agent()
            };
            let agent = client();

            // 1. Auth & CSRF guards on /api/v1/admin/secrets
            assert_eq!(
                agent
                    .get(&format!("{base}/api/v1/admin/secrets"))
                    .call()
                    .unwrap()
                    .status()
                    .as_u16(),
                401
            );
            // Pure Bearer write without X-ActFlow-Admin succeeds (Batch 1 CSRF exemption);
            // Cookie-authenticated write without X-ActFlow-Admin is still rejected with 403.
            let login_resp = agent
                .post(&format!("{base}/api/v1/auth/login"))
                .send_json(serde_json::json!({ "token": tok_clone }))
                .unwrap();
            let cookie_hdr = login_resp
                .headers()
                .get("set-cookie")
                .and_then(|v| v.to_str().ok())
                .unwrap()
                .split(';')
                .next()
                .unwrap()
                .to_string();
            assert_eq!(
                agent
                    .put(&format!("{base}/api/v1/admin/secrets/LOCAL_E2E_DEMO"))
                    .header("Cookie", &cookie_hdr)
                    .send_json(serde_json::json!({ "value": raw_secret, "description": "no csrf" }))
                    .unwrap()
                    .status()
                    .as_u16(),
                403
            );

            // 2. Create project referencing env:LOCAL_E2E_DEMO -> appears missing
            assert_eq!(
                agent
                    .post(&format!("{base}/api/v1/admin/projects"))
                    .header("Authorization", &auth)
                    .header("X-ActFlow-Admin", "1")
                    .send_json(serde_json::json!({
                        "repo": "example-org/creds-app",
                        "enabled": true,
                        "branches": ["main"],
                        "secret_refs": { "DOCKER_PASS": "env:LOCAL_E2E_DEMO" }
                    }))
                    .unwrap()
                    .status()
                    .as_u16(),
                201
            );

            let mut list_resp = agent
                .get(&format!("{base}/api/v1/admin/secrets"))
                .header("Authorization", &auth)
                .call()
                .unwrap();
            assert_eq!(list_resp.status().as_u16(), 200);
            let secrets_before: Vec<HostSecretStatusDto> =
                serde_json::from_str(&list_resp.body_mut().read_to_string().unwrap()).unwrap();
            let miss = secrets_before
                .iter()
                .find(|s| s.key == "LOCAL_E2E_DEMO")
                .expect("missing ref listed");
            assert_eq!(miss.source, "missing");
            assert_eq!(miss.refs.len(), 1);
            assert_eq!(miss.refs[0].repo, "example-org/creds-app");

            // Doctor reports FAIL with action linking to secrets tab
            let mut doc1 = agent
                .post(&format!("{base}/api/v1/admin/doctor"))
                .header("Authorization", &auth)
                .header("X-ActFlow-Admin", "1")
                .send_empty()
                .unwrap();
            let checks1: Vec<DoctorCheckDto> =
                serde_json::from_str(&doc1.body_mut().read_to_string().unwrap()).unwrap();
            let sec_chk1 = checks1
                .iter()
                .find(|c| c.name == "项目 Secret 环境变量就绪检查")
                .unwrap();
            assert_eq!(sec_chk1.status, "FAIL");
            assert_eq!(sec_chk1.action_tab.as_deref(), Some("secrets"));

            // 3. PUT host secret -> masked response, 0600 file, project & doctor flip green
            let mut put_resp = agent
                .put(&format!("{base}/api/v1/admin/secrets/LOCAL_E2E_DEMO"))
                .header("Authorization", &auth)
                .header("X-ActFlow-Admin", "1")
                .send_json(serde_json::json!({ "value": raw_secret, "description": "e2e" }))
                .unwrap();
            assert_eq!(put_resp.status().as_u16(), 200);
            let put_body = put_resp.body_mut().read_to_string().unwrap();
            assert!(!put_body.contains(raw_secret));
            let saved: HostSecretStatusDto = serde_json::from_str(&put_body).unwrap();
            assert_eq!(saved.source, "ui_override");
            assert_eq!(saved.masked_preview.as_deref(), Some("sup••••••999"));

            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let mode = std::fs::metadata(credentials_store::secrets_file_path(&data_dir_chk))
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777;
                assert_eq!(mode, 0o600);
            }

            let mut projs_resp = agent
                .get(&format!("{base}/api/v1/admin/projects"))
                .header("Authorization", &auth)
                .call()
                .unwrap();
            let projs: Vec<ManagedProjectView> =
                serde_json::from_str(&projs_resp.body_mut().read_to_string().unwrap()).unwrap();
            assert_eq!(
                projs
                    .iter()
                    .find(|p| p.project.repo == "example-org/creds-app")
                    .unwrap()
                    .secret_env_present
                    .get("DOCKER_PASS")
                    .copied(),
                Some(true)
            );

            let mut doc2 = agent
                .post(&format!("{base}/api/v1/admin/doctor"))
                .header("Authorization", &auth)
                .header("X-ActFlow-Admin", "1")
                .send_empty()
                .unwrap();
            let checks2: Vec<DoctorCheckDto> =
                serde_json::from_str(&doc2.body_mut().read_to_string().unwrap()).unwrap();
            assert_eq!(
                checks2
                    .iter()
                    .find(|c| c.name == "项目 Secret 环境变量就绪检查")
                    .unwrap()
                    .status,
                "PASS"
            );

            // 4. DELETE host secret -> reverts to missing
            let mut del_resp = agent
                .delete(&format!("{base}/api/v1/admin/secrets/LOCAL_E2E_DEMO"))
                .header("Authorization", &auth)
                .header("X-ActFlow-Admin", "1")
                .call()
                .unwrap();
            assert_eq!(del_resp.status().as_u16(), 200);
            let after_del: Vec<HostSecretStatusDto> =
                serde_json::from_str(&del_resp.body_mut().read_to_string().unwrap()).unwrap();
            assert_eq!(
                after_del
                    .iter()
                    .find(|s| s.key == "LOCAL_E2E_DEMO")
                    .unwrap()
                    .source,
                "missing"
            );

            // 5. Runtime Env CRUD: reject LD_PRELOAD, warn MY_API_TOKEN, delete cleanly
            assert_eq!(
                agent
                    .put(&format!("{base}/api/v1/admin/runtime-env/LD_PRELOAD"))
                    .header("Authorization", &auth)
                    .header("X-ActFlow-Admin", "1")
                    .send_json(serde_json::json!({
                        "value": "/tmp/x.so",
                        "scope": "all",
                        "description": "blocked"
                    }))
                    .unwrap()
                    .status()
                    .as_u16(),
                400
            );
            let mut env_put = agent
                .put(&format!("{base}/api/v1/admin/runtime-env/MY_API_TOKEN"))
                .header("Authorization", &auth)
                .header("X-ActFlow-Admin", "1")
                .send_json(serde_json::json!({
                    "value": "demo",
                    "scope": "host",
                    "description": "warn"
                }))
                .unwrap();
            assert_eq!(env_put.status().as_u16(), 200);
            let env_res: UpsertRuntimeEnvResponse =
                serde_json::from_str(&env_put.body_mut().read_to_string().unwrap()).unwrap();
            assert!(env_res.warning.is_some());
            assert_eq!(env_res.entry.scope, RuntimeEnvScope::Host);

            let mut env_del = agent
                .delete(&format!("{base}/api/v1/admin/runtime-env/MY_API_TOKEN"))
                .header("Authorization", &auth)
                .header("X-ActFlow-Admin", "1")
                .call()
                .unwrap();
            assert_eq!(env_del.status().as_u16(), 200);
            let env_list: Vec<RuntimeEnvEntryDto> =
                serde_json::from_str(&env_del.body_mut().read_to_string().unwrap()).unwrap();
            assert!(!env_list.iter().any(|e| e.key == "MY_API_TOKEN"));

            // 6. Repo catalog discovery (bare not initialized -> bare_exists: false), runner-config extra_path & runs summary DTO
            let mut cat_resp = agent
                .get(&format!(
                    "{base}/api/v1/admin/projects/example-org/creds-app/catalog"
                ))
                .header("Authorization", &auth)
                .call()
                .unwrap();
            assert_eq!(cat_resp.status().as_u16(), 200);
            let cat: RepoCatalogDto =
                serde_json::from_str(&cat_resp.body_mut().read_to_string().unwrap()).unwrap();
            assert!(!cat.bare_exists);

            let mut rc_resp = agent
                .get(&format!("{base}/api/v1/admin/runner-config"))
                .header("Authorization", &auth)
                .call()
                .unwrap();
            let rc_json: serde_json::Value =
                serde_json::from_str(&rc_resp.body_mut().read_to_string().unwrap()).unwrap();
            assert!(
                rc_json["host_profiles"]["default"]["extra_path"]
                    .as_array()
                    .is_some()
            );

            let mut runs_resp = agent
                .get(&format!("{base}/api/v1/readonly/runs"))
                .call()
                .unwrap();
            assert_eq!(runs_resp.status().as_u16(), 200);
            let _runs: Vec<WorkflowRunListItemDto> =
                serde_json::from_str(&runs_resp.body_mut().read_to_string().unwrap()).unwrap();
            let _ = stub_addr;
        })
        .await
        .unwrap();

        host.clear_handle();
        let receipt = handle
            .shutdown_checked(ShutdownOptions::graceful())
            .await
            .unwrap();
        assert_eq!(receipt, ShutdownReceipt::GracefullyStopped);
        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[tokio::test]
    async fn managed_host_secret_and_global_runtime_env_inject_and_mask_in_worker_e2e() {
        use actflow_proto::{ProjectConfig, RuntimeEnvScope};

        let tmp =
            std::env::temp_dir().join(format!("actflow-worker-creds-e2e-{}", uuid::Uuid::new_v4()));
        let repo_dir = tmp.join("repo");
        let data_dir = tmp.join("data");
        std::fs::create_dir_all(repo_dir.join(".github/workflows")).unwrap();
        std::fs::create_dir_all(&data_dir).unwrap();

        std::fs::write(
            repo_dir.join(".github/workflows/creds.yml"),
            r#"
name: Managed Creds Smoke
on: push
env:
  OVERRIDE_ME: from-workflow
jobs:
  check:
    runs-on: ubuntu-latest
    steps:
      - run: |
          echo "SEC_LEN=${#MY_SEC}"
          echo "LEAK_TEST=$MY_SEC"
          echo "GLOBAL_ENV=$ACTFLOW_TEST_GLOBAL"
          echo "OVERRIDE_ENV=$OVERRIDE_ME"
        env:
          MY_SEC: "${{ secrets.MY_SEC }}"
"#,
        )
        .unwrap();

        let secret_val = "s3cr3t_managed_pool_token_987654";
        credentials_store::upsert_host_secret(
            &data_dir,
            "LOCAL_E2E_SEC",
            secret_val,
            "e2e secret",
            &[],
        )
        .unwrap();
        credentials_store::upsert_runtime_env(
            &data_dir,
            "ACTFLOW_TEST_GLOBAL",
            "global-ok",
            RuntimeEnvScope::Host,
            "e2e global env",
        )
        .unwrap();
        credentials_store::upsert_runtime_env(
            &data_dir,
            "OVERRIDE_ME",
            "from-global",
            RuntimeEnvScope::All,
            "e2e override check",
        )
        .unwrap();

        let mut cfg = TakeoverConfig::default();
        cfg.global.data_dir = data_dir.to_string_lossy().to_string();
        cfg.global.stub_bind = "127.0.0.1:0".to_string();
        cfg.global.ui_bind = "127.0.0.1:0".to_string();
        cfg.global.poll_interval_secs = 3600;
        let mut proj = ProjectConfig {
            repo: "local/creds-worker".to_string(),
            enabled: true,
            ..Default::default()
        };
        proj.secrets
            .insert("MY_SEC".to_string(), "env:LOCAL_E2E_SEC".to_string());
        cfg.projects.push(proj);
        let cfg = Arc::new(cfg);

        let host = HostHandles::new("worker-creds-token".to_string(), false);
        let mut log_rx = host.log_hub.subscribe();
        let mode = AssemblyMode::Daemon {
            trigger_head_on_init: false,
        };
        let mut builder = ApplicationBuilder::new("actflow-worker-creds-e2e");
        register_all(&mut builder, cfg, host.clone(), mode).unwrap();
        let handle = builder
            .selection(build_selection(mode))
            .build()
            .unwrap()
            .start()
            .await
            .unwrap();

        let req = ExecuteOnceRequest {
            repo: "local/creds-worker".to_string(),
            trigger_source: TriggerSource::Local,
            event_name: EventName::Push,
            ref_name: "refs/heads/main".to_string(),
            head_sha: "0000000000000000000000000000000000000000".to_string(),
            checkout_sha: "0000000000000000000000000000000000000000".to_string(),
            workflow_file: Some("creds.yml".to_string()),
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
                    lane_key: Some("manual:local/creds-worker:test".to_string()),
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
        .expect("workflow finishes");
        assert_eq!(outcome.exit_code, 0, "summary: {}", outcome.summary);

        let mut lines = Vec::new();
        while let Ok(ev) = log_rx.try_recv() {
            lines.push(ev.line);
        }
        assert!(
            lines
                .iter()
                .any(|l| l.contains(&format!("SEC_LEN={}", secret_val.len()))),
            "{lines:?}"
        );
        assert!(
            lines.iter().any(|l| l.contains("LEAK_TEST=***")),
            "{lines:?}"
        );
        assert!(
            !lines.iter().any(|l| l.contains(secret_val)),
            "secret leaked in logs: {lines:?}"
        );
        assert!(
            lines.iter().any(|l| l.contains("GLOBAL_ENV=global-ok")),
            "{lines:?}"
        );
        assert!(
            lines
                .iter()
                .any(|l| l.contains("OVERRIDE_ENV=from-workflow")),
            "{lines:?}"
        );

        host.clear_handle();
        let receipt = handle
            .shutdown_checked(ShutdownOptions::graceful())
            .await
            .unwrap();
        assert_eq!(receipt, ShutdownReceipt::GracefullyStopped);
        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[tokio::test]
    async fn skipped_upstream_need_skips_downstream_custom_if_unless_always_e2e() {
        let tmp =
            std::env::temp_dir().join(format!("actflow-skip-dag-e2e-{}", uuid::Uuid::new_v4()));
        let data_dir = tmp.join("data");
        let repo_dir = tmp.join("repo");
        std::fs::create_dir_all(repo_dir.join(".github/workflows")).unwrap();
        std::fs::create_dir_all(&data_dir).unwrap();

        std::fs::write(
            repo_dir.join(".github/workflows/skip-dag.yml"),
            r#"name: Skip DAG Semantics
on: [push]
jobs:
  plan:
    runs-on: ubuntu-latest
    outputs:
      package_bundle: ${{ steps.p.outputs.package_bundle }}
    steps:
      - id: p
        run: echo "package_bundle=true" >> "$GITHUB_OUTPUT"
  fail_job:
    needs: [plan]
    runs-on: ubuntu-latest
    steps:
      - run: exit 1
  mid_job:
    needs: [plan, fail_job]
    if: needs.plan.outputs.package_bundle == 'true'
    runs-on: ubuntu-latest
    steps:
      - run: echo "SHOULD_NOT_RUN_MID"
  leaf_custom_if:
    needs: [plan, mid_job]
    if: needs.plan.outputs.package_bundle == 'true'
    runs-on: ubuntu-latest
    steps:
      - run: echo "SHOULD_NOT_RUN_LEAF_CUSTOM"
  leaf_failure_if:
    needs: [mid_job]
    if: failure()
    runs-on: ubuntu-latest
    steps:
      - run: echo "SHOULD_NOT_RUN_LEAF_FAILURE"
  leaf_always_if:
    needs: [plan, mid_job]
    if: always() && needs.mid_job.result == 'skipped'
    runs-on: ubuntu-latest
    steps:
      - run: echo "ALWAYS_SAW_SKIPPED_OK"
"#,
        )
        .unwrap();

        let mut cfg = TakeoverConfig::default();
        cfg.global.data_dir = data_dir.to_string_lossy().to_string();
        cfg.global.stub_bind = "127.0.0.1:0".to_string();
        cfg.global.ui_bind = "127.0.0.1:0".to_string();
        let cfg = Arc::new(cfg);

        let host = HostHandles::new("skip-dag-token".to_string(), false);
        let mut log_rx = host.log_hub.subscribe();
        let mode = AssemblyMode::Daemon {
            trigger_head_on_init: false,
        };
        let mut builder = ApplicationBuilder::new("actflow-skip-dag-e2e");
        register_all(&mut builder, cfg, host.clone(), mode).unwrap();
        let handle = builder
            .selection(build_selection(mode))
            .build()
            .unwrap()
            .start()
            .await
            .unwrap();

        let req = ExecuteOnceRequest {
            repo: "local/skip-dag".to_string(),
            trigger_source: TriggerSource::Local,
            event_name: EventName::Push,
            ref_name: "refs/heads/main".to_string(),
            head_sha: "0000000000000000000000000000000000000000".to_string(),
            checkout_sha: "0000000000000000000000000000000000000000".to_string(),
            workflow_file: Some("skip-dag.yml".to_string()),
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
                    lane_key: Some("manual:local/skip-dag:test".to_string()),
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
        let _outcome = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                if let Some(res) = rx.borrow().clone() {
                    break res;
                }
                rx.changed().await.unwrap();
            }
        })
        .await
        .expect("skip-dag workflow finishes");

        let store = store::StateStoreService::open(&data_dir.join("state.db")).unwrap();
        let jobs = store.list_job_runs_for_run(&ack.run_id).unwrap();
        let status_of = |id: &str| {
            jobs.iter()
                .find(|j| j.logical_job_id == id)
                .unwrap_or_else(|| panic!("missing job {id}"))
                .status
        };
        assert_eq!(status_of("plan"), actflow_proto::JobRunStatus::Succeeded);
        assert_eq!(status_of("fail_job"), actflow_proto::JobRunStatus::Failed);
        assert_eq!(status_of("mid_job"), actflow_proto::JobRunStatus::Skipped);
        assert_eq!(
            status_of("leaf_custom_if"),
            actflow_proto::JobRunStatus::Skipped
        );
        assert_eq!(
            status_of("leaf_failure_if"),
            actflow_proto::JobRunStatus::Skipped
        );
        assert_eq!(
            status_of("leaf_always_if"),
            actflow_proto::JobRunStatus::Succeeded
        );

        let mut lines = Vec::new();
        while let Ok(ev) = log_rx.try_recv() {
            lines.push(ev.line);
        }
        assert!(lines.iter().any(|l| l.contains("ALWAYS_SAW_SKIPPED_OK")));
        assert!(!lines.iter().any(|l| l.contains("SHOULD_NOT_RUN_")));

        host.clear_handle();
        let receipt = handle
            .shutdown_checked(ShutdownOptions::graceful())
            .await
            .unwrap();
        assert_eq!(receipt, ShutdownReceipt::GracefullyStopped);
        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[tokio::test]
    async fn batch1_healthz_bearer_idempotency_logs_sse_and_webhooks_e2e() {
        use axum::body::Bytes;
        use axum::extract::{Path as AxumPath, State};
        use axum::http::HeaderMap;
        use axum::routing::post;
        use axum::{Router, http::StatusCode};
        use hmac::{Hmac, KeyInit, Mac};
        use sha2::Sha256;
        use std::sync::Mutex;

        type Captured = (String, Vec<(String, String)>, Vec<u8>);
        let captured: Arc<Mutex<Vec<Captured>>> = Arc::new(Mutex::new(Vec::new()));
        let recv_app = Router::new()
            .route(
                "/{hook}",
                post(
                    |State(store): State<Arc<Mutex<Vec<Captured>>>>,
                     AxumPath(hook): AxumPath<String>,
                     headers: HeaderMap,
                     body: Bytes| async move {
                        let hdrs = headers
                            .iter()
                            .filter_map(|(k, v)| {
                                v.to_str()
                                    .ok()
                                    .map(|s| (k.as_str().to_lowercase(), s.to_string()))
                            })
                            .collect();
                        store.lock().unwrap().push((hook, hdrs, body.to_vec()));
                        StatusCode::OK
                    },
                ),
            )
            .with_state(captured.clone());
        let recv_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let recv_addr = recv_listener.local_addr().unwrap();
        let recv_task = tokio::spawn(async move {
            let _ = axum::serve(recv_listener, recv_app).await;
        });

        let tmp = std::env::temp_dir().join(format!("actflow-b1-e2e-{}", uuid::Uuid::new_v4()));
        let repo_dir = tmp.join("repo");
        let data_dir = tmp.join("data");
        std::fs::create_dir_all(repo_dir.join(".github/workflows")).unwrap();
        std::fs::write(
            repo_dir.join(".github/workflows/fail-hook.yml"),
            r#"name: FailHook
on: [push]
jobs:
  fail_job:
    runs-on: ubuntu-latest
    steps:
      - name: Emit secret then fail
        run: |
          echo "::add-mask::super-secret-b1-value"
          echo "line-1 super-secret-b1-value"
          echo "line-2 before failure"
          exit 1
"#,
        )
        .unwrap();

        let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let ui_port = probe.local_addr().unwrap().port();
        drop(probe);
        let base = format!("http://127.0.0.1:{ui_port}");

        let mut cfg = TakeoverConfig::default();
        cfg.global.data_dir = data_dir.to_string_lossy().to_string();
        cfg.global.stub_bind = "127.0.0.1:0".to_string();
        cfg.global.ui_bind = format!("127.0.0.1:{ui_port}");
        cfg.global.public_base_url = Some(base.clone());
        cfg.global.ui_public_readonly = false;
        cfg.global.poll_interval_secs = 3600;
        let cfg = Arc::new(cfg);

        let token = "b1-admin-bearer-token".to_string();
        let host = HostHandles::new(token.clone(), true);
        let mode = AssemblyMode::Daemon {
            trigger_head_on_init: false,
        };
        let mut builder = ApplicationBuilder::new("actflow-b1-e2e");
        register_all(&mut builder, cfg, host.clone(), mode).unwrap();
        let handle = builder
            .selection(build_selection(mode))
            .build()
            .unwrap()
            .start()
            .await
            .unwrap();
        host.attach_handle(handle.clone());

        let base_c = base.clone();
        let token_c = token.clone();
        let recv_base = format!("http://{recv_addr}");
        tokio::task::spawn_blocking(move || {
            // 1. Unauthenticated /healthz succeeds even with ui_public_readonly = false
            let mut h = ureq::get(&format!("{base_c}/healthz")).call().unwrap();
            assert_eq!(h.status().as_u16(), 200);
            let h_json: serde_json::Value = h.body_mut().read_json().unwrap();
            assert_eq!(h_json["ok"], true);
            assert_eq!(h_json["ready"], h_json["total"]);
            assert!(h_json["total"].as_u64().unwrap() >= 9);

            // 2. Pure Bearer PUT configures webhooks without X-ActFlow-Admin header
            let draft_url = format!("{recv_base}/draft");
            let gen_url = format!("{recv_base}/generic");
            let mut r1 = ureq::put(&format!("{base_c}/api/v1/admin/webhooks/tf-draft"))
                .header("Authorization", &format!("Bearer {token_c}"))
                .send_json(serde_json::json!({
                    "enabled": true,
                    "adapter": "taskflow_draft",
                    "url": draft_url,
                    "events": ["run.failed"],
                    "token_value": "tf-tok-secret",
                    "options": { "workspace_hint": "WS-E2E" }
                }))
                .unwrap();
            assert_eq!(r1.status().as_u16(), 200);
            let r1_json: serde_json::Value = r1.body_mut().read_json().unwrap();
            assert!(!r1_json.to_string().contains("tf-tok-secret"));

            let mut r2 = ureq::put(&format!("{base_c}/api/v1/admin/webhooks/gen-hook"))
                .header("Authorization", &format!("Bearer {token_c}"))
                .send_json(serde_json::json!({
                    "enabled": true,
                    "adapter": "generic",
                    "url": gen_url,
                    "events": ["run.failed"],
                    "hmac_secret_value": "hmac-secret-123"
                }))
                .unwrap();
            assert_eq!(r2.status().as_u16(), 200);
            let r2_json: serde_json::Value = r2.body_mut().read_json().unwrap();
            assert!(!r2_json.to_string().contains("hmac-secret-123"));

            // 3. GET masks secrets
            let list_body = ureq::get(&format!("{base_c}/api/v1/admin/webhooks"))
                .header("Authorization", &format!("Bearer {token_c}"))
                .call()
                .unwrap()
                .body_mut()
                .read_to_string()
                .unwrap();
            assert!(!list_body.contains("tf-tok-secret"));
            assert!(!list_body.contains("hmac-secret-123"));

            // 4. Cookie-authenticated POST without X-ActFlow-Admin still gets 403 CSRF_REJECTED
            let login_resp = ureq::post(&format!("{base_c}/api/v1/auth/login"))
                .send_json(serde_json::json!({ "token": token_c }))
                .unwrap();
            let set_cookie = login_resp
                .headers()
                .get("set-cookie")
                .and_then(|v| v.to_str().ok())
                .unwrap()
                .split(';')
                .next()
                .unwrap()
                .to_string();
            let mut csrf_resp = ureq::Agent::config_builder()
                .http_status_as_error(false)
                .build()
                .new_agent()
                .post(&format!("{base_c}/api/v1/admin/webhooks/gen-hook/test"))
                .header("Cookie", &set_cookie)
                .send_empty()
                .unwrap();
            assert_eq!(csrf_resp.status().as_u16(), 403);
            let csrf_body = csrf_resp.body_mut().read_to_string().unwrap();
            assert!(csrf_body.contains("CSRF_REJECTED"));
        })
        .await
        .unwrap();

        // 5. Execute a failing local workflow run carrying idempotency_key & external_ref
        let req = ExecuteOnceRequest {
            repo: "local/b1-hook".to_string(),
            trigger_source: TriggerSource::Local,
            event_name: EventName::Push,
            ref_name: "refs/heads/main".to_string(),
            head_sha: "1111111111111111111111111111111111111111".to_string(),
            checkout_sha: "1111111111111111111111111111111111111111".to_string(),
            workflow_file: Some("fail-hook.yml".to_string()),
            report_status: false,
            local_repo_dir: Some(repo_dir),
            event_payload_json: "{}".to_string(),
            default_branch: "refs/heads/main".to_string(),
            idempotency_key: Some("idem-e2e-1".to_string()),
            external_ref: Some(actflow_proto::ExternalRunRef {
                source: "taskflow".to_string(),
                workspace_id: Some("WS-E2E".to_string()),
                task_id: Some("TSK-1".to_string()),
                item_id: None,
                ..Default::default()
            }),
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
                    lane_key: Some("manual:local/b1-hook:test".to_string()),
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
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                if rx.borrow().is_some() {
                    break;
                }
                rx.changed().await.unwrap();
            }
        })
        .await
        .expect("failing run finishes");

        let run_id = ack.run_id.clone();
        let store = store::StateStoreService::open(&data_dir.join("state.db")).unwrap();
        let job_run_id = store
            .list_job_runs_for_run(&run_id)
            .unwrap()
            .into_iter()
            .next()
            .unwrap()
            .job_run_id;

        // 6. Verify trigger idempotency dedup, filtered runs, log tail, and SSE Last-Event-ID
        let base_c2 = base.clone();
        let token_c2 = token.clone();
        let run_id_c = run_id.clone();
        let job_id_c = job_run_id.clone();
        tokio::task::spawn_blocking(move || {
            let mut dedup = ureq::post(&format!("{base_c2}/api/v1/admin/runs/trigger"))
                .header("Authorization", &format!("Bearer {token_c2}"))
                .send_json(serde_json::json!({
                    "repo": "local/b1-hook",
                    "target_kind": "branch",
                    "target_value": "main",
                    "idempotency_key": "idem-e2e-1"
                }))
                .unwrap();
            assert_eq!(dedup.status().as_u16(), 200);
            let dedup_json: serde_json::Value = dedup.body_mut().read_json().unwrap();
            assert_eq!(dedup_json["deduplicated"], true);
            assert_eq!(dedup_json["run_id"], run_id_c);

            let mut runs_resp = ureq::get(&format!(
                "{base_c2}/api/v1/readonly/runs?workspace_id=WS-E2E&task_id=TSK-1"
            ))
            .header("Authorization", &format!("Bearer {token_c2}"))
            .call()
            .unwrap();
            assert_eq!(runs_resp.status().as_u16(), 200);
            let runs_json: serde_json::Value = runs_resp.body_mut().read_json().unwrap();
            let arr = runs_json.as_array().expect("runs array");
            assert_eq!(arr.len(), 1);
            assert_eq!(arr[0]["run_id"], run_id_c);
            assert!(
                arr[0]["share_url"]
                    .as_str()
                    .is_some_and(|u| u.contains(&run_id_c))
            );
            assert!(
                arr[0]["failure_excerpt"]
                    .as_str()
                    .is_some_and(|s| !s.is_empty())
            );

            let mut tail_resp = ureq::get(&format!(
                "{base_c2}/api/v1/readonly/runs/{run_id_c}/jobs/{job_id_c}/log?tail=2"
            ))
            .header("Authorization", &format!("Bearer {token_c2}"))
            .call()
            .unwrap();
            assert_eq!(tail_resp.status().as_u16(), 200);
            let tail_json: serde_json::Value = tail_resp.body_mut().read_json().unwrap();
            let lines = tail_json["lines"].as_array().unwrap();
            assert!(!lines.is_empty() && lines.len() <= 2);
            assert!(
                lines.iter().any(|l| l
                    .as_str()
                    .is_some_and(|s| s.starts_with("::error::") && s.contains("failed:"))),
                "expected ::error:: failure anchor in trailing log lines: {lines:?}"
            );
            assert!(tail_json["total_lines"].as_u64().unwrap() >= 2);
            assert!(!tail_json.to_string().contains("super-secret-b1-value"));

            let sse_body = ureq::get(&format!("{base_c2}/runs/{run_id_c}/jobs/{job_id_c}/events"))
                .header("Authorization", &format!("Bearer {token_c2}"))
                .header("Last-Event-ID", "1")
                .call()
                .unwrap()
                .body_mut()
                .read_to_string()
                .unwrap();
            assert!(!sse_body.contains("id: 1\n"));
            assert!(sse_body.contains("id: 2\n"));
            assert!(sse_body.contains("event: done"));
        })
        .await
        .unwrap();

        // 7. Wait up to 8s for Outbox dispatcher to deliver both webhooks
        tokio::time::timeout(Duration::from_secs(8), async {
            loop {
                if captured.lock().unwrap().len() >= 2 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        })
        .await
        .expect("outbox webhooks delivered");

        let recs = captured.lock().unwrap().clone();
        let draft_rec = recs
            .iter()
            .find(|(p, _, _)| p == "draft")
            .expect("draft webhook");
        let auth_hdr = draft_rec
            .1
            .iter()
            .find(|(k, _)| k == "authorization")
            .map(|(_, v)| v.as_str());
        assert_eq!(auth_hdr, Some("Bearer tf-tok-secret"));
        assert!(draft_rec.1.iter().any(|(k, _)| k == "idempotency-key"));
        let draft_str = String::from_utf8_lossy(&draft_rec.2);
        assert!(!draft_str.contains("super-secret-b1-value"));
        let draft_json: serde_json::Value = serde_json::from_slice(&draft_rec.2).unwrap();
        assert_eq!(draft_json["dispatch_immediately"], false);
        assert_eq!(draft_json["workspace_hint"], "WS-E2E");
        assert_eq!(draft_json["external_ref"], format!("actflow:{run_id}"));

        let gen_rec = recs
            .iter()
            .find(|(p, _, _)| p == "generic")
            .expect("generic webhook");
        let sig_hdr = gen_rec
            .1
            .iter()
            .find(|(k, _)| k == "x-actflow-signature-256")
            .map(|(_, v)| v.as_str())
            .expect("signature header");
        let mut mac = Hmac::<Sha256>::new_from_slice(b"hmac-secret-123").unwrap();
        mac.update(&gen_rec.2);
        let expected_sig = format!("sha256={}", hex::encode(mac.finalize().into_bytes()));
        assert_eq!(sig_hdr, expected_sig);

        host.clear_handle();
        let receipt = handle
            .shutdown_checked(ShutdownOptions::graceful())
            .await
            .unwrap();
        assert_eq!(receipt, ShutdownReceipt::GracefullyStopped);
        recv_task.abort();
        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[tokio::test]
    async fn batch2_runner_override_drain_summary_masking_and_retention_e2e() {
        let tmp = std::env::temp_dir().join(format!("actflow-b2-e2e-{}", uuid::Uuid::new_v4()));
        let repo_dir = tmp.join("repo");
        let data_dir = tmp.join("data");
        std::fs::create_dir_all(repo_dir.join(".github/workflows")).unwrap();
        std::fs::write(
            repo_dir.join(".github/workflows/summary-mask.yml"),
            r#"name: SummaryMask
on: [push]
jobs:
  sum_job:
    runs-on: ubuntu-latest
    steps:
      - name: Write secret into summary
        run: |
          echo "::add-mask::b2-dyn-secret-xyz"
          echo "summary leaked b2-dyn-secret-xyz" >> "$GITHUB_STEP_SUMMARY"
          echo "ok"
"#,
        )
        .unwrap();

        let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let ui_port = probe.local_addr().unwrap().port();
        drop(probe);
        let base = format!("http://127.0.0.1:{ui_port}");

        let mut cfg = TakeoverConfig::default();
        cfg.global.data_dir = data_dir.to_string_lossy().to_string();
        cfg.global.stub_bind = "127.0.0.1:0".to_string();
        cfg.global.ui_bind = format!("127.0.0.1:{ui_port}");
        cfg.global.public_base_url = Some(base.clone());
        cfg.global.poll_interval_secs = 3600;
        cfg.global.maintenance_interval_secs = 0;
        cfg.global.log_retention_days = 14;
        cfg.global.max_run_history = 100;
        let cfg = Arc::new(cfg);

        let token = "b2-admin-bearer-token".to_string();
        let host = HostHandles::new(token.clone(), true);
        let mode = AssemblyMode::Daemon {
            trigger_head_on_init: false,
        };
        let mut builder = ApplicationBuilder::new("actflow-b2-e2e");
        register_all(&mut builder, cfg.clone(), host.clone(), mode).unwrap();
        let handle = builder
            .selection(build_selection(mode))
            .build()
            .unwrap()
            .start()
            .await
            .unwrap();
        host.attach_handle(handle.clone());

        let base_c = base.clone();
        let token_c = token.clone();
        tokio::task::spawn_blocking(move || {
            let agent = ureq::Agent::config_builder()
                .proxy(None)
                .http_status_as_error(false)
                .build()
                .new_agent();
            let auth = format!("Bearer {token_c}");

            // 1. Runner route override validation (400 on unknown host profile) + PUT/GET/DELETE round-trip
            let bad = agent
                .put(&format!("{base_c}/api/v1/admin/runner-config"))
                .header("Authorization", &auth)
                .send_json(serde_json::json!({
                    "labels": {
                        "ubuntu-latest": { "backend": "host", "profile": "no-such-profile" }
                    }
                }))
                .unwrap();
            assert_eq!(bad.status().as_u16(), 400);

            let mut put_ok = agent
                .put(&format!("{base_c}/api/v1/admin/runner-config"))
                .header("Authorization", &auth)
                .send_json(serde_json::json!({
                    "labels": {
                        "ubuntu-latest": { "backend": "host", "profile": "default" },
                        "custom-skip": { "backend": "skip", "skipped_as_success": true }
                    }
                }))
                .unwrap();
            assert_eq!(put_ok.status().as_u16(), 200);
            let put_json: serde_json::Value = put_ok.body_mut().read_json().unwrap();
            assert_eq!(put_json["override_active"], true);
            assert!(put_json["labels"]["custom-skip"].is_object());

            let mut del_ok = agent
                .delete(&format!("{base_c}/api/v1/admin/runner-config"))
                .header("Authorization", &auth)
                .call()
                .unwrap();
            assert_eq!(del_ok.status().as_u16(), 200);
            let del_json: serde_json::Value = del_ok.body_mut().read_json().unwrap();
            assert_eq!(del_json["override_active"], false);

            // 2. Drain mode sets /healthz draining=true and blocks triggers with 503 DRAINING
            let mut d_on = agent
                .post(&format!("{base_c}/api/v1/admin/drain"))
                .header("Authorization", &auth)
                .send_json(serde_json::json!({ "draining": true }))
                .unwrap();
            assert_eq!(d_on.status().as_u16(), 200);
            assert_eq!(
                d_on.body_mut().read_json::<serde_json::Value>().unwrap()["draining"],
                true
            );
            let h_drain: serde_json::Value = agent
                .get(&format!("{base_c}/healthz"))
                .call()
                .unwrap()
                .body_mut()
                .read_json()
                .unwrap();
            assert_eq!(h_drain["draining"], true);

            let mut trig = agent
                .post(&format!("{base_c}/api/v1/admin/runs/trigger"))
                .header("Authorization", &auth)
                .send_json(serde_json::json!({
                    "repo": "a/b",
                    "target_kind": "branch",
                    "target_value": "main"
                }))
                .unwrap();
            assert_eq!(trig.status().as_u16(), 503);
            assert!(
                trig.body_mut()
                    .read_to_string()
                    .unwrap()
                    .contains("DRAINING")
            );

            let d_off = agent
                .post(&format!("{base_c}/api/v1/admin/drain"))
                .header("Authorization", &auth)
                .send_json(serde_json::json!({ "draining": false }))
                .unwrap();
            assert_eq!(d_off.status().as_u16(), 200);
            let h_resumed: serde_json::Value = agent
                .get(&format!("{base_c}/healthz"))
                .call()
                .unwrap()
                .body_mut()
                .read_json()
                .unwrap();
            assert_eq!(h_resumed["draining"], false);
        })
        .await
        .unwrap();

        // 3. Summary masking inside *.summary.md and GET /api/v1/readonly/runs/{run_id}
        let req = ExecuteOnceRequest {
            repo: "local/b2-sum".to_string(),
            trigger_source: TriggerSource::Local,
            event_name: EventName::Push,
            ref_name: "refs/heads/main".to_string(),
            head_sha: "2222222222222222222222222222222222222222".to_string(),
            checkout_sha: "2222222222222222222222222222222222222222".to_string(),
            workflow_file: Some("summary-mask.yml".to_string()),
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
                    lane_key: Some("manual:local/b2-sum:test".to_string()),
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
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                if rx.borrow().is_some() {
                    break;
                }
                rx.changed().await.unwrap();
            }
        })
        .await
        .expect("summary mask run finishes");

        let run_id = ack.run_id.clone();
        let base_c2 = base.clone();
        tokio::task::spawn_blocking(move || {
            let detail: serde_json::Value =
                ureq::get(&format!("{base_c2}/api/v1/readonly/runs/{run_id}"))
                    .config()
                    .proxy(None)
                    .build()
                    .call()
                    .unwrap()
                    .body_mut()
                    .read_json()
                    .unwrap();
            let sum_md = detail["jobs"][0]["summary_markdown"].as_str().unwrap_or("");
            assert!(
                sum_md.contains("***"),
                "expected masked summary, got: {sum_md}"
            );
            assert!(!sum_md.contains("b2-dyn-secret-xyz"));
        })
        .await
        .unwrap();

        // 4. Retention sweep removes aged terminal run & log dir
        let store = store::StateStoreService::open(&data_dir.join("state.db")).unwrap();
        let old_ms = store::now_ms() - 20 * 86_400_000;
        store
            .insert_workflow_run(&actflow_proto::WorkflowRunRecord {
                run_id: "b2-aged-run".to_string(),
                repo: "a/b".to_string(),
                workflow_path: "ci.yml".to_string(),
                workflow_name: "CI".to_string(),
                trigger_source: TriggerSource::Manual,
                event_name: EventName::Push,
                ref_name: "refs/heads/main".to_string(),
                head_sha: "3".repeat(40),
                checkout_sha: "3".repeat(40),
                run_attempt: 1,
                status: actflow_proto::WorkflowRunStatus::Succeeded,
                created_at_ms: old_ms,
                finished_at_ms: Some(old_ms),
                ..Default::default()
            })
            .unwrap();
        std::fs::create_dir_all(data_dir.join("logs/b2-aged-run")).unwrap();
        let report = poller::run_retention_sweep(&store, &cfg);
        assert_eq!(report.pruned_runs, 1);
        assert!(!data_dir.join("logs/b2-aged-run").exists());

        // 4b. Manual storage prune API with prune_logs=true also sweeps aged terminal run & logs
        store
            .insert_workflow_run(&actflow_proto::WorkflowRunRecord {
                run_id: "b2-manual-aged-run".to_string(),
                repo: "a/b".to_string(),
                workflow_path: "ci.yml".to_string(),
                workflow_name: "CI".to_string(),
                trigger_source: TriggerSource::Manual,
                event_name: EventName::Push,
                ref_name: "refs/heads/main".to_string(),
                head_sha: "4".repeat(40),
                checkout_sha: "4".repeat(40),
                run_attempt: 1,
                status: actflow_proto::WorkflowRunStatus::Succeeded,
                created_at_ms: old_ms,
                finished_at_ms: Some(old_ms),
                ..Default::default()
            })
            .unwrap();
        std::fs::create_dir_all(data_dir.join("logs/b2-manual-aged-run")).unwrap();
        let base_c3 = base.clone();
        let token_c3 = token.clone();
        tokio::task::spawn_blocking(move || {
            let mut pr = ureq::post(&format!("{base_c3}/api/v1/admin/storage/prune"))
                .header("Authorization", &format!("Bearer {token_c3}"))
                .config()
                .proxy(None)
                .build()
                .send_json(serde_json::json!({
                    "scope": "expired",
                    "max_age_days": 14,
                    "purge_orphans": false,
                    "prune_logs": true
                }))
                .unwrap();
            assert_eq!(pr.status().as_u16(), 200);
            let pr_json: serde_json::Value = pr.body_mut().read_json().unwrap();
            assert_eq!(pr_json["ok"], true);
            assert_eq!(pr_json["pruned_runs"], 1);
        })
        .await
        .unwrap();
        assert!(!data_dir.join("logs/b2-manual-aged-run").exists());

        host.clear_handle();
        let receipt = handle
            .shutdown_checked(ShutdownOptions::graceful())
            .await
            .unwrap();
        assert_eq!(receipt, ShutdownReceipt::GracefullyStopped);
        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[tokio::test]
    async fn batch3_prometheus_metrics_and_version_check_e2e() {
        use axum::routing::get;
        use axum::{Json, Router};

        let gh_app = Router::new().route(
            "/repos/muidea/act-flow/releases",
            get(|| async {
                Json(serde_json::json!([{
                    "tag_name": "v9.9.9",
                    "prerelease": false,
                    "html_url": "https://github.com/muidea/act-flow/releases/tag/v9.9.9"
                }]))
            }),
        );
        let gh_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let gh_addr = gh_listener.local_addr().unwrap();
        let gh_task = tokio::spawn(async move {
            let _ = axum::serve(gh_listener, gh_app).await;
        });

        let tmp = std::env::temp_dir().join(format!("actflow-b3-e2e-{}", uuid::Uuid::new_v4()));
        let data_dir = tmp.join("data");
        let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let ui_port = probe.local_addr().unwrap().port();
        drop(probe);
        let base = format!("http://127.0.0.1:{ui_port}");

        let mut cfg = TakeoverConfig::default();
        cfg.global.data_dir = data_dir.to_string_lossy().to_string();
        cfg.global.stub_bind = "127.0.0.1:0".to_string();
        cfg.global.ui_bind = format!("127.0.0.1:{ui_port}");
        cfg.global.public_base_url = Some(base.clone());
        cfg.global.poll_interval_secs = 3600;
        cfg.global.maintenance_interval_secs = 0;
        cfg.github.api_base = format!("http://{gh_addr}");
        let cfg = Arc::new(cfg);

        let token = "b3-admin-bearer-token".to_string();
        let host = HostHandles::new(token.clone(), true);
        let mode = AssemblyMode::Daemon {
            trigger_head_on_init: false,
        };
        let mut builder = ApplicationBuilder::new("actflow-b3-e2e");
        register_all(&mut builder, cfg, host.clone(), mode).unwrap();
        let handle = builder
            .selection(build_selection(mode))
            .build()
            .unwrap()
            .start()
            .await
            .unwrap();
        host.attach_handle(handle.clone());

        let base_c = base.clone();
        let token_c = token.clone();
        tokio::task::spawn_blocking(move || {
            let mut m_resp = ureq::get(&format!("{base_c}/metrics"))
                .config()
                .proxy(None)
                .build()
                .call()
                .unwrap();
            assert_eq!(m_resp.status().as_u16(), 200);
            let ct = m_resp
                .headers()
                .get("content-type")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .to_string();
            assert!(ct.contains("text/plain; version=0.0.4"), "got {ct}");
            let m_body = m_resp.body_mut().read_to_string().unwrap();
            assert!(m_body.contains("actflow_build_info{version="));
            assert!(m_body.contains("actflow_ready 1\n"));
            assert!(m_body.contains("actflow_draining 0\n"));
            assert!(m_body.contains("actflow_runs_by_status{status=\"Succeeded\"} 0\n"));
            assert!(
                m_body.contains("actflow_webhook_deliveries_by_status{status=\"DeadLetter\"} 0\n")
            );

            let mut v_resp = ureq::get(&format!("{base_c}/api/v1/admin/version-check"))
                .header("Authorization", &format!("Bearer {token_c}"))
                .config()
                .proxy(None)
                .build()
                .call()
                .unwrap();
            assert_eq!(v_resp.status().as_u16(), 200);
            let v_json: serde_json::Value = v_resp.body_mut().read_json().unwrap();
            assert_eq!(v_json["latest_tag"], "v9.9.9");
            assert_eq!(v_json["update_available"], true);
            assert_eq!(
                v_json["release_url"],
                "https://github.com/muidea/act-flow/releases/tag/v9.9.9"
            );
        })
        .await
        .unwrap();

        host.clear_handle();
        let receipt = handle
            .shutdown_checked(ShutdownOptions::graceful())
            .await
            .unwrap();
        assert_eq!(receipt, ShutdownReceipt::GracefullyStopped);
        gh_task.abort();
        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[tokio::test]
    async fn trigger_api_awaits_run_persistence_before_202_e2e() {
        let tmp =
            std::env::temp_dir().join(format!("actflow-trig-race-e2e-{}", uuid::Uuid::new_v4()));
        let upstream = tmp.join("upstream");
        let wf_dir = upstream.join(".github/workflows");
        std::fs::create_dir_all(&wf_dir).unwrap();
        std::fs::write(
            wf_dir.join("ci.yml"),
            "name: trigger-race\non: [workflow_dispatch]\njobs:\n  ok:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo trigger-ok\n",
        )
        .unwrap();

        let run_git = |args: &[&str], dir: &std::path::Path| {
            let st = std::process::Command::new("git")
                .args(args)
                .current_dir(dir)
                .status()
                .unwrap();
            assert!(st.success(), "git {args:?} failed");
        };
        run_git(&["init", "-b", "main"], &upstream);
        run_git(&["config", "user.name", "ActFlow Test"], &upstream);
        run_git(&["config", "user.email", "test@example.com"], &upstream);
        run_git(&["add", "."], &upstream);
        run_git(
            &["-c", "commit.gpgsign=false", "commit", "-m", "init"],
            &upstream,
        );

        let data_dir = tmp.join("data");
        let bare = data_dir.join("repos/local/trigger-race.git");
        std::fs::create_dir_all(bare.parent().unwrap()).unwrap();
        run_git(&["init", "--bare", bare.to_str().unwrap()], &tmp);
        run_git(
            &["remote", "add", "origin", upstream.to_str().unwrap()],
            &bare,
        );

        let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let ui_port = probe.local_addr().unwrap().port();
        drop(probe);
        let base = format!("http://127.0.0.1:{ui_port}");

        let mut cfg = TakeoverConfig::default();
        cfg.global.data_dir = data_dir.to_string_lossy().to_string();
        cfg.global.stub_bind = "127.0.0.1:0".to_string();
        cfg.global.ui_bind = format!("127.0.0.1:{ui_port}");
        cfg.global.public_base_url = Some(base.clone());
        cfg.global.poll_interval_secs = 3600;
        cfg.global.maintenance_interval_secs = 0;
        cfg.runner.labels.insert(
            "ubuntu-latest".to_string(),
            actflow_proto::LabelRoute::Host {
                profile: "default".to_string(),
            },
        );
        let cfg = Arc::new(cfg);

        let token = "trig-race-admin-token".to_string();
        let host = HostHandles::new(token.clone(), true);
        let mode = AssemblyMode::Daemon {
            trigger_head_on_init: false,
        };
        let mut builder = ApplicationBuilder::new("actflow-trig-race-e2e");
        register_all(&mut builder, cfg, host.clone(), mode).unwrap();
        let handle = builder
            .selection(build_selection(mode))
            .build()
            .unwrap()
            .start()
            .await
            .unwrap();
        host.attach_handle(handle.clone());

        let base_c = base.clone();
        let token_c = token.clone();
        tokio::task::spawn_blocking(move || {
            let agent = ureq::Agent::config_builder()
                .proxy(None)
                .http_status_as_error(false)
                .build()
                .new_agent();
            let auth = format!("Bearer {token_c}");
            let mut trig = agent
                .post(&format!("{base_c}/api/v1/admin/runs/trigger"))
                .header("Authorization", &auth)
                .send_json(serde_json::json!({
                    "repo": "local/trigger-race",
                    "target_kind": "branch",
                    "target_value": "main",
                    "report_status": false
                }))
                .unwrap();
            assert_eq!(trig.status().as_u16(), 202);
            let trig_json: serde_json::Value = trig.body_mut().read_json().unwrap();
            let run_id = trig_json["run_id"].as_str().expect("run_id").to_string();

            // Immediate GET with zero sleep must observe the persisted run (not HTTP 404).
            let mut imm = agent
                .get(&format!("{base_c}/api/v1/readonly/runs/{run_id}"))
                .header("Authorization", &auth)
                .call()
                .unwrap();
            assert_eq!(
                imm.status().as_u16(),
                200,
                "immediate GET right after trigger 202 must return 200"
            );
            let imm_json: serde_json::Value = imm.body_mut().read_json().unwrap();
            assert_eq!(imm_json["run"]["run_id"], run_id);

            let deadline = std::time::Instant::now() + Duration::from_secs(20);
            loop {
                let mut r = agent
                    .get(&format!("{base_c}/api/v1/readonly/runs/{run_id}"))
                    .header("Authorization", &auth)
                    .call()
                    .unwrap();
                assert_eq!(r.status().as_u16(), 200);
                let detail: serde_json::Value = r.body_mut().read_json().unwrap();
                let status = detail["run"]["status"].as_str().unwrap_or("");
                if status == "Succeeded" {
                    break;
                }
                assert!(
                    !matches!(status, "Failed" | "Cancelled" | "Skipped"),
                    "unexpected terminal status: {detail}"
                );
                assert!(
                    std::time::Instant::now() < deadline,
                    "timed out waiting for run {run_id}, last status: {status}"
                );
                std::thread::sleep(Duration::from_millis(100));
            }
        })
        .await
        .unwrap();

        host.clear_handle();
        let receipt = handle
            .shutdown_checked(ShutdownOptions::graceful())
            .await
            .unwrap();
        assert_eq!(receipt, ShutdownReceipt::GracefullyStopped);
        let _ = std::fs::remove_dir_all(&tmp);
    }
}
