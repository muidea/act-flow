//! Modorch component layer for ActFlow:
//! 5 Initiators (`ci.store`, `ci.git`, `ci.sandbox`, `ci.github`, `ci.runtime_http`)
//! and 4 Modules (`ci.coordinator`, `ci.worker`, `ci.reporter`, `ci.poller`),
//! side-effect-free `register_all`, and explicit `ComponentSelection` builders.

pub mod coordinator;
pub mod doctor;
pub mod git;
pub mod github;
pub mod poller;
pub mod reporter;
pub mod runtime_http;
pub mod sandbox;
pub mod store;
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
    builder.register_module(poller::PollerFactory::new(config, trigger_head_on_init))?;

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
            // 1. Index HTML carries zero-inline CSP header
            let resp = ureq::get(&format!("{base_clone}/")).call().unwrap();
            let csp = resp
                .headers()
                .get("content-security-policy")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("");
            assert!(csp.contains("script-src 'self'"));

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
}
