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
}
