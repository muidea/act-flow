//! Native Windows Service (Win32 SCM) runner for ActFlow.

use std::ffi::OsString;
use std::path::PathBuf;
use std::sync::OnceLock;
use std::time::Duration;

use windows_service::define_windows_service;
use windows_service::service::{
    ServiceControl, ServiceControlAccept, ServiceExitCode, ServiceState, ServiceStatus, ServiceType,
};
use windows_service::service_control_handler::{
    self, ServiceControlHandlerResult, ServiceStatusHandle,
};
use windows_service::service_dispatcher;

struct ServiceLaunchConfig {
    service_name: String,
    config_path: Option<PathBuf>,
    trigger_head_on_init: bool,
}

static SERVICE_CONFIG: OnceLock<ServiceLaunchConfig> = OnceLock::new();

define_windows_service!(ffi_service_main, service_main);

pub(crate) fn run_windows_service(
    service_name: String,
    config_path: Option<PathBuf>,
    trigger_head_on_init: bool,
) -> Result<i32, String> {
    let _ = SERVICE_CONFIG.set(ServiceLaunchConfig {
        service_name: service_name.clone(),
        config_path,
        trigger_head_on_init,
    });
    service_dispatcher::start(&service_name, ffi_service_main).map_err(|e| {
        format!(
            "failed to start Windows Service dispatcher for '{service_name}' \
             (this command must be launched by Windows SCM): {e}"
        )
    })?;
    Ok(0)
}

fn set_status(
    handle: ServiceStatusHandle,
    current_state: ServiceState,
    controls_accepted: ServiceControlAccept,
    exit_code: ServiceExitCode,
    checkpoint: u32,
    wait_hint: Duration,
) {
    let _ = handle.set_service_status(ServiceStatus {
        service_type: ServiceType::OWN_PROCESS,
        current_state,
        controls_accepted,
        exit_code,
        checkpoint,
        wait_hint,
        process_id: None,
    });
}

fn service_main(_arguments: Vec<OsString>) {
    let Some(launch) = SERVICE_CONFIG.get() else {
        return;
    };

    let (stop_tx, mut stop_rx) = tokio::sync::watch::channel(false);
    let event_handler = move |control_event| match control_event {
        ServiceControl::Stop | ServiceControl::Shutdown => {
            let _ = stop_tx.send(true);
            ServiceControlHandlerResult::NoError
        }
        ServiceControl::Interrogate => ServiceControlHandlerResult::NoError,
        _ => ServiceControlHandlerResult::NotImplemented,
    };

    let Ok(status_handle) = service_control_handler::register(&launch.service_name, event_handler)
    else {
        return;
    };

    set_status(
        status_handle,
        ServiceState::StartPending,
        ServiceControlAccept::empty(),
        ServiceExitCode::Win32(0),
        1,
        Duration::from_secs(15),
    );

    let (_resolved_path, cfg) = match crate::load_daemon_config(launch.config_path.as_deref()) {
        Ok(loaded) => loaded,
        Err(err) => {
            crate::init_tracing(None);
            tracing::error!("failed to load ActFlow config for Windows Service: {err}");
            set_status(
                status_handle,
                ServiceState::Stopped,
                ServiceControlAccept::empty(),
                ServiceExitCode::ServiceSpecific(1),
                0,
                Duration::default(),
            );
            return;
        }
    };

    let data_dir = cfg.resolved_data_dir();
    let logs_dir = data_dir.join("logs");
    let _ = std::fs::create_dir_all(&logs_dir);
    let _ = std::env::set_current_dir(&data_dir);
    crate::init_tracing(Some(&logs_dir.join("service.log")));

    let rt = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(err) => {
            tracing::error!("failed to build Tokio runtime for Windows Service: {err}");
            set_status(
                status_handle,
                ServiceState::Stopped,
                ServiceControlAccept::empty(),
                ServiceExitCode::ServiceSpecific(1),
                0,
                Duration::default(),
            );
            return;
        }
    };

    let exit_code = match rt.block_on(crate::run_daemon_with_shutdown(
        cfg,
        launch.trigger_head_on_init,
        None,
        move || {
            set_status(
                status_handle,
                ServiceState::Running,
                ServiceControlAccept::STOP | ServiceControlAccept::SHUTDOWN,
                ServiceExitCode::Win32(0),
                0,
                Duration::default(),
            );
        },
        async move {
            let _ = stop_rx.wait_for(|&stopped| stopped).await;
            set_status(
                status_handle,
                ServiceState::StopPending,
                ServiceControlAccept::empty(),
                ServiceExitCode::Win32(0),
                1,
                Duration::from_secs(35),
            );
        },
    )) {
        Ok(0) => ServiceExitCode::Win32(0),
        Ok(code) => {
            tracing::warn!("actflow Windows Service exited with code {code}");
            ServiceExitCode::ServiceSpecific(code.unsigned_abs().max(1))
        }
        Err(err) => {
            tracing::error!("actflow Windows Service error: {err}");
            ServiceExitCode::ServiceSpecific(1)
        }
    };

    set_status(
        status_handle,
        ServiceState::Stopped,
        ServiceControlAccept::empty(),
        exit_code,
        0,
        Duration::default(),
    );
}
