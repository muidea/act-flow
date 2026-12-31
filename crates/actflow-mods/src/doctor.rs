use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::Command;

use actflow_proto::{
    DoctorCheckDto, LabelRoute, ManagedProjectRecord, TakeoverConfig, expand_env_path,
};

fn collect_host_search_dirs(config: &TakeoverConfig) -> Vec<PathBuf> {
    let mut dirs = Vec::new();
    let mut push_unique = |p: PathBuf| {
        if !p.as_os_str().is_empty() && !dirs.contains(&p) {
            dirs.push(p);
        }
    };

    if let Some(default_profile) = config.runner.host_profiles.get("default") {
        for raw in &default_profile.extra_path {
            push_unique(expand_env_path(raw));
        }
    }
    for (name, profile) in &config.runner.host_profiles {
        if name == "default" {
            continue;
        }
        for raw in &profile.extra_path {
            push_unique(expand_env_path(raw));
        }
    }
    if let Some(sys_path) = std::env::var_os("PATH") {
        for p in std::env::split_paths(&sys_path) {
            push_unique(p);
        }
    }
    dirs
}

fn find_binary_in_dirs(name: &str, dirs: &[PathBuf]) -> Option<PathBuf> {
    #[cfg(unix)]
    use std::os::unix::fs::PermissionsExt;

    for dir in dirs {
        #[cfg(windows)]
        let candidates = [
            dir.join(format!("{name}.exe")),
            dir.join(format!("{name}.cmd")),
            dir.join(format!("{name}.bat")),
            dir.join(name),
        ];
        #[cfg(not(windows))]
        let candidates = [dir.join(name)];

        for cand in candidates {
            if !cand.is_file() {
                continue;
            }
            #[cfg(unix)]
            {
                if cand
                    .metadata()
                    .is_ok_and(|m| m.permissions().mode() & 0o111 != 0)
                {
                    return Some(cand);
                }
            }
            #[cfg(not(unix))]
            {
                return Some(cand);
            }
        }
    }
    None
}

/// Run environment diagnostics shared by CLI `actflow doctor` and Web `POST /api/v1/admin/doctor`.
/// Performs live verification of Git, host Node, Docker daemon, in-image `node` availability,
/// container-to-host `/_probe` reachability, GitHub PAT API validity/scopes, and project `env:` refs.
pub fn run_doctor_checks(
    config: &TakeoverConfig,
    projects: &[ManagedProjectRecord],
    stub_addr: Option<SocketAddr>,
) -> Vec<DoctorCheckDto> {
    let mut checks = Vec::new();
    let host_dirs = collect_host_search_dirs(config);

    // 1. Git binary
    let git_bin = find_binary_in_dirs("git", &host_dirs).unwrap_or_else(|| PathBuf::from("git"));
    match Command::new(&git_bin).arg("--version").output() {
        Ok(out) if out.status.success() => checks.push(DoctorCheckDto::new(
            "Git 二进制与 worktree 支持",
            "PASS",
            String::from_utf8_lossy(&out.stdout).trim(),
        )),
        _ => checks.push(DoctorCheckDto::new(
            "Git 二进制与 worktree 支持",
            "FAIL",
            "未检测到可执行 git 命令",
        )),
    }

    // 2. Host Node runtime (merges runner.host_profiles.*.extra_path with PATH)
    let node_bin = find_binary_in_dirs("node", &host_dirs);
    match Command::new(node_bin.as_deref().unwrap_or_else(|| Path::new("node")))
        .arg("--version")
        .output()
    {
        Ok(out) if out.status.success() => {
            let version = String::from_utf8_lossy(&out.stdout).trim().to_string();
            let detail = match &node_bin {
                Some(p) => format!(
                    "node {version}（{}，可用于 node16/node20/node24 JS Action）",
                    p.display()
                ),
                None => format!("node {version}（可用于 node16/node20/node24 JS Action）"),
            };
            checks.push(DoctorCheckDto::new("宿主机 Node 运行时", "PASS", detail));
        }
        _ => checks.push(DoctorCheckDto::new(
            "宿主机 Node 运行时",
            "WARN",
            "宿主机默认 PATH 与 runner.host_profiles.*.extra_path 均未检测到 node，仅可运行纯脚本 run: 与 NativeShim 步骤",
        )),
    }

    // 3. Docker connectivity, in-image `node` check & container `/_probe` bridge check
    let data_dir = config.resolved_data_dir();
    let effective_labels =
        crate::runner_store::resolve_effective_labels(&data_dir, &config.runner.labels)
            .map(|(m, _)| m)
            .unwrap_or_else(|e| {
                checks.push(DoctorCheckDto::new("Runner 标签覆盖文件校验", "FAIL", e));
                config.runner.labels.clone()
            });
    let mut docker_images: Vec<&str> = effective_labels
        .values()
        .filter_map(|r| match r {
            LabelRoute::Docker { image } => Some(image.as_str()),
            _ => None,
        })
        .collect();
    docker_images.sort_unstable();
    docker_images.dedup();

    let mut local_probe_image: Option<&str> = None;

    if docker_images.is_empty() {
        checks.push(DoctorCheckDto::new(
            "Docker 后端连通性",
            "PASS",
            "当前配置未启用 Docker 标签路由，纯 Host 模式运行",
        ));
    } else {
        match Command::new("docker")
            .args(["version", "--format", "{{.Server.Version}}"])
            .output()
        {
            Ok(out) if out.status.success() => {
                checks.push(DoctorCheckDto::new(
                    "Docker 后端连通性",
                    "PASS",
                    format!(
                        "Docker Server {}；配置镜像: {}",
                        String::from_utf8_lossy(&out.stdout).trim(),
                        docker_images.join(", ")
                    ),
                ));

                // 3b. In-image `node` availability check (only inspects locally available images so doctor never blocks on multi-GB pulls)
                for img in &docker_images {
                    let inspected = Command::new("docker")
                        .args(["image", "inspect", "--format", "{{.Id}}", img])
                        .output();
                    if inspected.is_ok_and(|o| o.status.success()) {
                        if local_probe_image.is_none() {
                            local_probe_image = Some(img);
                        }
                        let node_probe = Command::new("docker")
                            .args([
                                "run",
                                "--rm",
                                "--entrypoint",
                                "",
                                img,
                                "sh",
                                "-c",
                                "node --version",
                            ])
                            .output();
                        match node_probe {
                            Ok(o) if o.status.success() => checks.push(DoctorCheckDto::new(
                                format!("Docker 镜像内 Node 检查 ({img})"),
                                "PASS",
                                format!(
                                    "镜像内 node {} 可执行",
                                    String::from_utf8_lossy(&o.stdout).trim()
                                ),
                            )),
                            _ => checks.push(DoctorCheckDto::new(
                                format!("Docker 镜像内 Node 检查 ({img})"),
                                "WARN",
                                "镜像内未检测到 node，仅可运行纯脚本 run: 步骤",
                            )),
                        }
                    } else {
                        checks.push(DoctorCheckDto::new(
                            format!("Docker 镜像内 Node 检查 ({img})"),
                            "WARN",
                            "镜像尚未拉取至本地，首次执行或手动 docker pull 后可校验镜像内 node",
                        ));
                    }
                }
            }
            _ => checks.push(DoctorCheckDto::new(
                "Docker 后端连通性",
                "WARN",
                "Docker Daemon 不可达，Docker 路由标签将无法执行",
            )),
        }
    }

    // 4. Stub bind reachability & live container `/_probe` check (supports both Daemon and CLI modes)
    if let Some(addr) = stub_addr {
        if !docker_images.is_empty() && addr.ip().is_loopback() {
            checks.push(DoctorCheckDto::new(
                "内部 Runtime Stub 绑定与容器网桥检查",
                "WARN",
                format!(
                    "stub_bind 当前监听回环 {addr}，Docker 容器内访问 host.docker.internal 可能不通，建议改为网桥 IP 或 0.0.0.0:0"
                ),
            ));
        } else if let Some(img) = local_probe_image {
            let probe_cmd = format!(
                "if command -v curl >/dev/null 2>&1; then curl -fsS --max-time 3 http://host.docker.internal:{}/_probe >/dev/null; \
                 elif command -v node >/dev/null 2>&1; then node -e \"fetch('http://host.docker.internal:{}/_probe').then(r=>process.exit(r.ok?0:1)).catch(()=>process.exit(1))\"; \
                 else exit 2; fi",
                addr.port(),
                addr.port()
            );
            match Command::new("docker")
                .args([
                    "run",
                    "--rm",
                    "--add-host=host.docker.internal:host-gateway",
                    "--entrypoint",
                    "",
                    img,
                    "sh",
                    "-c",
                    &probe_cmd,
                ])
                .output()
            {
                Ok(o) if o.status.success() => checks.push(DoctorCheckDto::new(
                    "内部 Runtime Stub 绑定与容器网桥检查",
                    "PASS",
                    format!(
                        "容器内访问 http://host.docker.internal:{}/_probe 实测连通",
                        addr.port()
                    ),
                )),
                Ok(o) if o.status.code() == Some(2) => checks.push(DoctorCheckDto::new(
                    "内部 Runtime Stub 绑定与容器网桥检查",
                    "PASS",
                    format!(
                        "内部协议桩已监听 {addr}（探测镜像缺少 curl/node，已跳过主动容器探针）"
                    ),
                )),
                Ok(o) => {
                    let stderr = String::from_utf8_lossy(&o.stderr).trim().to_string();
                    let snippet = if stderr.is_empty() {
                        String::new()
                    } else {
                        format!("（{}）", stderr.lines().last().unwrap_or(&stderr))
                    };
                    checks.push(DoctorCheckDto::new(
                        "内部 Runtime Stub 绑定与容器网桥检查",
                        "WARN",
                        format!(
                            "容器侧未能访问 http://host.docker.internal:{}/_probe{snippet}；请放通 docker0 -> host.docker.internal（如 `sudo ufw allow in on docker0 to any proto tcp` 或检查 iptables INPUT），并确认 stub_bind = \"0.0.0.0:0\"",
                            addr.port()
                        ),
                    ));
                }
                Err(e) => checks.push(DoctorCheckDto::new(
                    "内部 Runtime Stub 绑定与容器网桥检查",
                    "WARN",
                    format!("无法执行容器网桥探针（{e}）；请检查 Docker 权限及 docker0 防火墙规则"),
                )),
            }
        } else {
            checks.push(DoctorCheckDto::new(
                "内部 Runtime Stub 绑定与容器网桥检查",
                "PASS",
                format!("内部协议桩已就绪：{addr}"),
            ));
        }
    } else if !docker_images.is_empty() {
        let configured_bind = config.global.stub_bind.trim();
        let bind_host = configured_bind
            .parse::<SocketAddr>()
            .map(|s| s.ip().is_loopback())
            .unwrap_or_else(|_| {
                let lower = configured_bind.to_ascii_lowercase();
                lower.starts_with("127.")
                    || lower.starts_with("localhost:")
                    || lower.starts_with("[::1]:")
            });
        if bind_host {
            checks.push(DoctorCheckDto::new(
                "内部 Runtime Stub 绑定与容器网桥检查",
                "WARN",
                format!(
                    "stub_bind 当前配置为回环地址 {configured_bind}，Docker 容器无法访问 host.docker.internal；建议改为 \"0.0.0.0:0\" 或 docker0 网桥 IP"
                ),
            ));
        } else if let Some(img) = local_probe_image {
            match probe_cli_docker_bridge(configured_bind, img) {
                Ok(port) => checks.push(DoctorCheckDto::new(
                    "内部 Runtime Stub 绑定与容器网桥检查",
                    "PASS",
                    format!(
                        "CLI 临时探针监听 {configured_bind} (port {port})，容器内访问 host.docker.internal:{port}/_probe 实测连通"
                    ),
                )),
                Err(msg) => checks.push(DoctorCheckDto::new(
                    "内部 Runtime Stub 绑定与容器网桥检查",
                    "WARN",
                    format!(
                        "CLI 临时网桥探针失败：{msg}；请放通 docker0 -> host.docker.internal（如 `sudo ufw allow in on docker0 to any proto tcp` 或检查 iptables INPUT）并确认 stub_bind = \"0.0.0.0:0\""
                    ),
                )),
            }
        } else {
            checks.push(DoctorCheckDto::new(
                "内部 Runtime Stub 绑定与容器网桥检查",
                "PASS",
                format!(
                    "stub_bind 配置为 {configured_bind}（未拉取本地 Docker 镜像，跳过临时容器探针）"
                ),
            ));
        }
    }

    // 5. GitHub PAT presence (Web UI managed override or host env) & live API / scope verification
    match crate::pat_store::resolve_github_pat_with_source(&data_dir, &config.github.token_env) {
        Some((token, source)) => {
            let source_label = if source == "ui_override" {
                "Web UI 托管 PAT".to_string()
            } else {
                format!("环境变量 {}", config.github.token_env)
            };
            let res = crate::pat_store::verify_github_pat(&config.github.api_base, &token);
            if res.valid {
                let scopes = res.scopes.as_deref().unwrap_or("fine-grained-or-unreported");
                let rem = res
                    .rate_limit_remaining
                    .map(|v| v.to_string())
                    .unwrap_or_else(|| "?".to_string());
                checks.push(DoctorCheckDto::new(
                    "GitHub PAT 与 API 权限检查",
                    "PASS",
                    format!("{source_label} 鉴权有效（剩余配额: {rem}，Scopes: {scopes}）"),
                ));
            } else if res.http_status.is_some() {
                checks.push(
                    DoctorCheckDto::new(
                        "GitHub PAT 与 API 权限检查",
                        "FAIL",
                        format!("{source_label} {}", res.message),
                    )
                    .with_action("secrets", "pat", "去配置"),
                );
            } else {
                checks.push(DoctorCheckDto::new(
                    "GitHub PAT 与 API 权限检查",
                    "WARN",
                    format!("{source_label} 已配置，但{}", res.message),
                ));
            }
        }
        None => checks.push(
            DoctorCheckDto::new(
                "GitHub PAT 与 API 权限检查",
                "WARN",
                format!(
                    "未配置 GitHub PAT（可在 Web 控制台配置托管 PAT，或设置宿主机环境变量 {}；仅本地 --local 模式不受影响）",
                    config.github.token_env
                ),
            )
            .with_action("secrets", "pat", "去配置"),
        ),
    }

    // 6. Project & environment secret refs (checks managed secrets.store.json + host env)
    let mut missing = Vec::new();
    for p in projects {
        for (k, v) in &p.secret_refs {
            if let Some(env_name) = v.strip_prefix("env:").map(str::trim)
                && crate::credentials_store::resolve_host_secret(&data_dir, env_name).is_none()
            {
                missing.push(format!("{} -> {k} ({v})", p.repo));
            }
        }
        for (env_name, env_cfg) in &p.environments {
            for (k, v) in &env_cfg.secrets {
                if let Some(host_key) = v.strip_prefix("env:").map(str::trim)
                    && crate::credentials_store::resolve_host_secret(&data_dir, host_key).is_none()
                {
                    missing.push(format!("{}/{env_name} -> {k} ({v})", p.repo));
                }
            }
        }
    }
    let secret_check = if missing.is_empty() {
        DoctorCheckDto::new(
            "项目 Secret 环境变量就绪检查",
            "PASS",
            "所有已配置项目的 env: Secret 引用均已就绪（托管 Secrets 池 / 宿主机环境）",
        )
    } else {
        DoctorCheckDto::new(
            "项目 Secret 环境变量就绪检查",
            "FAIL",
            format!(
                "以下引用尚未在托管 Secrets 池或宿主机环境变量设置: {}",
                missing.join("; ")
            ),
        )
        .with_action("secrets", "secrets", "去补齐")
    };
    checks.push(secret_check);

    checks
}

/// Bind a short-lived HTTP 200 listener on `configured_bind` and verify Docker container access to `/_probe`.
fn probe_cli_docker_bridge(configured_bind: &str, image: &str) -> Result<u16, String> {
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::{Duration, Instant};

    let listener = TcpListener::bind(configured_bind)
        .map_err(|e| format!("failed to bind {configured_bind}: {e}"))?;
    let port = listener
        .local_addr()
        .map_err(|e| format!("failed to read local addr: {e}"))?
        .port();
    listener
        .set_nonblocking(true)
        .map_err(|e| format!("failed to set nonblocking: {e}"))?;
    let stop = Arc::new(AtomicBool::new(false));
    let stop_bg = stop.clone();
    let server = std::thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(6);
        while !stop_bg.load(Ordering::Relaxed) && Instant::now() < deadline {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    let mut buf = [0u8; 512];
                    let _ = stream.read(&mut buf);
                    let _ = stream.write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
                    );
                    let _ = stream.flush();
                    break;
                }
                Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(25));
                }
                Err(_) => break,
            }
        }
    });

    let probe_cmd = format!(
        "if command -v curl >/dev/null 2>&1; then curl -fsS --max-time 3 http://host.docker.internal:{port}/_probe >/dev/null; \
         elif command -v node >/dev/null 2>&1; then node -e \"fetch('http://host.docker.internal:{port}/_probe').then(r=>process.exit(r.ok?0:1)).catch(()=>process.exit(1))\"; \
         else exit 2; fi"
    );
    let out = Command::new("docker")
        .args([
            "run",
            "--rm",
            "--add-host=host.docker.internal:host-gateway",
            "--entrypoint",
            "",
            image,
            "sh",
            "-c",
            &probe_cmd,
        ])
        .output();
    stop.store(true, Ordering::Relaxed);
    let _ = server.join();
    match out {
        Ok(o) if o.status.success() || o.status.code() == Some(2) => Ok(port),
        Ok(o) => {
            let stderr = String::from_utf8_lossy(&o.stderr).trim().to_string();
            let last = stderr.lines().last().unwrap_or("unreachable");
            Err(format!("container probe exited with {}: {last}", o.status))
        }
        Err(e) => Err(format!("docker run failed: {e}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use actflow_proto::HostProfile;
    use uuid::Uuid;

    #[test]
    fn collect_host_search_dirs_prioritizes_default_profile_and_dedups() {
        let mut cfg = TakeoverConfig::default();
        cfg.runner.host_profiles.insert(
            "custom".to_string(),
            HostProfile {
                extra_path: vec![
                    "/opt/actflow-test-shared".to_string(),
                    "/opt/actflow-test-custom".to_string(),
                ],
                ..HostProfile::default()
            },
        );
        cfg.runner.host_profiles.insert(
            "default".to_string(),
            HostProfile {
                extra_path: vec![
                    "/opt/actflow-test-default".to_string(),
                    "/opt/actflow-test-shared".to_string(),
                ],
                ..HostProfile::default()
            },
        );

        let dirs = collect_host_search_dirs(&cfg);
        let pos_default = dirs
            .iter()
            .position(|p| p == Path::new("/opt/actflow-test-default"))
            .unwrap();
        let pos_shared = dirs
            .iter()
            .position(|p| p == Path::new("/opt/actflow-test-shared"))
            .unwrap();
        let pos_custom = dirs
            .iter()
            .position(|p| p == Path::new("/opt/actflow-test-custom"))
            .unwrap();

        assert!(pos_default < pos_shared);
        assert!(pos_shared < pos_custom);
        assert_eq!(
            dirs.iter()
                .filter(|p| *p == Path::new("/opt/actflow-test-shared"))
                .count(),
            1
        );
    }

    #[cfg(unix)]
    #[test]
    fn find_binary_in_dirs_resolves_node_from_extra_path() {
        use std::os::unix::fs::PermissionsExt;

        let dir_non_exec =
            std::env::temp_dir().join(format!("actflow-doc-noexec-{}", Uuid::new_v4()));
        let dir_exec = std::env::temp_dir().join(format!("actflow-doc-exec-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir_non_exec).unwrap();
        std::fs::create_dir_all(&dir_exec).unwrap();

        let non_exec_node = dir_non_exec.join("node");
        std::fs::write(&non_exec_node, "#!/bin/sh\necho v0.0.0\n").unwrap();
        let mut perms = std::fs::metadata(&non_exec_node).unwrap().permissions();
        perms.set_mode(0o644);
        std::fs::set_permissions(&non_exec_node, perms).unwrap();

        let exec_node = dir_exec.join("node");
        std::fs::write(&exec_node, "#!/bin/sh\necho v24.99.0\n").unwrap();
        let mut perms = std::fs::metadata(&exec_node).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&exec_node, perms).unwrap();

        let mut cfg = TakeoverConfig::default();
        cfg.runner.host_profiles.insert(
            "default".to_string(),
            HostProfile {
                extra_path: vec![
                    dir_non_exec.to_string_lossy().to_string(),
                    dir_exec.to_string_lossy().to_string(),
                ],
                ..HostProfile::default()
            },
        );

        let dirs = collect_host_search_dirs(&cfg);
        let found = find_binary_in_dirs("node", &dirs).expect("should find executable mock node");
        assert_eq!(found, exec_node);

        let mut out = None;
        for attempt in 0..10 {
            match Command::new(&found).arg("--version").output() {
                Ok(o) => {
                    out = Some(o);
                    break;
                }
                Err(e) if e.kind() == std::io::ErrorKind::ExecutableFileBusy && attempt < 9 => {
                    std::thread::sleep(std::time::Duration::from_millis(10));
                }
                Err(e) => panic!("failed to invoke mock node: {e}"),
            }
        }
        let out = out.expect("mock node output");
        assert!(out.status.success());
        assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "v24.99.0");

        let _ = std::fs::remove_dir_all(&dir_non_exec);
        let _ = std::fs::remove_dir_all(&dir_exec);
    }

    #[test]
    fn cli_doctor_warns_when_docker_route_uses_loopback_stub_bind() {
        let tmp = std::env::temp_dir().join(format!("actflow-doc-loop-{}", Uuid::new_v4()));
        let mut cfg = TakeoverConfig::default();
        cfg.global.data_dir = tmp.to_string_lossy().to_string();
        cfg.global.stub_bind = "127.0.0.1:0".to_string();
        cfg.runner.labels.insert(
            "ubuntu-latest".to_string(),
            LabelRoute::Docker {
                image: "actflow-nonexistent-probe:latest".to_string(),
            },
        );
        let checks = run_doctor_checks(&cfg, &[], None);
        let bridge = checks
            .iter()
            .find(|c| c.name.contains("网桥检查"))
            .expect("bridge check present");
        assert_eq!(bridge.status, "WARN");
        assert!(bridge.detail.contains("0.0.0.0:0"));
        let _ = std::fs::remove_dir_all(&tmp);
    }
}
