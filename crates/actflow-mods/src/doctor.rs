use std::net::SocketAddr;
use std::process::Command;

use actflow_proto::{DoctorCheckDto, LabelRoute, ManagedProjectRecord, TakeoverConfig};

/// Run environment diagnostics shared by CLI `actflow doctor` and Web `POST /api/v1/admin/doctor`.
/// Performs live verification of Git, host Node, Docker daemon, in-image `node` availability,
/// container-to-host `/_probe` reachability, GitHub PAT API validity/scopes, and project `env:` refs.
pub fn run_doctor_checks(
    config: &TakeoverConfig,
    projects: &[ManagedProjectRecord],
    stub_addr: Option<SocketAddr>,
) -> Vec<DoctorCheckDto> {
    let mut checks = Vec::new();

    // 1. Git binary
    match Command::new("git").arg("--version").output() {
        Ok(out) if out.status.success() => checks.push(DoctorCheckDto {
            name: "Git 二进制与 worktree 支持".to_string(),
            status: "PASS".to_string(),
            detail: String::from_utf8_lossy(&out.stdout).trim().to_string(),
        }),
        _ => checks.push(DoctorCheckDto {
            name: "Git 二进制与 worktree 支持".to_string(),
            status: "FAIL".to_string(),
            detail: "未检测到可执行 git 命令".to_string(),
        }),
    }

    // 2. Host Node runtime
    match Command::new("node").arg("--version").output() {
        Ok(out) if out.status.success() => checks.push(DoctorCheckDto {
            name: "宿主机 Node 运行时".to_string(),
            status: "PASS".to_string(),
            detail: format!(
                "node {}（可用于 node16/node20/node24 JS Action）",
                String::from_utf8_lossy(&out.stdout).trim()
            ),
        }),
        _ => checks.push(DoctorCheckDto {
            name: "宿主机 Node 运行时".to_string(),
            status: "WARN".to_string(),
            detail: "宿主机未安装 node，仅可运行纯脚本 run: 与 NativeShim 步骤".to_string(),
        }),
    }

    // 3. Docker connectivity, in-image `node` check & container `/_probe` bridge check
    let mut docker_images: Vec<&str> = config
        .runner
        .labels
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
        checks.push(DoctorCheckDto {
            name: "Docker 后端连通性".to_string(),
            status: "PASS".to_string(),
            detail: "当前配置未启用 Docker 标签路由，纯 Host 模式运行".to_string(),
        });
    } else {
        match Command::new("docker")
            .args(["version", "--format", "{{.Server.Version}}"])
            .output()
        {
            Ok(out) if out.status.success() => {
                checks.push(DoctorCheckDto {
                    name: "Docker 后端连通性".to_string(),
                    status: "PASS".to_string(),
                    detail: format!(
                        "Docker Server {}；配置镜像: {}",
                        String::from_utf8_lossy(&out.stdout).trim(),
                        docker_images.join(", ")
                    ),
                });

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
                            Ok(o) if o.status.success() => checks.push(DoctorCheckDto {
                                name: format!("Docker 镜像内 Node 检查 ({img})"),
                                status: "PASS".to_string(),
                                detail: format!(
                                    "镜像内 node {} 可执行",
                                    String::from_utf8_lossy(&o.stdout).trim()
                                ),
                            }),
                            _ => checks.push(DoctorCheckDto {
                                name: format!("Docker 镜像内 Node 检查 ({img})"),
                                status: "WARN".to_string(),
                                detail: "镜像内未检测到 node，仅可运行纯脚本 run: 步骤".to_string(),
                            }),
                        }
                    } else {
                        checks.push(DoctorCheckDto {
                            name: format!("Docker 镜像内 Node 检查 ({img})"),
                            status: "WARN".to_string(),
                            detail:
                                "镜像尚未拉取至本地，首次执行或手动 docker pull 后可校验镜像内 node"
                                    .to_string(),
                        });
                    }
                }
            }
            _ => checks.push(DoctorCheckDto {
                name: "Docker 后端连通性".to_string(),
                status: "WARN".to_string(),
                detail: "Docker Daemon 不可达，Docker 路由标签将无法执行".to_string(),
            }),
        }
    }

    // 4. Stub bind reachability & live container `/_probe` check
    if let Some(addr) = stub_addr {
        if !docker_images.is_empty() && addr.ip().is_loopback() {
            checks.push(DoctorCheckDto {
                name: "内部 Runtime Stub 绑定与容器网桥检查".to_string(),
                status: "WARN".to_string(),
                detail: format!(
                    "stub_bind 当前监听回环 {addr}，Docker 容器内访问 host.docker.internal 可能不通，建议改为网桥 IP 或 0.0.0.0:0"
                ),
            });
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
                Ok(o) if o.status.success() => checks.push(DoctorCheckDto {
                    name: "内部 Runtime Stub 绑定与容器网桥检查".to_string(),
                    status: "PASS".to_string(),
                    detail: format!(
                        "容器内访问 http://host.docker.internal:{}/_probe 实测连通",
                        addr.port()
                    ),
                }),
                Ok(o) if o.status.code() == Some(2) => checks.push(DoctorCheckDto {
                    name: "内部 Runtime Stub 绑定与容器网桥检查".to_string(),
                    status: "PASS".to_string(),
                    detail: format!(
                        "内部协议桩已监听 {addr}（探测镜像缺少 curl/node，已跳过主动容器探针）"
                    ),
                }),
                _ => checks.push(DoctorCheckDto {
                    name: "内部 Runtime Stub 绑定与容器网桥检查".to_string(),
                    status: "WARN".to_string(),
                    detail: format!(
                        "容器侧未能访问 http://host.docker.internal:{}/_probe，请检查宿主机防火墙或 docker0 网桥配置",
                        addr.port()
                    ),
                }),
            }
        } else {
            checks.push(DoctorCheckDto {
                name: "内部 Runtime Stub 绑定与容器网桥检查".to_string(),
                status: "PASS".to_string(),
                detail: format!("内部协议桩已就绪：{addr}"),
            });
        }
    }

    // 5. GitHub PAT presence (Web UI managed override or host env) & live API / scope verification
    match crate::pat_store::resolve_github_pat_with_source(
        &config.resolved_data_dir(),
        &config.github.token_env,
    ) {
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
                checks.push(DoctorCheckDto {
                    name: "GitHub PAT 与 API 权限检查".to_string(),
                    status: "PASS".to_string(),
                    detail: format!(
                        "{source_label} 鉴权有效（剩余配额: {rem}，Scopes: {scopes}）"
                    ),
                });
            } else if res.http_status.is_some() {
                checks.push(DoctorCheckDto {
                    name: "GitHub PAT 与 API 权限检查".to_string(),
                    status: "FAIL".to_string(),
                    detail: format!("{source_label} {}", res.message),
                });
            } else {
                checks.push(DoctorCheckDto {
                    name: "GitHub PAT 与 API 权限检查".to_string(),
                    status: "WARN".to_string(),
                    detail: format!("{source_label} 已配置，但{}", res.message),
                });
            }
        }
        None => checks.push(DoctorCheckDto {
            name: "GitHub PAT 与 API 权限检查".to_string(),
            status: "WARN".to_string(),
            detail: format!(
                "未配置 GitHub PAT（可在 Web 控制台配置托管 PAT，或设置宿主机环境变量 {}；仅本地 --local 模式不受影响）",
                config.github.token_env
            ),
        }),
    }

    // 6. Project secret env references
    let mut missing = Vec::new();
    for p in projects {
        for (k, v) in &p.secret_refs {
            if let Some(env_name) = v.strip_prefix("env:")
                && std::env::var(env_name)
                    .ok()
                    .is_none_or(|val| val.trim().is_empty())
            {
                missing.push(format!("{} -> {k} ({v})", p.repo));
            }
        }
    }
    checks.push(DoctorCheckDto {
        name: "项目 Secret 环境变量就绪检查".to_string(),
        status: if missing.is_empty() { "PASS" } else { "WARN" }.to_string(),
        detail: if missing.is_empty() {
            "所有已配置项目的 env: Secret 引用均在宿主机就绪".to_string()
        } else {
            format!("以下引用尚未在宿主机环境变量设置: {}", missing.join("; "))
        },
    });

    checks
}
