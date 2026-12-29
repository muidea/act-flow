use std::net::SocketAddr;
use std::process::Command;

use actflow_proto::{DoctorCheckDto, LabelRoute, ManagedProjectRecord, TakeoverConfig};

/// Run environment diagnostics shared by CLI `actflow doctor` and Web `POST /api/v1/admin/doctor`.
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

    // 3. Docker connectivity (if any label uses Docker)
    let docker_images: Vec<&str> = config
        .runner
        .labels
        .values()
        .filter_map(|r| match r {
            LabelRoute::Docker { image } => Some(image.as_str()),
            _ => None,
        })
        .collect();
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
            Ok(out) if out.status.success() => checks.push(DoctorCheckDto {
                name: "Docker 后端连通性".to_string(),
                status: "PASS".to_string(),
                detail: format!(
                    "Docker Server {}；配置镜像: {}",
                    String::from_utf8_lossy(&out.stdout).trim(),
                    docker_images.join(", ")
                ),
            }),
            _ => checks.push(DoctorCheckDto {
                name: "Docker 后端连通性".to_string(),
                status: "WARN".to_string(),
                detail: "Docker Daemon 不可达，Docker 路由标签将无法执行".to_string(),
            }),
        }
    }

    // 4. Stub bind reachability info
    if let Some(addr) = stub_addr {
        let status = if !docker_images.is_empty() && addr.ip().is_loopback() {
            "WARN"
        } else {
            "PASS"
        };
        let detail = if status == "WARN" {
            format!(
                "stub_bind 当前监听回环 {addr}，Docker 容器内访问 host.docker.internal 可能不通，建议改为网桥 IP 或 0.0.0.0:0"
            )
        } else {
            format!("内部协议桩已就绪：{addr}")
        };
        checks.push(DoctorCheckDto {
            name: "内部 Runtime Stub 绑定检查".to_string(),
            status: status.to_string(),
            detail,
        });
    }

    // 5. GitHub PAT env presence
    let pat_present = std::env::var(&config.github.token_env)
        .ok()
        .is_some_and(|v| !v.trim().is_empty());
    checks.push(DoctorCheckDto {
        name: "GitHub PAT 环境变量检查".to_string(),
        status: if pat_present { "PASS" } else { "WARN" }.to_string(),
        detail: if pat_present {
            format!("环境变量 {} 已就绪", config.github.token_env)
        } else {
            format!(
                "未设置环境变量 {}（仅本地 --local 模式不受影响，远端轮询与状态回写需要设置）",
                config.github.token_env
            )
        },
    });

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
