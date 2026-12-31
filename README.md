# ActFlow

基于 `modorch-rs`（`0.0.4`，Rust Edition 2024）构建的**零侵入、轻量级 GitHub Actions 灾备与自托管执行器**。无需修改业务仓库的 `runs-on` 标签，也无需公网域名或 Webhook，即可在 GitHub Actions 配额耗尽、限额锁死或云端队列拥堵时快速接管 CI/CD。

- **最新预发布标签**：[`v0.1.0-rc.7`](https://github.com/muidea/act-flow/releases/tag/v0.1.0-rc.7)（包含 Batch 1–3 运维/集成/可观测性增强、Linux ARM64 产物、`trigger` 竞态修复与 Web UI 日志过滤增强）
- **完整部署与运维手册**：[docs/DEPLOYMENT_AND_USAGE.md](docs/DEPLOYMENT_AND_USAGE.md)

## 核心特性

- **零侵入接管**：通过 GitHub REST ETag 轮询（`branches` / `tags` / `PR`）与 Commit Status 回写接管现有 `.github/workflows/*.yml`，业务仓库零改动。
- **单二进制 + 自动服务化与无人值守安装**：内置 Linux `systemd`（自动写入 `UMask=0022`、支持 `x86_64` 与 `aarch64/arm64` 及非 systemd `--no-service --start` 后台回退）与 Windows 原生 Service（SCM）支持；安装脚本支持 `--ui-bind`/`--stub-bind`/`--public-url`/`--generate-admin-token`（0600 落盘、不回显）并在启动后自动探测 `/healthz`。
- **轻量 Web 管理台（zero-inline CSP）**：内嵌零构建 ES 模块管理界面，支持免登只读日志分享（SSE + `Last-Event-ID` 断点续传）、项目管理（支持直接粘贴 `git@github.com:org/repo.git`、HTTPS URL 或 `owner/repo` 并自动归一化）、手动触发、Environments 审批放行、维护排空开关、按需版本检查与存储清理（支持手动勾选清理过期历史运行日志与孤儿 `work/` 目录）。
- **热生效配置与集成 Outbox**：
  - Doctor 页热配 GitHub PAT（`<data_dir>/github.pat.json`，`0600`）；
  - Runner 标签路由热覆盖（`<data_dir>/runner.override.json` + `GET/PUT/DELETE /api/v1/admin/runner-config`）；
  - 出站 Webhook + SQLite Outbox（`<data_dir>/webhooks.store.json`，`0600`），内置 `generic`（HMAC-SHA256）、`taskflow_draft`（默认 `dispatch_immediately: false`）与 `taskflow_todo` 适配器，支持失败重试、DeadLetter 重放与测试投递。
- **可观测性与远程/JSON CLI**：免鉴权 `GET /healthz`（含 `draining`/`active_runs`/`active_jobs`）、Prometheus `GET /metrics`、纯 `Authorization: Bearer` 写接口 CSRF 豁免、`global.allowed_origins` 跨域白名单；CLI 支持 `--json`、`run --input KEY=VALUE` 与远程控制子命令 `trigger`（`--wait`）、`cancel`、`drain`（`--resume`/`--wait`）、`projects`。
- **大体积流式 Cache / Artifact 与自动保留清理**：O(1) 内存流式上传与 Range/HEAD 下载（解除 Axum 默认 2 MiB 请求体限制），兼容 Twirp Proto3 JSON，同 key 覆写自动回收旧 blob，内置按天数/条数自动清理过期运行、日志、产物与孤儿 `work/` 目录（默认 14d / 30d / 500 条）。
- **安全隔离与兼容**：配置与 SQLite 严禁明文密钥（仅存 `env:KEY` 引用），`SecretMasker` 跨块脱敏同时覆盖日志与 `$GITHUB_STEP_SUMMARY`（`*.summary.md`），Host 后端默认隔离 `CARGO_HOME`/`NPM_CONFIG_CACHE`/`PIP_CACHE_DIR`/`GOCACHE` 至 `<data_dir>/tool_cache/`，外部 Fork PR 默认拒绝执行，Unix Host 后端强制 `umask 022`，兼容 `node12`（带弃用告警）/ `node16` / `node20` / `node24` Action 及局部/跨仓 Reusable Workflows（`workflow_call`）。

## 架构总览

| 目录 / Crate | 职责 |
| :--- | :--- |
| `crates/actflow-proto` | 纯契约：`TakeoverConfig`（含保留清理、`allowed_origins`、`webhooks`）、Run 6 态 / Job 8 态（含 `WaitingApproval`）状态机、MQTT `/v1` 主题、DTO（`ExternalRunRef`、`JobLogTailDto`、`HealthSnapshotDto`）、仓库 URL 归一化 |
| `crates/actflow-workflow` | 确定性 GitHub Actions YAML IR（含 `workflow_call` 与 `services:`）、分支/Tag/路径过滤、Matrix 展开与 `needs` 归约、DAG 拓扑校验、`${{ ... }}` 表达式与跨块 `SecretMasker` |
| `crates/actflow-mods` | 5 个 `modorch` Initiator（`ci.store`、`ci.git`、`ci.sandbox`、`ci.github`、`ci.runtime_http`）与 4 个 Module（`ci.coordinator`、`ci.worker`、`ci.reporter`、`ci.poller`），含 Outbox Webhook 投递器、热覆盖存储、自动保留巡检、`/healthz`・`/metrics`、流式 Cache/Artifact Stub 与 Web 管理台 |
| `frontend/` | 零构建原生 ES 模块管理台（`zero-inline CSP`、固定宽高弹窗、只读上下文抽屉、双断点响应式） |
| `bins/actflow` | 单二进制宿主入口（`daemon`、`service run`、`run`、`trigger`、`cancel`、`drain`、`projects`、`status`、`logs`、`approve`、`reject`、`cache prune`、`doctor`） |

## 一键安装、自动服务化与升级

GitHub Releases 发布工作流覆盖 Linux `x86_64-unknown-linux-gnu`、Linux `aarch64-unknown-linux-gnu`（自 `v0.1.0-rc.6` 起内置）与 Windows `x86_64-pc-windows-msvc` 预编译包及 `SHA256SUMS.txt` 校验清单。默认安装脚本会自动完成**二进制部署、初始配置生成（升级时保留已有配置与数据）、后台服务注册与启动/重启及 `/healthz` 就绪探针**。

### Linux（`scripts/install.sh` — 自动部署 `systemd` 服务）

```bash
# 安装或升级至最新版本并自动启用用户级 systemd 服务
curl -fsSL https://raw.githubusercontent.com/muidea/act-flow/master/scripts/install.sh | bash

# 推荐：开启 linger，防止 SSH 退出后用户级服务中止
sudo loginctl enable-linger "$USER"

# 固定版本 + 无人值守初始化监听地址与随机管理员口令（0600 落盘且不回显）
curl -fsSL https://raw.githubusercontent.com/muidea/act-flow/master/scripts/install.sh | bash -s -- \
  --version v0.1.0-rc.7 --ui-bind 0.0.0.0:9420 --generate-admin-token

# 系统级部署（/usr/local/bin、/etc/actflow、/var/lib/actflow、/etc/systemd/system/actflow.service）
curl -fsSL https://raw.githubusercontent.com/muidea/act-flow/master/scripts/install.sh | sudo bash -s -- --system

# 无 systemd 环境（容器/WSL）后台启动回退
curl -fsSL https://raw.githubusercontent.com/muidea/act-flow/master/scripts/install.sh | bash -s -- --no-service --start

# 离线 / 内网安装或升级
./scripts/install.sh --from-file ./actflow-v0.1.0-rc.7-x86_64-unknown-linux-gnu.tar.gz --checksum-file ./SHA256SUMS.txt

# 卸载服务与二进制（保留配置和数据）
./scripts/install.sh --uninstall
```

常用服务管理命令：

```bash
systemctl --user status actflow.service
systemctl --user restart actflow.service
journalctl --user -u actflow.service -f
```

### Windows（`scripts/install.ps1` — 自动部署原生 Windows Service）

```powershell
# 在管理员 PowerShell 运行：安装/升级最新版本并注册启动原生 Windows Service (SCM)
irm https://raw.githubusercontent.com/muidea/act-flow/master/scripts/install.ps1 | iex

# 固定版本、无人值守初始化监听地址与随机管理员口令
& ([scriptblock]::Create((irm https://raw.githubusercontent.com/muidea/act-flow/master/scripts/install.ps1))) `
  -Version v0.1.0-rc.7 -UiBind 0.0.0.0:9420 -GenerateAdminToken -StartupType Automatic

# 非管理员仅安装二进制（不注册系统服务）
.\scripts\install.ps1 -NoService

# 离线 / 内网升级
.\scripts\install.ps1 -FromFile .\actflow-v0.1.0-rc.7-x86_64-pc-windows-msvc.zip -ChecksumFile .\SHA256SUMS.txt

# 卸载服务、二进制与 PATH 条目（保留 C:\ProgramData\ActFlow 配置和数据）
.\scripts\install.ps1 -Uninstall
```

常用服务管理命令：

```powershell
Get-Service -Name ActFlow
Restart-Service -Name ActFlow
Get-Content C:\ProgramData\ActFlow\data\logs\service.log -Tail 50
```

> 私有仓库下载或提升 GitHub API 配额时，请在环境变量中设置 `GITHUB_TOKEN`。`latest` 默认优先稳定版，无稳定版时自动回退最新预发布版；也可传 `--prerelease` / `-Prerelease`、`--no-start` / `-NoStart`、`--force` / `-Force` 或 `--dry-run` / `-DryRun`。Windows 下如存在旧版计划任务部署，升级或卸载时会自动迁移清理。

## 3 分钟快速上手

1. **查看服务状态与 Web 管理台地址**
   ```bash
   actflow status --show-url
   ```
   输出会显示 Web 管理台 URL 与 `daemon.runtime.json` 路径（未在 `actflow.env` 固定 `ACTFLOW_ADMIN_TOKEN` 时，首次解锁口令保存在权限为 `0600` 的 `daemon.runtime.json` 中）。
2. **热配 GitHub PAT / Outbound Webhook**
   打开 Web 管理台，解锁后进入 **Doctor** 页面，粘贴 Fine-Grained PAT（建议授权 `Contents: Read`、`Metadata: Read`、`Pull requests: Read` 与 `Commit statuses: Read and write`），点击保存并测试连通性；如需将失败事件或环境审批回流至 TaskFlow，可在 **凭据与环境变量 → Webhook 集成** 中配置 `taskflow_draft` / `taskflow_todo` 订阅。
3. **纳管仓库并选择接管模式**
   进入 **项目管理**，直接粘贴 `git@github.com:org/repo.git`、`https://github.com/org/repo` 或 `org/repo`，设置监听分支/Tag/PR 与白名单：
   - 平时仅作灾备：保持 `enabled = false`，需要时一键开启；
   - 长期主力 CI：保持 `enabled = true`，自动轮询并回写 Commit Status。

更多网络、防火墙、标签路由热覆盖、维护排空、自动清理、Secrets/审批门禁、多节点（Linux + Windows）分工及故障排查步骤，请见 [docs/DEPLOYMENT_AND_USAGE.md](docs/DEPLOYMENT_AND_USAGE.md)。

## 三种典型使用模式

| 模式 | 适用场景 | 用法 |
| :--- | :--- | :--- |
| **灾备按需接管** | 平时用 GitHub Actions，配额耗尽/锁死/拥堵时顶上 | 平时纳管仓库并设为 `enabled = false`；接管时在 Web 管理台一键开启 |
| **局域网常驻主力 CI** | 私有仓库构建频繁，利用内网算力与大体积本地缓存 | 保持 `enabled = true` 并配置内网可达 `public_base_url`，PR Details 免登直达日志 |
| **本机提交前预演** | 调试 `.github/workflows/*.yml` 不想反复推送 | 在仓库目录执行 `actflow run --local --workflow ci.yml`（免 PAT、零副作用） |

## CLI 常用命令速查

| 命令 | 说明 |
| :--- | :--- |
| `actflow daemon [--config <path>] [--env-file <path>] [--trigger-head-on-init]` | 启动常驻守护进程（轮询、调度、状态回写、Outbox Webhooks、自动清理与 Web 管理台） |
| `actflow service run [--config <path>] [--env-file <path>] [--service-name ActFlow]` | 在 Windows Service Control Manager (SCM) 下运行服务 |
| `actflow run --local [--path <dir>] [--workflow <file>] [--job <id>] [--input k=v] [--backend host\|docker]` | 本机隔离预演工作流（不修改工作区、不调用 GitHub API） |
| `actflow run --repo <owner/repo> [--branch\|--tag\|--pr\|--sha <val>] [--workflow <file>] [--job <id>] [--input k=v] [--matrix k=v] [--report-status]` | 对远端仓库按需拉取裸库并触发定向运行 |
| `actflow trigger --repo <owner/repo> [--branch\|--tag\|--pr\|--sha <val>] [--input k=v] [--idempotency-key <k>] [--workspace-id <ws>] [--wait] [--json]` | 通过 Bearer API 触发远端/本机 Daemon 运行（支持幂等去重与等待终态） |
| `actflow cancel <run_id> [--url <url>] [--token <tok>] [--json]` | 取消指定运行 |
| `actflow drain [--resume] [--wait] [--timeout-secs 600] [--json]` | 开启/恢复维护排空模式，可选等待活跃任务归零 |
| `actflow projects <list\|add\|remove\|toggle\|poll-now> [--json]` | 远程管理纳管 Git 项目并触发即时轮询 |
| `actflow status [--config <path>] [--limit 10] [--show-url] [--json]` | 查看在线健康状态/9 组件详情（离线时只读回退至 `state.db`） |
| `actflow logs <run_id> [--job <id>] [--follow] [--config <path>] [--json]` | 查看或实时跟踪脱敏日志（终态自动收敛退出） |
| `actflow approve\|reject <job_run_id> [--note "..."] [--config <path>]` | 审批通过或拒绝处于 `WaitingApproval` 状态的受保护环境部署任务 |
| `actflow cache prune [--all] [--max-age-days <N>] [--config <path>] [--json]` | 清理本地缓存、过期产物以及未引用的孤儿 `.bin` 缓存文件 |
| `actflow doctor [--config <path>] [--json]` | 检查 Git、Node、Docker、网桥连通性（CLI 与 Daemon 双模式）、PAT 与项目 `secret_refs` |

> 所有带 `--config` 的命令均按 `--config` → `ACTFLOW_CONFIG` → `./takeover.toml` → 用户配置目录 → 系统配置目录顺序自动发现配置。

## 源码构建与发版

```bash
cp config/takeover.example.toml takeover.toml
cargo run -p actflow -- doctor --config takeover.toml
cargo run -p actflow -- run --local --workflow ci.yml
cargo run -p actflow -- daemon --config takeover.toml
```

推送版本标签（例如 `v0.1.0`）或在 GitHub Actions 手动触发 **Release** 工作流（`workflow_dispatch`），`.github/workflows/release.yml` 会自动执行 Rust + Frontend + `modorch` preflight 质量门禁、构建 Linux（`x86_64` / `aarch64` `tar.gz`）与 Windows（`x86_64` `zip`）归档包、生成 `SHA256SUMS.txt` 并发布 GitHub Release。若依赖仓库 `muidea/modorch-rs` 为私有仓库，请在仓库 Secrets 中配置只读的 `MODORCH_READ_TOKEN`。
