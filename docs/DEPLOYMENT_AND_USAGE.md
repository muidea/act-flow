# ActFlow 部署与使用指南

本文档面向部署、维护和使用 ActFlow（`v0.1.0-rc.7`，包含 Batch 1–3 自改进能力：`476eb10` / `78a85e4` / `0860cae`、Windows CI 修复 `2aaad06`、`trigger` 竞态与 `ETXTBSY` 修复 `44bef6a` 及日志过滤与 Web UI 抽屉修复 `7c1668d`）的研发与运维团队，涵盖目录布局、参数化与 ARM64/非 systemd 安装升级回滚、核心配置、PAT 与 Webhook 集成、Web 管理台与远程/JSON CLI 用法、可观测性及常见问题排查。

> **安全红线**：本文档中的所有地址、Token 与 Secret 键名均为占位示例；真实环境切勿将明文 PAT、管理员口令或业务 Secret 写入 `takeover.toml`、Git 仓库或工单日志。

---

## 一、目录与文件布局

### 1.1 四种默认部署布局对照

| 布局 | 二进制 | 配置文件 (`takeover.toml`) | 环境变量 (`actflow.env`) | 数据目录 (`data_dir`) | 服务单元 / 名称 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Linux 用户级**（默认） | `~/.local/bin/actflow`（`/usr/local/bin` 可写时优先后者） | `~/.config/actflow/takeover.toml` | `~/.config/actflow/actflow.env` | `~/.local/share/actflow` | `~/.config/systemd/user/actflow.service` |
| **Linux 系统级**（`--system`） | `/usr/local/bin/actflow` | `/etc/actflow/takeover.toml` | `/etc/actflow/actflow.env` | `/var/lib/actflow` | `/etc/systemd/system/actflow.service` |
| **Windows 服务**（管理员默认） | `C:\Program Files\ActFlow\bin\actflow.exe` | `C:\ProgramData\ActFlow\takeover.toml` | `C:\ProgramData\ActFlow\actflow.env` | `C:\ProgramData\ActFlow\data` | Windows Service `ActFlow`（SCM） |
| **Windows 仅二进制**（`-NoService`） | `%LOCALAPPDATA%\ActFlow\bin\actflow.exe` | `%APPDATA%\ActFlow\takeover.toml` | `%APPDATA%\ActFlow\actflow.env` | `%LOCALAPPDATA%\ActFlow\data` | 无系统服务 |

### 1.2 数据目录关键文件

- `<data_dir>/state.db`：SQLite 状态库（纳管项目、运行记录、步骤、审批单、Cache/Artifact 元数据、Webhook Outbox 投递队列）。
- `<data_dir>/github.pat.json`：通过 Web 管理台 Doctor 页面热配的 GitHub PAT（`0600` 权限，优先于 `ACTFLOW_GITHUB_TOKEN`）。
- `<data_dir>/webhooks.store.json`：通过 Web 管理台「凭据与环境变量 → Webhook 集成」热配的出站 Webhook 与 Token/HMAC（`0600` 权限，优先于 `takeover.toml`，绝不回显明文）。
- `<data_dir>/runner.override.json`：通过 Web 管理台 / `PUT /api/v1/admin/runner-config` 热覆盖的 `runs-on` 标签路由映射（`0600` 权限；删除或点击恢复默认即可回滚 `takeover.toml`）。
- `<data_dir>/tool_cache/`：Host 后端默认隔离的构建缓存目录（`cargo_home`、`npm_cache`、`pip_cache`、`go_cache`）。
- `<data_dir>/daemon.runtime.json`：守护进程运行时信息（实际绑定端口、`pid`、`admin_token`，`0600` 权限；停机自动清理）。
- `<data_dir>/repos/`：按需拉取的 Git 裸仓库池。
- `<data_dir>/cache/blobs/`：流式落盘的 Cache 文件（`*.bin` 与上传中分片 `*.part`）。
- `<data_dir>/artifacts/`：持久化的构建产物 zip 文件。
- `<data_dir>/logs/`：按 `<run_id>/<job_run_id>.log` 与 `.summary.md` 存放的脱敏日志（Windows 服务日志位于 `<data_dir>\logs\service.log`）。

### 1.3 配置文件自动发现顺序

CLI 命令省略 `--config` 时，按以下顺序自动查找 `takeover.toml`：

1. `--config <path>`
2. 环境变量 `ACTFLOW_CONFIG`
3. 当前工作目录 `./takeover.toml`
4. 用户配置目录（Linux `~/.config/actflow/takeover.toml` / Windows `%APPDATA%\ActFlow\takeover.toml`）
5. 系统配置目录（Linux `/etc/actflow/takeover.toml` / Windows `%ProgramData%\ActFlow\takeover.toml`）

---

## 二、安装、升级、离线部署与回滚

### 2.1 Linux 在线安装与升级

```bash
# 安装/升级至最新版（自动部署或重启 actflow.service，并写入 UMask=0022）
curl -fsSL https://raw.githubusercontent.com/muidea/act-flow/master/scripts/install.sh | bash

# 推荐：启用 linger，确保 SSH 会话退出后用户级服务持续运行
sudo loginctl enable-linger "$USER"

# 指定版本（推荐生产/团队环境显式锁定）
curl -fsSL https://raw.githubusercontent.com/muidea/act-flow/master/scripts/install.sh | bash -s -- --version v0.1.0-rc.7

# 系统级部署（适合多用户共享构建机）
curl -fsSL https://raw.githubusercontent.com/muidea/act-flow/master/scripts/install.sh | sudo bash -s -- --system --version v0.1.0-rc.7
```

常用可选参数：
- **通用**：`--prerelease`、`--no-service`、`--no-start`、`--install-dir <dir>`、`--config-dir <dir>`、`--data-dir <dir>`、`--force`、`--dry-run`、`--uninstall`。
- **无人值守初始化**：`--ui-bind <addr>`、`--stub-bind <addr>`、`--public-url <url>`、`--admin-token <token>`（不回显）、`--generate-admin-token`（未设置时生成 32 字节随机 hex 写入 `0600 actflow.env`），部署后自动探测 `/healthz` 就绪（超时打印最近 30 行日志）。
- **ARM64 与非 systemd 回退**：Linux 自动识别 `x86_64`（`x86_64-unknown-linux-gnu`）与 `aarch64`/`arm64`（`aarch64-unknown-linux-gnu`）；在容器/WSL 等无 `systemctl` 环境或搭配 `--no-service` 时，增加 `--start` 可通过 `nohup` 后台启动并写入 `<data_dir>/actflow.pid` 与 `<data_dir>/actflow.log`。

### 2.2 Windows 在线安装与升级（管理员 PowerShell）

```powershell
# 安装/升级最新版并自动注册启动原生 Windows Service
irm https://raw.githubusercontent.com/muidea/act-flow/master/scripts/install.ps1 | iex

# 锁定版本并设置启动方式（Automatic / Manual）
& ([scriptblock]::Create((irm https://raw.githubusercontent.com/muidea/act-flow/master/scripts/install.ps1))) -Version v0.1.0-rc.7 -StartupType Automatic
```

常用可选参数：`-Prerelease`、`-NoService`、`-NoStart`、`-ServiceName <name>`、`-NoPathUpdate`、`-StopRunning`、`-Force`、`-DryRun`、`-Uninstall`，以及无人值守初始化参数 `-UiBind <addr>`、`-StubBind <addr>`、`-PublicUrl <url>`、`-AdminToken <token>`、`-GenerateAdminToken`（写入 `actflow.env` 后自动探测 `/healthz`）。

### 2.3 离线 / 内网安装与校验

从 [GitHub Releases](https://github.com/muidea/act-flow/releases) 下载对应平台压缩包及 `SHA256SUMS.txt` 后执行：

```bash
# Linux (x86_64 或 aarch64)
./scripts/install.sh \
  --from-file ./actflow-v0.1.0-rc.7-x86_64-unknown-linux-gnu.tar.gz \
  --checksum-file ./SHA256SUMS.txt
```

```powershell
# Windows（管理员 PowerShell）
.\scripts\install.ps1 `
  -FromFile .\actflow-v0.1.0-rc.7-x86_64-pc-windows-msvc.zip `
  -ChecksumFile .\SHA256SUMS.txt
```

### 2.4 备份与回滚

- **升级不会覆盖已有 `takeover.toml`、`actflow.env`、`state.db` 与 `github.pat.json`**。
- 回滚只需重新运行安装脚本并锁定旧版本标签（例如 `--version v0.1.0-rc.6` / `-Version v0.1.0-rc.6`），脚本会自动校验校验和、替换二进制并重启服务。
- 建议定期通过 Web 管理台「导出 TOML」（`GET /api/v1/admin/projects/export-toml`）备份当前纳管项目配置。

---

## 三、核心配置指南（`takeover.toml` + `actflow.env`）

完整示例见仓库内 `config/takeover.example.toml`（与发布包 `config/takeover.example.toml` 一致）。

### 3.1 网络、管理台与存储（`[global]`）

```toml
[global]
data_dir = "$HOME/.local/share/actflow"
max_concurrent_jobs = 4
poll_interval_secs = 20
# 仅使用 Host 后端可用 "127.0.0.1:0"；存在 Docker 后端且需使用 Cache/Artifact 时建议固定端口
stub_bind = "0.0.0.0:9421"
# 仅本机访问可用 "127.0.0.1:9420"；局域网协作设为 "0.0.0.0:9420"
ui_bind = "0.0.0.0:9420"
# 写入 GitHub Commit Status 的 Details 外链根地址
public_base_url = "http://<内网IP>:9420"
# 跨域反向代理/隧道访问时允许的额外 Browser Origin 白名单
allowed_origins = []
# 管理员解锁令牌环境变量名（不设时自动生成并写入 0600 的 daemon.runtime.json）
admin_token_env = "ACTFLOW_ADMIN_TOKEN"
ui_readonly = false
ui_public_readonly = true
cache_max_bytes = 21474836480    # 20 GiB；同时作为流式单次上传上限
action_ref_ttl_secs = 3600
log_retention_days = 14          # 终态运行日志保留天数（0 表示关闭按天清理）
artifact_retention_days = 30     # 构建产物保留天数（0 表示仅按 expires_at 清理）
max_run_history = 500            # 终态运行历史最大保留条数（0 表示不限制）
maintenance_interval_secs = 3600 # 后台自动清理周期（0 表示关闭）
recovery_policy = "mark_failed"  # "mark_failed" | "requeue"
```

### 3.2 `runs-on` 标签路由与宿主机工具链（`[runner.*]`）

```toml
[runner.labels]
# Host 后端：零容器启动开销、直接复用宿主缓存与工具链
"ubuntu-latest"  = { backend = "host", profile = "default" }
# Docker 后端：环境强隔离；若工作流需 rustup 等额外工具，可改用预装镜像或路由至 host
"ubuntu-24.04"   = { backend = "docker", image = "catthehacker/ubuntu:act-24.04" }
# 跨平台跳过：Linux 节点上将 windows/macos 标记为 skipped_as_success，避免阻塞 downstream needs
"windows-latest" = { backend = "skip", skipped_as_success = true }
"macos-latest"   = { backend = "skip", skipped_as_success = true }

[runner.host_profiles.default]
shell = "bash"
# 使用 nvm Node 或自定义工具链时，把对应 bin 目录加入 extra_path
extra_path = ["$HOME/.cargo/bin", "/usr/local/go/bin", "$HOME/.nvm/versions/node/v22.0.0/bin"]
inherit_host_env = false
allow_env_keys = ["HOME", "USER", "LANG", "LC_ALL", "RUSTUP_HOME", "CARGO_HOME", "GOPATH"]
# 默认隔离 CARGO_HOME/NPM_CONFIG_CACHE/PIP_CACHE_DIR/GOCACHE 到 <data_dir>/tool_cache/
isolate_tool_homes = true
```

### 3.3 环境变量文件（`actflow.env`，权限 `0600`）

```dotenv
# 可选：若未在 Web UI Doctor 页热配 PAT，则回退读取此环境变量
# ACTFLOW_GITHUB_TOKEN=<your-github-pat>

# 可选：固定 Web 管理台解锁口令（留空则自动生成至 daemon.runtime.json）
ACTFLOW_ADMIN_TOKEN=replace_with_strong_random_token

# 业务项目 Secret 真实值（takeover.toml 或 Web UI 中仅填 env:LOCAL_XXX 引用）
# LOCAL_DOCKER_USERNAME=your_username
# LOCAL_DOCKER_PASSWORD=your_access_token

# 可选：网络代理（若系统存在 ALL_PROXY=socks5h:// 引发告警，可显式覆盖为 HTTP 代理或置空）
# HTTPS_PROXY=http://127.0.0.1:10809
# ALL_PROXY=http://127.0.0.1:10809
# NO_PROXY=127.0.0.1,localhost,192.168.0.0/16
```

修改 `actflow.env` 或 `takeover.toml` 后需重启服务生效（`systemctl --user restart actflow.service` 或 `Restart-Service -Name ActFlow`）。

### 3.4 项目纳管、Secrets 与受保护审批门禁

- **零明文红线**：`[[projects]]` 与 Web UI 中只能配置 `VAR = "value"` 与 `SECRET = "env:LOCAL_SECRET_NAME"`。
- **Fork PR 安全**：默认 `fork_pr_policy = "skip"`，外部 Fork PR 不会自动触发，也不会注入任何 Secret。
- **受保护部署环境**：将高危推镜像/发布凭据放在 `[projects.environments.production]` 下并开启 `require_approval = true`，任务执行到该 Job 时自动进入 `WaitingApproval`，等待管理员在 Web 审批页或 CLI 放行。
- **日志与摘要双重脱敏**：stdout/stderr 日志与 `$GITHUB_STEP_SUMMARY`（`*.summary.md`）均经 `SecretMasker` 按步及收尾原子脱敏（含静态 Secret 与动态 `::add-mask::`）。

---

## 四、GitHub PAT 权限矩阵与 Web 管理台用法

### 4.1 Fine-Grained PAT 最小权限建议

| 能力 | 所需 Repository 权限 | 适用范围 |
| :--- | :--- | :--- |
| 拉取源码与工作流、轮询 branches/tags | `Contents: Read-only`、`Metadata: Read-only` | 所有纳管仓库 |
| 轮询 Pull Requests | `Pull requests: Read-only` | 开启 `poll_prs = true` 的仓库 |
| 回写 GitHub Commit Status 绿勾/红叉 | `Commit statuses: Read and write` | 开启自动轮询状态回写的仓库 |
| 跨仓 checkout 私有依赖或 Reusable Workflow | `Contents: Read-only` | 被引用的私有依赖仓库（如 `modorch-rs`） |

> **PAT 优先级**：Web 管理台 Doctor 页面保存的 `<data_dir>/github.pat.json`（热生效、免重启） **>** `actflow.env` 中的 `ACTFLOW_GITHUB_TOKEN`。清除 Web UI PAT 后自动回退至环境变量。

### 4.2 Web 管理台常用流程

1. **访问与解锁**：执行 `actflow status --show-url` 打开管理台。`ui_public_readonly = true` 时，团队成员可免登访问运行列表与 `/runs/{run_id}` 日志页；点击解锁输入 `ACTFLOW_ADMIN_TOKEN`（或 `daemon.runtime.json` 中生成的口令）进入管理态。
2. **Doctor、PAT 热配、标签路由热覆盖、排空与版本检查**：在 **Doctor** 页检查 Git / Node / Docker / 网桥连通性（CLI 与 Daemon 双模式均可校验 `docker0 -> host.docker.internal`）；直接粘贴/替换/清空 GitHub PAT 并测试连通性；在 **Runner 标签路由表** 编辑热生效覆盖（`runner.override.json`）或一键恢复 `takeover.toml` 默认；维护升级前可点击**进入维护排空**（拒绝新触发并返回 `503 DRAINING`，暂停轮询）；点击**检查版本更新**按需查询 GitHub Releases。
   - **Webhook 集成与 Outbox**：在 **凭据与环境变量 → Webhook 集成** 维护 `taskflow_draft` / `taskflow_todo` / `generic` 订阅，查看 Outbox 投递历史、测试连通性或重放 `DeadLetter` 记录。
   - **监控与探测端点**：免鉴权 `GET /healthz`（含 `ok`/`ready`/`total`/`draining`/`active_runs`/`active_jobs`）及受 `ui_public_readonly` 控制的 Prometheus `GET /metrics`。
3. **添加与维护项目**：在 **项目管理** 直接粘贴 `git@github.com:org/repo.git`、`https://github.com/org/repo.git` 或 `owner/repo`，界面实时预览归一化结果并自动去重；可一键开关 `enabled`、维护 `branches`/`tags`/`workflows`、`vars`/`secret_refs`/`environments`，或点击**导出 TOML** 快照备份。
4. **手动触发与日志跟踪**：支持选择分支 / Tag / PR / SHA，指定单个 workflow、job 或 matrix 维度，并可关闭 `report_status` 做无损演练；日志通过 SSE（支持 `Last-Event-ID` 断点续传）实时推送并在终态自动收敛。
5. **审批与存储清理**：在 **审批** 页放行或拒绝 `WaitingApproval` 任务；在 **存储** 页查看缓存/产物/孤儿裸库占用并一键清理（自动回收未被 DB 引用的孤儿 `*.bin` 缓存文件；弹窗中也可勾选「同时清理过期终态运行日志与孤儿 work 目录」，通过 `prune_logs: true` 手动执行保留清理）。

---

## 五、多节点部署（Linux + Windows 分工）

无需部署中心调度器。在 Linux 与 Windows 节点上各自运行一个独立 ActFlow 实例，使用不同的 `status_context_prefix` 与互补的 `skip` 路由即可：

- **Linux 节点**：`status_context_prefix = "actflow-linux"`，`ubuntu-*` → `host`/`docker`，`windows-latest` / `macos-latest` → `skip`（`skipped_as_success = true`）。
- **Windows 节点**：`status_context_prefix = "actflow-win"`，`windows-latest` → `host`（`shell = "pwsh"`），`ubuntu-*` / `macos-latest` → `skip`（`skipped_as_success = true`）。

两个节点各自独立 ETag 轮询 GitHub，PR 页面会并行呈现双平台状态检查。

---

## 六、CLI 完整命令参考

```bash
# 查看服务在线状态、9 组件健康与 Web 管理台 URL（支持 --json）
actflow status --show-url
actflow status --json

# 全面环境与凭据引用体检（含 CLI 模式 Docker 网桥检查，支持 --json）
actflow doctor --json

# 本机提交前预演（零仓库改动、零 GitHub API 调用，支持 --input KEY=VALUE）
actflow run --local --workflow ci.yml
actflow run --local --path /path/to/repo --workflow ci.yml --job build --backend docker --input target=linux

# 远端仓库定向触发（本地执行器模式）
actflow run --repo org/repo --branch main --workflow ci.yml --job test --input env=staging
actflow run --repo org/repo --tag v1.0.0 --workflow release.yml
actflow run --repo org/repo --pr 42 --workflow ci.yml --report-status
actflow run --repo org/repo --sha <40位commit> --workflow ci.yml --matrix os=linux

# 远程 Daemon API 控制子命令（通过 --url / ACTFLOW_URL 与 --token / ACTFLOW_ADMIN_TOKEN 或 daemon.runtime.json）
actflow trigger --repo org/repo --branch main --input tag=v0.1.0-rc.7 --idempotency-key idem-1 --workspace-id WS-1 --wait --json
actflow cancel <run_id> --json
actflow drain --wait --json
actflow drain --resume --json
actflow projects list --json
actflow projects add org/repo --branch main --branch master
actflow projects toggle org/repo --enabled true
actflow projects poll-now org/repo
actflow projects remove org/repo

# 查看 / 实时跟踪脱敏日志（终态自动退出；支持 --json）
actflow logs <run_id> --follow
actflow logs <run_id> --job build --json

# 受保护环境审批
actflow approve <job_run_id> --note "verified on staging"
actflow reject <job_run_id> --note "hold release"

# 清理过期缓存、产物与未引用孤儿 *.bin 文件（支持 --json）
actflow cache prune --max-age-days 14 --json
actflow cache prune --all
```

---

## 七、常见问题与故障排查

| 现象 | 常见根因 | 处理方式 |
| :--- | :--- | :--- |
| Docker Job 访问 Cache/Artifact 报连接 `host.docker.internal:<port>` 超时 | 宿主机防火墙拦截了 `docker0` / `br-+` 入站流量 | 将 `takeover.toml` 中 `stub_bind` 固定为确定端口（如 `"0.0.0.0:9421"`），重启后执行 `sudo ufw allow in on docker0 to any port 9421 proto tcp && sudo ufw allow in on 'br-+' to any port 9421 proto tcp` |
| 回写 GitHub Commit Status 返回 `HTTP 403` | Fine-Grained PAT 未授予状态写入权限 | 为该 PAT 增加目标仓库的 `Commit statuses: Read and write` 权限，在 Web 管理台 Doctor 页热更新 |
| Host 后端步骤报错找不到 `node` / `go` / `cargo` | 非交互式服务 `PATH` 未包含用户目录工具链（如 nvm） | 在 `runner.host_profiles.default.extra_path` 补齐对应 `bin` 目录后重启服务 |
| Docker 镜像中报 `rustup: command not found` | 默认 `catthehacker/ubuntu:act-24.04` 未预装 `rustup` | 零侵入方案：将该标签映射为预装 `rustup` 的自定义镜像，或在 `takeover.toml` 路由到已装有 `rustup` 的宿主机 `host` 后端 |
| 日志出现 `socks-proxy` / `ALL_PROXY` 告警 | 继承了 `ALL_PROXY=socks5h://...` 环境变量 | 不影响经 `HTTPS_PROXY` 的正常通信；如需消除告警，在 `actflow.env` 显式覆盖 `ALL_PROXY` 为 HTTP 代理或置空后重启 |
| `node12` Action 出现弃用告警 | 仓库引用了早期 `using: node12` Action | 属正常兼容提示：ActFlow 会自动在可用 Node 运行时执行该 Action；建议后续按需升级业务仓库 Action 版本 |
| SSH 断开后 Linux 用户级服务停止 | 未开启 systemd `linger` | 执行 `sudo loginctl enable-linger "$USER"` |
| `actflow status` 显示 `Daemon OFFLINE` | 服务未启动或异常退出 | 检查 `systemctl --user status actflow.service` + `journalctl --user -u actflow.service -n 100`（Windows 查看 `Get-Service ActFlow` 与 `service.log`） |
