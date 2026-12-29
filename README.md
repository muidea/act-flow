# ActFlow

Zero-intrusion lightweight GitHub Actions failover runner built in pure Rust on `modorch-rs` (`0.0.4`, Edition 2024).

## Architecture

- `crates/actflow-proto`: Pure contracts, `TakeoverConfig`, isomorphic 6-state Run / 8-state Job (`WaitingApproval`) machines, MQTT `/v1` topics, SQLite & Web Admin DTOs, Environments approval contracts, and `HealthSnapshotDto`.
- `crates/actflow-workflow`: Pure deterministic GitHub Actions YAML IR (including Reusable Workflows `workflow_call` with secrets isolation/mapping and Job-level `services:`), ordered glob/negation trigger filters, Matrix expander & `needs` reducer, DAG topological validator, `${{ ... }}` expression evaluator (with `hashFiles`), Workflow Commands, and cross-chunk sliding-window `SecretMasker`.
- `crates/actflow-mods`: 5 `modorch` Initiators (`ci.store`, `ci.git`, `ci.sandbox`, `ci.github`, `ci.runtime_http`) + 4 Modules (`ci.coordinator`, `ci.worker`, `ci.reporter`, `ci.poller`), including HS256 JWT Cache V2/V1 + Artifact V4 stub, multi-container Docker service networking, Environments manual approval gates, and embedded Web Management Console.
- `frontend/`: Zero-build vanilla ES-module Web Management Console (`zero-inline CSP`, fixed-size modals, strictly read-only context drawer, Environments approval console, dual responsive breakpoints).
- `bins/actflow`: Single-binary CLI host (`daemon`, `run --local`, `run --repo`, `status`, `logs`, `approve`, `reject`, `cache prune`, `doctor`) with automatic `takeover.toml` discovery (`--config` -> `ACTFLOW_CONFIG` -> `./takeover.toml` -> user config dir -> system config dir).

## One-Click Install, Auto-Service Deployment & Upgrade

Prebuilt binaries for Linux (`x86_64-unknown-linux-gnu`) and Windows (`x86_64-pc-windows-msvc`) are published via GitHub Releases with `SHA256SUMS.txt` integrity manifests.

By default, both installers **automatically install the binary, seed clean initial `takeover.toml` + `actflow.env` configuration (preserving any existing files on upgrade), register a background service, and start it immediately**. Re-running the same command upgrades the binary and smoothly restarts the running service.

### Linux (`scripts/install.sh` — auto `systemd` service)

```bash
# Install or upgrade to the latest release and auto-enable/start user systemd service
curl -fsSL https://raw.githubusercontent.com/muidea/act-flow/master/scripts/install.sh | bash

# System-wide install & boot service (/usr/local/bin, /etc/actflow, /var/lib/actflow, /etc/systemd/system/actflow.service)
curl -fsSL https://raw.githubusercontent.com/muidea/act-flow/master/scripts/install.sh | sudo bash -s -- --system

# Pin a specific version
curl -fsSL https://raw.githubusercontent.com/muidea/act-flow/master/scripts/install.sh | bash -s -- --version v0.1.0-rc.1

# Binary-only install (skip systemd service setup)
curl -fsSL https://raw.githubusercontent.com/muidea/act-flow/master/scripts/install.sh | bash -s -- --no-service

# Offline / air-gapped install or upgrade from a downloaded release tarball
./scripts/install.sh --from-file ./actflow-v0.1.0-rc.1-x86_64-unknown-linux-gnu.tar.gz --checksum-file ./SHA256SUMS.txt

# Uninstall service and binary (preserves config and data directories)
./scripts/install.sh --uninstall
```

Service management after installation:

```bash
# Configure ACTFLOW_GITHUB_TOKEN in ~/.config/actflow/actflow.env (or /etc/actflow/actflow.env with --system), then restart:
systemctl --user restart actflow.service
systemctl --user status actflow.service
journalctl --user -u actflow.service -f

# CLI auto-discovers ~/.config/actflow/takeover.toml or /etc/actflow/takeover.toml:
actflow status
actflow status --show-url
```

> Set `GITHUB_TOKEN` in the environment when downloading from a private repository or to avoid unauthenticated GitHub API rate limits. By default `latest` prefers stable releases and automatically falls back to the newest pre-release if no stable release exists yet; pass `--prerelease` to explicitly opt into pre-releases, `--force` to reinstall, or `--dry-run` to preview actions.

### Windows (`scripts/install.ps1` — auto Scheduled Task background service)

```powershell
# Install or upgrade to the latest release and auto-register/start background service (current user AtLogOn, no UAC needed)
irm https://raw.githubusercontent.com/muidea/act-flow/master/scripts/install.ps1 | iex

# System-wide install & boot service as NT AUTHORITY\SYSTEM (run in elevated Administrator PowerShell)
.\scripts\install.ps1 -System

# Pin a specific version
.\scripts\install.ps1 -Version v0.1.0-rc.1

# Binary-only install (skip background service registration)
.\scripts\install.ps1 -NoService

# Offline / air-gapped install or upgrade from a downloaded release zip
.\scripts\install.ps1 -FromFile .\actflow-v0.1.0-rc.1-x86_64-pc-windows-msvc.zip -ChecksumFile .\SHA256SUMS.txt

# Uninstall background service, binary, and PATH entry (preserves %APPDATA%\ActFlow and data directory)
.\scripts\install.ps1 -Uninstall
```

Service management after installation:

```powershell
# Configure ACTFLOW_GITHUB_TOKEN in %APPDATA%\ActFlow\actflow.env (or %ProgramData%\ActFlow\actflow.env with -System), then restart:
Stop-ScheduledTask -TaskName ActFlow
Start-ScheduledTask -TaskName ActFlow
Get-ScheduledTask -TaskName ActFlow

# CLI auto-discovers %APPDATA%\ActFlow\takeover.toml or %ProgramData%\ActFlow\takeover.toml:
actflow status
actflow status --show-url
```

> Set `$env:GITHUB_TOKEN` when downloading from a private repository. By default `latest` prefers stable releases and falls back to the newest pre-release when no stable release exists yet; pass `-Prerelease` to opt into pre-releases, `-Force` to reinstall, `-NoPathUpdate` to skip modifying `PATH`, or `-DryRun` to preview actions.

## Build & Run from Source

```bash
cp config/takeover.example.toml takeover.toml
cargo run -p actflow -- doctor --config takeover.toml
cargo run -p actflow -- run --local --workflow ci.yml
cargo run -p actflow -- daemon --config takeover.toml
```

## Release Publishing (GitHub Actions)

`.github/workflows/release.yml` runs the full Rust + Frontend + `modorch` preflight quality gates, builds Linux (`tar.gz`) and Windows (`zip`) release archives (including `config/takeover.example.toml` and deployment scripts), generates `SHA256SUMS.txt`, and publishes a GitHub Release automatically on version tags:

```bash
git tag v0.1.0
git push origin v0.1.0
```

You can also trigger a manual release from the GitHub Actions **Release** workflow (`workflow_dispatch`). If `muidea/modorch-rs` is a private repository, configure a `MODORCH_READ_TOKEN` repository secret with read access to `modorch-rs`.
