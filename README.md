# ActFlow

Zero-intrusion lightweight GitHub Actions failover runner built in pure Rust on `modorch-rs` (`0.0.4`, Edition 2024).

## Architecture

- `crates/actflow-proto`: Pure contracts, `TakeoverConfig`, isomorphic 6-state Run / 8-state Job (`WaitingApproval`) machines, MQTT `/v1` topics, SQLite & Web Admin DTOs, Environments approval contracts, and `HealthSnapshotDto`.
- `crates/actflow-workflow`: Pure deterministic GitHub Actions YAML IR (including Reusable Workflows `workflow_call` with secrets isolation/mapping and Job-level `services:`), ordered glob/negation trigger filters, Matrix expander & `needs` reducer, DAG topological validator, `${{ ... }}` expression evaluator (with `hashFiles`), Workflow Commands, and cross-chunk sliding-window `SecretMasker`.
- `crates/actflow-mods`: 5 `modorch` Initiators (`ci.store`, `ci.git`, `ci.sandbox`, `ci.github`, `ci.runtime_http`) + 4 Modules (`ci.coordinator`, `ci.worker`, `ci.reporter`, `ci.poller`), including HS256 JWT Cache V2/V1 + Artifact V4 stub, multi-container Docker service networking, Environments manual approval gates, and embedded Web Management Console.
- `frontend/`: Zero-build vanilla ES-module Web Management Console (`zero-inline CSP`, fixed-size modals, strictly read-only context drawer, Environments approval console, dual responsive breakpoints).
- `bins/actflow`: Single-binary CLI host (`daemon`, `run --local`, `run --repo`, `status`, `logs`, `approve`, `reject`, `cache prune`, `doctor`).

## One-Click Install & Upgrade

Prebuilt binaries for Linux (`x86_64-unknown-linux-gnu`) and Windows (`x86_64-pc-windows-msvc`) are published via GitHub Releases with `SHA256SUMS.txt` integrity manifests. Re-running the same command upgrades an existing installation while preserving your `takeover.toml`.

### Linux (`scripts/install.sh`)

```bash
# Install or upgrade to the latest release
curl -fsSL https://raw.githubusercontent.com/muidea/act-flow/master/scripts/install.sh | bash

# Pin a specific version and configure/restart a user systemd service
curl -fsSL https://raw.githubusercontent.com/muidea/act-flow/master/scripts/install.sh | bash -s -- --version v0.1.0 --systemd

# System-wide install (/usr/local/bin, /etc/actflow, /etc/systemd/system/actflow.service)
curl -fsSL https://raw.githubusercontent.com/muidea/act-flow/master/scripts/install.sh | sudo bash -s -- --system --systemd

# Offline / air-gapped install or upgrade from a downloaded release tarball
./scripts/install.sh --from-file ./actflow-v0.1.0-x86_64-unknown-linux-gnu.tar.gz --checksum-file ./SHA256SUMS.txt

# Uninstall binary and systemd unit (preserves config and data directories)
./scripts/install.sh --uninstall
```

> Set `GITHUB_TOKEN` in the environment when downloading from a private repository or to avoid unauthenticated GitHub API rate limits. By default `latest` prefers stable releases and automatically falls back to the newest pre-release if no stable release exists yet; pass `--prerelease` to explicitly opt into pre-releases, `--force` to reinstall, or `--dry-run` to preview actions.

### Windows (`scripts/install.ps1`)

```powershell
# Install or upgrade to the latest release (PowerShell 5.1 / 7+)
irm https://raw.githubusercontent.com/muidea/act-flow/master/scripts/install.ps1 | iex

# Install a specific version and stop any running actflow.exe before replacing
.\scripts\install.ps1 -Version v0.1.0 -StopRunning

# Offline / air-gapped install or upgrade from a downloaded release zip
.\scripts\install.ps1 -FromFile .\actflow-v0.1.0-x86_64-pc-windows-msvc.zip -ChecksumFile .\SHA256SUMS.txt

# Uninstall binary and remove User PATH entry (preserves %APPDATA%\ActFlow)
.\scripts\install.ps1 -Uninstall -StopRunning
```

> Set `$env:GITHUB_TOKEN` when downloading from a private repository. By default `latest` prefers stable releases and falls back to the newest pre-release when no stable release exists yet; pass `-Prerelease` to opt into pre-releases, `-Force` to reinstall, `-NoPathUpdate` to skip modifying User `PATH`, or `-DryRun` to preview actions.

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
