#!/usr/bin/env bash
# ActFlow Linux One-Click Installer, Upgrader & Automatic Systemd Service Deployment
#
# Quick install / upgrade (downloads latest release & auto-deploys actflow.service):
#   curl -fsSL https://raw.githubusercontent.com/muidea/act-flow/master/scripts/install.sh | bash
#
# Pin version & deploy system-wide service:
#   curl -fsSL https://raw.githubusercontent.com/muidea/act-flow/master/scripts/install.sh | sudo bash -s -- --version v0.1.0-rc.1 --system
#
# Binary-only install without registering systemd service:
#   curl -fsSL https://raw.githubusercontent.com/muidea/act-flow/master/scripts/install.sh | bash -s -- --no-service
#
# Offline / air-gapped install from downloaded archive:
#   ./scripts/install.sh --from-file ./actflow-v0.1.0-rc.1-x86_64-unknown-linux-gnu.tar.gz --checksum-file ./SHA256SUMS.txt

set -euo pipefail

REPO="${ACTFLOW_REPO:-muidea/act-flow}"
VERSION="latest"
INSTALL_DIR=""
CONFIG_DIR=""
DATA_DIR=""
FROM_FILE=""
CHECKSUM_FILE=""
ENABLE_SERVICE=1
SYSTEM_WIDE=0
FORCE=0
INCLUDE_PRERELEASE=0
UNINSTALL=0
DRY_RUN=0
UI_BIND="127.0.0.1:9420"
STUB_BIND="127.0.0.1:0"
PUBLIC_URL=""
ADMIN_TOKEN_ARG=""
GENERATE_ADMIN_TOKEN=0
NO_START=0
FORCE_BG_START=0

usage() {
  cat <<'EOF'
ActFlow Linux One-Click Deployment, Service Setup & Upgrade Script

Usage:
  install.sh [OPTIONS]

Options:
  --version <vX.Y.Z|latest>  Release tag to install (default: latest; falls back to pre-release if no stable release exists)
  --prerelease               Include pre-releases when resolving latest version
  --repo <owner/repo>        GitHub repository (default: muidea/act-flow)
  --install-dir <dir>        Binary install directory (default: /usr/local/bin if writable, else ~/.local/bin)
  --config-dir <dir>         Configuration directory (default: ~/.config/actflow or /etc/actflow with --system)
  --data-dir <dir>           Runtime data directory (default: ~/.local/share/actflow or /var/lib/actflow with --system)
  --from-file <tar.gz>       Install/upgrade offline from a local release tar.gz archive
  --checksum-file <file>     Optional SHA256SUMS.txt for offline --from-file verification
  --systemd                  Enable automatic systemd service setup (default behavior; kept for compatibility)
  --no-service               Install/upgrade binary and config only; skip systemd service setup
  --start                    With --no-service (or when systemctl is unavailable), start daemon in background with nohup + PID file
  --no-start                 Write unit/config files without starting or restarting actflow.service
  --system                   Install system-wide (/usr/local/bin, /etc/actflow, /var/lib/actflow, /etc/systemd/system)
  --ui-bind <addr>           Initial Web UI bind address in generated takeover.toml (default: 127.0.0.1:9420)
  --stub-bind <addr>         Initial Runner stub bind address in generated takeover.toml (default: 127.0.0.1:0)
  --public-url <url>         Initial public_base_url in generated takeover.toml (defaults to http://<ui-bind>)
  --admin-token <token>      Persist a fixed ACTFLOW_ADMIN_TOKEN into 0600 actflow.env (not echoed)
  --generate-admin-token     Generate and persist a random 32-byte hex ACTFLOW_ADMIN_TOKEN in actflow.env if unset
  --force                    Reinstall binary even when target version is already installed
  --uninstall                Stop/remove systemd service and actflow binary (preserves config & data)
  --dry-run                  Print planned steps without modifying the system
  -h, --help                 Show this help message

Environment:
  GITHUB_TOKEN               Optional GitHub PAT for private release downloads or higher API rate limits
EOF
}

log() { printf '[actflow-install] %s\n' "$*"; }
warn() { printf '[actflow-install] WARN: %s\n' "$*" >&2; }
die() { printf '[actflow-install] ERROR: %s\n' "$*" >&2; exit 1; }

while [[ $# -gt 0 ]]; do
  case "$1" in
    --version) VERSION="${2:?missing value for --version}"; shift 2 ;;
    --prerelease) INCLUDE_PRERELEASE=1; shift ;;
    --repo) REPO="${2:?missing value for --repo}"; shift 2 ;;
    --install-dir) INSTALL_DIR="${2:?missing value for --install-dir}"; shift 2 ;;
    --config-dir) CONFIG_DIR="${2:?missing value for --config-dir}"; shift 2 ;;
    --data-dir) DATA_DIR="${2:?missing value for --data-dir}"; shift 2 ;;
    --from-file) FROM_FILE="${2:?missing value for --from-file}"; shift 2 ;;
    --checksum-file) CHECKSUM_FILE="${2:?missing value for --checksum-file}"; shift 2 ;;
    --systemd) ENABLE_SERVICE=1; shift ;;
    --no-service) ENABLE_SERVICE=0; shift ;;
    --start) FORCE_BG_START=1; shift ;;
    --no-start) NO_START=1; shift ;;
    --system) SYSTEM_WIDE=1; shift ;;
    --ui-bind) UI_BIND="${2:?missing value for --ui-bind}"; shift 2 ;;
    --stub-bind) STUB_BIND="${2:?missing value for --stub-bind}"; shift 2 ;;
    --public-url) PUBLIC_URL="${2:?missing value for --public-url}"; shift 2 ;;
    --admin-token) ADMIN_TOKEN_ARG="${2:?missing value for --admin-token}"; shift 2 ;;
    --generate-admin-token) GENERATE_ADMIN_TOKEN=1; shift ;;
    --force) FORCE=1; shift ;;
    --uninstall) UNINSTALL=1; shift ;;
    --dry-run) DRY_RUN=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) die "Unknown option: $1 (use --help for usage)" ;;
  esac
done

# Resolve default paths
if [[ -z "${INSTALL_DIR}" ]]; then
  if [[ "${SYSTEM_WIDE}" -eq 1 || "$(id -u)" -eq 0 ]]; then
    INSTALL_DIR="/usr/local/bin"
  elif [[ -w "/usr/local/bin" ]]; then
    INSTALL_DIR="/usr/local/bin"
  else
    INSTALL_DIR="${HOME}/.local/bin"
  fi
fi

if [[ -z "${CONFIG_DIR}" ]]; then
  if [[ "${SYSTEM_WIDE}" -eq 1 || "$(id -u)" -eq 0 ]]; then
    CONFIG_DIR="/etc/actflow"
  else
    CONFIG_DIR="${HOME}/.config/actflow"
  fi
fi

if [[ -z "${DATA_DIR}" ]]; then
  if [[ "${SYSTEM_WIDE}" -eq 1 || "$(id -u)" -eq 0 ]]; then
    DATA_DIR="/var/lib/actflow"
  else
    DATA_DIR="${HOME}/.local/share/actflow"
  fi
fi

BIN_PATH="${INSTALL_DIR}/actflow"
CONFIG_FILE="${CONFIG_DIR}/takeover.toml"
ENV_FILE="${CONFIG_DIR}/actflow.env"

if [[ "${SYSTEM_WIDE}" -eq 1 || "$(id -u)" -eq 0 ]]; then
  UNIT_PATH="/etc/systemd/system/actflow.service"
  SYSTEMCTL_ARGS=()
  SYSTEMCTL_CMD="systemctl"
  JOURNALCTL_CMD="journalctl -u actflow.service -n 50 --no-pager"
else
  UNIT_PATH="${HOME}/.config/systemd/user/actflow.service"
  SYSTEMCTL_ARGS=(--user)
  SYSTEMCTL_CMD="systemctl --user"
  JOURNALCTL_CMD="journalctl --user -u actflow.service -n 50 --no-pager"
fi

if [[ "${UNINSTALL}" -eq 1 ]]; then
  log "Uninstalling ActFlow..."
  if [[ "${DRY_RUN}" -eq 1 ]]; then
    log "[dry-run] would stop/disable service if present, remove ${UNIT_PATH} and ${BIN_PATH}"
    log "[dry-run] config (${CONFIG_DIR}) and data (${DATA_DIR}) would be preserved"
    exit 0
  fi
  if command -v systemctl >/dev/null 2>&1 && [[ -f "${UNIT_PATH}" ]]; then
    systemctl "${SYSTEMCTL_ARGS[@]}" stop actflow.service 2>/dev/null || true
    systemctl "${SYSTEMCTL_ARGS[@]}" disable actflow.service 2>/dev/null || true
    rm -f "${UNIT_PATH}"
    systemctl "${SYSTEMCTL_ARGS[@]}" daemon-reload 2>/dev/null || true
    log "Stopped and removed systemd unit: ${UNIT_PATH}"
  elif [[ -f "${UNIT_PATH}" ]]; then
    rm -f "${UNIT_PATH}"
    log "Removed systemd unit: ${UNIT_PATH}"
  fi
  if [[ -f "${BIN_PATH}" ]]; then
    rm -f "${BIN_PATH}"
    log "Removed binary: ${BIN_PATH}"
  else
    warn "Binary not found at ${BIN_PATH}"
  fi
  log "Uninstall complete. Preserved config (${CONFIG_DIR}) and data (${DATA_DIR})."
  exit 0
fi

# Detect Linux architecture
OS_NAME="$(uname -s)"
ARCH_NAME="$(uname -m)"
if [[ "${OS_NAME}" != "Linux" ]]; then
  die "This script targets Linux (detected: ${OS_NAME}). For Windows, use scripts/install.ps1."
fi
case "${ARCH_NAME}" in
  x86_64|amd64) TARGET="x86_64-unknown-linux-gnu" ;;
  aarch64|arm64) TARGET="aarch64-unknown-linux-gnu" ;;
  *) die "Unsupported Linux architecture '${ARCH_NAME}'. Official Linux release targets: x86_64-unknown-linux-gnu, aarch64-unknown-linux-gnu." ;;
esac

# Inspect currently installed version if present
INSTALLED_VER=""
if [[ -x "${BIN_PATH}" ]]; then
  INSTALLED_VER="$("${BIN_PATH}" --version 2>/dev/null | awk '{print $2}' || true)"
  if [[ -n "${INSTALLED_VER}" ]]; then
    log "Detected installed actflow version: v${INSTALLED_VER} (${BIN_PATH})"
  fi
fi

curl_github() {
  local url="$1"
  local out="$2"
  local args=(-fsSL --retry 3 --retry-delay 1)
  if [[ -n "${GITHUB_TOKEN:-}" ]]; then
    args+=(-H "Authorization: Bearer ${GITHUB_TOKEN}")
  fi
  args+=(-H "User-Agent: actflow-installer/1.0")
  curl "${args[@]}" -o "${out}" "${url}"
}

curl_github_status() {
  local url="$1"
  local out="$2"
  local args=(-sSL --retry 2 --retry-delay 1 -w '%{http_code}')
  if [[ -n "${GITHUB_TOKEN:-}" ]]; then
    args+=(-H "Authorization: Bearer ${GITHUB_TOKEN}")
  fi
  args+=(-H "User-Agent: actflow-installer/1.0" -H "Accept: application/vnd.github+json")
  curl "${args[@]}" -o "${out}" "${url}"
}

parse_release_tag() {
  local json_file="$1"
  if command -v python3 >/dev/null 2>&1; then
    python3 - "$json_file" <<'PY'
import json, sys
try:
    data = json.load(open(sys.argv[1], "r", encoding="utf-8"))
except Exception:
    sys.exit(0)
if isinstance(data, dict):
    if not data.get("draft") and data.get("tag_name"):
        print(data["tag_name"])
elif isinstance(data, list):
    for item in data:
        if isinstance(item, dict) and not item.get("draft") and item.get("tag_name"):
            print(item["tag_name"])
            break
PY
    return 0
  fi
  grep -oE '"tag_name"[[:space:]]*:[[:space:]]*"[^"]*"' "${json_file}" | head -n 1 | sed -E 's/.*"([^"]+)"$/\1/'
}

resolve_release_tag() {
  if [[ -n "${FROM_FILE}" ]]; then
    local base
    base="$(basename "${FROM_FILE}")"
    if [[ "${base}" =~ ^actflow-(v.+)-${TARGET}\.tar\.gz$ ]]; then
      printf '%s\n' "${BASH_REMATCH[1]}"
    elif [[ "${base}" =~ ^actflow-(v[^-]+)- ]]; then
      printf '%s\n' "${BASH_REMATCH[1]}"
    else
      printf 'local\n'
    fi
    return 0
  fi
  if [[ "${VERSION}" != "latest" ]]; then
    if [[ "${VERSION}" != v* ]]; then
      printf 'v%s\n' "${VERSION}"
    else
      printf '%s\n' "${VERSION}"
    fi
    return 0
  fi

  local tmp_json http_code tag
  tmp_json="$(mktemp)"

  if [[ "${INCLUDE_PRERELEASE}" -eq 0 ]]; then
    local latest_url="https://api.github.com/repos/${REPO}/releases/latest"
    http_code="$(curl_github_status "${latest_url}" "${tmp_json}" || printf '000')"
    if [[ "${http_code}" == "200" ]]; then
      tag="$(parse_release_tag "${tmp_json}")"
      if [[ -n "${tag}" ]]; then
        rm -f "${tmp_json}"
        printf '%s\n' "${tag}"
        return 0
      fi
    elif [[ "${http_code}" == "404" ]]; then
      warn "No stable release found for ${REPO}; checking latest pre-release..."
    else
      rm -f "${tmp_json}"
      die "Failed to query ${latest_url} (HTTP ${http_code}). Set --version vX.Y.Z or GITHUB_TOKEN if needed."
    fi
  fi

  local list_url="https://api.github.com/repos/${REPO}/releases?per_page=10"
  http_code="$(curl_github_status "${list_url}" "${tmp_json}" || printf '000')"
  if [[ "${http_code}" != "200" ]]; then
    rm -f "${tmp_json}"
    die "Failed to query releases from ${list_url} (HTTP ${http_code}). Set --version vX.Y.Z or GITHUB_TOKEN if needed."
  fi
  tag="$(parse_release_tag "${tmp_json}")"
  rm -f "${tmp_json}"
  [[ -n "${tag}" ]] || die "No published releases found for ${REPO}. Specify --version vX.Y.Z or check GitHub Releases."
  if [[ "${INCLUDE_PRERELEASE}" -eq 0 ]]; then
    warn "Using latest pre-release: ${tag}"
  fi
  printf '%s\n' "${tag}"
}

verify_sha256() {
  local archive_path="$1"
  local sums_path="$2"
  local archive_name
  archive_name="$(basename "${archive_path}")"
  local expected
  expected="$(awk -v name="${archive_name}" '$2 == name || $2 == "*"name { print $1; exit }' "${sums_path}")"
  if [[ -z "${expected}" ]]; then
    die "Checksum entry for '${archive_name}' not found in ${sums_path}"
  fi
  local actual=""
  if command -v sha256sum >/dev/null 2>&1; then
    actual="$(sha256sum "${archive_path}" | awk '{print $1}')"
  elif command -v shasum >/dev/null 2>&1; then
    actual="$(shasum -a 256 "${archive_path}" | awk '{print $1}')"
  else
    die "Neither sha256sum nor shasum found; cannot verify release integrity."
  fi
  if [[ "${actual}" != "${expected}" ]]; then
    die "SHA-256 checksum mismatch for ${archive_name}! expected=${expected}, actual=${actual}"
  fi
  log "SHA-256 verified (${actual:0:16}...)"
}

toml_escape() {
  local s="$1"
  s="${s//\\/\\\\}"
  s="${s//\"/\\\"}"
  printf '%s' "$s"
}

seed_config_files() {
  local example_src="${1:-}"
  mkdir -p "${CONFIG_DIR}" "${DATA_DIR}"

  if [[ -n "${example_src}" && -f "${example_src}" ]]; then
    cp "${example_src}" "${CONFIG_DIR}/takeover.example.toml"
  fi

  if [[ ! -f "${CONFIG_FILE}" ]]; then
    local escaped_data_dir escaped_stub escaped_ui escaped_pub effective_pub
    escaped_data_dir="$(toml_escape "${DATA_DIR}")"
    escaped_stub="$(toml_escape "${STUB_BIND}")"
    escaped_ui="$(toml_escape "${UI_BIND}")"
    effective_pub="${PUBLIC_URL}"
    if [[ -z "${effective_pub}" ]]; then
      effective_pub="http://${UI_BIND}"
    fi
    escaped_pub="$(toml_escape "${effective_pub}")"
    cat > "${CONFIG_FILE}" <<EOF
# ActFlow Service Configuration (generated by install.sh)
# See ${CONFIG_DIR}/takeover.example.toml for full project/environment examples,
# or add and manage GitHub repositories directly in the Web Management Console.

[global]
data_dir = "${escaped_data_dir}"
max_concurrent_jobs = 4
poll_interval_secs = 20
stub_bind = "${escaped_stub}"
ui_bind = "${escaped_ui}"
public_base_url = "${escaped_pub}"
admin_token_env = "ACTFLOW_ADMIN_TOKEN"
ui_readonly = false
ui_public_readonly = true
cache_max_bytes = 21474836480
action_ref_ttl_secs = 3600
recovery_policy = "mark_failed"

[github]
api_base = "https://api.github.com"
token_env = "ACTFLOW_GITHUB_TOKEN"
status_context_prefix = "actflow"

[shims]
native_checkout = true

[runner.labels]
"ubuntu-latest"  = { backend = "host", profile = "default" }
"ubuntu-24.04"   = { backend = "docker", image = "catthehacker/ubuntu:act-24.04" }
"windows-latest" = { backend = "skip", skipped_as_success = true }
"macos-latest"   = { backend = "skip", skipped_as_success = true }

[runner.host_profiles.default]
shell = "bash"
extra_path = ["\$HOME/.cargo/bin", "/usr/local/go/bin"]
inherit_host_env = false
allow_env_keys = ["HOME", "USER", "LANG", "LC_ALL", "RUSTUP_HOME", "CARGO_HOME", "GOPATH"]
EOF
    log "Created initial service config: ${CONFIG_FILE}"
  else
    log "Preserved existing config: ${CONFIG_FILE}"
  fi

  if [[ ! -f "${ENV_FILE}" ]]; then
    (
      umask 077
      cat > "${ENV_FILE}" <<'EOF'
# ActFlow Service Environment Variables (loaded by systemd EnvironmentFile)
# Uncomment and set your GitHub PAT (requires repo / statuses:write permissions):
# ACTFLOW_GITHUB_TOKEN=ghp_replace_with_your_token
#
# Optional fixed Web Console admin token (leave unset to auto-generate into 0600 daemon.runtime.json):
# ACTFLOW_ADMIN_TOKEN=
EOF
    )
    chmod 0600 "${ENV_FILE}" 2>/dev/null || true
    log "Created service env template (0600): ${ENV_FILE}"
  fi

  # Persist explicit or generated ACTFLOW_ADMIN_TOKEN without echoing secret value
  if [[ -n "${ADMIN_TOKEN_ARG}" || "${GENERATE_ADMIN_TOKEN}" -eq 1 ]]; then
    local has_tok=0
    if grep -qE '^[[:space:]]*ACTFLOW_ADMIN_TOKEN=.+$' "${ENV_FILE}" 2>/dev/null; then
      has_tok=1
    fi
    if [[ "${has_tok}" -eq 1 && -z "${ADMIN_TOKEN_ARG}" ]]; then
      log "Preserved existing ACTFLOW_ADMIN_TOKEN in ${ENV_FILE}"
    else
      local tok_val="${ADMIN_TOKEN_ARG}"
      if [[ -z "${tok_val}" ]]; then
        if command -v openssl >/dev/null 2>&1; then
          tok_val="$(openssl rand -hex 32)"
        elif command -v python3 >/dev/null 2>&1; then
          tok_val="$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
        else
          tok_val="$(od -An -tx1 -N32 /dev/urandom | tr -d ' \n')"
        fi
      fi
      (
        umask 077
        grep -vE '^[[:space:]]*#?[[:space:]]*ACTFLOW_ADMIN_TOKEN=' "${ENV_FILE}" > "${ENV_FILE}.tmp" || true
        printf 'ACTFLOW_ADMIN_TOKEN=%s\n' "${tok_val}" >> "${ENV_FILE}.tmp"
        mv -f "${ENV_FILE}.tmp" "${ENV_FILE}"
      )
      chmod 0600 "${ENV_FILE}" 2>/dev/null || true
      log "Persisted ACTFLOW_ADMIN_TOKEN in ${ENV_FILE} (mode 0600, value redacted)."
    fi
  fi
}

wait_for_healthz() {
  local probe_bind="${UI_BIND}"
  if [[ -f "${CONFIG_FILE}" ]]; then
    local cfg_bind
    cfg_bind="$(sed -n 's/^[[:space:]]*ui_bind[[:space:]]*=[[:space:]]*"\([^"]*\)".*/\1/p' "${CONFIG_FILE}" | head -n 1 || true)"
    if [[ -n "${cfg_bind}" ]]; then
      probe_bind="${cfg_bind}"
    fi
  fi
  local probe_host="${probe_bind%:*}"
  local probe_port="${probe_bind##*:}"
  if [[ "${probe_host}" == "0.0.0.0" || "${probe_host}" == "::" || "${probe_host}" == "[::]" || -z "${probe_host}" ]]; then
    probe_host="127.0.0.1"
  fi
  HEALTHZ_URL="http://${probe_host}:${probe_port}/healthz"
  for _ in $(seq 1 30); do
    if command -v curl >/dev/null 2>&1 && curl -fsS --max-time 2 "${HEALTHZ_URL}" >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.5
  done
  return 1
}

start_background_daemon() {
  mkdir -p "${DATA_DIR}"
  local log_file="${DATA_DIR}/actflow.log"
  local pid_file="${DATA_DIR}/actflow.pid"
  if [[ -f "${pid_file}" ]]; then
    local old_pid
    old_pid="$(cat "${pid_file}" 2>/dev/null || true)"
    if [[ -n "${old_pid}" ]] && kill -0 "${old_pid}" 2>/dev/null; then
      log "Stopping previous background actflow daemon (pid=${old_pid})..."
      kill -TERM "${old_pid}" 2>/dev/null || true
      for _ in $(seq 1 20); do
        kill -0 "${old_pid}" 2>/dev/null || break
        sleep 0.5
      done
    fi
  fi
  nohup "${BIN_PATH}" daemon --config "${CONFIG_FILE}" --env-file "${ENV_FILE}" >> "${log_file}" 2>&1 < /dev/null &
  local new_pid=$!
  echo "${new_pid}" > "${pid_file}"
  log "Started background actflow daemon (pid=${new_pid}, log=${log_file})."
  if wait_for_healthz; then
    log "Background daemon is healthy (${HEALTHZ_URL})."
  else
    warn "Background daemon did not pass ${HEALTHZ_URL} within 15s. Recent log tail:"
    tail -n 30 "${log_file}" >&2 || true
  fi
}

deploy_systemd_service() {
  local binary_updated="$1"
  if ! command -v systemctl >/dev/null 2>&1; then
    if [[ "${FORCE_BG_START}" -eq 1 && "${NO_START}" -eq 0 ]]; then
      warn "systemctl not found; falling back to background daemon start (--start)."
      start_background_daemon
    else
      warn "systemctl not found; skipped automatic systemd service setup. Start manually with: ${BIN_PATH} daemon --config ${CONFIG_FILE}"
    fi
    return 0
  fi

  local wanted_by="default.target"
  if [[ "${SYSTEM_WIDE}" -eq 1 || "$(id -u)" -eq 0 ]]; then
    wanted_by="multi-user.target"
  fi

  local unit_tmp
  unit_tmp="$(mktemp)"
  cat > "${unit_tmp}" <<EOF
[Unit]
Description=ActFlow Zero-Intrusion GitHub Actions Failover Runner
After=network-online.target docker.service
Wants=network-online.target

[Service]
Type=simple
WorkingDirectory=${DATA_DIR}
ExecStart=${BIN_PATH} daemon --config ${CONFIG_FILE}
UMask=0022
Restart=on-failure
RestartSec=5
KillSignal=SIGTERM
TimeoutStopSec=35
EnvironmentFile=-${ENV_FILE}

[Install]
WantedBy=${wanted_by}
EOF

  local unit_changed=0
  mkdir -p "$(dirname "${UNIT_PATH}")"
  if [[ ! -f "${UNIT_PATH}" ]] || ! cmp -s "${unit_tmp}" "${UNIT_PATH}"; then
    mv -f "${unit_tmp}" "${UNIT_PATH}"
    unit_changed=1
    log "Wrote systemd unit: ${UNIT_PATH}"
  else
    rm -f "${unit_tmp}"
    log "Systemd unit already up to date: ${UNIT_PATH}"
  fi

  if ! systemctl "${SYSTEMCTL_ARGS[@]}" daemon-reload 2>/dev/null; then
    warn "systemd session bus unavailable; unit written to ${UNIT_PATH}."
    warn "Enable & start once systemd is active: ${SYSTEMCTL_CMD} enable --now actflow.service"
    return 0
  fi

  if [[ "${NO_START}" -eq 1 ]]; then
    systemctl "${SYSTEMCTL_ARGS[@]}" enable actflow.service >/dev/null 2>&1 || true
    log "Unit enabled; skipped starting actflow.service (--no-start)."
    return 0
  fi

  if systemctl "${SYSTEMCTL_ARGS[@]}" is-active --quiet actflow.service 2>/dev/null; then
    systemctl "${SYSTEMCTL_ARGS[@]}" enable actflow.service >/dev/null 2>&1 || true
    if [[ "${binary_updated}" -eq 1 || "${unit_changed}" -eq 1 ]]; then
      log "Restarting active actflow.service to apply update..."
      systemctl "${SYSTEMCTL_ARGS[@]}" restart actflow.service
    else
      log "Service actflow.service is already active and up to date."
    fi
  else
    log "Enabling and starting actflow.service..."
    systemctl "${SYSTEMCTL_ARGS[@]}" enable --now actflow.service
  fi

  # Readiness probe via unauthenticated /healthz (reads ui_bind from config if present)
  if wait_for_healthz; then
    log "Service actflow.service is active and healthy (${HEALTHZ_URL})."
    "${BIN_PATH}" status --show-url --config "${CONFIG_FILE}" 2>/dev/null | while IFS= read -r line; do
      log "  ${line}"
    done || true
  else
    warn "actflow.service did not pass ${HEALTHZ_URL} within 15s. Recent logs:"
    ${JOURNALCTL_CMD} | tail -n 30 >&2 || true
  fi

  if [[ ${#SYSTEMCTL_ARGS[@]} -gt 0 ]] && command -v loginctl >/dev/null 2>&1; then
    local linger
    linger="$(loginctl show-user "${USER:-$(id -un)}" -p Linger --value 2>/dev/null || true)"
    if [[ "${linger}" == "no" ]]; then
      log "Tip: to keep user service running after SSH logout, run: sudo loginctl enable-linger ${USER:-$(id -un)}"
    fi
  fi
}

TAG="$(resolve_release_tag)"
ARCHIVE_NAME="actflow-${TAG}-${TARGET}.tar.gz"

if [[ "${DRY_RUN}" -eq 1 ]]; then
  log "[dry-run] Target tag     : ${TAG}"
  log "[dry-run] Target triple  : ${TARGET}"
  log "[dry-run] Install binary : ${BIN_PATH}"
  log "[dry-run] Config file    : ${CONFIG_FILE}"
  log "[dry-run] Env file       : ${ENV_FILE}"
  log "[dry-run] Data dir       : ${DATA_DIR}"
  log "[dry-run] UI / Stub bind : ${UI_BIND} / ${STUB_BIND}"
  log "[dry-run] Public URL     : ${PUBLIC_URL:-http://${UI_BIND}}"
  if [[ -n "${ADMIN_TOKEN_ARG}" ]]; then
    log "[dry-run] Admin token    : provided (redacted, persisted to ${ENV_FILE})"
  elif [[ "${GENERATE_ADMIN_TOKEN}" -eq 1 ]]; then
    log "[dry-run] Admin token    : auto-generate 32-byte hex if unset in ${ENV_FILE}"
  fi
  if [[ "${ENABLE_SERVICE}" -eq 1 && "${NO_START}" -eq 0 ]]; then
    log "[dry-run] Systemd unit   : ${UNIT_PATH} (auto enable & start)"
  elif [[ "${ENABLE_SERVICE}" -eq 1 ]]; then
    log "[dry-run] Systemd unit   : ${UNIT_PATH} (enable only, --no-start)"
  elif [[ "${FORCE_BG_START}" -eq 1 && "${NO_START}" -eq 0 ]]; then
    log "[dry-run] Background run : nohup daemon -> ${DATA_DIR}/actflow.pid & ${DATA_DIR}/actflow.log (--start)"
  else
    log "[dry-run] Systemd unit   : skipped (--no-service)"
  fi
  exit 0
fi

BINARY_UPDATED=0
EXAMPLE_TOML=""
TMP_DIR="$(mktemp -d)"
cleanup() { rm -rf "${TMP_DIR}"; }
trap cleanup EXIT

if [[ -n "${INSTALLED_VER}" && "${TAG}" == "v${INSTALLED_VER}" && "${FORCE}" -eq 0 ]]; then
  log "ActFlow ${TAG} is already installed at ${BIN_PATH}; skipping binary download (use --force to reinstall)."
else
  ARCHIVE_PATH="${TMP_DIR}/${ARCHIVE_NAME}"
  if [[ -n "${FROM_FILE}" ]]; then
    [[ -f "${FROM_FILE}" ]] || die "Local archive not found: ${FROM_FILE}"
    ARCHIVE_PATH="${FROM_FILE}"
    if [[ -n "${CHECKSUM_FILE}" ]]; then
      [[ -f "${CHECKSUM_FILE}" ]] || die "Checksum file not found: ${CHECKSUM_FILE}"
      verify_sha256 "${ARCHIVE_PATH}" "${CHECKSUM_FILE}"
    else
      warn "Offline --from-file mode without --checksum-file; skipping SHA-256 check."
    fi
  else
    command -v curl >/dev/null 2>&1 || die "curl is required for online installation."
    BASE_URL="https://github.com/${REPO}/releases/download/${TAG}"
    log "Downloading ${ARCHIVE_NAME} from ${REPO} (${TAG})..."
    curl_github "${BASE_URL}/${ARCHIVE_NAME}" "${ARCHIVE_PATH}"
    log "Downloading SHA256SUMS.txt..."
    curl_github "${BASE_URL}/SHA256SUMS.txt" "${TMP_DIR}/SHA256SUMS.txt"
    verify_sha256 "${ARCHIVE_PATH}" "${TMP_DIR}/SHA256SUMS.txt"
  fi

  EXTRACT_DIR="${TMP_DIR}/extract"
  mkdir -p "${EXTRACT_DIR}"
  tar -xzf "${ARCHIVE_PATH}" -C "${EXTRACT_DIR}"

  NEW_BIN="$(find "${EXTRACT_DIR}" -maxdepth 3 -type f -name actflow | head -n 1)"
  [[ -n "${NEW_BIN}" && -f "${NEW_BIN}" ]] || die "Archive did not contain an 'actflow' executable."

  mkdir -p "${INSTALL_DIR}"

  # Atomic binary install/upgrade (safe even while a running daemon holds old inode)
  STAGE_BIN="${INSTALL_DIR}/.actflow.new.$$"
  cp "${NEW_BIN}" "${STAGE_BIN}"
  chmod 0755 "${STAGE_BIN}"
  mv -f "${STAGE_BIN}" "${BIN_PATH}"
  BINARY_UPDATED=1

  EXAMPLE_TOML="$(find "${EXTRACT_DIR}" -maxdepth 4 -type f -name 'takeover.example.toml' | head -n 1 || true)"

  INSTALLED_NEW="$("${BIN_PATH}" --version 2>/dev/null || true)"
  if [[ -n "${INSTALLED_VER}" ]]; then
    log "Upgraded ActFlow: v${INSTALLED_VER} -> ${INSTALLED_NEW} (${BIN_PATH})"
  else
    log "Installed ActFlow: ${INSTALLED_NEW} (${BIN_PATH})"
  fi
fi

seed_config_files "${EXAMPLE_TOML}"

if [[ "${ENABLE_SERVICE}" -eq 1 ]]; then
  deploy_systemd_service "${BINARY_UPDATED}"
elif [[ "${FORCE_BG_START}" -eq 1 && "${NO_START}" -eq 0 ]]; then
  start_background_daemon
else
  log "Skipped systemd service setup (--no-service)."
fi

# PATH hint if install dir is not in current PATH
case ":${PATH}:" in
  *":${INSTALL_DIR}:"*) ;;
  *) warn "${INSTALL_DIR} is not in your PATH. Add: export PATH=\"${INSTALL_DIR}:\$PATH\"" ;;
esac

log "Next steps:"
if [[ "${ENABLE_SERVICE}" -eq 1 ]]; then
  log "  1. Configure ACTFLOW_GITHUB_TOKEN in ${ENV_FILE} and restart: ${SYSTEMCTL_CMD} restart actflow.service"
  log "  2. Check health & Web UI URL: ${BIN_PATH} status --config ${CONFIG_FILE}"
  log "  3. View service logs:         ${JOURNALCTL_CMD}"
else
  log "  1. Edit ${CONFIG_FILE} and export ACTFLOW_GITHUB_TOKEN"
  log "  2. Verify environment: ${BIN_PATH} doctor --config ${CONFIG_FILE}"
  log "  3. Start daemon:       ${BIN_PATH} daemon --config ${CONFIG_FILE}"
fi
