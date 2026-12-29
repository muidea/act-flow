#!/usr/bin/env bash
# ActFlow Linux One-Click Installer, Upgrader & Optional Systemd Service Setup
#
# Quick install / upgrade (latest GitHub Release):
#   curl -fsSL https://raw.githubusercontent.com/muidea/act-flow/master/scripts/install.sh | bash
#
# Pin version & install user systemd service:
#   curl -fsSL https://raw.githubusercontent.com/muidea/act-flow/master/scripts/install.sh | bash -s -- --version v0.1.0 --systemd
#
# Offline / air-gapped install from downloaded archive:
#   ./scripts/install.sh --from-file ./actflow-v0.1.0-x86_64-unknown-linux-gnu.tar.gz --checksum-file ./SHA256SUMS.txt

set -euo pipefail

REPO="${ACTFLOW_REPO:-muidea/act-flow}"
VERSION="latest"
INSTALL_DIR=""
CONFIG_DIR=""
DATA_DIR=""
FROM_FILE=""
CHECKSUM_FILE=""
ENABLE_SYSTEMD=0
SYSTEM_WIDE=0
FORCE=0
INCLUDE_PRERELEASE=0
UNINSTALL=0
DRY_RUN=0

usage() {
  cat <<'EOF'
ActFlow Linux One-Click Deployment & Upgrade Script

Usage:
  install.sh [OPTIONS]

Options:
  --version <vX.Y.Z|latest>  Release tag to install (default: latest; falls back to pre-release if no stable release exists)
  --prerelease               Include pre-releases when resolving latest version
  --repo <owner/repo>        GitHub repository (default: muidea/act-flow)
  --install-dir <dir>        Binary install directory (default: /usr/local/bin if writable, else ~/.local/bin)
  --config-dir <dir>         Configuration directory (default: ~/.config/actflow or /etc/actflow with --system)
  --data-dir <dir>           Runtime data directory for systemd unit (default: ~/.local/share/actflow)
  --from-file <tar.gz>       Install/upgrade offline from a local release tar.gz archive
  --checksum-file <file>     Optional SHA256SUMS.txt for offline --from-file verification
  --systemd                  Install/update systemd service unit and restart if active
  --system                   Install system-wide (/usr/local/bin, /etc/actflow, /etc/systemd/system)
  --force                    Reinstall even when target version is already installed
  --uninstall                Remove actflow binary and systemd unit (preserves config & data)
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
    --systemd) ENABLE_SYSTEMD=1; shift ;;
    --system) SYSTEM_WIDE=1; shift ;;
    --force) FORCE=1; shift ;;
    --uninstall) UNINSTALL=1; shift ;;
    --dry-run) DRY_RUN=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) die "Unknown option: $1 (use --help for usage)" ;;
  esac
done

# Resolve default paths
if [[ -z "${INSTALL_DIR}" ]]; then
  if [[ "${SYSTEM_WIDE}" -eq 1 || ( "$(id -u)" -eq 0 ) ]]; then
    INSTALL_DIR="/usr/local/bin"
  elif [[ -w "/usr/local/bin" ]]; then
    INSTALL_DIR="/usr/local/bin"
  else
    INSTALL_DIR="${HOME}/.local/bin"
  fi
fi

if [[ -z "${CONFIG_DIR}" ]]; then
  if [[ "${SYSTEM_WIDE}" -eq 1 || ( "$(id -u)" -eq 0 ) ]]; then
    CONFIG_DIR="/etc/actflow"
  else
    CONFIG_DIR="${HOME}/.config/actflow"
  fi
fi

if [[ -z "${DATA_DIR}" ]]; then
  if [[ "${SYSTEM_WIDE}" -eq 1 || ( "$(id -u)" -eq 0 ) ]]; then
    DATA_DIR="/var/lib/actflow"
  else
    DATA_DIR="${HOME}/.local/share/actflow"
  fi
fi

BIN_PATH="${INSTALL_DIR}/actflow"

if [[ "${SYSTEM_WIDE}" -eq 1 || ( "$(id -u)" -eq 0 ) ]]; then
  UNIT_PATH="/etc/systemd/system/actflow.service"
  SYSTEMCTL_ARGS=()
else
  UNIT_PATH="${HOME}/.config/systemd/user/actflow.service"
  SYSTEMCTL_ARGS=(--user)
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
  *) die "Unsupported Linux architecture '${ARCH_NAME}'. Official Linux release target: x86_64-unknown-linux-gnu." ;;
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

TAG="$(resolve_release_tag)"
ARCHIVE_NAME="actflow-${TAG}-${TARGET}.tar.gz"

if [[ -n "${INSTALLED_VER}" && "${TAG}" == "v${INSTALLED_VER}" && "${FORCE}" -eq 0 ]]; then
  log "ActFlow ${TAG} is already installed at ${BIN_PATH}. Use --force to reinstall."
  exit 0
fi

if [[ "${DRY_RUN}" -eq 1 ]]; then
  log "[dry-run] Target tag     : ${TAG}"
  log "[dry-run] Target triple  : ${TARGET}"
  log "[dry-run] Install binary : ${BIN_PATH}"
  log "[dry-run] Config dir     : ${CONFIG_DIR}"
  log "[dry-run] Data dir       : ${DATA_DIR}"
  if [[ "${ENABLE_SYSTEMD}" -eq 1 ]]; then
    log "[dry-run] Systemd unit   : ${UNIT_PATH}"
  fi
  exit 0
fi

TMP_DIR="$(mktemp -d)"
cleanup() { rm -rf "${TMP_DIR}"; }
trap cleanup EXIT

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

mkdir -p "${INSTALL_DIR}" "${CONFIG_DIR}" "${DATA_DIR}"

# Atomic binary install/upgrade (safe even while a running daemon holds old inode)
STAGE_BIN="${INSTALL_DIR}/.actflow.new.$$"
cp "${NEW_BIN}" "${STAGE_BIN}"
chmod 0755 "${STAGE_BIN}"
mv -f "${STAGE_BIN}" "${BIN_PATH}"

# Seed configuration without overwriting existing user takeover.toml
EXAMPLE_TOML="$(find "${EXTRACT_DIR}" -maxdepth 4 -type f -name 'takeover.example.toml' | head -n 1 || true)"
if [[ -n "${EXAMPLE_TOML}" && -f "${EXAMPLE_TOML}" ]]; then
  cp "${EXAMPLE_TOML}" "${CONFIG_DIR}/takeover.example.toml"
  if [[ ! -f "${CONFIG_DIR}/takeover.toml" ]]; then
    cp "${EXAMPLE_TOML}" "${CONFIG_DIR}/takeover.toml"
    log "Created initial config: ${CONFIG_DIR}/takeover.toml"
  else
    log "Preserved existing config: ${CONFIG_DIR}/takeover.toml (updated takeover.example.toml)"
  fi
fi

INSTALLED_NEW="$("${BIN_PATH}" --version 2>/dev/null || true)"
if [[ -n "${INSTALLED_VER}" ]]; then
  log "Upgraded ActFlow: v${INSTALLED_VER} -> ${INSTALLED_NEW} (${BIN_PATH})"
else
  log "Installed ActFlow: ${INSTALLED_NEW} (${BIN_PATH})"
fi

# Optional systemd service setup / seamless restart on upgrade
if [[ "${ENABLE_SYSTEMD}" -eq 1 ]]; then
  if ! command -v systemctl >/dev/null 2>&1; then
    warn "systemctl not found; skipping systemd service setup."
  else
    mkdir -p "$(dirname "${UNIT_PATH}")"
    cat > "${UNIT_PATH}" <<EOF
[Unit]
Description=ActFlow Zero-Intrusion GitHub Actions Failover Runner
After=network-online.target docker.service
Wants=network-online.target

[Service]
Type=simple
WorkingDirectory=${DATA_DIR}
ExecStart=${BIN_PATH} daemon --config ${CONFIG_DIR}/takeover.toml
Restart=on-failure
RestartSec=5
KillSignal=SIGTERM
TimeoutStopSec=35
EnvironmentFile=-${CONFIG_DIR}/actflow.env

[Install]
WantedBy=$( [[ "${SYSTEM_WIDE}" -eq 1 || "$(id -u)" -eq 0 ]] && echo "multi-user.target" || echo "default.target" )
EOF
    log "Wrote systemd unit: ${UNIT_PATH}"
    if systemctl "${SYSTEMCTL_ARGS[@]}" daemon-reload 2>/dev/null; then
      if systemctl "${SYSTEMCTL_ARGS[@]}" is-active --quiet actflow.service 2>/dev/null; then
        log "Restarting active actflow.service to apply upgrade..."
        systemctl "${SYSTEMCTL_ARGS[@]}" restart actflow.service
      else
        log "Service installed. Enable and start with:"
        if [[ ${#SYSTEMCTL_ARGS[@]} -gt 0 ]]; then
          log "  systemctl ${SYSTEMCTL_ARGS[*]} enable --now actflow.service"
        else
          log "  systemctl enable --now actflow.service"
        fi
      fi
    else
      warn "systemd session bus unavailable; unit written to ${UNIT_PATH} for manual activation."
    fi
  fi
fi

# PATH hint if install dir is not in current PATH
case ":${PATH}:" in
  *":${INSTALL_DIR}:"*) ;;
  *) warn "${INSTALL_DIR} is not in your PATH. Add: export PATH=\"${INSTALL_DIR}:\$PATH\"" ;;
esac

log "Next steps:"
log "  1. Edit ${CONFIG_DIR}/takeover.toml and set ACTFLOW_GITHUB_TOKEN"
log "  2. Verify environment: ${BIN_PATH} doctor --config ${CONFIG_DIR}/takeover.toml"
log "  3. Start daemon:       ${BIN_PATH} daemon --config ${CONFIG_DIR}/takeover.toml"
