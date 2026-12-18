#!/usr/bin/env bash
set -euo pipefail

# One-step systemd installer for cordloom on Linux.
# Works both from a local git clone and via remote curl | bash:
#   curl -fsSL https://<your-vercel-domain>/install.sh | sudo bash
#   curl -fsSL https://<your-vercel-domain>/install.sh | bash -s -- --user

REPO="${CORDLOOM_REPO:-XTxiaoting14332/cordloom}"
VERSION="latest"
USER_MODE=0
WORKER_MODE=0
UNINSTALL=0
INSTALL_DIR=""
BINARY_PATH=""
CONFIG_SRC=""
RUN_AS=""
SERVICE_NAME="cordloom"
TMP_DIR=""

cleanup() {
  if [[ -n "${TMP_DIR}" && -d "${TMP_DIR}" ]]; then
    rm -rf "${TMP_DIR}"
  fi
}
trap cleanup EXIT

usage() {
  cat <<'EOF'
Usage: install.sh [options]

Options:
  --user               Install as a non-root systemd user service (~/.local/share/cordloom)
  --worker             Initialize a standalone worker config template if no config exists
  --version <tag>      Release tag to download (default: latest, e.g. v0.1.0)
  --repo <owner/repo>  GitHub repository for releases (default: XTxiaoting14332/cordloom)
  --dir <path>         Install directory (default: /opt/cordloom, or ~/.local/share/cordloom with --user)
  --bin <path>         Path to a local cordloom binary (skips GitHub Release download)
  --config <path>      Existing config.toml / worker.toml to copy
  --run-as <user>      System service user (default: current sudo caller or current user)
  --uninstall          Stop, disable, and remove the systemd service unit
  -h, --help           Show this help message
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --user) USER_MODE=1; shift ;;
    --worker) WORKER_MODE=1; shift ;;
    --uninstall) UNINSTALL=1; shift ;;
    --version) VERSION="${2:?missing --version value}"; shift 2 ;;
    --repo) REPO="${2:?missing --repo value}"; shift 2 ;;
    --dir) INSTALL_DIR="${2:?missing --dir value}"; shift 2 ;;
    --bin) BINARY_PATH="${2:?missing --bin value}"; shift 2 ;;
    --config) CONFIG_SRC="${2:?missing --config value}"; shift 2 ;;
    --run-as) RUN_AS="${2:?missing --run-as value}"; shift 2 ;;
    -h|--help) usage; exit 0 ;;
    *) echo "Unknown option: $1" >&2; usage; exit 1 ;;
  esac
done

SCRIPT_PATH="${BASH_SOURCE[0]:-}"
REPO_ROOT=""
if [[ -n "${SCRIPT_PATH}" && -f "${SCRIPT_PATH}" ]]; then
  SCRIPT_DIR="$(cd "$(dirname "${SCRIPT_PATH}")" && pwd)"
  if [[ -f "${SCRIPT_DIR}/../go.mod" ]]; then
    REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
  fi
fi

if [[ "$USER_MODE" -eq 1 ]]; then
  INSTALL_DIR="${INSTALL_DIR:-${HOME}/.local/share/cordloom}"
  UNIT_DIR="${HOME}/.config/systemd/user"
  UNIT_PATH="${UNIT_DIR}/${SERVICE_NAME}.service"
  SYSTEMCTL=(systemctl --user)
else
  if [[ "${EUID}" -ne 0 ]]; then
    echo "System-wide installation requires root. Re-run with sudo, or use --user for a non-root service." >&2
    exit 1
  fi
  INSTALL_DIR="${INSTALL_DIR:-/opt/cordloom}"
  RUN_AS="${RUN_AS:-${SUDO_USER:-root}}"
  UNIT_DIR="/etc/systemd/system"
  UNIT_PATH="${UNIT_DIR}/${SERVICE_NAME}.service"
  SYSTEMCTL=(systemctl)
fi

if [[ "$UNINSTALL" -eq 1 ]]; then
  "${SYSTEMCTL[@]}" stop "${SERVICE_NAME}" 2>/dev/null || true
  "${SYSTEMCTL[@]}" disable "${SERVICE_NAME}" 2>/dev/null || true
  rm -f "${UNIT_PATH}"
  "${SYSTEMCTL[@]}" daemon-reload
  echo "Removed systemd service: ${UNIT_PATH}"
  echo "Data directory was kept at: ${INSTALL_DIR}"
  exit 0
fi

detect_asset() {
  local os arch
  os="$(uname -s | tr '[:upper:]' '[:lower:]')"
  arch="$(uname -m)"
  if [[ "${os}" != "linux" ]]; then
    echo "This systemd installer targets Linux (detected: ${os})." >&2
    exit 1
  fi
  case "${arch}" in
    x86_64|amd64) arch="amd64" ;;
    aarch64|arm64) arch="arm64" ;;
    *)
      echo "Unsupported CPU architecture: ${arch} (supported: amd64, arm64)" >&2
      exit 1
      ;;
  esac
  echo "cordloom-linux-${arch}"
}

download_file() {
  local url="$1" dest="$2"
  if command -v curl >/dev/null 2>&1; then
    curl -fsSL --retry 3 --connect-timeout 15 -o "${dest}" "${url}"
  elif command -v wget >/dev/null 2>&1; then
    wget -qO "${dest}" "${url}"
  else
    echo "Neither curl nor wget is installed." >&2
    exit 1
  fi
}

verify_sha256() {
  local file="$1" asset="$2" sums_file="$3" expected actual
  expected="$(awk -v name="${asset}" '$2 == name || $2 == ("./" name) { print $1; exit }' "${sums_file}")"
  if [[ -z "${expected}" ]]; then
    echo "Warning: ${asset} not found in SHA256SUMS.txt, skipping checksum verification." >&2
    return 0
  fi
  if command -v sha256sum >/dev/null 2>&1; then
    actual="$(sha256sum "${file}" | awk '{print $1}')"
  elif command -v shasum >/dev/null 2>&1; then
    actual="$(shasum -a 256 "${file}" | awk '{print $1}')"
  else
    echo "Warning: sha256sum not found, skipping checksum verification." >&2
    return 0
  fi
  if [[ "${actual}" != "${expected}" ]]; then
    echo "Checksum mismatch for ${asset}: expected ${expected}, got ${actual}" >&2
    exit 1
  fi
  echo "Verified SHA256 checksum for ${asset}."
}

# Locate or download binary
if [[ -z "${BINARY_PATH}" ]]; then
  if [[ -n "${REPO_ROOT}" && -x "${REPO_ROOT}/bin/cordloom" ]]; then
    BINARY_PATH="${REPO_ROOT}/bin/cordloom"
  elif [[ -n "${REPO_ROOT}" && -x "${REPO_ROOT}/cordloom" ]]; then
    BINARY_PATH="${REPO_ROOT}/cordloom"
  elif [[ -x "./bin/cordloom" ]]; then
    BINARY_PATH="./bin/cordloom"
  elif [[ -x "./cordloom" ]]; then
    BINARY_PATH="./cordloom"
  else
    ASSET="$(detect_asset)"
    TMP_DIR="$(mktemp -d)"
    if [[ "${VERSION}" == "latest" ]]; then
      BASE_URL="https://github.com/${REPO}/releases/latest/download"
    else
      BASE_URL="https://github.com/${REPO}/releases/download/${VERSION}"
    fi
    echo "Downloading ${ASSET} (${VERSION}) from ${REPO}..."
    download_file "${BASE_URL}/${ASSET}" "${TMP_DIR}/${ASSET}"
    if download_file "${BASE_URL}/SHA256SUMS.txt" "${TMP_DIR}/SHA256SUMS.txt" 2>/dev/null; then
      verify_sha256 "${TMP_DIR}/${ASSET}" "${ASSET}" "${TMP_DIR}/SHA256SUMS.txt"
    fi
    BINARY_PATH="${TMP_DIR}/${ASSET}"
  fi
fi

mkdir -p "${INSTALL_DIR}/data" "${UNIT_DIR}"
install -m 0755 "${BINARY_PATH}" "${INSTALL_DIR}/cordloom"

# Prepare config.toml if not already present
CREATED_CONFIG=0
if [[ -n "${CONFIG_SRC}" ]]; then
  install -m 0600 "${CONFIG_SRC}" "${INSTALL_DIR}/config.toml"
elif [[ ! -f "${INSTALL_DIR}/config.toml" ]]; then
  if [[ "${WORKER_MODE}" -eq 1 ]]; then
    if [[ -n "${REPO_ROOT}" && -f "${REPO_ROOT}/worker.example.toml" ]]; then
      install -m 0600 "${REPO_ROOT}/worker.example.toml" "${INSTALL_DIR}/config.toml"
      sed -i "s|^workspace_root = .*|workspace_root = \"${INSTALL_DIR}/workspaces\"|" "${INSTALL_DIR}/config.toml"
    else
      cat > "${INSTALL_DIR}/config.toml" <<EOF
[[workers]]
hub = "ws://100.64.0.1:8787/api/worker/ws"
token = "CHANGE_TO_PER_NODE_SECRET"
node = "$(hostname)"
name = "$(hostname)"
workspace_root = "${INSTALL_DIR}/workspaces"
max_idle_acp = 1
acp_idle_timeout = 10
approval_timeout = 5

[log]
format = "text"
level = "info"
color = "auto"
EOF
      chmod 0600 "${INSTALL_DIR}/config.toml"
    fi
  else
    if [[ -n "${REPO_ROOT}" && -f "${REPO_ROOT}/config.example.toml" ]]; then
      install -m 0600 "${REPO_ROOT}/config.example.toml" "${INSTALL_DIR}/config.toml"
      sed -i "s|^app_root = .*|app_root = \"${INSTALL_DIR}/data\"|" "${INSTALL_DIR}/config.toml"
    else
      RAW_REF="${VERSION}"
      if [[ "${RAW_REF}" == "latest" ]]; then
        RAW_REF="main"
      fi
      if download_file "https://raw.githubusercontent.com/${REPO}/${RAW_REF}/config.example.toml" "${INSTALL_DIR}/config.toml" 2>/dev/null; then
        chmod 0600 "${INSTALL_DIR}/config.toml"
        sed -i "s|^app_root = .*|app_root = \"${INSTALL_DIR}/data\"|" "${INSTALL_DIR}/config.toml"
      else
        cat > "${INSTALL_DIR}/config.toml" <<EOF
[discord]
bot_token = "YOUR_DISCORD_BOT_TOKEN"
human_user_id = "123456789012345678"

[server]
webui_addr = "127.0.0.1:8787"
webui_public_url = ""
webui_token = "CHANGE_TO_RANDOM_SECRET"
app_root = "${INSTALL_DIR}/data"
max_attachment_mb = 20

[log]
format = "text"
level = "info"
color = "auto"

[defaults]
max_concurrent_runs = 1
max_idle_acp_procs = 1
turn_budget = 12
turn_timeout_min = 15
approval_timeout_min = 5
acp_idle_timeout_min = 10
EOF
        chmod 0600 "${INSTALL_DIR}/config.toml"
      fi
    fi
  fi
  CREATED_CONFIG=1
fi

if [[ "$USER_MODE" -eq 1 ]]; then
  SERVICE_PATH="${PATH:-/usr/local/bin:/usr/bin:/bin}"
  cat > "${UNIT_PATH}" <<EOF
[Unit]
Description=cordloom multi-agent Discord relay daemon
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
WorkingDirectory=${INSTALL_DIR}
Environment="PATH=${SERVICE_PATH}"
# systemd manages the respawn supervisor; the supervisor owns child
# lifecycle (version swaps, crash rollback, health commits) so updates
# never need interactive systemctl privileges. Restart=always lets a
# clean child-initiated exit respawn into the swapped version.
ExecStart=${INSTALL_DIR}/cordloom __supervise --root=${INSTALL_DIR} -- -config ${INSTALL_DIR}/config.toml
Restart=always
RestartSec=5s
UMask=0077

[Install]
WantedBy=default.target
EOF
else
  RUN_GROUP="$(id -gn "${RUN_AS}")"
  RUN_HOME="$(getent passwd "${RUN_AS}" | cut -d: -f6 || true)"
  SERVICE_PATH="/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
  if [[ -n "${RUN_HOME}" ]]; then
    SERVICE_PATH="${RUN_HOME}/.local/bin:${RUN_HOME}/.opencode/bin:${RUN_HOME}/.kimi-code/bin:${RUN_HOME}/.bun/bin:${RUN_HOME}/.cargo/bin:${RUN_HOME}/go/bin:/usr/local/go/bin:${SERVICE_PATH}"
  fi
  chown -R "${RUN_AS}:${RUN_GROUP}" "${INSTALL_DIR}"
  chmod 0600 "${INSTALL_DIR}/config.toml"

  cat > "${UNIT_PATH}" <<EOF
[Unit]
Description=cordloom multi-agent Discord relay daemon
After=network-online.target tailscaled.service
Wants=network-online.target

[Service]
Type=simple
User=${RUN_AS}
Group=${RUN_GROUP}
WorkingDirectory=${INSTALL_DIR}
Environment="PATH=${SERVICE_PATH}"
# systemd manages the respawn supervisor; the supervisor owns child
# lifecycle (version swaps, crash rollback, health commits) so updates
# never need interactive systemctl privileges. Restart=always lets a
# clean child-initiated exit respawn into the swapped version.
ExecStart=${INSTALL_DIR}/cordloom __supervise --root=${INSTALL_DIR} -- -config ${INSTALL_DIR}/config.toml
Restart=always
RestartSec=5s
UMask=0077

MemoryHigh=768M
MemoryMax=950M
OOMPolicy=continue

StandardOutput=journal
StandardError=journal

[Install]
WantedBy=multi-user.target
EOF
fi

"${SYSTEMCTL[@]}" daemon-reload
"${SYSTEMCTL[@]}" enable "${SERVICE_NAME}"

echo "Installed cordloom to ${INSTALL_DIR}"
echo "Unit file: ${UNIT_PATH}"
if [[ "${CREATED_CONFIG}" -eq 1 ]]; then
  echo ""
  echo "Next steps:"
  if [[ "${WORKER_MODE}" -eq 1 ]]; then
    echo "  1. Edit ${INSTALL_DIR}/config.toml (set hub, token, node)"
  else
    echo "  1. Edit ${INSTALL_DIR}/config.toml (set bot_token, human_user_id, webui_token)"
  fi
  if [[ "$USER_MODE" -eq 1 ]]; then
    echo "  2. Start service: systemctl --user start ${SERVICE_NAME}"
    echo "  3. View logs:     journalctl --user -u ${SERVICE_NAME} -f"
  else
    echo "  2. Start service: sudo systemctl start ${SERVICE_NAME}"
    echo "  3. View logs:     journalctl -u ${SERVICE_NAME} -f"
  fi
else
  "${SYSTEMCTL[@]}" restart "${SERVICE_NAME}"
  echo "Service restarted."
fi
