#!/usr/bin/env bash
set -euo pipefail

# One-step systemd installer for cordloom on Linux.
# Supports both system-wide service (/opt/cordloom) and non-root user service (--user).

USER_MODE=0
UNINSTALL=0
INSTALL_DIR=""
BINARY_PATH=""
CONFIG_SRC=""
RUN_AS=""
SERVICE_NAME="cordloom"

usage() {
  cat <<'EOF'
Usage: ./deploy/install.sh [options]

Options:
  --user               Install as a non-root systemd user service (~/.local/share/cordloom)
  --dir <path>         Install directory (default: /opt/cordloom, or ~/.local/share/cordloom with --user)
  --bin <path>         Path to compiled cordloom binary (default: ./bin/cordloom or ./cordloom)
  --config <path>      Existing config.toml to copy (default: copy config.example.toml if missing)
  --run-as <user>      System service user (default: current sudo caller or current user)
  --uninstall          Stop, disable, and remove the systemd service unit
  -h, --help           Show this help message
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --user) USER_MODE=1; shift ;;
    --uninstall) UNINSTALL=1; shift ;;
    --dir) INSTALL_DIR="${2:?missing --dir value}"; shift 2 ;;
    --bin) BINARY_PATH="${2:?missing --bin value}"; shift 2 ;;
    --config) CONFIG_SRC="${2:?missing --config value}"; shift 2 ;;
    --run-as) RUN_AS="${2:?missing --run-as value}"; shift 2 ;;
    -h|--help) usage; exit 0 ;;
    *) echo "Unknown option: $1" >&2; usage; exit 1 ;;
  esac
done

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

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

# Locate binary
if [[ -z "${BINARY_PATH}" ]]; then
  if [[ -x "${REPO_ROOT}/bin/cordloom" ]]; then
    BINARY_PATH="${REPO_ROOT}/bin/cordloom"
  elif [[ -x "${REPO_ROOT}/cordloom" ]]; then
    BINARY_PATH="${REPO_ROOT}/cordloom"
  elif [[ -x "./cordloom" ]]; then
    BINARY_PATH="./cordloom"
  else
    echo "Compiled binary not found. Run 'make build' first or pass --bin <path>." >&2
    exit 1
  fi
fi

mkdir -p "${INSTALL_DIR}/data" "${UNIT_DIR}"
install -m 0755 "${BINARY_PATH}" "${INSTALL_DIR}/cordloom"

# Prepare config.toml if not already present
CREATED_CONFIG=0
if [[ -n "${CONFIG_SRC}" ]]; then
  install -m 0600 "${CONFIG_SRC}" "${INSTALL_DIR}/config.toml"
elif [[ ! -f "${INSTALL_DIR}/config.toml" ]]; then
  if [[ -f "${REPO_ROOT}/config.example.toml" ]]; then
    install -m 0600 "${REPO_ROOT}/config.example.toml" "${INSTALL_DIR}/config.toml"
    sed -i "s|^app_root = .*|app_root = \"${INSTALL_DIR}/data\"|" "${INSTALL_DIR}/config.toml"
    CREATED_CONFIG=1
  else
    echo "No config.toml found in ${INSTALL_DIR} and config.example.toml is missing." >&2
    exit 1
  fi
fi

if [[ "$USER_MODE" -eq 1 ]]; then
  cat > "${UNIT_PATH}" <<EOF
[Unit]
Description=cordloom multi-agent Discord relay daemon
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
WorkingDirectory=${INSTALL_DIR}
ExecStart=${INSTALL_DIR}/cordloom -config ${INSTALL_DIR}/config.toml
Restart=on-failure
RestartSec=5s
UMask=0077

[Install]
WantedBy=default.target
EOF
else
  RUN_GROUP="$(id -gn "${RUN_AS}")"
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
ExecStart=${INSTALL_DIR}/cordloom -config ${INSTALL_DIR}/config.toml
Restart=on-failure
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
  echo "  1. Edit ${INSTALL_DIR}/config.toml (set bot_token, human_user_id, webui_token)"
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
