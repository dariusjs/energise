#!/usr/bin/env bash
#
# install.sh — deploy energise to a Raspberry Pi as a systemd service.
#
# Usage:
#   ./install.sh [--binary PATH] [--unit PATH] [--service NAME] [--dry-run]
#
# Defaults:
#   --binary  /var/lib/energise/energise
#   --unit    /etc/systemd/system/energise.service
#   --service energise
#
# This script:
#   1. Copies the binary to the target path (if provided and different)
#   2. Writes the systemd unit file
#   3. Reloads systemd
#   4. Enables the service (auto-start on boot)
#
# With --dry-run, prints what it would do without making changes.
#
# You must run this as root (or with sudo) to write to /etc/systemd/system
# and to enable services (unless --dry-run).

set -euo pipefail

# Defaults
BINARY_SRC=""
BINARY_DST="/var/lib/energise/energise"
UNIT_FILE="/etc/systemd/system/energise.service"
SERVICE_NAME="energise"
DRY_RUN=false

# Parse arguments
while [[ $# -gt 0 ]]; do
  case $1 in
    --binary)
      BINARY_SRC="$2"
      shift 2
      ;;
    --unit)
      UNIT_FILE="$2"
      shift 2
      ;;
    --service)
      SERVICE_NAME="$2"
      shift 2
      ;;
    --dry-run)
      DRY_RUN=true
      shift
      ;;
    *)
      echo "Unknown option: $1"
      echo "Usage: $0 [--binary PATH] [--unit PATH] [--service NAME] [--dry-run]"
      exit 1
      ;;
  esac
done

# Check for root (unless dry-run)
if [[ $DRY_RUN == false && $EUID -ne 0 ]]; then
  echo "Error: this script must be run as root (or with sudo)"
  exit 1
fi

# Copy the binary if provided
if [[ -n "$BINARY_SRC" ]]; then
  if [[ ! -f "$BINARY_SRC" ]]; then
    echo "Error: source binary $BINARY_SRC does not exist"
    exit 1
  fi
  if [[ $DRY_RUN == true ]]; then
    echo "[dry-run] Would copy binary from $BINARY_SRC to $BINARY_DST"
  else
    echo "Copying binary from $BINARY_SRC to $BINARY_DST"
    mkdir -p "$(dirname "$BINARY_DST")"
    cp "$BINARY_SRC" "$BINARY_DST"
    chmod +x "$BINARY_DST"
  fi
else
  if [[ ! -f "$BINARY_DST" ]]; then
    echo "Error: $BINARY_DST does not exist. Use --binary to specify the source."
    exit 1
  fi
  if [[ $DRY_RUN == true ]]; then
    echo "[dry-run] Binary $BINARY_DST already exists; would skip copy"
  else
    echo "No --binary provided; using existing $BINARY_DST"
  fi
fi

# Write the unit file
UNIT_CONTENT="[Unit]
Description=$SERVICE_NAME
Requires=docker.service
After=docker.service

[Service]
Environment=INFLUX_DB_ADDRESS=http://127.0.0.1
Environment=INFLUX_DB_PORT=8086
Environment=INFLUX_DB_NAME=homestats
Environment=SERIAL_DEVICE=/dev/ttyUSB0
Environment=RUST_LOG=info
ExecStart=$BINARY_DST
Restart=on-failure
RestartSec=5s

[Install]
WantedBy=default.target"

if [[ $DRY_RUN == true ]]; then
  echo "[dry-run] Would write systemd unit to $UNIT_FILE:"
  echo "$UNIT_CONTENT" | sed 's/^/  /'
else
  echo "Writing systemd unit to $UNIT_FILE"
  echo "$UNIT_CONTENT" > "$UNIT_FILE"
fi

# Reload systemd and enable the service
if [[ $DRY_RUN == true ]]; then
  echo "[dry-run] Would run: systemctl daemon-reload"
  echo "[dry-run] Would run: systemctl enable $SERVICE_NAME.service"
else
  echo "Reloading systemd"
  systemctl daemon-reload

  echo "Enabling $SERVICE_NAME.service"
  systemctl enable "$SERVICE_NAME.service"
fi

echo ""
if [[ $DRY_RUN == true ]]; then
  echo "[dry-run] No changes made."
else
  echo "✓ Installation complete."
  echo "  Start the service with: systemctl start $SERVICE_NAME"
  echo "  Check status with:      systemctl status $SERVICE_NAME"
  echo "  View logs with:         journalctl -u $SERVICE_NAME -f"
fi