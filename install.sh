#!/usr/bin/env bash
set -euo pipefail

REPO="${RUNNERKIT_REPO:-xxnuo/RunnerKit}"
INSTALL_DIR="${RUNNERKIT_BIN_DIR:-$HOME/.local/bin}"
mkdir -p "$INSTALL_DIR"

OS="$(uname -s | tr '[:upper:]' '[:lower:]')"
ARCH="$(uname -m)"
case "$ARCH" in
  x86_64|amd64) ARCH="amd64" ;;
  arm64|aarch64) ARCH="arm64" ;;
  *) echo "Unsupported arch: $ARCH" >&2; exit 1 ;;
esac

# Prefer building from local checkout when run inside repo, else download release binary.
if [ -f "go.mod" ] && grep -q "RunnerKit" go.mod && command -v go >/dev/null 2>&1; then
  echo "Building runnerkit from source..."
  CGO_ENABLED=0 go build -ldflags "-s -w" -o "$INSTALL_DIR/runnerkit" ./cmd/runnerkit
else
  ASSET="runnerkit-${OS}-${ARCH}"
  URL="https://github.com/${REPO}/releases/latest/download/${ASSET}"
  echo "Downloading ${URL}..."
  curl -fsSL "$URL" -o "$INSTALL_DIR/runnerkit"
  chmod +x "$INSTALL_DIR/runnerkit"
fi

echo "Installed: $INSTALL_DIR/runnerkit"
echo "Make sure $INSTALL_DIR is in your PATH."
