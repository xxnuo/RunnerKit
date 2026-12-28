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

if [ -f "Cargo.toml" ] && grep -q 'name = "runnerkit"' Cargo.toml && command -v cargo >/dev/null 2>&1; then
  echo "Building runnerkit from source..."
  cargo build --release
  cp target/release/runnerkit "$INSTALL_DIR/runnerkit"
else
  ASSET="runnerkit-${OS}-${ARCH}"
  URL="https://github.com/${REPO}/releases/latest/download/${ASSET}"
  echo "Downloading ${URL}..."
  curl -fsSL "$URL" -o "$INSTALL_DIR/runnerkit"
  chmod +x "$INSTALL_DIR/runnerkit"
fi

echo "Installed: $INSTALL_DIR/runnerkit"
echo "Make sure $INSTALL_DIR is in your PATH."
