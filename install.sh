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

DEST="$INSTALL_DIR/runnerkit"
TMP_BIN="$(mktemp "${INSTALL_DIR}/.runnerkit.tmp.XXXXXX")"
cleanup() {
  rm -f "$TMP_BIN"
}
trap cleanup EXIT

if [ -f "Cargo.toml" ] && grep -q 'name = "runnerkit"' Cargo.toml && command -v cargo >/dev/null 2>&1; then
  echo "Building runnerkit from source..."
  TARGET_DIR="${CARGO_TARGET_DIR:-target}"
  cargo build --release
  cp "${TARGET_DIR}/release/runnerkit" "$TMP_BIN"
  chmod +x "$TMP_BIN"
  mv -f "$TMP_BIN" "$DEST"
else
  ASSET="runnerkit-${OS}-${ARCH}"
  if [ -n "${RUNNERKIT_VERSION:-}" ]; then
    URL="https://github.com/${REPO}/releases/download/${RUNNERKIT_VERSION}/${ASSET}"
  else
    URL="https://github.com/${REPO}/releases/latest/download/${ASSET}"
  fi
  echo "Downloading ${URL}..."
  curl -fsSL "$URL" -o "$TMP_BIN"
  chmod +x "$TMP_BIN"
  mv -f "$TMP_BIN" "$DEST"
fi

echo "Installed: $DEST"
echo "Make sure $INSTALL_DIR is in your PATH."
