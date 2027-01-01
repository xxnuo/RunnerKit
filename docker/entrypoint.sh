#!/bin/bash
set -euo pipefail

mkdir -p /cache/toolcache /cache/cargo /cache/rustup /cache/pub-cache \
         /cache/gradle /cache/gomod /cache/gocache /cache/android-sdk
chown runner:runner /cache /cache/toolcache /cache/cargo /cache/rustup \
      /cache/pub-cache /cache/gradle /cache/gomod /cache/gocache /cache/android-sdk

if [ "${RUNNERKIT_ANDROID:-0}" = "1" ] && [ -d /opt/android-sdk-seed ] && [ ! -d /cache/android-sdk/cmdline-tools/latest ]; then
  cp -a /opt/android-sdk-seed/. /cache/android-sdk/
  chown -R runner:runner /cache/android-sdk
  su -s /bin/bash runner -c "yes | /cache/android-sdk/cmdline-tools/latest/bin/sdkmanager --sdk_root=/cache/android-sdk --licenses >/dev/null 2>&1 || true"
  su -s /bin/bash runner -c "/cache/android-sdk/cmdline-tools/latest/bin/sdkmanager --sdk_root=/cache/android-sdk platform-tools"
fi

if [ ! -x /cache/cargo/bin/rustup ]; then
  su -s /bin/bash runner -c "RUSTUP_HOME=/cache/rustup CARGO_HOME=/cache/cargo /usr/local/bin/rustup-init -y --no-modify-path --default-toolchain stable --component rustfmt,clippy"
fi

if [ -z "${RUNNER_JIT_CONFIG:-}" ]; then
  echo "RUNNER_JIT_CONFIG is required" >&2
  exit 1
fi

JIT="$RUNNER_JIT_CONFIG"
unset RUNNER_JIT_CONFIG

cd /actions-runner
export HOME=/home/runner
exec su -p -s /bin/bash runner -- -c 'export HOME=/home/runner; exec /actions-runner/run.sh --jitconfig "$1"' _ "$JIT"
