# RunnerKit

Cross-OS Rust toolkit for self-hosting **ephemeral GitHub Actions runners with persistent caching**, automatic **multi-repository JIT dispatch** across your personal account and organizations, and one-command clean uninstallation. Cross-compiled effortlessly with `cargo-zigbuild`.

## Why RunnerKit

- **Works across all your repositories**: GitHub does not offer account-level self-hosted runners for personal accounts. RunnerKit polls your recently active repositories via GraphQL + `ETag` REST (304 responses cost 0 API quota), matches queued jobs by standard `self-hosted` labels, and mints a one-time JIT runner (`generate-jitconfig`) on demand.
- **Clean every job, fast persistent cache**: Every job gets a fresh Docker container (`--rm`), a fresh cloned Tart macOS VM (destroyed on exit), or a wiped local work directory, while toolchain caches (`RUNNER_TOOL_CACHE`, `CARGO_HOME`, `RUSTUP_HOME`, `PUB_CACHE`, `GRADLE_USER_HOME`, `GOMODCACHE`, `GOCACHE`) persist across jobs and repositories.
- **Zero idle overhead**: No idle containers or macOS VMs running when no jobs are queued.
- **Clean uninstall**: All state lives under `~/.runnerkit` (or `C:\RunnerKit` on Windows). `runnerkit uninstall --all --purge-cache` removes services, containers/temporary VMs, and data without touching host configs.

## Backends

| Target | Backend | Isolation | Daemon |
| :--- | :--- | :--- | :--- |
| Linux x64 / arm64 | `docker` | Ephemeral `--rm` container per job | `systemd --user` |
| macOS arm64 (Linux arm64 via OrbStack) | `docker` (`--orbstack`) | Ephemeral `--rm` arm64 container per job | `launchd` (`LaunchAgent`) |
| macOS arm64 | `tart` | Fresh APFS-cloned Tart VM per job + shared cache | `launchd` (`LaunchAgent`) |
| Windows x64 / arm64 | `local` | Wiped per-job work/temp dir + persistent cache | Windows Scheduled Task (S4U) |

## Quick Start

### 1. Authenticate

Run `gh auth login` on the host (recommended; RunnerKit reads tokens dynamically without writing plaintext secrets), or pass `--token-file` / `RUNNERKIT_TOKEN`.

### 2. Build / Cross-Compile

```bash
# Native install
./install.sh

# Cross-compile Linux (amd64/arm64) + Windows (amd64) + macOS (arm64/amd64) via cargo-zigbuild
make build-linux
make build-windows
make build-macos
```

### 3. One-Command Setup

**Linux x64 (Docker, 2 concurrent slots):**
```bash
runnerkit setup \
  --name linux-x64 \
  --backend docker \
  --template linux-x64 \
  --labels self-hosted,linux,x64 \
  --concurrency 2
```

**macOS Apple Silicon — ARM64 Linux (OrbStack Docker):**
```bash
runnerkit setup \
  --name linux-arm64 \
  --backend docker \
  --template linux-arm64 \
  --orbstack \
  --labels self-hosted,linux,arm64 \
  --concurrency 1
```

**macOS Apple Silicon — ARM64 macOS (Tart VM):**
```bash
runnerkit setup \
  --name macos-arm64 \
  --backend tart \
  --tart-base-image ghcr.io/cirruslabs/macos-sequoia-xcode:26.3 \
  --tart-base-vm runnerkit-macos-base \
  --labels self-hosted,macOS,ARM64 \
  --concurrency 1
```

**Windows x64:**
```powershell
runnerkit.exe setup `
  --name win-x64 `
  --backend local `
  --labels self-hosted,windows,x64 `
  --concurrency 1
```

### 4. Use in Any Repository Workflow

```yaml
jobs:
  build-linux:
    runs-on: [self-hosted, linux, x64]
  build-linux-arm:
    runs-on: [self-hosted, linux, arm64]
  build-macos:
    runs-on: [self-hosted, macOS, ARM64]
  build-windows:
    runs-on: [self-hosted, windows, x64]
```

## Day-to-Day Operations & Uninstall

```bash
runnerkit status
runnerkit logs --name linux-x64 --lines 100
runnerkit stop --name linux-x64
runnerkit start --name linux-x64

# Remove service & runner metadata while keeping cached toolchains
runnerkit uninstall --name linux-x64

# Completely remove everything including caches and built images
runnerkit uninstall --all --purge-cache
```
