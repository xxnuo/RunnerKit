# RunnerKit v2

OSKit-powered cross-OS ephemeral GitHub Actions self-hosted runner daemon with dual-layer caching (L1 CoW toolchain block volumes + L2 local `actions/cache` server), multi-pool CPU/RAM budget scheduling, and multi-node Fleet Hub/Worker clustering.

## Key Capabilities

- **Ephemeral VM isolation per job**: Every workflow job runs inside a fresh OSKit VM booted from a `SharedRam` copy-on-write warm snapshot (Linux, macOS, or Windows across `amd64` and `arm64`) and is destroyed immediately on exit. Orphan VMs from previous crashes are automatically reaped on daemon startup.
- **Multi-repository discovery without wasted API quota**: Discovers queued jobs across personal repositories (`scope = "all"`), an organization (`scope = "org"`), or an explicit repository allowlist (`scope = "repos"`) using GraphQL + HTTP `ETag` conditional polling (`304 Not Modified` responses consume zero GitHub REST quota), plus optional HMAC-SHA256 GitHub Webhook (`workflow_job`) instant wakeup.
- **Node-wide CPU/RAM budget & deferred JIT minting**: Evaluates host available memory (`reserve_memory_mib`), node `max_vcpus`/`max_memory_mib`, and per-pool `max_concurrency` before calling `generate-jitconfig`. Jobs waiting on local slots stay queued in GitHub without burning one-time JIT tokens or triggering retry cooldowns.
- **Dual-layer persistent caching**:
  - **L1 CoW Toolchain Block Volume**: Mounts a 64 GiB sparse OSKit `:cow` volume (`/cache` on Linux/macOS, `C:\cache` on Windows) pre-wired to `RUNNER_TOOL_CACHE`, `CARGO_HOME`, `RUSTUP_HOME`, `GRADLE_USER_HOME`, `GOMODCACHE`, `GOCACHE`, `PNPM_HOME`, `NPM_CONFIG_CACHE`, `SCCACHE_DIR`, `UV_CACHE_DIR`, and `HOMEBREW_CACHE`. Concurrent jobs get isolated writable overlays; clean exits (`exit 0`) atomically promote updated toolchains to the next generation.
  - **L2 Local `actions/cache` Server**: Built-in high-speed cache service (`http://host.oskit.internal:17880/`) implementing v1 REST (`/_apis/artifactcache/*`), v2 Twirp (`github.actions.results.api.v1.CacheService/*` over JSON and Protobuf), and Azure Block Blob (`comp=block`, `comp=blocklist`, and `206 Partial Content` byte ranges) backed by `redb` metadata and automatic LRU eviction.
  - **Transparent `Runner.Worker` interception**: Mints a valid 3-segment HS256 JWT carrying `Actions.Results:Read:Write` and `ac` scope claims, and injects a zero-dependency CommonJS preload hook via `NODE_OPTIONS` (alongside `ACTIONS_RUNNER_HOOK_JOB_STARTED`) so official `actions/cache@v3`, `actions/cache@v4`, `Swatinem/rust-cache`, and `actions/setup-*` steps always hit the local L2 cache even after `Runner.Worker` overwrites step environment variables.
- **Heterogeneous Fleet & live SSE dashboard**: Connect idle Linux, macOS, and Windows machines into a unified CI cluster (`standalone`, `hub`, or `worker` roles) with an embedded dark-theme real-time SSE web dashboard and cross-node live job log streaming.

## Architecture

```text
GitHub Actions (ETag Polling + HMAC Webhook)
                    |
                    v
         +---------------------+       Fleet Heartbeat / Wakeup
         |   RunnerKit Hub     |<------------------------------------+
         |  + SSE Dashboard    |                                     |
         +----------+----------+                                     |
                    |                                                |
     Local Control  | (unix://, npipe:////./pipe/runnerkit, tcp://)  |
                    v                                                |
         +---------------------+                           +---------+-----------+
         |  runnerkit daemon   |                           |  runnerkit daemon   |
         |  - redb state DB    |                           |  (Remote Workers:   |
         |  - CPU/RAM budget   |                           |   Linux / macOS /   |
         |  - L2 cache :17880  |                           |   Windows)          |
         +----------+----------+                           +---------+-----------+
                    | OSKit Engine API (v1.48 + warmup)              |
                    v                                                v
   +---------------------------------+              +---------------------------------+
   | Ephemeral OSKit VM (Warm Boot)  |              | Ephemeral OSKit VM (Warm Boot)  |
   | - L1 :cow volume (/cache, C:\)  |              | - L1 :cow volume (/cache, C:\)  |
   | - NODE_OPTIONS preload redirect |              | - NODE_OPTIONS preload redirect |
   | - Runner.Listener --jitconfig   |              | - Runner.Listener --jitconfig   |
   +---------------------------------+              +---------------------------------+
```

## Installation & 6-Platform Cross-Compilation

### Native Install

Linux and macOS:

```bash
./install.sh
```

Windows PowerShell:

```powershell
.\install.ps1
```

### Cross-Compile All 6 Targets

Requires Rust and `cargo-zigbuild` (with targets `x86_64-unknown-linux-gnu`, `aarch64-unknown-linux-gnu`, `x86_64-pc-windows-gnu`, `aarch64-pc-windows-gnullvm`, `aarch64-apple-darwin`, `x86_64-apple-darwin`):

```bash
# Run unit and end-to-end integration tests
make test

# Build all 6 platform release binaries into dist/
make build-all
```

Produced artifacts in `dist/`:

| Artifact | Target Platform | Target Triple |
| :--- | :--- | :--- |
| `dist/runnerkit-linux-amd64` | Linux x86_64 (glibc >= 2.17) | `x86_64-unknown-linux-gnu` |
| `dist/runnerkit-linux-arm64` | Linux ARM64 (glibc >= 2.17) | `aarch64-unknown-linux-gnu` |
| `dist/runnerkit-windows-amd64.exe` | Windows x86_64 | `x86_64-pc-windows-gnu` |
| `dist/runnerkit-windows-arm64.exe` | Windows ARM64 | `aarch64-pc-windows-gnullvm` |
| `dist/runnerkit-darwin-arm64` | macOS Apple Silicon | `aarch64-apple-darwin` |
| `dist/runnerkit-darwin-amd64` | macOS Intel | `x86_64-apple-darwin` |

## Quick Start

### 1. Authenticate GitHub Access

Authenticate via GitHub CLI on the host (`gh auth login`, used automatically when `github.gh_cli = true`), or provide a PAT / fine-grained token with repository `Administration: Read and write` and `Actions: Read-only` permissions via `RUNNERKIT_TOKEN` (`github.token_env`) or `github.token_file`.

### 2. Initialize Configuration and Register Pools

```bash
runnerkit init

runnerkit pool add \
  --name linux-arm64-fast \
  --platform linux \
  --image 127.0.0.1:5000/oskit/gh-runner-linux:latest \
  --labels self-hosted,linux,arm64 \
  --cpus 4 \
  --memory-mib 6144 \
  --max-concurrency 2 \
  --toolchain-volume rk-toolchain-linux-arm64 \
  --toolchain-size-gb 64

runnerkit pool list
```

### 3. Start the Daemon or Install as an OS Service

```bash
# Foreground daemon (with optional embedded dashboard override)
runnerkit daemon --dashboard-listen 127.0.0.1:9080

# Or install as a background service:
# - Linux: ~/.config/systemd/user/runnerkitd.service
# - macOS: ~/Library/LaunchAgents/com.runnerkit.daemon.plist
# - Windows: Scheduled Task "RunnerKit-Daemon" (S4U)
runnerkit service install
runnerkit service status
```

## Multi-Pool Configuration (`config.toml`)

Default home directory: `~/.runnerkit` on Linux/macOS, `C:\RunnerKit` on Windows (override via `RUNNERKIT_HOME` or `--home`).

```toml
[node]
name = "ci-hub-01"
# Defaults to OSKIT_HOST / DOCKER_HOST, ~/.oskit/run/docker.sock on Unix, or \\.\pipe\oskit on Windows
# oskit_endpoint = "unix:///var/run/oskit.sock"
max_vcpus = 16
max_memory_mib = 24576
reserve_memory_mib = 4096
local_actions_cache_max_gb = 80
cache_listen_addr = "0.0.0.0:17880"
cache_advertise_host = "host.oskit.internal"
# Optional control endpoint override:
# - Unix: "unix:///path/to/control.sock"
# - Windows Named Pipe: "npipe:////./pipe/runnerkit"
# - TCP: "http://127.0.0.1:17881"

[github]
# "all" (recent user/org repos via GraphQL), "org", or "repos"
scope = "repos"
repos = ["example-org/backend", "example-org/mobile"]
exclude_repos = []
recent_repos = 25
include_orgs = true
poll_interval_secs = 5
poll_concurrency = 8
token_env = "RUNNERKIT_TOKEN"
gh_cli = true
# Optional instant webhook listener (verifies X-Hub-Signature-256)
webhook_listen_addr = "0.0.0.0:17882"
webhook_secret_env = "RUNNERKIT_WEBHOOK_SECRET"

[dashboard]
enabled = true
listen_addr = "0.0.0.0:9080"
# Optional admin token env required for mutating dashboard API calls (e.g. cache prune)
auth_token_env = "RUNNERKIT_ADMIN_TOKEN"

[fleet]
# "standalone" | "hub" | "worker"
role = "hub"
token_env = "RUNNERKIT_FLEET_TOKEN"
heartbeat_interval_secs = 3
node_ttl_secs = 15

[[pools]]
name = "linux-x64"
platform = "linux"
image = "127.0.0.1:5000/oskit/gh-runner-linux:latest"
labels = ["self-hosted", "linux", "x64"]
cpus = 4
memory_mib = 6144
max_concurrency = 2
toolchain_volume = "rk-toolchain-linux-amd64"
toolchain_size_gb = 64
auto_warmup = true

[[pools]]
name = "macos-arm64"
platform = "macos"
image = "127.0.0.1:5000/oskit/gh-runner-macos:latest"
labels = ["self-hosted", "macOS", "ARM64"]
cpus = 4
memory_mib = 8192
max_concurrency = 1
toolchain_volume = "rk-toolchain-macos-arm64"
toolchain_size_gb = 64
auto_warmup = true

[[pools]]
name = "windows-x64"
platform = "windows"
image = "127.0.0.1:5000/oskit/gh-runner-windows:latest"
labels = ["self-hosted", "windows", "x64"]
cpus = 4
memory_mib = 8192
max_concurrency = 1
toolchain_volume = "rk-toolchain-windows-amd64"
toolchain_size_gb = 64
auto_warmup = true
env = { NODE_OPTIONS = "--max-old-space-size=4096" }
```

### Connecting a Remote Fleet Worker

On each worker machine (Linux, macOS, or Windows), set `fleet.role = "worker"`, point `fleet.hub_url` to the Hub dashboard listener, and optionally set `fleet.advertise_url` so the Hub can proxy live job log streams from the worker:

```toml
[node]
name = "ci-worker-macos-01"
max_vcpus = 8
max_memory_mib = 16384
reserve_memory_mib = 4096

[dashboard]
enabled = true
listen_addr = "0.0.0.0:9080"

[fleet]
role = "worker"
hub_url = "http://runner-hub.example.internal:9080"
advertise_url = "http://macos-worker-01.example.internal:9080"
token_env = "RUNNERKIT_FLEET_TOKEN"
heartbeat_interval_secs = 3
node_ttl_secs = 15
```

Both Hub and Worker read the shared secret from `RUNNERKIT_FLEET_TOKEN` and authenticate heartbeats, wakeups, and cross-node log streams via `Authorization: Bearer <token>` / `X-RunnerKit-Token`.

## Fleet Hub & SSE Monitoring Dashboard Endpoints

When `[dashboard] enabled = true` (or when running `runnerkit dashboard --listen 127.0.0.1:9080`), the HTTP server exposes:

- `GET /` — Embedded dark-theme real-time cluster dashboard UI
- `GET /api/v1/health` — Liveness probe
- `GET /api/v1/overview` — Aggregated cluster node health, vCPU/RAM budget utilization, job state counts, and L2 cache hit rate
- `GET /api/v1/nodes` — Registered Hub and Worker node snapshots
- `GET /api/v1/jobs` — Cluster-wide job history with queue wait, VM boot (`vm_boot_ms`), and execution duration (`duration_ms`)
- `GET /api/v1/jobs/{node}/{job_id}/logs` — Fetch job log text (transparently proxied from remote workers)
- `GET /api/v1/jobs/{node}/{job_id}/logs/stream` — Live SSE log stream for an active job
- `GET /api/v1/cache` — Cluster-wide L2 `actions/cache` usage and hit/miss metrics
- `POST /api/v1/cache/prune` — Trigger LRU cache eviction (`{"max_gb": 40}`)
- `GET /api/v1/events/stream` — Real-time SSE cluster telemetry stream

## CLI Reference

All commands match `runnerkit --help`:

```text
runnerkit init [--home <DIR>] [--config <FILE>] [--force]

runnerkit pool add \
  --name <NAME> \
  --image <OCI_IMAGE> \
  [--platform <linux|windows|macos>] \
  [--labels <CSV>] \
  [--cpus <N>] \
  [--memory-mib <MIB>] \
  [--disk-gb <GB>] \
  [--max-concurrency <N>] \
  [--toolchain-volume <VOL>] \
  [--toolchain-size-gb <GB>] \
  [--no-auto-warmup] \
  [--home <DIR>] [--config <FILE>]

runnerkit pool list [--json] [--home <DIR>] [--config <FILE>]
runnerkit pool remove --name <NAME> [--home <DIR>] [--config <FILE>]

runnerkit daemon [--once] [--dry-run] [--dashboard-listen <ADDR>] [--home <DIR>] [--config <FILE>]
runnerkit dashboard [--listen <ADDR>] [--home <DIR>] [--config <FILE>]

runnerkit fleet nodes [--hub <URL>] [--json] [--home <DIR>] [--config <FILE>]

runnerkit status [--json] [--home <DIR>] [--config <FILE>]
runnerkit jobs [--limit <N>] [--json] [--home <DIR>] [--config <FILE>]
runnerkit logs --job <JOB_ID> [-f|--follow] [--home <DIR>] [--config <FILE>]

runnerkit cache status [--json] [--home <DIR>] [--config <FILE>]
runnerkit cache prune [--max-gb <GB>] [--home <DIR>] [--config <FILE>]

runnerkit service install [--home <DIR>] [--config <FILE>]
runnerkit service start
runnerkit service stop
runnerkit service uninstall [--home <DIR>] [--config <FILE>]
runnerkit service status
```

## Workflow Usage Example

```yaml
name: Cross-Platform CI
on: [push, pull_request]

jobs:
  test-matrix:
    strategy:
      fail-fast: false
      matrix:
        runs_on:
          - [self-hosted, linux, x64]
          - [self-hosted, linux, arm64]
          - [self-hosted, macOS, ARM64]
          - [self-hosted, windows, x64]
    runs-on: ${{ matrix.runs_on }}
    steps:
      - uses: actions/checkout@v4
      - uses: actions/cache@v4
        with:
          path: target
          key: ${{ runner.os }}-${{ runner.arch }}-cargo-${{ hashFiles('**/Cargo.lock') }}
          restore-keys: |
            ${{ runner.os }}-${{ runner.arch }}-cargo-
      - run: cargo test --workspace
```

## License

MIT
