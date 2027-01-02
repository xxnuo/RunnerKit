# RunnerKit v2

基于 [OSKit](https://github.com/xxnuo/OSKit) 的跨系统阅后即焚 GitHub Actions 自托管 Runner 调度器。可将团队闲置的 Linux、macOS 与 Windows 设备组网为统一异构 CI 集群，提供亚秒至秒级 VM 热启动、L1/L2 双层编译缓存与实时 SSE Web 监控面板。

![RunnerKit v2 集群监控面板预览](./docs/images/preview.png)

## 核心特性

- **单任务阅后即焚 VM 隔离**：每个 Job 从 OSKit `SharedRam` 热快照启动独立临时虚拟机，任务结束即销毁并清理孤儿实例。
- **零配额消耗任务发现**：支持 `all` / `org` / `repos` 范围，通过 GraphQL + HTTP `ETag` 条件轮询与可选 HMAC-SHA256 Webhook 实时唤醒。
- **资源预算与延迟签发 JIT**：结合节点 `max_vcpus`、`max_memory_mib`、可用物理内存预留（`reserve_memory_mib`）和池并发上限准入，确认有槽位后再签发一次性 JIT Token。
- **双层高速持久化缓存**：
  - **L1 工具链 `:cow` 块卷**：挂载 64 GiB 稀疏原生文件系统卷（`/cache` 或 `C:\cache`），自动接管 Cargo、Rustup、Gradle、Go、pnpm/npm、sccache、uv、Homebrew 等目录，多并发隔离写入，`exit 0` 自动原子晋升。
  - **L2 本地 `actions/cache` 服务**：内置 `:17880` 缓存服务（兼容 v1 REST、v2 Twirp JSON/Protobuf 与 Azure Block Blob 断点传输，支持自动 LRU 淘汰），并通过 `NODE_OPTIONS` 预加载钩子与 3 段式 HS256 JWT 自动重定向官方 `actions/cache@v3/v4` 与 `actions/setup-*`。
- **多机异构集群与监控面板**：支持 `standalone` / `hub` / `worker` 三种角色，内嵌暗色实时 SSE Web 面板，聚合多节点负载、热启动指标、缓存命中率与跨节点实时任务日志。

## 安装与构建

### 快速安装

```bash
# Linux / macOS
./install.sh

# Windows PowerShell
.\install.ps1
```

### 从源码测试与 6 平台交叉构建

需要 Rust 与 `cargo-zigbuild`：

```bash
make test       # 运行单元测试与真实 Node.js 缓存钩子集成测试
make build-all  # 产物输出至 dist/（linux / windows / darwin × amd64 / arm64）
```

## 快速开始

### 1. 准备 GitHub 鉴权

在宿主机执行 `gh auth login`（默认开启 `github.gh_cli = true`），或通过环境变量 `RUNNERKIT_TOKEN` 提供具备仓库 `Administration (RW)` 与 `Actions (RO)` 权限的 Token。

### 2. 初始化并添加构建池

```bash
runnerkit init

runnerkit pool add \
  --name linux-x64 \
  --platform linux \
  --image 127.0.0.1:5000/oskit/gh-runner-linux:latest \
  --labels self-hosted,linux,x64 \
  --cpus 4 \
  --memory-mib 6144 \
  --max-concurrency 2 \
  --toolchain-volume rk-toolchain-linux-amd64 \
  --toolchain-size-gb 64
```

### 3. 启动守护进程或注册为系统服务

```bash
# 前台运行并启用 Web 监控面板（打开 http://127.0.0.1:9080）
runnerkit daemon --dashboard-listen 127.0.0.1:9080

# 或安装为后台服务（Linux systemd user / macOS LaunchAgent / Windows 计划任务）
runnerkit service install
runnerkit service status
```

## 配置说明（`config.toml`）

默认配置目录为 `~/.runnerkit`（Windows 为 `C:\RunnerKit`，可通过 `--home` 或 `RUNNERKIT_HOME` 覆盖）：

```toml
[node]
name = "ci-hub-01"
max_vcpus = 16
max_memory_mib = 24576
reserve_memory_mib = 4096
local_actions_cache_max_gb = 80
cache_listen_addr = "0.0.0.0:17880"
cache_advertise_host = "host.oskit.internal"
storage_reclaim_interval_secs = 0            # 可选：周期调用 OSKit sparse 空间回收（秒，0 为禁用）

[github]
scope = "repos"                              # "all" | "org" | "repos"
repos = ["example-org/backend"]
poll_interval_secs = 5
gh_cli = true
token_env = "RUNNERKIT_TOKEN"

[dashboard]
enabled = true
listen_addr = "0.0.0.0:9080"

[fleet]
role = "hub"                                 # "standalone" | "hub" | "worker"
token_env = "RUNNERKIT_FLEET_TOKEN"

[[pools]]
name = "linux-x64"
platform = "linux"                           # "linux" | "macos" | "windows"
image = "127.0.0.1:5000/oskit/gh-runner-linux:latest"
labels = ["self-hosted", "linux", "x64"]
cpus = 4
memory_mib = 6144
max_concurrency = 2
toolchain_volume = "rk-toolchain-linux-amd64"
toolchain_size_gb = 64
auto_warmup = true
standby_count = 0                            # 可选：向 OSKit 预置暂停态热待命 VM 池数量（0 为禁用）
mem_merge = false                            # 可选：Linux 启用 KSM 内存去重（注入 io.oskit.mem_merge=true）
```

远程 Worker 节点只需将 `fleet.role` 设为 `"worker"`，配置 `hub_url`、`advertise_url` 及相同的 `RUNNERKIT_FLEET_TOKEN` 即可自动并入 Hub 面板并支持跨节点实时日志流。

## Workflow 使用示例

```yaml
jobs:
  build:
    strategy:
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
      - run: cargo test --workspace
```

## 常用命令与接口

| 命令 / 接口 | 说明 |
|---|---|
| `runnerkit status` / `fleet nodes` | 查看本机或集群各节点算力、构建池与健康状态 |
| `runnerkit jobs --limit 20` | 查看任务历史、`vm_boot_ms` 热启动耗时与退出码 |
| `runnerkit logs --job <ID> -f` | 跟踪指定任务的实时 VM 日志输出 |
| `runnerkit cache status` / `prune --max-gb 40` | 查看本地 L2 缓存命中率、跨节点回源统计与手动触发 LRU 清理 |
| `runnerkit node drain` / `node resume` | 进入或退出节点维护排空模式（停止接新单，等待在跑 VM 完成） |
| `runnerkit pool warmup --name <POOL>` | 手动触发指定构建池 L1 卷与热快照预热 |
| `runnerkit job cancel --job <ID>` | 立即取消运行中任务、终止临时 VM 并释放预算 |
| `GET /` · `/api/v1/overview` · `/api/v1/events/stream` | Web 监控面板、集群指标与实时 SSE 遥测流 |

开发约定与实战排障要点见 [`AGENTS.md`](AGENTS.md)。

## License

MIT
