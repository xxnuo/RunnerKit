# RunnerKit Agent Guide

本文件汇总 RunnerKit v2 的架构约束、常用构建测试命令与真实 GitHub Actions 线上实战踩坑红线。

## 仓库结构

- `src/main.rs`：CLI 入口（`init`、`pool`、`daemon`、`dashboard`、`fleet`、`status`、`jobs`、`logs`、`cache`、`service`）。
- `src/config.rs`：多池与 Fleet 配置解析、宿主机默认路径及跨平台控制端点（Unix Socket / Windows Named Pipe / TCP）。
- `src/github.rs` & `src/webhook.rs`：GraphQL + HTTP `ETag` 零配额条件轮询与 `X-Hub-Signature-256` Webhook 瞬时唤醒。
- `src/budget.rs` & `src/scheduler.rs`：节点级 vCPU/RAM 预算（含物理可用内存预留 `reserve_memory_mib`）、延迟签发 JIT（Deferred JIT Minting）与优雅关机。
- `src/oskit_runner.rs`：调用 OSKit 启停阅后即焚 VM、挂载 L1 `:cow` 工具链卷、注入 L2 缓存重定向预加载钩子与实时日志汇聚。
- `src/cache_server.rs`：内置高速 L2 `actions/cache` 服务（v1 REST、v2 Twirp JSON/Protobuf、Azure Block Blob 分块上传与 `206` 范围下载、`redb` 索引与 LRU 淘汰）。
- `src/fleet.rs` & `src/dashboard.rs` & `src/ui/dashboard.html`：多节点 Hub/Worker 心跳聚合、跨节点日志代理与内嵌暗色 SSE 监控面板。
- `src/control.rs`：本地控制面服务端/客户端（含 Windows Named Pipe `\\.\pipe\runnerkit`）。

## 常用构建与校验命令

```bash
# 运行全部单测与端到端集成测试（含真实 Node.js Runner.Worker 缓存钩子测试）
cargo test

# 交叉编译 6 平台发行包至 dist/
make build-all
```

## 实战避坑红线

### 1. 官方 `Runner.Worker` 与 `actions/cache@v4` 重定向
- **环境变量强行覆盖**：官方 `Runner.Worker` 启动每个 Action Step 时会用云端下发的 `PlanEnvironment` 覆盖子进程 `ACTIONS_CACHE_URL`、`ACTIONS_RESULTS_URL` 与 `ACTIONS_RUNTIME_TOKEN`。仅靠进程初始环境变量无法拦截，必须通过 `NODE_OPTIONS=--require <short-no-space-path>` 注入零依赖预加载钩子，同时追加而非覆盖用户已配置的 `NODE_OPTIONS`。
- **JWT Payload 强校验**：`@actions/cache` v4 会 Base64URL 解码 `ACTIONS_RUNTIME_TOKEN` 的 JWT payload 并检查 `ac` 权限字段。本地签发的令牌必须是合法 3 段式 HS256 JWT（包含 `Actions.Results:Read:Write` 与 `ac` scope），否则缓存步骤会直接报错退出。
- **Axum 默认请求体上限**：Axum 默认启用 `2 MiB` `DefaultBodyLimit`，而 `actions/cache@v4` 单块上传常在 `10~64 MiB`。L2 `cache_router` 必须显式配置 `DefaultBodyLimit::disable()`，否则大缓存上传会触发 HTTP 413。

### 2. 跨系统 Runner 启动与调度边界
- **Entrypoint 与 Cmd 拆分**：向 OSKit 提交 `ContainerCreateRequest` 时必须将启动命令拆分为 `entrypoint` 与 `cmd`，避免与镜像内预设 `ENTRYPOINT` 拼接冲突。
- **Linux 降权保留 `HOME` 陷阱**：镜像脚本使用 `runuser -p -u runner` 降权时若不显式设置 `HOME=/home/runner`，会继承 `HOME=/root` 导致 `actions/checkout@v4` 写 `.gitconfig` 报 `EACCES`。
- **关闭信号防丢失**：调度器循环可能阻塞在 HTTP 轮询中，停机信号必须经 `tokio::sync::watch::channel` 锁存，不可用易错过的瞬时通知，防止 `SIGTERM` 被吞导致后台进程残留。
- **Windows 宿主机内存与管道**：Windows 可用物理内存检测走 `GlobalMemoryStatusEx`，本地控制面默认使用 Named Pipe `npipe:////./pipe/runnerkit`。
- **`host.oskit.internal` 解析兜底**：启动 `Runner.Listener` 前应确认客体内 `host.oskit.internal` 可解析到网关 IP，确保 Linux/macOS/Windows 客体均能直连宿主机 `:17880` L2 缓存服务。
