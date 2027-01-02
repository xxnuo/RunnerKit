use crate::config::{PoolConfig, PoolPlatform, RuntimePaths};
use crate::github::QueuedJob;
use crate::webhook::hmac_sha256;
use anyhow::{anyhow, Context, Result};
use base64::Engine as _;
use futures_util::StreamExt;
use oskit_client::{
    ContainerCreateRequest, Endpoint, HostConfig, OskitClient, StandbyPoolSpec, StreamType,
    VolumeCreateRequest, WarmupRequest,
};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Instant, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncWriteExt, BufWriter};
use tokio::sync::{broadcast, watch};

pub const POSIX_CACHE_HOOK_PATH: &str = "/tmp/rk-cache-hook.cjs";
pub const WINDOWS_CACHE_HOOK_PATH: &str = r"C:\Windows\Temp\rk-cache-hook.cjs";
pub const POSIX_JOB_HOOK_PATH: &str = "/tmp/rk-job-started.sh";
pub const WINDOWS_JOB_HOOK_PATH: &str = r"C:\Windows\Temp\rk-job-started.cmd";
pub const MAX_LOG_LINE_BYTES: usize = 64 * 1024;

/// Zero-dependency CommonJS preload script loaded via `NODE_OPTIONS=--require <path>`.
/// Restores `ACTIONS_CACHE_URL`, `ACTIONS_RESULTS_URL`, and `ACTIONS_RUNTIME_TOKEN`
/// after GitHub's `Runner.Worker` overwrites step environment variables with cloud URLs.
pub const CACHE_HOOK_CJS_ONELINE: &str = r#""use strict";try{const u=process.env.RUNNERKIT_CACHE_URL;if(u){const n=u.endsWith("/")?u:u+"/";process.env.ACTIONS_CACHE_URL=n;process.env.ACTIONS_RESULTS_URL=n;if(process.env.RUNNERKIT_CACHE_TOKEN){process.env.ACTIONS_RUNTIME_TOKEN=process.env.RUNNERKIT_CACHE_TOKEN;}if(process.env.ACTIONS_CACHE_SERVICE_V2===undefined){process.env.ACTIONS_CACHE_SERVICE_V2="True";}}}catch(_){}"#;

pub const POSIX_JOB_HOOK_SH: &str = "#!/usr/bin/env sh\nif [ -n \"${RUNNERKIT_CACHE_URL:-}\" ] && [ -n \"${GITHUB_ENV:-}\" ]; then\n  printf 'RUNNERKIT_CACHE_URL=%s\\n' \"$RUNNERKIT_CACHE_URL\" >> \"$GITHUB_ENV\" 2>/dev/null || true\nfi\nexit 0\n";

pub const WINDOWS_JOB_HOOK_CMD: &str = "@echo off\r\nif defined RUNNERKIT_CACHE_URL if defined GITHUB_ENV (\r\n  >>\"%GITHUB_ENV%\" echo RUNNERKIT_CACHE_URL=%RUNNERKIT_CACHE_URL%\r\n)\r\nexit /b 0\r\n";

type LogChannelMap = HashMap<u64, broadcast::Sender<(u64, String)>>;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PoolWarmupState {
    pub ready: bool,
    pub last_error: Option<String>,
}

#[derive(Clone, Default)]
pub struct LogHub {
    channels: Arc<Mutex<LogChannelMap>>,
}

impl LogHub {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&self, job_id: u64) -> broadcast::Sender<(u64, String)> {
        let (tx, _) = broadcast::channel(1024);
        self.channels
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(job_id, tx.clone());
        tx
    }

    pub fn subscribe(&self, job_id: u64) -> Option<broadcast::Receiver<(u64, String)>> {
        self.channels
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&job_id)
            .map(broadcast::Sender::subscribe)
    }

    pub fn finish(&self, job_id: u64) {
        self.channels
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&job_id);
    }

    pub fn is_active(&self, job_id: u64) -> bool {
        self.channels
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains_key(&job_id)
    }
}

#[derive(Debug, Clone)]
pub struct JobRunResult {
    pub container_id: String,
    pub vm_boot_ms: u64,
    pub duration_ms: u64,
    pub exit_code: i64,
    pub log_path: String,
    pub cancelled: bool,
}

#[derive(Clone)]
pub struct OskitRunner {
    client: OskitClient,
    node_name: String,
    paths: RuntimePaths,
    log_hub: LogHub,
    cache_auth_secret: Option<Arc<Vec<u8>>>,
}

impl OskitRunner {
    pub fn connect(
        oskit_endpoint: Option<&str>,
        node_name: String,
        paths: RuntimePaths,
        log_hub: LogHub,
    ) -> Result<Self> {
        let endpoint = match oskit_endpoint.map(str::trim).filter(|s| !s.is_empty()) {
            Some(raw) => Endpoint::parse(raw)?,
            None => Endpoint::from_env()?,
        };
        Ok(Self {
            client: OskitClient::new(endpoint),
            node_name,
            paths,
            log_hub,
            cache_auth_secret: None,
        })
    }

    pub fn with_cache_auth_secret(mut self, secret: impl Into<Vec<u8>>) -> Self {
        let bytes = secret.into();
        self.cache_auth_secret = if bytes.is_empty() {
            None
        } else {
            Some(Arc::new(bytes))
        };
        self
    }

    pub fn client(&self) -> &OskitClient {
        &self.client
    }

    pub fn log_hub(&self) -> &LogHub {
        &self.log_hub
    }

    /// Reaps orphan containers/VMs left behind by a previous crashed daemon for this node.
    pub async fn reap_orphan_vms(&self) -> Result<usize> {
        let mut filters: HashMap<String, Vec<String>> = HashMap::new();
        filters.insert(
            "label".to_string(),
            vec![
                "io.runnerkit.managed=true".to_string(),
                format!("io.runnerkit.node={}", self.node_name),
            ],
        );

        let containers = self.client.list_containers(true, Some(&filters)).await?;
        let mut reaped = 0usize;
        for c in containers {
            let managed = c
                .labels
                .get("io.runnerkit.managed")
                .map(|v| v == "true")
                .unwrap_or(false);
            let same_node = c
                .labels
                .get("io.runnerkit.node")
                .map(|v| v == &self.node_name)
                .unwrap_or(false);
            if !managed || !same_node {
                continue;
            }
            match self.client.remove_container(&c.id, true, false).await {
                Ok(()) => {
                    tracing::info!(
                        "[runnerkit:{}] reaped orphan VM {} (pool={:?}, job={:?})",
                        self.node_name,
                        c.id,
                        c.labels.get("io.runnerkit.pool"),
                        c.labels.get("io.runnerkit.job_id")
                    );
                    reaped += 1;
                }
                Err(err) => {
                    tracing::warn!(
                        "[runnerkit:{}] failed to reap orphan VM {}: {err}",
                        self.node_name,
                        c.id
                    );
                }
            }
        }
        Ok(reaped)
    }

    /// Ensures the pool's L1 named block volume exists, and optionally pulls & warms up snapshot.
    /// Returns the actual warmup readiness state so callers can report status and schedule retries.
    pub async fn prepare_pool(&self, pool: &PoolConfig) -> Result<PoolWarmupState> {
        self.prepare_pool_inner(pool, false).await
    }

    /// Manually triggers L1 volume check, image pull, and snapshot warmup regardless of `auto_warmup`.
    pub async fn warmup_pool_now(&self, pool: &PoolConfig) -> Result<PoolWarmupState> {
        self.prepare_pool_inner(pool, true).await
    }

    async fn prepare_pool_inner(
        &self,
        pool: &PoolConfig,
        manual_trigger: bool,
    ) -> Result<PoolWarmupState> {
        let platform = pool.resolved_platform();
        let vol_req = VolumeCreateRequest::oskit_block(
            &pool.toolchain_volume,
            format!("{}G", pool.toolchain_size_gb),
            "cow",
            platform.default_fs(),
        )
        .with_label("io.runnerkit.managed", "true")
        .with_label("io.runnerkit.pool", &pool.name);

        match self.client.create_volume(&vol_req).await {
            Ok(vol) => {
                tracing::info!(
                    "[pool:{}] ensured L1 CoW toolchain volume {} ({})",
                    pool.name,
                    vol.name,
                    vol_req
                        .driver_opts
                        .as_ref()
                        .and_then(|o| o.get("size"))
                        .map(String::as_str)
                        .unwrap_or("")
                );
            }
            Err(err) => {
                let msg = err.to_string();
                if msg.contains("409") || msg.to_ascii_lowercase().contains("already exists") {
                    tracing::debug!(
                        "[pool:{}] L1 volume {} already exists",
                        pool.name,
                        pool.toolchain_volume
                    );
                } else {
                    return Err(err).with_context(|| {
                        format!("create_volume {} failed", pool.toolchain_volume)
                    });
                }
            }
        }

        if !pool.auto_warmup && !manual_trigger {
            self.configure_standby_pool(pool).await;
            return Ok(PoolWarmupState {
                ready: false,
                last_error: None,
            });
        }

        let oci_plat = pool.oci_platform();
        let (from_image, tag) = split_image_ref(&pool.image);
        let mut pull_err: Option<String> = None;
        match self
            .client
            .pull_image(from_image, tag, Some(&oci_plat), None)
            .await
        {
            Ok(mut stream) => {
                while let Some(item) = stream.next().await {
                    if let Ok(progress) = item {
                        if let Some(err) = progress.error {
                            tracing::warn!(
                                "[pool:{}] pull_image {} error: {}",
                                pool.name,
                                pool.image,
                                err
                            );
                            pull_err = Some(format!("pull_image failed: {err}"));
                            break;
                        }
                    }
                }
            }
            Err(err) => {
                tracing::warn!(
                    "[pool:{}] pull_image {} warning: {err}",
                    pool.name,
                    pool.image
                );
                pull_err = Some(format!("pull_image failed: {err}"));
            }
        }

        let warmup_req = WarmupRequest {
            image: pool.image.clone(),
            cpus: Some(pool.cpus),
            memory_mib: Some(pool.memory_mib),
            force: false,
        };
        let state = match self.client.warmup_snapshot(&warmup_req).await {
            Ok(resp) => {
                tracing::info!(
                    "[pool:{}] snapshot ready: {} (reused={})",
                    pool.name,
                    resp.snapshot_id,
                    resp.reused
                );
                PoolWarmupState {
                    ready: true,
                    last_error: None,
                }
            }
            Err(err) => {
                tracing::warn!(
                    "[pool:{}] warmup_snapshot {} warning: {err}",
                    pool.name,
                    pool.image
                );
                let msg = match pull_err {
                    Some(pe) => format!("{pe}; warmup_snapshot failed: {err}"),
                    None => format!("warmup_snapshot failed: {err}"),
                };
                PoolWarmupState {
                    ready: false,
                    last_error: Some(msg),
                }
            }
        };
        self.configure_standby_pool(pool).await;
        Ok(state)
    }

    async fn configure_standby_pool(&self, pool: &PoolConfig) {
        if pool.standby_count == 0 {
            return;
        }
        let spec = StandbyPoolSpec {
            image: pool.image.clone(),
            count: pool.standby_count,
            cpus: Some(pool.cpus),
            memory_mib: Some(pool.memory_mib),
            mem_merge: pool.mem_merge,
        };
        match self.client.set_standby_pool(&spec).await {
            Ok(st) => {
                tracing::info!(
                    "[pool:{}] configured OSKit standby pool (target={}, ready={}, mem_merge={})",
                    pool.name,
                    st.target_count,
                    st.ready_count,
                    pool.mem_merge
                );
            }
            Err(err) => {
                tracing::warn!(
                    "[pool:{}] set_standby_pool (count={}) warning: {err}",
                    pool.name,
                    pool.standby_count
                );
            }
        }
    }

    pub fn build_container_request(
        &self,
        pool: &PoolConfig,
        job: &QueuedJob,
        runner_name: &str,
        jit_config: &str,
        cache_base_url: &str,
        runtime_token: &str,
    ) -> ContainerCreateRequest {
        let platform = pool.resolved_platform();
        let mount_target = platform.cache_mount_target();
        let bind = format!("{}:{mount_target}:cow", pool.toolchain_volume);

        let mut env_map = build_cache_env(platform, cache_base_url, runtime_token);
        let hook_path = cache_hook_path(platform);
        for (k, v) in &pool.env {
            if k == "NODE_OPTIONS" {
                let merged = merge_node_options(Some(v), hook_path);
                env_map.insert(k.clone(), merged);
            } else {
                env_map.insert(k.clone(), v.clone());
            }
        }
        let mut env: Vec<String> = env_map
            .into_iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect();
        env.sort();

        let full_cmd = resolve_runner_cmd(pool, jit_config);
        let (entrypoint, cmd) = match full_cmd.split_first() {
            Some((prog, args)) => (Some(vec![prog.clone()]), Some(args.to_vec())),
            None => (None, Some(Vec::new())),
        };

        let mut labels = HashMap::new();
        labels.insert("io.oskit.ephemeral".to_string(), "true".to_string());
        if pool.mem_merge {
            labels.insert("io.oskit.mem_merge".to_string(), "true".to_string());
        }
        labels.insert("io.runnerkit.managed".to_string(), "true".to_string());
        labels.insert("io.runnerkit.node".to_string(), self.node_name.clone());
        labels.insert("io.runnerkit.pool".to_string(), pool.name.clone());
        labels.insert("io.runnerkit.job_id".to_string(), job.id.to_string());
        labels.insert("io.runnerkit.runner".to_string(), runner_name.to_string());

        let storage_opt = pool.disk_gb.map(|gb| {
            let mut m = HashMap::new();
            m.insert("size".to_string(), format!("{gb}G"));
            m
        });

        ContainerCreateRequest {
            image: Some(pool.image.clone()),
            entrypoint,
            cmd,
            env: Some(env),
            attach_stdout: Some(true),
            attach_stderr: Some(true),
            tty: Some(false),
            labels: Some(labels),
            host_config: Some(HostConfig {
                binds: Some(vec![bind]),
                auto_remove: Some(false),
                nano_cpus: Some(i64::from(pool.cpus) * 1_000_000_000),
                cpu_count: Some(i64::from(pool.cpus)),
                memory: Some((pool.memory_mib as i64).saturating_mul(1024 * 1024)),
                storage_opt,
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    /// Creates, boots, streams logs, waits exit code, and explicitly removes the ephemeral VM.
    pub async fn run_job<F>(
        &self,
        pool: &PoolConfig,
        job: &QueuedJob,
        runner_name: &str,
        jit_config: &str,
        cache_base_url: &str,
        on_started: F,
    ) -> Result<JobRunResult>
    where
        F: FnOnce(&str, u64, &str) + Send,
    {
        self.run_job_cancellable(
            pool,
            job,
            runner_name,
            jit_config,
            cache_base_url,
            None,
            on_started,
        )
        .await
    }

    /// Creates, boots, streams logs, waits exit code (or operator cancellation), and removes the ephemeral VM.
    #[allow(clippy::too_many_arguments)]
    pub async fn run_job_cancellable<F>(
        &self,
        pool: &PoolConfig,
        job: &QueuedJob,
        runner_name: &str,
        jit_config: &str,
        cache_base_url: &str,
        mut cancel_rx: Option<watch::Receiver<bool>>,
        on_started: F,
    ) -> Result<JobRunResult>
    where
        F: FnOnce(&str, u64, &str) + Send,
    {
        let start_total = Instant::now();
        let runtime_token = match self.cache_auth_secret.as_deref() {
            Some(secret) => mint_runtime_jwt_with_secret(secret),
            None => mint_runtime_jwt(),
        };
        let req = self.build_container_request(
            pool,
            job,
            runner_name,
            jit_config,
            cache_base_url,
            &runtime_token,
        );
        let oci_platform = pool.oci_platform();
        let container_name = format!("rk-{}-{}", pool.name, job.id);

        if cancel_rx.as_ref().map(|rx| *rx.borrow()).unwrap_or(false) {
            return Ok(JobRunResult {
                container_id: String::new(),
                vm_boot_ms: 0,
                duration_ms: start_total.elapsed().as_millis() as u64,
                exit_code: -1,
                log_path: String::new(),
                cancelled: true,
            });
        }

        let created = self
            .client
            .create_container(Some(&container_name), Some(&oci_platform), &req)
            .await
            .with_context(|| format!("create_container failed for job #{}", job.id))?;
        let cid = created.id;

        if cancel_rx.as_ref().map(|rx| *rx.borrow()).unwrap_or(false) {
            let _ = self.client.remove_container(&cid, true, false).await;
            return Ok(JobRunResult {
                container_id: cid,
                vm_boot_ms: 0,
                duration_ms: start_total.elapsed().as_millis() as u64,
                exit_code: -1,
                log_path: String::new(),
                cancelled: true,
            });
        }

        if let Err(err) = self.client.start_container(&cid).await {
            let _ = self.client.remove_container(&cid, true, false).await;
            return Err(anyhow!(
                "start_container {cid} failed for job #{}: {err}",
                job.id
            ));
        }

        // If the pool overrides `runner_cmd` with a binary/script other than our template
        // entrypoint, push the preload & job hooks via `put_archive` right after VM boot so
        // older images without baked-in hook files still have `/tmp/rk-cache-hook.cjs` ready
        // well before `Runner.Listener` finishes its GitHub handshake.
        if let Some(custom) = &pool.runner_cmd {
            let uses_template_entrypoint = custom
                .first()
                .map(|c| c.contains("oskit-runner-entrypoint"))
                .unwrap_or(false);
            if !custom.is_empty() && !uses_template_entrypoint {
                let platform = pool.resolved_platform();
                let dst_dir = match platform {
                    PoolPlatform::Windows => r"C:\Windows\Temp",
                    PoolPlatform::Linux
                    | PoolPlatform::Macos
                    | PoolPlatform::Android
                    | PoolPlatform::OpenHarmony
                    | PoolPlatform::Ios => "/tmp",
                };
                let tar_bytes = build_cache_hooks_tar(platform);
                if let Err(err) = self.client.put_archive(&cid, dst_dir, tar_bytes).await {
                    tracing::debug!(
                        "[runnerkit:{}] put_archive cache hook into {cid}:{dst_dir} skipped: {err}",
                        self.node_name
                    );
                }
            }
        }

        let vm_boot_ms = start_total.elapsed().as_millis() as u64;
        let log_path = self.paths.job_log_path(job.id);
        if let Some(parent) = log_path.parent() {
            let _ = tokio::fs::create_dir_all(parent).await;
        }
        let log_path_str = log_path.to_string_lossy().to_string();
        // Register log channel before notifying caller so immediate SSE subscribers never miss early lines.
        let tx = self.log_hub.register(job.id);
        on_started(&cid, vm_boot_ms, &log_path_str);

        let client_for_logs = self.client.clone();
        let cid_for_logs = cid.clone();
        let log_path_clone = log_path.clone();
        let mut log_task = tokio::spawn(async move {
            stream_container_logs(&client_for_logs, &cid_for_logs, &log_path_clone, tx).await;
        });

        let mut cancelled = false;
        let wait_res = tokio::select! {
            res = self.client.wait_container(&cid) => Some(res),
            _ = wait_for_cancel(&mut cancel_rx) => {
                cancelled = true;
                None
            }
        };

        if cancelled {
            tracing::info!(
                "[runnerkit:{}] cancelling job #{}, stopping/killing ephemeral VM {cid}",
                self.node_name,
                job.id
            );
            let stop_ok = matches!(
                tokio::time::timeout(
                    std::time::Duration::from_secs(3),
                    self.client.stop_container(&cid, Some(2)),
                )
                .await,
                Ok(Ok(()))
            );
            if !stop_ok {
                let _ = tokio::time::timeout(
                    std::time::Duration::from_secs(3),
                    self.client.kill_container(&cid, Some("SIGKILL")),
                )
                .await;
            }
        }

        let log_grace = if cancelled {
            std::time::Duration::from_millis(500)
        } else {
            std::time::Duration::from_secs(5)
        };
        if tokio::time::timeout(log_grace, &mut log_task)
            .await
            .is_err()
        {
            log_task.abort();
        }
        self.log_hub.finish(job.id);

        // Always remove ephemeral VM after collecting exit code & logs.
        if let Err(err) = self.client.remove_container(&cid, true, false).await {
            tracing::warn!(
                "[runnerkit:{}] remove_container {cid} failed for job #{}: {err}",
                self.node_name,
                job.id
            );
        }

        let duration_ms = start_total.elapsed().as_millis() as u64;
        if cancelled {
            return Ok(JobRunResult {
                container_id: cid,
                vm_boot_ms,
                duration_ms,
                exit_code: -1,
                log_path: log_path_str,
                cancelled: true,
            });
        }
        let wait = wait_res
            .expect("wait_res present when not cancelled")
            .with_context(|| format!("wait_container {cid} failed"))?;
        Ok(JobRunResult {
            container_id: cid,
            vm_boot_ms,
            duration_ms,
            exit_code: wait.status_code,
            log_path: log_path_str,
            cancelled: false,
        })
    }
}

async fn wait_for_cancel(rx_opt: &mut Option<watch::Receiver<bool>>) {
    let Some(rx) = rx_opt.as_mut() else {
        std::future::pending::<()>().await;
        return;
    };
    while !*rx.borrow() {
        if rx.changed().await.is_err() {
            std::future::pending::<()>().await;
            return;
        }
    }
}

async fn stream_container_logs(
    client: &OskitClient,
    container_id: &str,
    log_path: &Path,
    tx: broadcast::Sender<(u64, String)>,
) {
    let Ok(file) = tokio::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(log_path)
        .await
    else {
        return;
    };
    let mut writer = BufWriter::with_capacity(64 * 1024, file);

    let Ok(mut stream) = client
        .container_logs(container_id, true, true, true, None)
        .await
    else {
        return;
    };

    let mut written_offset = 0u64;
    let mut unflushed_bytes = 0usize;
    let mut line_buf = String::new();

    while let Some(item) = stream.next().await {
        let Ok(frame) = item else {
            break;
        };
        let prefix = match frame.stream {
            StreamType::Stderr => "[stderr] ",
            StreamType::Stdout | StreamType::Stdin => "",
        };
        let chunk = String::from_utf8_lossy(&frame.data);
        line_buf.push_str(&chunk);

        let mut cursor = 0usize;
        while let Some(rel_pos) = line_buf[cursor..].find('\n') {
            let end = cursor + rel_pos + 1;
            let formatted = format_capped_log_line(prefix, &line_buf[cursor..end]);
            let _ = writer.write_all(formatted.as_bytes()).await;
            unflushed_bytes = unflushed_bytes.saturating_add(formatted.len());
            written_offset = written_offset.saturating_add(formatted.len() as u64);
            let _ = tx.send((written_offset, formatted));
            cursor = end;
        }

        // Guard against unbounded single-line memory growth (e.g. `\r` progress bar floods).
        while line_buf.len().saturating_sub(cursor) > MAX_LOG_LINE_BYTES {
            let rem = &line_buf[cursor..];
            let split_at = floor_char_boundary(rem, MAX_LOG_LINE_BYTES);
            let piece = &rem[..split_at];
            let formatted = format!("{prefix}{piece} [truncated]\n");
            let _ = writer.write_all(formatted.as_bytes()).await;
            unflushed_bytes = unflushed_bytes.saturating_add(formatted.len());
            written_offset = written_offset.saturating_add(formatted.len() as u64);
            let _ = tx.send((written_offset, formatted));
            cursor += split_at;
        }

        if cursor > 0 {
            if cursor >= line_buf.len() {
                line_buf.clear();
            } else {
                line_buf.drain(..cursor);
            }
        }

        if unflushed_bytes > 0 {
            let _ = writer.flush().await;
            unflushed_bytes = 0;
        }
    }

    if !line_buf.is_empty() {
        let mut tail = format_capped_log_line(prefix_empty(), &line_buf);
        if !tail.ends_with('\n') {
            tail.push('\n');
        }
        let _ = writer.write_all(tail.as_bytes()).await;
        written_offset = written_offset.saturating_add(tail.len() as u64);
        let _ = tx.send((written_offset, tail));
    }
    let _ = writer.flush().await;
}

fn prefix_empty() -> &'static str {
    ""
}

fn floor_char_boundary(s: &str, max_bytes: usize) -> usize {
    if max_bytes >= s.len() {
        return s.len();
    }
    let mut idx = max_bytes;
    while idx > 0 && !s.is_char_boundary(idx) {
        idx -= 1;
    }
    idx
}

fn format_capped_log_line(prefix: &str, line: &str) -> String {
    let budget = MAX_LOG_LINE_BYTES.saturating_sub(prefix.len());
    if line.len() <= budget {
        if prefix.is_empty() {
            line.to_string()
        } else {
            format!("{prefix}{line}")
        }
    } else {
        let cut = floor_char_boundary(line, budget);
        let slice = line[..cut].trim_end_matches('\n');
        format!("{prefix}{slice} [truncated]\n")
    }
}

pub fn cache_hook_path(platform: PoolPlatform) -> &'static str {
    match platform {
        PoolPlatform::Windows => WINDOWS_CACHE_HOOK_PATH,
        PoolPlatform::Linux
        | PoolPlatform::Macos
        | PoolPlatform::Android
        | PoolPlatform::OpenHarmony
        | PoolPlatform::Ios => POSIX_CACHE_HOOK_PATH,
    }
}

pub fn job_hook_path(platform: PoolPlatform) -> &'static str {
    match platform {
        PoolPlatform::Windows => WINDOWS_JOB_HOOK_PATH,
        PoolPlatform::Linux
        | PoolPlatform::Macos
        | PoolPlatform::Android
        | PoolPlatform::OpenHarmony
        | PoolPlatform::Ios => POSIX_JOB_HOOK_PATH,
    }
}

/// Safely appends `--require <hook_path>` to an existing `NODE_OPTIONS` value without clobbering
/// user-provided flags or duplicating the preload hook.
pub fn merge_node_options(existing: Option<&str>, hook_path: &str) -> String {
    let req_flag = format!("--require {hook_path}");
    match existing.map(str::trim).filter(|s| !s.is_empty()) {
        Some(cur) if cur.contains(hook_path) => cur.to_string(),
        Some(cur) => format!("{cur} {req_flag}"),
        None => req_flag,
    }
}

/// Mints a valid 3-segment Base64URL HS256 JWT carrying full read/write `ac` cache scope
/// (`[{"Scope":"*","Permission":3}]`) and `Actions.Results:Read:Write` claims expected by
/// `@actions/cache` v4 Twirp clients, signed with the provided shared HMAC secret.
pub fn mint_runtime_jwt_with_secret(secret: &[u8]) -> String {
    let now_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(1_700_000_000);
    let header_b64 =
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(br#"{"alg":"HS256","typ":"JWT"}"#);
    let payload = serde_json::json!({
        "ac": "[{\"Scope\":\"*\",\"Permission\":3}]",
        "scp": "Actions.Results:Read:Write",
        "iss": "runnerkit",
        "sub": "runnerkit-ephemeral-job",
        "jti": uuid::Uuid::new_v4().to_string(),
        "nbf": now_secs.saturating_sub(60),
        "iat": now_secs,
        "exp": now_secs.saturating_add(86_400),
    });
    let payload_bytes = serde_json::to_vec(&payload).unwrap_or_else(|_| b"{}".to_vec());
    let payload_b64 = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(&payload_bytes);
    let signing_input = format!("{header_b64}.{payload_b64}");
    let sig = hmac_sha256(secret, signing_input.as_bytes());
    let sig_b64 = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(sig);
    format!("{signing_input}.{sig_b64}")
}

/// Mints a valid 3-segment Base64URL HS256 JWT with an ephemeral random key (used when cache auth
/// is disabled or in standalone tests).
pub fn mint_runtime_jwt() -> String {
    let secret = uuid::Uuid::new_v4();
    mint_runtime_jwt_with_secret(secret.as_bytes())
}

/// Builds a minimal POSIX USTAR tar archive containing the Node cache redirect preload script
/// and the `ACTIONS_RUNNER_HOOK_JOB_STARTED` fallback hook script.
pub fn build_cache_hooks_tar(platform: PoolPlatform) -> Vec<u8> {
    let mut out = Vec::with_capacity(3072);
    let hook_cjs = format!("{CACHE_HOOK_CJS_ONELINE}\n");
    append_ustar_file(&mut out, "rk-cache-hook.cjs", 0o644, hook_cjs.as_bytes());
    match platform {
        PoolPlatform::Windows => {
            append_ustar_file(
                &mut out,
                "rk-job-started.cmd",
                0o755,
                WINDOWS_JOB_HOOK_CMD.as_bytes(),
            );
        }
        PoolPlatform::Linux
        | PoolPlatform::Macos
        | PoolPlatform::Android
        | PoolPlatform::OpenHarmony
        | PoolPlatform::Ios => {
            append_ustar_file(
                &mut out,
                "rk-job-started.sh",
                0o755,
                POSIX_JOB_HOOK_SH.as_bytes(),
            );
        }
    }
    // Two 512-byte zero blocks mark end-of-archive.
    out.resize(out.len() + 1024, 0);
    out
}

fn append_ustar_file(out: &mut Vec<u8>, name: &str, mode: u32, data: &[u8]) {
    let mut header = [0u8; 512];
    let name_bytes = name.as_bytes();
    let copy_len = name_bytes.len().min(100);
    header[..copy_len].copy_from_slice(&name_bytes[..copy_len]);
    write_octal(&mut header[100..108], u64::from(mode), 7);
    write_octal(&mut header[108..116], 0, 7);
    write_octal(&mut header[116..124], 0, 7);
    write_octal(&mut header[124..136], data.len() as u64, 11);
    write_octal(&mut header[136..148], 1_700_000_000, 11);
    header[148..156].fill(b' ');
    header[156] = b'0';
    header[257..263].copy_from_slice(b"ustar\0");
    header[263..265].copy_from_slice(b"00");
    let checksum: u32 = header.iter().map(|&b| u32::from(b)).sum();
    let chk_str = format!("{checksum:06o}\0 ");
    header[148..156].copy_from_slice(chk_str.as_bytes());

    out.extend_from_slice(&header);
    out.extend_from_slice(data);
    let rem = data.len() % 512;
    if rem != 0 {
        out.resize(out.len() + (512 - rem), 0);
    }
}

fn write_octal(slot: &mut [u8], val: u64, digits: usize) {
    let formatted = format!("{val:0width$o}", width = digits);
    let bytes = formatted.as_bytes();
    let take = bytes.len().min(digits);
    slot[..take].copy_from_slice(&bytes[bytes.len() - take..]);
    if slot.len() > take {
        slot[take] = 0;
    }
}

pub fn build_cache_env(
    platform: PoolPlatform,
    cache_base_url: &str,
    runtime_token: &str,
) -> HashMap<String, String> {
    let mut env = HashMap::new();
    let sep = match platform {
        PoolPlatform::Windows => "\\",
        PoolPlatform::Linux
        | PoolPlatform::Macos
        | PoolPlatform::Android
        | PoolPlatform::OpenHarmony
        | PoolPlatform::Ios => "/",
    };
    let root = platform.cache_mount_target();
    let join = |sub: &str| format!("{root}{sep}{sub}");

    env.insert("RUNNER_TOOL_CACHE".to_string(), join("toolcache"));
    env.insert("CARGO_HOME".to_string(), join("cargo"));
    env.insert("RUSTUP_HOME".to_string(), join("rustup"));
    env.insert("GRADLE_USER_HOME".to_string(), join("gradle"));
    env.insert("GOMODCACHE".to_string(), join("gomod"));
    env.insert("GOCACHE".to_string(), join("gocache"));
    env.insert("PNPM_HOME".to_string(), join("pnpm"));
    env.insert("NPM_CONFIG_CACHE".to_string(), join("npm"));
    env.insert("SCCACHE_DIR".to_string(), join("sccache"));
    env.insert("UV_CACHE_DIR".to_string(), join("uv"));
    env.insert("HOMEBREW_CACHE".to_string(), join("homebrew"));
    if platform == PoolPlatform::Android {
        env.insert("ANDROID_USER_HOME".to_string(), join("android"));
    } else if platform == PoolPlatform::OpenHarmony {
        env.insert("OHPM_CACHE_DIR".to_string(), join("ohpm"));
    }

    let normalized_url = if cache_base_url.ends_with('/') {
        cache_base_url.to_string()
    } else {
        format!("{cache_base_url}/")
    };
    env.insert("ACTIONS_CACHE_URL".to_string(), normalized_url.clone());
    env.insert("ACTIONS_RESULTS_URL".to_string(), normalized_url.clone());
    env.insert(
        "ACTIONS_RUNTIME_TOKEN".to_string(),
        runtime_token.to_string(),
    );
    env.insert("ACTIONS_CACHE_SERVICE_V2".to_string(), "True".to_string());
    env.insert("RUNNERKIT_CACHE_URL".to_string(), normalized_url);
    env.insert(
        "RUNNERKIT_CACHE_TOKEN".to_string(),
        runtime_token.to_string(),
    );
    env.insert(
        "ACTIONS_RUNNER_HOOK_JOB_STARTED".to_string(),
        job_hook_path(platform).to_string(),
    );
    env.insert(
        "NODE_OPTIONS".to_string(),
        merge_node_options(None, cache_hook_path(platform)),
    );
    env
}

pub fn resolve_runner_cmd(pool: &PoolConfig, jit_config: &str) -> Vec<String> {
    if let Some(custom) = &pool.runner_cmd {
        if !custom.is_empty() {
            return custom
                .iter()
                .map(|part| part.replace("{jit}", jit_config))
                .collect();
        }
    }
    match pool.resolved_platform() {
        PoolPlatform::Windows => {
            let js_b64 = base64::engine::general_purpose::STANDARD.encode(CACHE_HOOK_CJS_ONELINE);
            let jhook_b64 = base64::engine::general_purpose::STANDARD.encode(WINDOWS_JOB_HOOK_CMD);
            let jit_b64 = base64::engine::general_purpose::STANDARD.encode(jit_config);
            let ps_script = format!(
                "$ErrorActionPreference = 'Stop'\n\
                 $enc = [System.Text.Encoding]::UTF8\n\
                 $hookPath = '{hook}'\n\
                 if (-not (Test-Path -LiteralPath $hookPath)) {{\n\
                   [System.IO.File]::WriteAllBytes($hookPath, [System.Convert]::FromBase64String('{js_b64}'))\n\
                 }}\n\
                 $jhookPath = '{jhook}'\n\
                 if (-not (Test-Path -LiteralPath $jhookPath)) {{\n\
                   [System.IO.File]::WriteAllBytes($jhookPath, [System.Convert]::FromBase64String('{jhook_b64}'))\n\
                 }}\n\
                 $jit = $enc.GetString([System.Convert]::FromBase64String('{jit_b64}'))\n\
                 if (Test-Path -LiteralPath 'C:\\actions-runner\\oskit-runner-entrypoint.cmd') {{\n\
                   & 'C:\\actions-runner\\oskit-runner-entrypoint.cmd' --jitconfig $jit\n\
                 }} elseif (Test-Path -LiteralPath 'C:\\actions-runner\\run.cmd') {{\n\
                   Set-Location -LiteralPath 'C:\\actions-runner'\n\
                   & 'C:\\actions-runner\\run.cmd' --jitconfig $jit\n\
                 }} else {{\n\
                   & run.cmd --jitconfig $jit\n\
                 }}\n\
                 exit $LASTEXITCODE\n",
                hook = WINDOWS_CACHE_HOOK_PATH,
                jhook = WINDOWS_JOB_HOOK_PATH,
            );
            let encoded = encode_powershell_utf16le_base64(&ps_script);
            vec![
                "powershell.exe".to_string(),
                "-NoProfile".to_string(),
                "-NonInteractive".to_string(),
                "-ExecutionPolicy".to_string(),
                "Bypass".to_string(),
                "-EncodedCommand".to_string(),
                encoded,
            ]
        }
        PoolPlatform::Linux
        | PoolPlatform::Macos
        | PoolPlatform::Android
        | PoolPlatform::OpenHarmony
        | PoolPlatform::Ios => {
            let sh_script = format!(
                "set -e; \
                 if [ \"$(id -u)\" = \"0\" ] && ! grep -q 'host\\.oskit\\.internal' /etc/hosts 2>/dev/null; then \
                   printf '\\n10.88.0.2\\thost.oskit.internal\\n' >> /etc/hosts 2>/dev/null || true; \
                 fi; \
                 if [ ! -s '{hook}' ]; then \
                   tmp='{hook}.tmp.'\"$$\"; \
                   printf '%s\\n' '{js}' > \"$tmp\" && chmod 0644 \"$tmp\" && mv -f \"$tmp\" '{hook}'; \
                 fi; \
                 if [ ! -x '{jhook}' ]; then \
                   tmpj='{jhook}.tmp.'\"$$\"; \
                   printf '%s\\n' '#!/usr/bin/env sh' 'if [ -n \"${{RUNNERKIT_CACHE_URL:-}}\" ] && [ -n \"${{GITHUB_ENV:-}}\" ]; then printf \"RUNNERKIT_CACHE_URL=%s\\n\" \"$RUNNERKIT_CACHE_URL\" >> \"$GITHUB_ENV\" 2>/dev/null || true; fi' 'exit 0' > \"$tmpj\" && chmod 0755 \"$tmpj\" && mv -f \"$tmpj\" '{jhook}'; \
                 fi; \
                 if [ -x /usr/local/bin/oskit-runner-entrypoint ]; then \
                   exec /usr/local/bin/oskit-runner-entrypoint --jitconfig \"$1\"; \
                 elif [ -x ./run.sh ]; then \
                   exec ./run.sh --jitconfig \"$1\"; \
                 elif [ -x /opt/actions-runner/run.sh ]; then \
                   cd /opt/actions-runner && exec ./run.sh --jitconfig \"$1\"; \
                 else \
                   exec run.sh --jitconfig \"$1\"; \
                 fi",
                hook = POSIX_CACHE_HOOK_PATH,
                js = CACHE_HOOK_CJS_ONELINE,
                jhook = POSIX_JOB_HOOK_PATH,
            );
            vec![
                "/bin/sh".to_string(),
                "-c".to_string(),
                sh_script,
                "oskit-rk-bootstrap".to_string(),
                jit_config.to_string(),
            ]
        }
    }
}

pub fn encode_powershell_utf16le_base64(script: &str) -> String {
    let mut utf16_bytes = Vec::with_capacity(script.len() * 2);
    for unit in script.encode_utf16() {
        utf16_bytes.extend_from_slice(&unit.to_le_bytes());
    }
    base64::engine::general_purpose::STANDARD.encode(utf16_bytes)
}

pub fn split_image_ref(image: &str) -> (&str, Option<&str>) {
    let last_slash = image.rfind('/');
    let last_colon = image.rfind(':');
    match (last_slash, last_colon) {
        (Some(s), Some(c)) if c > s => (&image[..c], Some(&image[c + 1..])),
        (None, Some(c)) => (&image[..c], Some(&image[c + 1..])),
        _ => (image, None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn split_image_handles_registry_port() {
        assert_eq!(
            split_image_ref("127.0.0.1:5000/oskit/rk-linux:1.2"),
            ("127.0.0.1:5000/oskit/rk-linux", Some("1.2"))
        );
        assert_eq!(
            split_image_ref("127.0.0.1:5000/oskit/rk-linux"),
            ("127.0.0.1:5000/oskit/rk-linux", None)
        );
        assert_eq!(split_image_ref("ubuntu:24.04"), ("ubuntu", Some("24.04")));
    }

    #[test]
    fn runtime_jwt_is_valid_three_segment_token_with_ac_scope() {
        let token = mint_runtime_jwt();
        let parts: Vec<&str> = token.split('.').collect();
        assert_eq!(parts.len(), 3, "expected 3-segment JWT, got {token}");

        let hdr_bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(parts[0])
            .unwrap();
        let hdr: serde_json::Value = serde_json::from_slice(&hdr_bytes).unwrap();
        assert_eq!(hdr["alg"], "HS256");
        assert_eq!(hdr["typ"], "JWT");

        let payload_bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(parts[1])
            .unwrap();
        let payload: serde_json::Value = serde_json::from_slice(&payload_bytes).unwrap();
        assert_eq!(payload["iss"], "runnerkit");
        assert_eq!(payload["scp"], "Actions.Results:Read:Write");
        let ac_str = payload["ac"].as_str().unwrap();
        let ac: serde_json::Value = serde_json::from_str(ac_str).unwrap();
        assert_eq!(ac[0]["Scope"], "*");
        assert_eq!(ac[0]["Permission"], 3);
        assert!(payload["exp"].as_u64().unwrap() > payload["iat"].as_u64().unwrap());

        let sig_bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(parts[2])
            .unwrap();
        assert_eq!(sig_bytes.len(), 32);
    }

    #[test]
    fn merge_node_options_appends_without_clobbering_or_duplicating() {
        assert_eq!(
            merge_node_options(None, POSIX_CACHE_HOOK_PATH),
            "--require /tmp/rk-cache-hook.cjs"
        );
        assert_eq!(
            merge_node_options(Some("  "), POSIX_CACHE_HOOK_PATH),
            "--require /tmp/rk-cache-hook.cjs"
        );
        assert_eq!(
            merge_node_options(Some("--max-old-space-size=4096"), POSIX_CACHE_HOOK_PATH),
            "--max-old-space-size=4096 --require /tmp/rk-cache-hook.cjs"
        );
        assert_eq!(
            merge_node_options(
                Some("--max-old-space-size=4096 --require /tmp/rk-cache-hook.cjs"),
                POSIX_CACHE_HOOK_PATH
            ),
            "--max-old-space-size=4096 --require /tmp/rk-cache-hook.cjs"
        );
        assert_eq!(
            merge_node_options(Some("--no-warnings"), WINDOWS_CACHE_HOOK_PATH),
            r"--no-warnings --require C:\Windows\Temp\rk-cache-hook.cjs"
        );
    }

    #[tokio::test]
    async fn cache_hooks_tar_unpacks_cleanly() {
        let tar_posix = build_cache_hooks_tar(PoolPlatform::Linux);
        let tmp = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join(".tmp")
            .join(format!("hook-tar-test-{}", uuid::Uuid::new_v4()));
        oskit_client::archive::unpack_tar_to_dir(bytes::Bytes::from(tar_posix), &tmp)
            .await
            .unwrap();
        let hook = std::fs::read_to_string(tmp.join("rk-cache-hook.cjs")).unwrap();
        assert!(hook.contains("RUNNERKIT_CACHE_URL"));
        let job_sh = std::fs::read_to_string(tmp.join("rk-job-started.sh")).unwrap();
        assert!(job_sh.contains("GITHUB_ENV"));
        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn windows_runner_cmd_uses_powershell_encoded_command_and_preserves_special_chars() {
        let pool = PoolConfig {
            name: "win-msvc".into(),
            platform: Some(PoolPlatform::Windows),
            image: "oskit/rk-windows-amd64:latest".into(),
            labels: vec!["self-hosted".into(), "windows".into()],
            cpus: 4,
            memory_mib: 4096,
            disk_gb: None,
            max_concurrency: 1,
            toolchain_volume: "vol".into(),
            toolchain_size_gb: 64,
            runner_cmd: None,
            env: HashMap::new(),
            auto_warmup: false,
            standby_count: 0,
            mem_merge: false,
        };
        let tricky_jit = "eyJ0b2tlbiI6ImEmYnxjXCJkJ2UiLCJubCI6ImExXG5iMiJ9==";
        let cmd = resolve_runner_cmd(&pool, tricky_jit);
        assert_eq!(cmd[0], "powershell.exe");
        assert!(cmd.contains(&"-EncodedCommand".to_string()));
        let b64 = cmd.last().unwrap();
        let raw_utf16 = base64::engine::general_purpose::STANDARD
            .decode(b64)
            .unwrap();
        assert_eq!(raw_utf16.len() % 2, 0);
        let units: Vec<u16> = raw_utf16
            .as_chunks::<2>()
            .0
            .iter()
            .map(|c| u16::from_le_bytes(*c))
            .collect();
        let decoded = String::from_utf16(&units).unwrap();
        let expected_jit_b64 = base64::engine::general_purpose::STANDARD.encode(tricky_jit);
        assert!(decoded.contains(&expected_jit_b64));
        assert!(decoded.contains("oskit-runner-entrypoint.cmd"));
    }

    #[test]
    fn log_line_cap_truncates_oversized_lines_safely() {
        let huge = "x".repeat(MAX_LOG_LINE_BYTES + 1024);
        let capped = format_capped_log_line("[stderr] ", &huge);
        assert!(capped.ends_with(" [truncated]\n"));
        assert!(capped.len() <= MAX_LOG_LINE_BYTES + 32);
    }

    #[test]
    fn mobile_platforms_use_posix_cache_mounts_and_runner_commands() {
        for platform in [
            PoolPlatform::Android,
            PoolPlatform::OpenHarmony,
            PoolPlatform::Ios,
        ] {
            let env = build_cache_env(platform, "http://host.oskit.internal:17880", "tok");
            assert_eq!(
                env.get("RUNNER_TOOL_CACHE").map(String::as_str),
                Some("/cache/toolcache")
            );
            assert_eq!(cache_hook_path(platform), POSIX_CACHE_HOOK_PATH);
            assert_eq!(job_hook_path(platform), POSIX_JOB_HOOK_PATH);
            let pool = PoolConfig {
                name: format!("pool-{}", platform.as_str()),
                platform: Some(platform),
                image: format!("oskit/{}:latest", platform.as_str()),
                labels: vec!["self-hosted".into(), platform.as_str().into()],
                cpus: 4,
                memory_mib: 4096,
                disk_gb: None,
                max_concurrency: 1,
                toolchain_volume: "vol".into(),
                toolchain_size_gb: 64,
                runner_cmd: None,
                env: HashMap::new(),
                auto_warmup: false,
                standby_count: 0,
                mem_merge: false,
            };
            let cmd = resolve_runner_cmd(&pool, "jit-token");
            assert_eq!(cmd[0], "/bin/sh");
            assert_eq!(cmd.last().map(String::as_str), Some("jit-token"));
        }
        let android_env = build_cache_env(
            PoolPlatform::Android,
            "http://host.oskit.internal:17880",
            "tok",
        );
        assert_eq!(
            android_env.get("ANDROID_USER_HOME").map(String::as_str),
            Some("/cache/android")
        );
        let ohos_env = build_cache_env(
            PoolPlatform::OpenHarmony,
            "http://host.oskit.internal:17880",
            "tok",
        );
        assert_eq!(
            ohos_env.get("OHPM_CACHE_DIR").map(String::as_str),
            Some("/cache/ohpm")
        );
    }

    #[test]
    fn build_container_request_injects_mem_merge_label_when_enabled() {
        let tmp = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join(".tmp")
            .join(format!("oskit-req-test-{}", uuid::Uuid::new_v4()));
        let paths = RuntimePaths::from_home(&tmp, None);
        let runner = OskitRunner::connect(
            Some("http://127.0.0.1:2375"),
            "node-test".into(),
            paths,
            LogHub::new(),
        )
        .unwrap();
        let job = QueuedJob {
            id: 99,
            run_id: 1,
            repo: "org/repo".into(),
            name: "build".into(),
            labels: vec!["self-hosted".into(), "linux".into()],
            html_url: String::new(),
        };

        let mut pool = PoolConfig {
            name: "linux-ksm".into(),
            platform: Some(PoolPlatform::Linux),
            image: "oskit/rk-linux:latest".into(),
            labels: vec!["self-hosted".into(), "linux".into()],
            cpus: 2,
            memory_mib: 2048,
            disk_gb: None,
            max_concurrency: 2,
            toolchain_volume: "vol".into(),
            toolchain_size_gb: 16,
            runner_cmd: None,
            env: HashMap::new(),
            auto_warmup: false,
            standby_count: 2,
            mem_merge: false,
        };
        let req_off = runner.build_container_request(
            &pool,
            &job,
            "rk-node-99",
            "jit",
            "http://host.oskit.internal:17880",
            "tok",
        );
        assert!(req_off
            .labels
            .as_ref()
            .and_then(|m| m.get("io.oskit.mem_merge"))
            .is_none());

        pool.mem_merge = true;
        let req_on = runner.build_container_request(
            &pool,
            &job,
            "rk-node-99",
            "jit",
            "http://host.oskit.internal:17880",
            "tok",
        );
        assert_eq!(
            req_on
                .labels
                .as_ref()
                .and_then(|m| m.get("io.oskit.mem_merge"))
                .map(String::as_str),
            Some("true")
        );
    }
}
