use crate::config::{PoolConfig, PoolPlatform, RuntimePaths};
use crate::github::QueuedJob;
use anyhow::{anyhow, Context, Result};
use futures_util::StreamExt;
use oskit_client::{
    ContainerCreateRequest, Endpoint, HostConfig, OskitClient, StreamType, VolumeCreateRequest,
    WarmupRequest,
};
use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Instant;
use tokio::io::AsyncWriteExt;
use tokio::sync::broadcast;

#[derive(Clone, Default)]
pub struct LogHub {
    channels: Arc<Mutex<HashMap<u64, broadcast::Sender<(u64, String)>>>>,
}

impl LogHub {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&self, job_id: u64) -> broadcast::Sender<(u64, String)> {
        let (tx, _) = broadcast::channel(1024);
        self.channels.lock().unwrap().insert(job_id, tx.clone());
        tx
    }

    pub fn subscribe(&self, job_id: u64) -> Option<broadcast::Receiver<(u64, String)>> {
        self.channels
            .lock()
            .unwrap()
            .get(&job_id)
            .map(broadcast::Sender::subscribe)
    }

    pub fn finish(&self, job_id: u64) {
        self.channels.lock().unwrap().remove(&job_id);
    }

    pub fn is_active(&self, job_id: u64) -> bool {
        self.channels.lock().unwrap().contains_key(&job_id)
    }
}

#[derive(Debug, Clone)]
pub struct JobRunResult {
    pub container_id: String,
    pub vm_boot_ms: u64,
    pub duration_ms: u64,
    pub exit_code: i64,
    pub log_path: String,
}

#[derive(Clone)]
pub struct OskitRunner {
    client: OskitClient,
    node_name: String,
    paths: RuntimePaths,
    log_hub: LogHub,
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
        })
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
    pub async fn prepare_pool(&self, pool: &PoolConfig) -> Result<()> {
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
                    return Err(err)
                        .with_context(|| format!("create_volume {} failed", pool.toolchain_volume));
                }
            }
        }

        if pool.auto_warmup {
            let oci_plat = pool.oci_platform();
            let (from_image, tag) = split_image_ref(&pool.image);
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
                }
            }

            let warmup_req = WarmupRequest {
                image: pool.image.clone(),
                cpus: Some(pool.cpus),
                memory_mib: Some(pool.memory_mib),
                force: false,
            };
            match self.client.warmup_snapshot(&warmup_req).await {
                Ok(resp) => {
                    tracing::info!(
                        "[pool:{}] snapshot ready: {} (reused={})",
                        pool.name,
                        resp.snapshot_id,
                        resp.reused
                    );
                }
                Err(err) => {
                    tracing::warn!(
                        "[pool:{}] warmup_snapshot {} warning: {err}",
                        pool.name,
                        pool.image
                    );
                }
            }
        }

        Ok(())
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
        for (k, v) in &pool.env {
            env_map.insert(k.clone(), v.clone());
        }
        let mut env: Vec<String> = env_map.into_iter().map(|(k, v)| format!("{k}={v}")).collect();
        env.sort();

        let cmd = resolve_runner_cmd(pool, jit_config);

        let mut labels = HashMap::new();
        labels.insert("io.oskit.ephemeral".to_string(), "true".to_string());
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
            cmd: Some(cmd),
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
        let start_total = Instant::now();
        let runtime_token = format!("rk-{}", uuid::Uuid::new_v4().simple());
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

        let created = self
            .client
            .create_container(Some(&container_name), Some(&oci_platform), &req)
            .await
            .with_context(|| format!("create_container failed for job #{}", job.id))?;
        let cid = created.id;

        if let Err(err) = self.client.start_container(&cid).await {
            let _ = self.client.remove_container(&cid, true, false).await;
            return Err(anyhow!("start_container {cid} failed for job #{}: {err}", job.id));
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
        let log_task = tokio::spawn(async move {
            stream_container_logs(&client_for_logs, &cid_for_logs, &log_path_clone, tx).await;
        });

        let wait_res = self.client.wait_container(&cid).await;
        let _ = tokio::time::timeout(std::time::Duration::from_secs(5), log_task).await;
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
        let wait = wait_res.with_context(|| format!("wait_container {cid} failed"))?;
        Ok(JobRunResult {
            container_id: cid,
            vm_boot_ms,
            duration_ms,
            exit_code: wait.status_code,
            log_path: log_path_str,
        })
    }
}

async fn stream_container_logs(
    client: &OskitClient,
    container_id: &str,
    log_path: &Path,
    tx: broadcast::Sender<(u64, String)>,
) {
    let Ok(mut file) = tokio::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(log_path)
        .await
    else {
        return;
    };

    let Ok(mut stream) = client
        .container_logs(container_id, true, true, true, None)
        .await
    else {
        return;
    };

    let mut written_offset = file.metadata().await.map(|m| m.len()).unwrap_or(0);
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
        while let Some(pos) = line_buf.find('\n') {
            let line = line_buf[..=pos].to_string();
            line_buf.drain(..=pos);
            let formatted = if prefix.is_empty() {
                line
            } else {
                format!("{prefix}{line}")
            };
            let _ = file.write_all(formatted.as_bytes()).await;
            let _ = file.flush().await;
            written_offset = written_offset.saturating_add(formatted.len() as u64);
            let _ = tx.send((written_offset, formatted));
        }
    }
    if !line_buf.is_empty() {
        let mut tail = line_buf;
        if !tail.ends_with('\n') {
            tail.push('\n');
        }
        let _ = file.write_all(tail.as_bytes()).await;
        let _ = file.flush().await;
        written_offset = written_offset.saturating_add(tail.len() as u64);
        let _ = tx.send((written_offset, tail));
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
        PoolPlatform::Linux | PoolPlatform::Macos => "/",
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

    let normalized_url = if cache_base_url.ends_with('/') {
        cache_base_url.to_string()
    } else {
        format!("{cache_base_url}/")
    };
    env.insert("ACTIONS_CACHE_URL".to_string(), normalized_url.clone());
    env.insert("ACTIONS_RESULTS_URL".to_string(), normalized_url);
    env.insert("ACTIONS_RUNTIME_TOKEN".to_string(), runtime_token.to_string());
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
        PoolPlatform::Windows => vec![
            "cmd".to_string(),
            "/c".to_string(),
            "run.cmd".to_string(),
            "--jitconfig".to_string(),
            jit_config.to_string(),
        ],
        PoolPlatform::Linux | PoolPlatform::Macos => vec![
            "run.sh".to_string(),
            "--jitconfig".to_string(),
            jit_config.to_string(),
        ],
    }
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
}
