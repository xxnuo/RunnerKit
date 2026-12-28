use crate::budget::BudgetSnapshot;
use crate::cache_server::CacheStatus;
use crate::config::{FleetRole, PoolConfig};
use crate::github::QueuedJob;
use crate::matcher::job_matches_runner;
use crate::statedb::{now_ms, JobCounts, JobRecord, JobState};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{broadcast, Notify};

pub const MAX_HEARTBEAT_RECENT_JOBS: usize = 50;

pub fn host_os_name() -> String {
    std::env::consts::OS.to_string()
}

pub fn host_arch_name() -> String {
    match std::env::consts::ARCH {
        "x86_64" => "amd64".to_string(),
        "aarch64" => "arm64".to_string(),
        other => other.to_string(),
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum NodeHealth {
    Online,
    Stale,
    Offline,
}

impl NodeHealth {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Online => "online",
            Self::Stale => "stale",
            Self::Offline => "offline",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FleetPoolSnapshot {
    pub name: String,
    pub platform: String,
    #[serde(default)]
    pub oci_platform: String,
    pub image: String,
    pub labels: Vec<String>,
    pub cpus: u32,
    pub memory_mib: u64,
    pub active_slots: usize,
    pub max_concurrency: usize,
    pub toolchain_volume: String,
    #[serde(default)]
    pub auto_warmup: bool,
}

impl FleetPoolSnapshot {
    pub fn from_pool(pool: &PoolConfig, active_slots: usize) -> Self {
        Self {
            name: pool.name.clone(),
            platform: pool.resolved_platform().to_string(),
            oci_platform: pool.oci_platform(),
            image: pool.image.clone(),
            labels: pool.normalized_labels(),
            cpus: pool.cpus,
            memory_mib: pool.memory_mib,
            active_slots,
            max_concurrency: pool.max_concurrency,
            toolchain_volume: pool.toolchain_volume.clone(),
            auto_warmup: pool.auto_warmup,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeHeartbeatPayload {
    pub node_name: String,
    pub role: FleetRole,
    pub host_os: String,
    pub host_arch: String,
    #[serde(default = "default_version")]
    pub version: String,
    pub uptime_secs: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub advertise_url: Option<String>,
    pub budget: BudgetSnapshot,
    pub pools: Vec<FleetPoolSnapshot>,
    pub job_counts: JobCounts,
    #[serde(default)]
    pub recent_jobs: Vec<JobRecord>,
    pub cache: CacheStatus,
    #[serde(default)]
    pub sent_at_ms: i64,
}

fn default_version() -> String {
    env!("CARGO_PKG_VERSION").to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HeartbeatResponse {
    pub ok: bool,
    pub hub_node: String,
    pub server_time_ms: i64,
    #[serde(default)]
    pub wakeups: Vec<QueuedJob>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FleetNodeSnapshot {
    #[serde(flatten)]
    pub payload: NodeHeartbeatPayload,
    pub health: NodeHealth,
    pub is_local: bool,
    pub last_heartbeat_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterJobEntry {
    pub node_name: String,
    pub is_local: bool,
    pub job_id: u64,
    pub run_id: u64,
    pub repo: String,
    pub name: String,
    pub labels: Vec<String>,
    pub html_url: String,
    pub pool: String,
    pub container_id: Option<String>,
    pub runner_name: Option<String>,
    pub state: JobState,
    pub status: String,
    pub discovered_at_ms: i64,
    pub jit_issued_at_ms: Option<i64>,
    pub vm_started_at_ms: Option<i64>,
    pub finished_at_ms: Option<i64>,
    pub queue_ms: Option<u64>,
    pub vm_boot_ms: Option<u64>,
    pub duration_ms: Option<u64>,
    pub exit_code: Option<i64>,
    pub last_error: Option<String>,
    pub retry_count: u32,
}

impl ClusterJobEntry {
    pub fn from_record(node_name: &str, is_local: bool, rec: &JobRecord) -> Self {
        let queue_ms = match (rec.vm_started_at_ms, rec.discovered_at_ms) {
            (Some(started), discovered) if started >= discovered => {
                Some((started - discovered) as u64)
            }
            _ => None,
        };
        Self {
            node_name: node_name.to_string(),
            is_local,
            job_id: rec.job_id,
            run_id: rec.run_id,
            repo: rec.repo.clone(),
            name: rec.name.clone(),
            labels: rec.labels.clone(),
            html_url: rec.html_url.clone(),
            pool: rec.pool.clone(),
            container_id: rec.container_id.clone(),
            runner_name: rec.runner_name.clone(),
            status: job_state_key(&rec.state).to_string(),
            state: rec.state.clone(),
            discovered_at_ms: rec.discovered_at_ms,
            jit_issued_at_ms: rec.jit_issued_at_ms,
            vm_started_at_ms: rec.vm_started_at_ms,
            finished_at_ms: rec.finished_at_ms,
            queue_ms,
            vm_boot_ms: rec.vm_boot_ms,
            duration_ms: rec.duration_ms,
            exit_code: rec.exit_code,
            last_error: rec.last_error.clone(),
            retry_count: rec.retry_count,
        }
    }
}

pub fn job_state_key(state: &JobState) -> &'static str {
    match state {
        JobState::Queued => "queued",
        JobState::SlotOrBudgetFull => "waiting_slot",
        JobState::TransientRetry { .. } => "retrying",
        JobState::Dispatched => "dispatched",
        JobState::Running => "running",
        JobState::Completed => "completed",
        JobState::Failed => "failed",
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlatformCoverage {
    pub platform: String,
    pub node_count: usize,
    pub pool_count: usize,
    pub active_slots: usize,
    pub max_concurrency: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterSummary {
    pub total_nodes: usize,
    pub online_nodes: usize,
    pub stale_nodes: usize,
    pub offline_nodes: usize,
    pub total_vcpus: u32,
    pub allocated_vcpus: u32,
    pub total_memory_mib: u64,
    pub allocated_memory_mib: u64,
    pub active_vms: usize,
    pub total_jobs: usize,
    pub completed_jobs: usize,
    pub failed_jobs: usize,
    pub waiting_jobs: usize,
    pub vm_boot_p50_ms: Option<u64>,
    pub vm_boot_p95_ms: Option<u64>,
    pub platforms: Vec<PlatformCoverage>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeCacheSummary {
    pub node_name: String,
    pub health: NodeHealth,
    pub is_local: bool,
    pub total_bytes: u64,
    pub max_bytes: u64,
    pub entry_count: usize,
    pub hits: u64,
    pub misses: u64,
    pub hit_rate: f64,
    pub bytes_served: u64,
    pub bytes_stored: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterCacheSummary {
    pub total_bytes: u64,
    pub max_bytes: u64,
    pub entry_count: usize,
    pub hits: u64,
    pub misses: u64,
    pub hit_rate: f64,
    pub bytes_served: u64,
    pub bytes_stored: u64,
    pub nodes: Vec<NodeCacheSummary>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FleetOverview {
    pub generated_at_ms: i64,
    pub hub_node: String,
    pub hub_role: FleetRole,
    pub version: String,
    pub summary: ClusterSummary,
    pub nodes: Vec<FleetNodeSnapshot>,
    pub cache: ClusterCacheSummary,
    pub recent_jobs: Vec<ClusterJobEntry>,
}

struct StoredNode {
    payload: NodeHeartbeatPayload,
    is_local: bool,
    last_heartbeat_ms: i64,
}

struct RegistryInner {
    nodes: HashMap<String, StoredNode>,
    pending_wakeups: HashMap<String, VecDeque<QueuedJob>>,
}

#[derive(Clone)]
pub struct FleetRegistry {
    hub_node: String,
    hub_role: FleetRole,
    node_ttl_ms: i64,
    inner: Arc<Mutex<RegistryInner>>,
    events_tx: broadcast::Sender<()>,
}

impl FleetRegistry {
    pub fn new(hub_node: String, hub_role: FleetRole, node_ttl_secs: u64) -> Self {
        let (events_tx, _) = broadcast::channel(64);
        let ttl_secs = node_ttl_secs.max(1);
        Self {
            hub_node,
            hub_role,
            node_ttl_ms: (ttl_secs as i64).saturating_mul(1000),
            inner: Arc::new(Mutex::new(RegistryInner {
                nodes: HashMap::new(),
                pending_wakeups: HashMap::new(),
            })),
            events_tx,
        }
    }

    pub fn hub_node(&self) -> &str {
        &self.hub_node
    }

    pub fn hub_role(&self) -> FleetRole {
        self.hub_role
    }

    pub fn subscribe_events(&self) -> broadcast::Receiver<()> {
        self.events_tx.subscribe()
    }

    pub fn notify_changed(&self) {
        let _ = self.events_tx.send(());
    }

    pub fn set_local_node(&self, payload: NodeHeartbeatPayload) {
        self.upsert_node(payload, true, now_ms());
    }

    pub fn upsert_heartbeat(&self, payload: NodeHeartbeatPayload) {
        self.upsert_node(payload, false, now_ms());
    }

    pub fn upsert_node(&self, mut payload: NodeHeartbeatPayload, is_local: bool, ts_ms: i64) {
        self.upsert_node_inner(&mut payload, is_local, ts_ms);
        self.notify_changed();
    }

    pub fn upsert_local_if_quiet(&self, mut payload: NodeHeartbeatPayload, is_local: bool, ts_ms: i64) {
        self.upsert_node_inner(&mut payload, is_local, ts_ms);
    }

    fn upsert_node_inner(&self, payload: &mut NodeHeartbeatPayload, is_local: bool, ts_ms: i64) {
        if payload.recent_jobs.len() > MAX_HEARTBEAT_RECENT_JOBS {
            payload.recent_jobs.sort_by(|a, b| {
                b.discovered_at_ms
                    .cmp(&a.discovered_at_ms)
                    .then_with(|| b.job_id.cmp(&a.job_id))
            });
            payload.recent_jobs.truncate(MAX_HEARTBEAT_RECENT_JOBS);
        }
        if payload.sent_at_ms <= 0 {
            payload.sent_at_ms = ts_ms;
        }
        let key = payload.node_name.clone();
        let mut guard = self.inner.lock().unwrap();
        guard.nodes.insert(
            key,
            StoredNode {
                payload: payload.clone(),
                is_local,
                last_heartbeat_ms: ts_ms,
            },
        );
    }

    pub fn enqueue_wakeup_for_matching_workers(&self, job: QueuedJob) -> Vec<(String, String)> {
        self.enqueue_wakeup_for_matching_workers_at(job, now_ms())
    }

    pub fn enqueue_wakeup_for_matching_workers_at(
        &self,
        job: QueuedJob,
        ts_ms: i64,
    ) -> Vec<(String, String)> {
        let mut push_targets = Vec::new();
        let mut guard = self.inner.lock().unwrap();
        let matched_nodes: Vec<(String, Option<String>)> = guard
            .nodes
            .values()
            .filter(|n| !n.is_local)
            .filter(|n| self.compute_health(n, ts_ms) != NodeHealth::Offline)
            .filter(|n| {
                n.payload
                    .pools
                    .iter()
                    .any(|p| job_matches_runner(&job.labels, &p.labels))
            })
            .map(|n| (n.payload.node_name.clone(), n.payload.advertise_url.clone()))
            .collect();

        for (node_name, adv_url) in matched_nodes {
            let queue = guard
                .pending_wakeups
                .entry(node_name.clone())
                .or_default();
            if queue.len() >= 128 {
                queue.pop_front();
            }
            if !queue.iter().any(|existing| existing.id == job.id) {
                queue.push_back(job.clone());
            }
            if let Some(url) = adv_url
                .map(|s| s.trim().trim_end_matches('/').to_string())
                .filter(|s| !s.is_empty())
            {
                push_targets.push((node_name, url));
            }
        }
        push_targets
    }

    pub fn drain_wakeups(&self, node_name: &str) -> Vec<QueuedJob> {
        let mut guard = self.inner.lock().unwrap();
        let Some(queue) = guard.pending_wakeups.get_mut(node_name) else {
            return Vec::new();
        };
        queue.drain(..).collect()
    }

    fn compute_health(&self, node: &StoredNode, ts_ms: i64) -> NodeHealth {
        if node.is_local {
            return NodeHealth::Online;
        }
        let age_ms = ts_ms.saturating_sub(node.last_heartbeat_ms);
        let stale_after_ms = (self.node_ttl_ms / 2).max(1);
        if age_ms < stale_after_ms {
            NodeHealth::Online
        } else if age_ms < self.node_ttl_ms {
            NodeHealth::Stale
        } else {
            NodeHealth::Offline
        }
    }

    pub fn nodes(&self, ts_ms: i64) -> Vec<FleetNodeSnapshot> {
        let guard = self.inner.lock().unwrap();
        let mut out: Vec<FleetNodeSnapshot> = guard
            .nodes
            .values()
            .map(|n| FleetNodeSnapshot {
                payload: n.payload.clone(),
                health: self.compute_health(n, ts_ms),
                is_local: n.is_local,
                last_heartbeat_ms: n.last_heartbeat_ms,
            })
            .collect();
        out.sort_by(|a, b| {
            b.is_local
                .cmp(&a.is_local)
                .then_with(|| a.payload.node_name.cmp(&b.payload.node_name))
        });
        out
    }

    pub fn find_node(&self, node_name: &str, ts_ms: i64) -> Option<FleetNodeSnapshot> {
        let guard = self.inner.lock().unwrap();
        guard.nodes.get(node_name).map(|n| FleetNodeSnapshot {
            payload: n.payload.clone(),
            health: self.compute_health(n, ts_ms),
            is_local: n.is_local,
            last_heartbeat_ms: n.last_heartbeat_ms,
        })
    }

    pub fn jobs(
        &self,
        limit: usize,
        node_filter: Option<&str>,
        status_filter: Option<&str>,
    ) -> Vec<ClusterJobEntry> {
        let node_filter = node_filter
            .map(str::trim)
            .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"));
        let status_filter = status_filter
            .map(str::trim)
            .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"));

        let guard = self.inner.lock().unwrap();
        let mut out = Vec::new();
        for node in guard.nodes.values() {
            if let Some(nf) = node_filter {
                if !node.payload.node_name.eq_ignore_ascii_case(nf) {
                    continue;
                }
            }
            for rec in &node.payload.recent_jobs {
                let entry = ClusterJobEntry::from_record(&node.payload.node_name, node.is_local, rec);
                if let Some(sf) = status_filter {
                    if !entry.status.eq_ignore_ascii_case(sf) {
                        continue;
                    }
                }
                out.push(entry);
            }
        }
        out.sort_by(|a, b| {
            b.discovered_at_ms
                .cmp(&a.discovered_at_ms)
                .then_with(|| b.job_id.cmp(&a.job_id))
        });
        if limit > 0 && out.len() > limit {
            out.truncate(limit);
        }
        out
    }

    pub fn cache_summary(&self, ts_ms: i64) -> ClusterCacheSummary {
        let nodes = self.nodes(ts_ms);
        build_cache_summary(&nodes)
    }

    pub fn overview(&self, ts_ms: i64) -> FleetOverview {
        let nodes = self.nodes(ts_ms);
        let cache = build_cache_summary(&nodes);

        let mut online_nodes = 0usize;
        let mut stale_nodes = 0usize;
        let mut offline_nodes = 0usize;
        let mut total_vcpus = 0u32;
        let mut allocated_vcpus = 0u32;
        let mut total_memory_mib = 0u64;
        let mut allocated_memory_mib = 0u64;
        let mut active_vms = 0usize;
        let mut total_jobs = 0usize;
        let mut completed_jobs = 0usize;
        let mut failed_jobs = 0usize;
        let mut waiting_jobs = 0usize;
        let mut boot_samples: Vec<u64> = Vec::new();
        let mut platform_map: BTreeMap<String, PlatformCoverage> = BTreeMap::new();
        let mut all_jobs: Vec<ClusterJobEntry> = Vec::new();

        for node in &nodes {
            match node.health {
                NodeHealth::Online => online_nodes += 1,
                NodeHealth::Stale => stale_nodes += 1,
                NodeHealth::Offline => offline_nodes += 1,
            }
            if node.health != NodeHealth::Offline {
                total_vcpus = total_vcpus.saturating_add(node.payload.budget.max_vcpus);
                allocated_vcpus =
                    allocated_vcpus.saturating_add(node.payload.budget.allocated_vcpus);
                total_memory_mib =
                    total_memory_mib.saturating_add(node.payload.budget.max_memory_mib);
                allocated_memory_mib =
                    allocated_memory_mib.saturating_add(node.payload.budget.allocated_memory_mib);
                active_vms = active_vms
                    .saturating_add(node.payload.job_counts.running)
                    .saturating_add(node.payload.job_counts.dispatched);
            }
            total_jobs = total_jobs.saturating_add(node.payload.job_counts.total);
            completed_jobs = completed_jobs.saturating_add(node.payload.job_counts.completed);
            failed_jobs = failed_jobs.saturating_add(node.payload.job_counts.failed);
            waiting_jobs = waiting_jobs.saturating_add(node.payload.job_counts.waiting_slot);

            let node_host_plat = format!("{}/{}", node.payload.host_os, node.payload.host_arch);
            let mut seen_node_plats: BTreeMap<String, ()> = BTreeMap::new();
            if node.payload.pools.is_empty() {
                let entry = platform_map
                    .entry(node_host_plat.clone())
                    .or_insert(PlatformCoverage {
                        platform: node_host_plat,
                        node_count: 0,
                        pool_count: 0,
                        active_slots: 0,
                        max_concurrency: 0,
                    });
                if node.health != NodeHealth::Offline {
                    entry.node_count += 1;
                }
            } else {
                for pool in &node.payload.pools {
                    let plat = if pool.oci_platform.trim().is_empty() {
                        format!("{}/{}", pool.platform, node.payload.host_arch)
                    } else {
                        pool.oci_platform.clone()
                    };
                    let entry = platform_map
                        .entry(plat.clone())
                        .or_insert(PlatformCoverage {
                            platform: plat.clone(),
                            node_count: 0,
                            pool_count: 0,
                            active_slots: 0,
                            max_concurrency: 0,
                        });
                    if node.health != NodeHealth::Offline {
                        if seen_node_plats.insert(plat, ()).is_none() {
                            entry.node_count += 1;
                        }
                        entry.pool_count += 1;
                        entry.active_slots = entry.active_slots.saturating_add(pool.active_slots);
                        entry.max_concurrency =
                            entry.max_concurrency.saturating_add(pool.max_concurrency);
                    }
                }
            }

            for rec in &node.payload.recent_jobs {
                if let Some(boot_ms) = rec.vm_boot_ms {
                    boot_samples.push(boot_ms);
                }
                all_jobs.push(ClusterJobEntry::from_record(
                    &node.payload.node_name,
                    node.is_local,
                    rec,
                ));
            }
        }

        boot_samples.sort_unstable();
        let vm_boot_p50_ms = percentile(&boot_samples, 0.50);
        let vm_boot_p95_ms = percentile(&boot_samples, 0.95);

        all_jobs.sort_by(|a, b| {
            b.discovered_at_ms
                .cmp(&a.discovered_at_ms)
                .then_with(|| b.job_id.cmp(&a.job_id))
        });
        all_jobs.truncate(25);

        FleetOverview {
            generated_at_ms: ts_ms,
            hub_node: self.hub_node.clone(),
            hub_role: self.hub_role,
            version: env!("CARGO_PKG_VERSION").to_string(),
            summary: ClusterSummary {
                total_nodes: nodes.len(),
                online_nodes,
                stale_nodes,
                offline_nodes,
                total_vcpus,
                allocated_vcpus,
                total_memory_mib,
                allocated_memory_mib,
                active_vms,
                total_jobs,
                completed_jobs,
                failed_jobs,
                waiting_jobs,
                vm_boot_p50_ms,
                vm_boot_p95_ms,
                platforms: platform_map.into_values().collect(),
            },
            nodes,
            cache,
            recent_jobs: all_jobs,
        }
    }
}

fn build_cache_summary(nodes: &[FleetNodeSnapshot]) -> ClusterCacheSummary {
    let mut total_bytes = 0u64;
    let mut max_bytes = 0u64;
    let mut entry_count = 0usize;
    let mut hits = 0u64;
    let mut misses = 0u64;
    let mut bytes_served = 0u64;
    let mut bytes_stored = 0u64;
    let mut per_node = Vec::with_capacity(nodes.len());

    for n in nodes {
        let c = &n.payload.cache;
        total_bytes = total_bytes.saturating_add(c.total_bytes);
        max_bytes = max_bytes.saturating_add(c.max_bytes);
        entry_count = entry_count.saturating_add(c.entry_count);
        hits = hits.saturating_add(c.hits);
        misses = misses.saturating_add(c.misses);
        bytes_served = bytes_served.saturating_add(c.bytes_served);
        bytes_stored = bytes_stored.saturating_add(c.bytes_stored);
        per_node.push(NodeCacheSummary {
            node_name: n.payload.node_name.clone(),
            health: n.health,
            is_local: n.is_local,
            total_bytes: c.total_bytes,
            max_bytes: c.max_bytes,
            entry_count: c.entry_count,
            hits: c.hits,
            misses: c.misses,
            hit_rate: c.hit_rate,
            bytes_served: c.bytes_served,
            bytes_stored: c.bytes_stored,
        });
    }

    let total_lookups = hits.saturating_add(misses);
    let hit_rate = if total_lookups == 0 {
        0.0
    } else {
        hits as f64 / total_lookups as f64
    };

    ClusterCacheSummary {
        total_bytes,
        max_bytes,
        entry_count,
        hits,
        misses,
        hit_rate,
        bytes_served,
        bytes_stored,
        nodes: per_node,
    }
}

pub fn percentile(sorted: &[u64], pct: f64) -> Option<u64> {
    if sorted.is_empty() {
        return None;
    }
    let clamped = pct.clamp(0.0, 1.0);
    if clamped == 0.0 {
        return sorted.first().copied();
    }
    let rank = (sorted.len() as f64 * clamped).ceil() as usize;
    let idx = rank.saturating_sub(1).min(sorted.len() - 1);
    sorted.get(idx).copied()
}

pub fn spawn_hub_wakeup_push(
    targets: Vec<(String, String)>,
    job: QueuedJob,
    fleet_token: Option<String>,
) {
    if targets.is_empty() {
        return;
    }
    let Ok(client) = Client::builder().timeout(Duration::from_secs(3)).build() else {
        return;
    };
    for (node_name, base_url) in targets {
        let client = client.clone();
        let job = job.clone();
        let token = fleet_token.clone();
        tokio::spawn(async move {
            let url = format!("{}/api/v1/fleet/wakeup", base_url.trim_end_matches('/'));
            let mut req = client.post(&url).json(&job);
            if let Some(tok) = token {
                req = req.bearer_auth(tok);
            }
            match req.send().await {
                Ok(resp) if resp.status().is_success() => {
                    tracing::debug!("[fleet-hub] pushed wakeup for job #{} to {}", job.id, node_name);
                }
                Ok(resp) => {
                    tracing::debug!(
                        "[fleet-hub] wakeup push to {node_name} returned HTTP {} (will deliver on heartbeat)",
                        resp.status()
                    );
                }
                Err(err) => {
                    tracing::debug!(
                        "[fleet-hub] wakeup push to {node_name} failed: {err} (will deliver on heartbeat)"
                    );
                }
            }
        });
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn run_worker_heartbeat_loop<F>(
    hub_url: String,
    token: Option<String>,
    interval_secs: u64,
    build_snapshot: F,
    high_prio_queue: Arc<Mutex<VecDeque<QueuedJob>>>,
    scheduler_wakeup: Arc<Notify>,
    change_notify: Arc<Notify>,
    shutdown: Arc<Notify>,
) where
    F: Fn() -> Option<NodeHeartbeatPayload> + Send + Sync + 'static,
{
    let client = match Client::builder().timeout(Duration::from_secs(5)).build() {
        Ok(c) => c,
        Err(err) => {
            tracing::error!("[fleet-worker] failed to build HTTP client: {err}");
            return;
        }
    };
    let endpoint = format!("{}/api/v1/fleet/heartbeat", hub_url.trim_end_matches('/'));
    let interval = Duration::from_secs(interval_secs.max(1));

    loop {
        if let Some(payload) = build_snapshot() {
            let mut req = client.post(&endpoint).json(&payload);
            if let Some(tok) = token.as_deref() {
                req = req.bearer_auth(tok);
            }
            match req.send().await {
                Ok(resp) if resp.status().is_success() => {
                    if let Ok(hb_resp) = resp.json::<HeartbeatResponse>().await {
                        if !hb_resp.wakeups.is_empty() {
                            let mut q = high_prio_queue.lock().unwrap();
                            for job in hb_resp.wakeups {
                                if !q.iter().any(|existing| existing.id == job.id) {
                                    q.push_back(job);
                                }
                            }
                            drop(q);
                            scheduler_wakeup.notify_one();
                        }
                    }
                }
                Ok(resp) => {
                    tracing::warn!(
                        "[fleet-worker] heartbeat to {endpoint} rejected with HTTP {}",
                        resp.status()
                    );
                }
                Err(err) => {
                    tracing::warn!("[fleet-worker] heartbeat to {endpoint} failed: {err}");
                }
            }
        }

        tokio::select! {
            _ = shutdown.notified() => break,
            _ = change_notify.notified() => {
                // Brief coalescing window so rapid state transitions batch into one heartbeat.
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            _ = tokio::time::sleep(interval) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_payload(name: &str, os: &str, arch: &str, vcpus: u32, boots: Vec<u64>) -> NodeHeartbeatPayload {
        let recent_jobs = boots
            .into_iter()
            .enumerate()
            .map(|(i, b)| JobRecord {
                job_id: (i as u64) + 1,
                run_id: 1,
                repo: "org/repo".into(),
                name: format!("job-{i}"),
                labels: vec!["self-hosted".into(), os.into(), arch.into()],
                html_url: String::new(),
                pool: "p1".into(),
                container_id: None,
                runner_name: None,
                state: JobState::Completed,
                discovered_at_ms: 1000 + i as i64,
                jit_issued_at_ms: Some(1010 + i as i64),
                vm_started_at_ms: Some(1050 + i as i64),
                finished_at_ms: Some(2000 + i as i64),
                vm_boot_ms: Some(b),
                duration_ms: Some(950),
                exit_code: Some(0),
                log_path: None,
                last_error: None,
                retry_count: 0,
                next_retry_at_ms: None,
            })
            .collect();

        NodeHeartbeatPayload {
            node_name: name.into(),
            role: FleetRole::Worker,
            host_os: os.into(),
            host_arch: arch.into(),
            version: "0.2.0".into(),
            uptime_secs: 42,
            advertise_url: Some("http://127.0.0.1:9999".into()),
            budget: BudgetSnapshot {
                max_vcpus: vcpus,
                allocated_vcpus: 2,
                max_memory_mib: 8192,
                allocated_memory_mib: 2048,
                reserve_memory_mib: 1024,
                host: crate::budget::HostResources {
                    total_cpus: vcpus,
                    total_memory_mib: 16384,
                    available_memory_mib: 10240,
                },
                pool_active: HashMap::new(),
            },
            pools: vec![FleetPoolSnapshot {
                name: "p1".into(),
                platform: os.into(),
                oci_platform: format!("{os}/{arch}"),
                image: "img:latest".into(),
                labels: vec!["self-hosted".into(), os.into(), arch.into()],
                cpus: 2,
                memory_mib: 2048,
                active_slots: 1,
                max_concurrency: 2,
                toolchain_volume: "vol".into(),
                auto_warmup: true,
            }],
            job_counts: JobCounts {
                total: 2,
                running: 1,
                dispatched: 0,
                waiting_slot: 0,
                retrying: 0,
                completed: 1,
                failed: 0,
            },
            recent_jobs,
            cache: CacheStatus {
                root_dir: "/cache".into(),
                max_gb: 10,
                max_bytes: 10 * 1024 * 1024 * 1024,
                total_bytes: 1024,
                entry_count: 2,
                hits: 8,
                misses: 2,
                hit_rate: 0.8,
                bytes_served: 4096,
                bytes_stored: 2048,
            },
            sent_at_ms: 1000,
        }
    }

    #[test]
    fn registry_aggregates_health_percentiles_and_wakeups() {
        let reg = FleetRegistry::new("hub".into(), FleetRole::Hub, 10);
        reg.upsert_node(sample_payload("linux-01", "linux", "amd64", 8, vec![200, 300]), true, 10_000);
        reg.upsert_node(sample_payload("mac-01", "darwin", "arm64", 12, vec![100, 500]), false, 10_000);

        let ov = reg.overview(12_000);
        assert_eq!(ov.summary.online_nodes, 2);
        assert_eq!(ov.summary.total_vcpus, 20);
        assert_eq!(ov.summary.allocated_vcpus, 4);
        assert_eq!(ov.summary.vm_boot_p50_ms, Some(200));
        assert_eq!(ov.summary.vm_boot_p95_ms, Some(500));
        assert_eq!(ov.summary.platforms.len(), 2);
        assert!((ov.cache.hit_rate - 0.8).abs() < 1e-6);

        let targets = reg.enqueue_wakeup_for_matching_workers_at(
            QueuedJob {
                id: 77,
                run_id: 1,
                repo: "org/repo".into(),
                name: "mac-build".into(),
                labels: vec!["self-hosted".into(), "darwin".into(), "arm64".into()],
                html_url: String::new(),
            },
            12_000,
        );
        assert_eq!(targets.len(), 1);
        assert_eq!(targets[0].0, "mac-01");
        assert_eq!(reg.drain_wakeups("mac-01").len(), 1);
        assert!(reg.drain_wakeups("mac-01").is_empty());

        // After 6s -> stale, after 11s -> offline; local node stays online.
        assert_eq!(reg.find_node("mac-01", 16_000).unwrap().health, NodeHealth::Stale);
        assert_eq!(reg.find_node("mac-01", 21_000).unwrap().health, NodeHealth::Offline);
        assert_eq!(reg.find_node("linux-01", 21_000).unwrap().health, NodeHealth::Online);
    }
}
