use crate::budget::{HostProbeFn, ResourceBudget};
use crate::cache_server::{cache_router, CacheServerState};
use crate::config::{FleetRole, PoolConfig, RunnerKitConfig, RuntimePaths};
use crate::control::{bind_control_listener, control_router, ControlState};
use crate::dashboard::{dashboard_router, DashboardState, LocalNodeSource, LocalSource};
use crate::fleet::{run_worker_heartbeat_loop, FleetRegistry};
use crate::github::{GitHubClient, QueuedJob};
use crate::matcher::matching_pools;
use crate::oskit_runner::{LogHub, OskitRunner, PoolWarmupState};
use crate::statedb::{now_ms, ClaimDecision, StateDb, DEFAULT_MAX_RETAINED_JOBS};
use crate::webhook::{webhook_router, WebhookRepoFilter, WebhookState};
use anyhow::{bail, Result};
use futures_util::stream::{FuturesUnordered, StreamExt};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, watch, Notify, Semaphore};
use tokio::task::{Id as TaskId, JoinSet};

const DEFERRED_JOB_TTL: Duration = Duration::from_secs(600);
const MAX_DEFERRED_JOBS: usize = 256;
const JIT_DISPATCH_CONCURRENCY: usize = 16;
const POOL_PREPARE_CONCURRENCY: usize = 4;

struct DeferredJob {
    job: QueuedJob,
    first_deferred_at: Instant,
}

/// Deficit Round-Robin (DRR) fair deferred job queue bucketed by repository.
/// Prevents a single repository flooding matrix jobs from starving other repositories,
/// while preserving per-repo FIFO order, TTL expiry, bounded capacity, and poll reconciliation.
pub struct DrrDeferredQueue {
    buckets: HashMap<String, VecDeque<DeferredJob>>,
    active_repos: VecDeque<String>,
    deficits: HashMap<String, u32>,
    job_ids: HashSet<u64>,
    max_jobs: usize,
    ttl: Duration,
}

impl DrrDeferredQueue {
    pub fn new(max_jobs: usize, ttl: Duration) -> Self {
        Self {
            buckets: HashMap::new(),
            active_repos: VecDeque::new(),
            deficits: HashMap::new(),
            job_ids: HashSet::new(),
            max_jobs,
            ttl,
        }
    }

    pub fn len(&self) -> usize {
        self.job_ids.len()
    }

    pub fn is_empty(&self) -> bool {
        self.job_ids.is_empty()
    }

    pub fn push(&mut self, job: QueuedJob, first_deferred_at: Instant) -> bool {
        if self.job_ids.len() >= self.max_jobs || !self.job_ids.insert(job.id) {
            return false;
        }
        let repo = job.repo.clone();
        let entry = self.buckets.entry(repo.clone()).or_default();
        if entry.is_empty() {
            self.active_repos.push_back(repo.clone());
            self.deficits.entry(repo).or_insert(0);
        }
        entry.push_back(DeferredJob {
            job,
            first_deferred_at,
        });
        true
    }

    /// Removes expired deferred jobs (beyond `ttl`) and jobs that are no longer queued
    /// according to authoritative per-repo poll snapshots.
    pub fn prune_and_reconcile(
        &mut self,
        now: Instant,
        polled_repo_queued_ids: &HashMap<String, HashSet<u64>>,
    ) -> usize {
        let mut dropped = 0usize;
        let mut kept_repos = VecDeque::with_capacity(self.active_repos.len());
        while let Some(repo) = self.active_repos.pop_front() {
            let live_ids = polled_repo_queued_ids.get(&repo);
            let mut keep_repo = false;
            if let Some(bucket) = self.buckets.get_mut(&repo) {
                let mut retained = VecDeque::with_capacity(bucket.len());
                while let Some(dj) = bucket.pop_front() {
                    let expired = now.saturating_duration_since(dj.first_deferred_at) > self.ttl;
                    let reconciled_away = live_ids
                        .map(|ids| !ids.contains(&dj.job.id))
                        .unwrap_or(false);
                    if expired || reconciled_away {
                        self.job_ids.remove(&dj.job.id);
                        dropped += 1;
                    } else {
                        retained.push_back(dj);
                    }
                }
                if retained.is_empty() {
                    self.buckets.remove(&repo);
                    self.deficits.remove(&repo);
                } else {
                    *bucket = retained;
                    keep_repo = true;
                }
            }
            if keep_repo {
                kept_repos.push_back(repo);
            }
        }
        self.active_repos = kept_repos;
        dropped
    }

    /// Pops the next job in Deficit Round-Robin order (quantum = 1 per repo round).
    pub fn pop_next(&mut self) -> Option<(QueuedJob, Instant)> {
        const QUANTUM: u32 = 1;
        while let Some(repo) = self.active_repos.pop_front() {
            let deficit = self.deficits.entry(repo.clone()).or_insert(0);
            *deficit = deficit.saturating_add(QUANTUM);
            if *deficit == 0 {
                self.active_repos.push_back(repo);
                continue;
            }
            let popped = self.buckets.get_mut(&repo).and_then(VecDeque::pop_front);
            let still_has_items = self
                .buckets
                .get(&repo)
                .map(|b| !b.is_empty())
                .unwrap_or(false);
            if still_has_items {
                *deficit = deficit.saturating_sub(1);
                self.active_repos.push_back(repo);
            } else {
                self.buckets.remove(&repo);
                self.deficits.remove(&repo);
            }
            if let Some(dj) = popped {
                self.job_ids.remove(&dj.job.id);
                return Some((dj.job, dj.first_deferred_at));
            }
        }
        None
    }

    /// Drains all queued jobs in fair DRR interleaved order across repositories.
    pub fn drain_fair(&mut self) -> Vec<(QueuedJob, Instant)> {
        let mut out = Vec::with_capacity(self.job_ids.len());
        while let Some(item) = self.pop_next() {
            out.push(item);
        }
        out
    }
}

#[derive(Debug, Clone, Default)]
pub struct RunOptions {
    pub once: bool,
    pub dry_run: bool,
    pub dashboard_listen: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct BoundAddrs {
    pub cache_addr: String,
    pub cache_token: Option<String>,
    pub webhook_addr: Option<String>,
    pub control_endpoint: String,
    pub dashboard_addr: Option<String>,
}

/// Builds a collision-resistant GitHub runner name (<= 64 chars) preserving the full `job_id`.
pub fn format_runner_name(node_name: &str, pool_name: &str, job_id: u64) -> String {
    let suffix = format!("-{job_id}");
    let prefix = format!("rk-{node_name}-{pool_name}");
    let max_prefix = 64usize.saturating_sub(suffix.len());
    let truncated: String = prefix.chars().take(max_prefix).collect();
    format!("{truncated}{suffix}")
}

async fn wait_for_shutdown(mut rx: watch::Receiver<bool>) {
    while !*rx.borrow() {
        if rx.changed().await.is_err() {
            break;
        }
    }
}

pub async fn run_daemon(cfg: RunnerKitConfig, paths: RuntimePaths, opts: RunOptions) -> Result<()> {
    let shutdown_notify = Arc::new(Notify::new());
    let sn = shutdown_notify.clone();
    tokio::spawn(async move {
        shutdown_signal().await;
        sn.notify_waiters();
        sn.notify_one();
    });
    run_daemon_with_hooks(cfg, paths, opts, None, None, shutdown_notify, None).await
}

#[allow(clippy::too_many_arguments)]
pub async fn run_daemon_with_hooks(
    cfg: RunnerKitConfig,
    paths: RuntimePaths,
    opts: RunOptions,
    github_override: Option<GitHubClient>,
    probe_override: Option<HostProbeFn>,
    shutdown: Arc<Notify>,
    ready_tx: Option<tokio::sync::oneshot::Sender<BoundAddrs>>,
) -> Result<()> {
    let (shutdown_tx, mut main_shutdown_rx) = tokio::sync::watch::channel(false);
    {
        let sw = shutdown.clone();
        let tx = shutdown_tx.clone();
        tokio::spawn(async move {
            sw.notified().await;
            let _ = tx.send(true);
        });
    }
    paths.ensure_dirs()?;
    let started_at = Instant::now();
    let db = StateDb::open(&paths.state_db)?
        .with_job_retention(DEFAULT_MAX_RETAINED_JOBS, Some(paths.job_logs_dir.clone()));
    let _ = db.prune_old_jobs(DEFAULT_MAX_RETAINED_JOBS, Some(&paths.job_logs_dir));

    // 1. Recover any crashed in-flight jobs and reap orphan OSKit VMs.
    let recovered = db.recover_interrupted_jobs(now_ms())?;
    if recovered > 0 {
        tracing::warn!(
            "[runnerkit:{}] marked {recovered} interrupted job(s) from prior crash as failed",
            cfg.node.name
        );
    }

    // Generate or load shared HMAC secret for L2 cache authentication.
    let cache_secret: Vec<u8> = cfg
        .node
        .resolve_cache_auth_secret()
        .unwrap_or_else(|| {
            format!(
                "{}{}",
                uuid::Uuid::new_v4().simple(),
                uuid::Uuid::new_v4().simple()
            )
        })
        .into_bytes();

    let log_hub = LogHub::new();
    let oskit = OskitRunner::connect(
        cfg.node.oskit_endpoint.as_deref(),
        cfg.node.name.clone(),
        paths.clone(),
        log_hub.clone(),
    )?
    .with_cache_auth_secret(cache_secret.clone());

    let warmup_states: Arc<Mutex<HashMap<String, PoolWarmupState>>> =
        Arc::new(Mutex::new(HashMap::new()));

    if !opts.dry_run {
        match oskit.reap_orphan_vms().await {
            Ok(0) => {}
            Ok(n) => tracing::info!(
                "[runnerkit:{}] startup orphan reap removed {n} VM(s)",
                cfg.node.name
            ),
            Err(err) => tracing::warn!(
                "[runnerkit:{}] startup orphan reap warning: {err}",
                cfg.node.name
            ),
        }

        let mut retry_pools: Vec<PoolConfig> = Vec::new();
        let prep_sem = Arc::new(Semaphore::new(POOL_PREPARE_CONCURRENCY));
        let mut prep_futs = FuturesUnordered::new();
        for pool in &cfg.pools {
            let oskit_p = oskit.clone();
            let pool_c = pool.clone();
            let sem = prep_sem.clone();
            prep_futs.push(async move {
                let _permit = sem.acquire_owned().await.ok();
                let res = oskit_p.prepare_pool(&pool_c).await;
                (pool_c, res)
            });
        }
        while let Some((pool, res)) = prep_futs.next().await {
            match res {
                Ok(ws) => {
                    let needs_retry = pool.auto_warmup && !ws.ready;
                    warmup_states
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .insert(pool.name.clone(), ws);
                    if needs_retry {
                        retry_pools.push(pool);
                    }
                }
                Err(err) => {
                    tracing::warn!(
                        "[pool:{}] prepare warning (will retry in background): {err}",
                        pool.name
                    );
                    warmup_states
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .insert(
                            pool.name.clone(),
                            PoolWarmupState {
                                ready: false,
                                last_error: Some(err.to_string()),
                            },
                        );
                    if pool.auto_warmup {
                        retry_pools.push(pool);
                    }
                }
            }
        }

        if !retry_pools.is_empty() && !opts.once {
            let oskit_bg = oskit.clone();
            let ws_bg = warmup_states.clone();
            let mut stop_rx = shutdown_tx.subscribe();
            tokio::spawn(async move {
                let mut pending = retry_pools;
                let mut backoff_secs = 15u64;
                while !pending.is_empty() {
                    tokio::select! {
                        res = stop_rx.changed() => {
                            if res.is_err() || *stop_rx.borrow() {
                                break;
                            }
                        }
                        _ = tokio::time::sleep(Duration::from_secs(backoff_secs)) => {}
                    }
                    let mut still_pending = Vec::new();
                    for pool in pending {
                        match oskit_bg.prepare_pool(&pool).await {
                            Ok(ws) => {
                                let ok = ws.ready;
                                ws_bg
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner())
                                    .insert(pool.name.clone(), ws);
                                if !ok {
                                    still_pending.push(pool);
                                }
                            }
                            Err(err) => {
                                ws_bg.lock().unwrap_or_else(|e| e.into_inner()).insert(
                                    pool.name.clone(),
                                    PoolWarmupState {
                                        ready: false,
                                        last_error: Some(err.to_string()),
                                    },
                                );
                                still_pending.push(pool);
                            }
                        }
                    }
                    pending = still_pending;
                    backoff_secs = (backoff_secs.saturating_mul(2)).min(300);
                }
            });
        }
    }

    let gh = match github_override {
        Some(client) => client,
        None => GitHubClient::new(cfg.github.clone()).await?,
    };

    let wakeup = Arc::new(Notify::new());
    let fleet_change_notify = Arc::new(Notify::new());
    let draining = Arc::new(AtomicBool::new(false));
    let (warmup_trigger_tx, mut warmup_trigger_rx) = mpsc::channel::<String>(32);
    let running_cancels: Arc<Mutex<HashMap<u64, watch::Sender<bool>>>> =
        Arc::new(Mutex::new(HashMap::new()));
    let budget = match probe_override {
        Some(probe) => ResourceBudget::with_probe(&cfg.node, wakeup.clone(), probe),
        None => ResourceBudget::from_node(&cfg.node, wakeup.clone()),
    };
    let high_prio_queue: Arc<Mutex<VecDeque<QueuedJob>>> = Arc::new(Mutex::new(VecDeque::new()));
    let pools_arc = Arc::new(cfg.pools.clone());
    let fleet_registry = FleetRegistry::new(
        cfg.node.name.clone(),
        cfg.fleet.role,
        cfg.fleet.node_ttl_secs,
    );
    let fleet_token = cfg.fleet.resolve_token();
    if matches!(cfg.fleet.role, FleetRole::Hub | FleetRole::Worker) && fleet_token.is_none() {
        tracing::warn!(
            "[runnerkit:{}] fleet role is {} but env var {} is empty; internal fleet endpoints will reject requests (401)",
            cfg.node.name,
            cfg.fleet.role,
            cfg.fleet.token_env_name()
        );
    }
    let (admin_token_required, admin_token) = cfg.dashboard.resolved_admin_token();

    // 2. Start L2 actions/cache HTTP server (with HMAC JWT + SAS URL authentication + optional pull-through).
    let cache_listener = TcpListener::bind(&cfg.node.cache_listen_addr).await?;
    let cache_local_addr = cache_listener.local_addr()?;
    let cache_advertise_url = format!(
        "http://{}:{}",
        cfg.node.cache_advertise_host,
        cache_local_addr.port()
    );
    let cache_state = CacheServerState::new_with_auth(
        db.clone(),
        paths.actions_cache_dir.clone(),
        cfg.node.local_actions_cache_max_gb,
        cache_advertise_url.clone(),
        cache_secret,
    )?
    .with_pull_through(
        cfg.node.cache_pull_through,
        cfg.fleet.hub_url.clone(),
        fleet_token.clone(),
    );
    cache_state.spawn_background_gc(shutdown_tx.subscribe());
    let cache_shutdown_rx = shutdown_tx.subscribe();
    let cache_router = cache_router(cache_state.clone());
    tokio::spawn(async move {
        let _ = axum::serve(cache_listener, cache_router)
            .with_graceful_shutdown(wait_for_shutdown(cache_shutdown_rx))
            .await;
    });

    // 3. Start optional GitHub Webhook receiver.
    let mut bound_webhook_addr: Option<String> = None;
    if let Some(listen_addr) = cfg
        .github
        .webhook_listen_addr
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let secret_env = cfg
            .github
            .webhook_secret_env
            .as_deref()
            .unwrap_or("RUNNERKIT_WEBHOOK_SECRET");
        let secret = std::env::var(secret_env).unwrap_or_default();
        if secret.is_empty() {
            bail!("webhook_listen_addr is set, but secret env var {secret_env} is empty or unset");
        }
        let listener = TcpListener::bind(listen_addr).await?;
        let local = listener.local_addr()?;
        bound_webhook_addr = Some(local.to_string());
        let mut wh_state = WebhookState::new(secret, high_prio_queue.clone(), wakeup.clone())
            .with_repo_filter(WebhookRepoFilter::from_github_config(&cfg.github));
        if cfg.fleet.role == FleetRole::Hub {
            let reg_cb = fleet_registry.clone();
            let tok_cb = fleet_token.clone();
            wh_state = wh_state.with_on_queued(Arc::new(move |job| {
                let _ = reg_cb.dispatch_webhook_wakeup(job, tok_cb.clone());
            }));
        }
        let wh_shutdown_rx = shutdown_tx.subscribe();
        tokio::spawn(async move {
            let _ = axum::serve(listener, webhook_router(wh_state))
                .with_graceful_shutdown(wait_for_shutdown(wh_shutdown_rx))
                .await;
        });
        tracing::info!(
            "[runnerkit:{}] webhook listening on http://{local}/webhook/github",
            cfg.node.name
        );
    }

    // 4. Start local control API (Unix socket / TCP / Windows Named Pipe).
    let control_ep_str = cfg.control_endpoint_str(&paths);
    let control_listener = bind_control_listener(&control_ep_str).await?;
    let bound_control_ep = control_listener.endpoint_str();
    let control_state = ControlState {
        node_name: cfg.node.name.clone(),
        started_at,
        pools: pools_arc.clone(),
        warmup_states: warmup_states.clone(),
        budget: budget.clone(),
        db: db.clone(),
        cache: cache_state.clone(),
        log_hub: log_hub.clone(),
        paths: paths.clone(),
        cache_listen_addr: cache_local_addr.to_string(),
        webhook_listen_addr: bound_webhook_addr.clone(),
        draining: draining.clone(),
        warmup_trigger_tx: warmup_trigger_tx.clone(),
        running_cancels: running_cancels.clone(),
        scheduler_wakeup: wakeup.clone(),
        fleet_change_notify: fleet_change_notify.clone(),
    };
    let ctrl_shutdown_rx = shutdown_tx.subscribe();
    tokio::spawn(async move {
        let _ = control_listener
            .serve(
                control_router(control_state),
                wait_for_shutdown(ctrl_shutdown_rx),
            )
            .await;
    });

    // 5. Start optional Web Dashboard & Fleet Hub/Worker HTTP server.
    let mut local_source = LocalNodeSource {
        node_name: cfg.node.name.clone(),
        role: cfg.fleet.role,
        started_at,
        advertise_url: cfg.fleet.advertise_url.clone(),
        pools: pools_arc.clone(),
        warmup_states: warmup_states.clone(),
        budget: budget.clone(),
        db: db.clone(),
        cache: cache_state.clone(),
        log_hub: log_hub.clone(),
        paths: paths.clone(),
        high_prio_queue: high_prio_queue.clone(),
        scheduler_wakeup: wakeup.clone(),
        draining: draining.clone(),
        warmup_trigger_tx: warmup_trigger_tx.clone(),
        running_cancels: running_cancels.clone(),
        fleet_change_notify: fleet_change_notify.clone(),
    };

    let dashboard_listen = opts
        .dashboard_listen
        .clone()
        .filter(|s| !s.trim().is_empty())
        .or_else(|| {
            if cfg.dashboard.enabled {
                Some(cfg.dashboard.listen_addr.clone())
            } else if cfg.fleet.role == FleetRole::Worker {
                cfg.fleet
                    .advertise_url
                    .as_deref()
                    .and_then(extract_host_port)
            } else {
                None
            }
        });

    let mut bound_dashboard_addr: Option<String> = None;
    if let Some(listen_addr) = dashboard_listen {
        let dash_listener = TcpListener::bind(&listen_addr).await?;
        let dash_local = dash_listener.local_addr()?;
        bound_dashboard_addr = Some(dash_local.to_string());
        if local_source.advertise_url.is_none() {
            local_source.advertise_url = Some(format!("http://{dash_local}"));
        }
        let dash_state = DashboardState::new(
            fleet_registry.clone(),
            LocalSource::InProcess(Box::new(local_source.clone())),
            fleet_token.clone(),
            admin_token_required,
            admin_token,
        )
        .with_auth_read(cfg.dashboard.auth_read);
        let dash_shutdown_rx = shutdown_tx.subscribe();
        tokio::spawn(async move {
            let _ = axum::serve(dash_listener, dashboard_router(dash_state))
                .with_graceful_shutdown(wait_for_shutdown(dash_shutdown_rx))
                .await;
        });
        tracing::info!(
            "[runnerkit:{}] dashboard & fleet API listening on http://{dash_local}",
            cfg.node.name
        );
    }

    if let Some(payload) = local_source.snapshot() {
        fleet_registry.set_local_node(payload);
    }

    // 5b. Manual pool warmup listener (triggered via CLI / Control API / Dashboard API).
    {
        let oskit_wm = oskit.clone();
        let pools_wm = pools_arc.clone();
        let ws_wm = warmup_states.clone();
        let local_src_wm = local_source.clone();
        let fleet_reg_wm = fleet_registry.clone();
        let hb_change_wm = fleet_change_notify.clone();
        let mut stop_wm = shutdown_tx.subscribe();
        let dry_run = opts.dry_run;
        tokio::spawn(async move {
            loop {
                let pool_name = tokio::select! {
                    res = stop_wm.changed() => {
                        if res.is_err() || *stop_wm.borrow() {
                            break;
                        }
                        continue;
                    }
                    maybe_pool = warmup_trigger_rx.recv() => {
                        match maybe_pool {
                            Some(name) => name,
                            None => break,
                        }
                    }
                };
                let Some(pool) = pools_wm
                    .iter()
                    .find(|p| p.name.eq_ignore_ascii_case(&pool_name))
                    .cloned()
                else {
                    continue;
                };
                if dry_run {
                    ws_wm.lock().unwrap_or_else(|e| e.into_inner()).insert(
                        pool.name.clone(),
                        PoolWarmupState {
                            ready: true,
                            last_error: None,
                        },
                    );
                } else {
                    match oskit_wm.warmup_pool_now(&pool).await {
                        Ok(ws) => {
                            ws_wm
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .insert(pool.name.clone(), ws);
                        }
                        Err(err) => {
                            ws_wm.lock().unwrap_or_else(|e| e.into_inner()).insert(
                                pool.name.clone(),
                                PoolWarmupState {
                                    ready: false,
                                    last_error: Some(err.to_string()),
                                },
                            );
                        }
                    }
                }
                if let Some(snap) = local_src_wm.snapshot() {
                    fleet_reg_wm.set_local_node(snap);
                }
                hb_change_wm.notify_one();
            }
        });
    }

    // 6. Start Fleet Worker heartbeat loop if configured as worker.
    if cfg.fleet.role == FleetRole::Worker {
        if let Some(hub_url) = cfg.fleet.hub_url.clone().filter(|s| !s.trim().is_empty()) {
            let worker_src = local_source.clone();
            let hb_queue = high_prio_queue.clone();
            let hb_wakeup = wakeup.clone();
            let hb_change = fleet_change_notify.clone();
            let hb_cache = cache_state.clone();
            let hb_shutdown_rx = shutdown_tx.subscribe();
            let hb_token = fleet_token.clone();
            let hb_interval = cfg.fleet.heartbeat_interval_secs;
            tokio::spawn(run_worker_heartbeat_loop(
                hub_url,
                hb_token,
                hb_interval,
                move || worker_src.snapshot(),
                hb_queue,
                hb_wakeup,
                hb_change,
                Some(hb_cache),
                hb_shutdown_rx,
            ));
        }
    }

    // 6b. Start optional periodic OSKit sparse storage reclamation loop.
    if cfg.node.storage_reclaim_interval_secs > 0 && !opts.dry_run && !opts.once {
        let oskit_reclaim = oskit.clone();
        let node_name_reclaim = cfg.node.name.clone();
        let interval_secs = cfg.node.storage_reclaim_interval_secs;
        let mut reclaim_stop_rx = shutdown_tx.subscribe();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(interval_secs));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            interval.tick().await;
            loop {
                tokio::select! {
                    res = reclaim_stop_rx.changed() => {
                        if res.is_err() || *reclaim_stop_rx.borrow() {
                            break;
                        }
                    }
                    _ = interval.tick() => {
                        match oskit_reclaim.client().storage_reclaim(None).await {
                            Ok(rep) => {
                                tracing::info!(
                                    "[runnerkit:{node_name_reclaim}] OSKit storage reclaim completed: {:?}",
                                    rep
                                );
                            }
                            Err(err) => {
                                tracing::warn!(
                                    "[runnerkit:{node_name_reclaim}] OSKit storage reclaim warning: {err}"
                                );
                            }
                        }
                    }
                }
            }
        });
    }

    if let Some(tx) = ready_tx {
        let _ = tx.send(BoundAddrs {
            cache_addr: cache_local_addr.to_string(),
            cache_token: cache_state.mint_jwt(),
            webhook_addr: bound_webhook_addr.clone(),
            control_endpoint: bound_control_ep.clone(),
            dashboard_addr: bound_dashboard_addr.clone(),
        });
    }

    tracing::info!(
        "[runnerkit:{}] daemon ready (pools={}, vcpus={}, mem={}MiB, reserve={}MiB, cache={}, control={})",
        cfg.node.name,
        cfg.pools.len(),
        cfg.node.max_vcpus,
        cfg.node.max_memory_mib,
        cfg.node.reserve_memory_mib,
        cache_local_addr,
        bound_control_ep
    );

    let poll_interval = Duration::from_secs(cfg.github.poll_interval_secs);
    let mut repos: Vec<String> = Vec::new();
    let mut last_discover: Option<Instant> = None;
    let mut last_poll: Option<Instant> = None;
    let mut last_token_refresh = Instant::now();
    let mut deferred_jobs = DrrDeferredQueue::new(MAX_DEFERRED_JOBS, DEFERRED_JOB_TTL);
    let mut tasks: JoinSet<u64> = JoinSet::new();
    let mut active_task_jobs: HashMap<TaskId, u64> = HashMap::new();
    let jit_sem = Arc::new(Semaphore::new(JIT_DISPATCH_CONCURRENCY));

    loop {
        if *main_shutdown_rx.borrow() {
            break;
        }
        while let Some(res) = tasks.try_join_next() {
            handle_finished_task(
                res,
                &mut active_task_jobs,
                &running_cancels,
                &db,
                &cfg.node.name,
            );
        }

        if last_token_refresh.elapsed() > Duration::from_secs(1800) {
            if let Err(err) = gh.refresh_token().await {
                tracing::warn!("[runnerkit:{}] token refresh warning: {err}", cfg.node.name);
            } else {
                last_token_refresh = Instant::now();
            }
        }

        // In maintenance drain mode: do NOT poll or claim new jobs; gracefully wait for running VMs.
        if draining.load(Ordering::Acquire) {
            if opts.once {
                break;
            }
            tokio::select! {
                res = main_shutdown_rx.changed() => {
                    if res.is_err() || *main_shutdown_rx.borrow() {
                        break;
                    }
                }
                _ = wakeup.notified() => {}
                _ = tokio::time::sleep(Duration::from_millis(500)) => {}
            }
            continue;
        }

        // Drain high-priority webhook events first.
        let mut candidate_jobs: Vec<QueuedJob> = Vec::new();
        let mut seen_ids: HashSet<u64> = HashSet::new();
        while let Some(job) = high_prio_queue
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .pop_front()
        {
            if seen_ids.insert(job.id) {
                candidate_jobs.push(job);
            }
        }

        let mut polled_repo_queued_ids: HashMap<String, HashSet<u64>> = HashMap::new();
        let mut polled_jobs: Vec<QueuedJob> = Vec::new();

        let need_poll = opts.once
            || last_poll
                .map(|t| t.elapsed() >= poll_interval)
                .unwrap_or(true);
        if need_poll {
            let need_discover = repos.is_empty()
                || last_discover
                    .map(|t| t.elapsed() >= Duration::from_secs(60))
                    .unwrap_or(true);
            if need_discover {
                match gh.discover_repos().await {
                    Ok(found) => {
                        repos = found;
                        last_discover = Some(Instant::now());
                        tracing::info!(
                            "[runnerkit:{}] watching {} repositories",
                            cfg.node.name,
                            repos.len()
                        );
                    }
                    Err(err) => {
                        tracing::warn!(
                            "[runnerkit:{}] repo discovery failed: {err}",
                            cfg.node.name
                        );
                    }
                }
            }

            if !repos.is_empty() {
                let results = gh
                    .poll_all_queued_jobs(&repos, cfg.github.poll_concurrency)
                    .await;
                for (repo, res) in results {
                    match res {
                        Ok(jobs) => {
                            let mut ids = HashSet::with_capacity(jobs.len());
                            for job in jobs {
                                ids.insert(job.id);
                                polled_jobs.push(job);
                            }
                            polled_repo_queued_ids.insert(repo, ids);
                        }
                        Err(err) => {
                            tracing::warn!(
                                "[runnerkit:{}] poll {repo} error: {err}",
                                cfg.node.name
                            );
                        }
                    }
                }
            }
            last_poll = Some(Instant::now());
        }

        // Reconcile & prune DRR deferred jobs against TTL and fresh authoritative per-repo poll results.
        let now_inst = Instant::now();
        let dropped = deferred_jobs.prune_and_reconcile(now_inst, &polled_repo_queued_ids);
        if dropped > 0 {
            tracing::debug!(
                "[runnerkit:{}] pruned/reconciled {dropped} deferred job(s)",
                cfg.node.name
            );
        }

        let mut deferred_origin: HashMap<u64, Instant> = HashMap::new();
        for (job, origin) in deferred_jobs.drain_fair() {
            deferred_origin.insert(job.id, origin);
            if seen_ids.insert(job.id) {
                candidate_jobs.push(job);
            }
        }

        // Interleave newly polled multi-repo jobs fairly via DRR so a single busy repo cannot starve others.
        if !polled_jobs.is_empty() {
            let mut poll_drr = DrrDeferredQueue::new(usize::MAX, DEFERRED_JOB_TTL);
            for job in polled_jobs {
                poll_drr.push(job, now_inst);
            }
            for (job, _) in poll_drr.drain_fair() {
                if seen_ids.insert(job.id) {
                    candidate_jobs.push(job);
                }
            }
        }

        for job in candidate_jobs {
            if draining.load(Ordering::Acquire) {
                break;
            }
            let matched = matching_pools(&job.labels, &pools_arc);
            if matched.is_empty() {
                continue;
            }

            if opts.dry_run {
                tracing::info!(
                    "[runnerkit:{}] [dry-run] matched job #{} ({}) -> pools {:?}",
                    cfg.node.name,
                    job.id,
                    job.name,
                    matched.iter().map(|p| p.name.as_str()).collect::<Vec<_>>()
                );
                continue;
            }

            let mut claimed_pool: Option<&PoolConfig> = None;
            let mut acquired_lease = None;
            let mut slot_full_only = false;

            for pool in matched {
                match db.try_claim_job(&job, &pool.name, now_ms()) {
                    Ok(ClaimDecision::Claimed(_)) => {}
                    Ok(ClaimDecision::AlreadyActive)
                    | Ok(ClaimDecision::AlreadyConsumed)
                    | Ok(ClaimDecision::InBackoff { .. }) => {
                        slot_full_only = false;
                        break;
                    }
                    Err(err) => {
                        tracing::warn!(
                            "[runnerkit:{}] state claim error for job #{}: {err}",
                            cfg.node.name,
                            job.id
                        );
                        break;
                    }
                }

                // STRICT ORDER: Lock pool slot + host CPU/RAM budget FIRST before issuing JIT!
                match budget.try_acquire(pool) {
                    Ok(lease) => {
                        claimed_pool = Some(pool);
                        acquired_lease = Some(lease);
                        break;
                    }
                    Err(reason) => {
                        tracing::debug!(
                            "[runnerkit:{}] job #{} waiting for pool {}: {reason}",
                            cfg.node.name,
                            job.id,
                            pool.name
                        );
                        // NEVER apply 300s cooldown on slot/budget saturation!
                        let _ = db.release_slot_full(job.id);
                        slot_full_only = true;
                    }
                }
            }

            if slot_full_only && acquired_lease.is_none() {
                let first_deferred_at = deferred_origin
                    .get(&job.id)
                    .copied()
                    .unwrap_or_else(Instant::now);
                deferred_jobs.push(job, first_deferred_at);
                continue;
            }

            let (Some(pool), Some(lease)) = (claimed_pool, acquired_lease) else {
                continue;
            };

            let runner_name = format_runner_name(&cfg.node.name, &pool.name, job.id);
            let labels = pool.normalized_labels();

            let (cancel_tx, cancel_rx) = watch::channel(false);
            running_cancels
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(job.id, cancel_tx);

            let gh_c = gh.clone();
            let jit_sem_c = jit_sem.clone();
            let oskit_c = oskit.clone();
            let db_c = db.clone();
            let pool_c = pool.clone();
            let node_name = cfg.node.name.clone();
            let cache_url = cache_advertise_url.clone();
            let local_src_c = local_source.clone();
            let fleet_reg_c = fleet_registry.clone();
            let hb_change_c = fleet_change_notify.clone();
            let cancels_c = running_cancels.clone();
            let spawned_job_id = job.id;

            let abort_handle = tasks.spawn(async move {
                let _lease = lease; // Released immediately on return or panic, waking scheduler!

                let jit = {
                    let _jit_permit = jit_sem_c.acquire_owned().await.ok();
                    if *cancel_rx.borrow() {
                        cancels_c
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .remove(&job.id);
                        let _ = db_c.mark_finished(
                            job.id,
                            None,
                            0,
                            Some("cancelled by operator".to_string()),
                            now_ms(),
                        );
                        return job.id;
                    }
                    match gh_c
                        .generate_jit_config(&job.repo, &runner_name, &labels, "_work")
                        .await
                    {
                        Ok(j) => j,
                        Err(err) => {
                            tracing::error!(
                                "[runnerkit:{node_name}] generate-jitconfig failed for {}#{}: {err}",
                                job.repo,
                                job.id
                            );
                            cancels_c
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .remove(&job.id);
                            let _ = db_c.record_transient_error(job.id, err.to_string(), now_ms());
                            return job.id;
                        }
                    }
                };

                let mark_jit_res = {
                    let db_m = db_c.clone();
                    let rn = runner_name.clone();
                    let jid = job.id;
                    tokio::task::spawn_blocking(move || db_m.mark_jit_issued(jid, &rn, now_ms()))
                        .await
                        .map_err(|e| anyhow::anyhow!("mark_jit_issued task failed: {e}"))
                        .and_then(|r| r)
                };
                if let Err(err) = mark_jit_res {
                    tracing::error!(
                        "[runnerkit:{node_name}] mark_jit_issued failed for job #{}: {err}",
                        job.id
                    );
                    cancels_c
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .remove(&job.id);
                    db_c.release_claim(job.id);
                    let _ = db_c.mark_finished(
                        job.id,
                        None,
                        0,
                        Some(format!("mark_jit_issued failed: {err}")),
                        now_ms(),
                    );
                    return job.id;
                }

                tracing::info!(
                    "[runnerkit:{node_name}] dispatching job #{} ({}) -> pool {} ({})",
                    job.id,
                    job.repo,
                    pool_c.name,
                    runner_name
                );

                let start = Instant::now();
                let db_started = db_c.clone();
                let local_src_started = local_src_c.clone();
                let fleet_reg_started = fleet_reg_c.clone();
                let hb_change_started = hb_change_c.clone();
                let jid = job.id;
                let res = oskit_c
                    .run_job_cancellable(
                        &pool_c,
                        &job,
                        &runner_name,
                        &jit,
                        &cache_url,
                        Some(cancel_rx),
                        |cid, vm_boot_ms, log_path| {
                            let _ = db_started.mark_vm_started(
                                jid,
                                cid,
                                vm_boot_ms,
                                log_path,
                                now_ms(),
                            );
                            if let Some(snap) = local_src_started.snapshot() {
                                fleet_reg_started.set_local_node(snap);
                            }
                            hb_change_started.notify_one();
                        },
                    )
                    .await;

                cancels_c
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&job.id);

                match res {
                    Ok(run_res) if run_res.cancelled => {
                        let _ = db_c.mark_finished(
                            job.id,
                            None,
                            run_res.duration_ms,
                            Some("cancelled by operator".to_string()),
                            now_ms(),
                        );
                        tracing::info!(
                            "[runnerkit:{node_name}] job #{} cancelled by operator (pool={}, total={}ms)",
                            job.id,
                            pool_c.name,
                            run_res.duration_ms
                        );
                    }
                    Ok(run_res) => {
                        let err_msg = if run_res.exit_code == 0 {
                            None
                        } else {
                            Some(format!("runner exited with status {}", run_res.exit_code))
                        };
                        let _ = db_c.mark_finished(
                            job.id,
                            Some(run_res.exit_code),
                            run_res.duration_ms,
                            err_msg,
                            now_ms(),
                        );
                        tracing::info!(
                            "[runnerkit:{node_name}] job #{} finished (pool={}, exit={}, boot={}ms, total={}ms)",
                            job.id,
                            pool_c.name,
                            run_res.exit_code,
                            run_res.vm_boot_ms,
                            run_res.duration_ms
                        );
                    }
                    Err(err) => {
                        tracing::warn!(
                            "[runnerkit:{node_name}] VM execution failed for job #{}: {err}; releasing budget immediately",
                            job.id
                        );
                        let _ = db_c.mark_finished(
                            job.id,
                            None,
                            start.elapsed().as_millis() as u64,
                            Some(err.to_string()),
                            now_ms(),
                        );
                    }
                }
                if let Some(snap) = local_src_c.snapshot() {
                    fleet_reg_c.set_local_node(snap);
                }
                hb_change_c.notify_one();
                job.id
            });
            active_task_jobs.insert(abort_handle.id(), spawned_job_id);
        }

        if opts.once {
            break;
        }

        let sleep_dur = match last_poll {
            Some(t) => poll_interval.saturating_sub(t.elapsed()),
            None => poll_interval,
        };
        let sleep_dur = if sleep_dur.is_zero() {
            Duration::from_millis(50)
        } else {
            sleep_dur
        };

        tokio::select! {
            res = main_shutdown_rx.changed() => {
                if res.is_err() || *main_shutdown_rx.borrow() {
                    break;
                }
            }
            _ = wakeup.notified() => {
                // Immediately loop to dispatch webhook jobs or newly freed budget slots.
            }
            _ = tokio::time::sleep(sleep_dur) => {}
        }
    }

    let _ = shutdown_tx.send(true);
    tracing::info!(
        "[runnerkit:{}] shutting down, waiting for active jobs...",
        cfg.node.name
    );
    while let Some(res) = tasks.join_next().await {
        handle_finished_task(
            res,
            &mut active_task_jobs,
            &running_cancels,
            &db,
            &cfg.node.name,
        );
    }
    if let Err(err) = db.flush_pending_metrics() {
        tracing::warn!(
            "[runnerkit:{}] final statedb metrics flush warning: {err}",
            cfg.node.name
        );
    }
    tracing::info!("[runnerkit:{}] stopped", cfg.node.name);
    Ok(())
}

fn handle_finished_task(
    res: std::result::Result<u64, tokio::task::JoinError>,
    active_task_jobs: &mut HashMap<TaskId, u64>,
    running_cancels: &Arc<Mutex<HashMap<u64, watch::Sender<bool>>>>,
    db: &StateDb,
    node_name: &str,
) {
    match res {
        Ok(job_id) => {
            active_task_jobs.retain(|_, v| *v != job_id);
            running_cancels
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&job_id);
        }
        Err(join_err) => {
            let task_id = join_err.id();
            if let Some(job_id) = active_task_jobs.remove(&task_id) {
                running_cancels
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&job_id);
                tracing::error!(
                    "[runnerkit:{node_name}] runner task for job #{job_id} aborted/panicked: {join_err}"
                );
                let _ = db.mark_finished(
                    job_id,
                    None,
                    0,
                    Some(format!("runner task panicked: {join_err}")),
                    now_ms(),
                );
            } else {
                tracing::error!("[runnerkit:{node_name}] runner task panicked: {join_err}");
            }
        }
    }
}

fn extract_host_port(url: &str) -> Option<String> {
    let trimmed = url.trim();
    let without_scheme = trimmed
        .strip_prefix("http://")
        .or_else(|| trimmed.strip_prefix("https://"))?;
    let authority = without_scheme.split('/').next()?.trim();
    if authority.is_empty() || !authority.contains(':') {
        return None;
    }
    Some(authority.to_string())
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut sigterm = signal(SignalKind::terminate()).ok();
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = async {
                if let Some(s) = sigterm.as_mut() {
                    s.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {}
        }
    }
    #[cfg(not(unix))]
    {
        if tokio::signal::ctrl_c().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::statedb::JobState;
    use std::path::PathBuf;

    #[test]
    fn format_runner_name_preserves_full_job_id_and_length_cap() {
        let a = format_runner_name("node-01", "linux-x64", 1_000_000_001);
        let b = format_runner_name("node-01", "linux-x64", 2_000_000_001);
        assert_ne!(a, b);
        assert!(a.ends_with("-1000000001"));
        assert!(a.len() <= 64);

        let long = format_runner_name(
            "very-long-workstation-hostname-0123456789",
            "very-long-pool-name-abcdef",
            987_654_321_012_345,
        );
        assert!(long.len() <= 64);
        assert!(long.ends_with("-987654321012345"));
    }

    #[tokio::test]
    async fn handle_finished_task_marks_panicked_job_failed_and_releases_claim() {
        let tmp = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join(".tmp")
            .join(format!("sched-panic-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&tmp).unwrap();
        let db = StateDb::open(&tmp.join("state.db")).unwrap();

        let job = QueuedJob {
            id: 777_888,
            run_id: 1,
            repo: "org/repo".into(),
            name: "panic-job".into(),
            labels: vec!["self-hosted".into()],
            html_url: String::new(),
        };
        assert!(matches!(
            db.try_claim_job(&job, "p1", now_ms()).unwrap(),
            ClaimDecision::Claimed(_)
        ));
        db.mark_jit_issued(job.id, "rk-test-777888", now_ms())
            .unwrap();

        let mut tasks: JoinSet<u64> = JoinSet::new();
        let mut active_task_jobs: HashMap<TaskId, u64> = HashMap::new();
        let running_cancels: Arc<Mutex<HashMap<u64, watch::Sender<bool>>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let handle = tasks.spawn(async move {
            panic!("simulated runner task panic");
        });
        active_task_jobs.insert(handle.id(), job.id);

        let res = tasks.join_next().await.unwrap();
        handle_finished_task(
            res,
            &mut active_task_jobs,
            &running_cancels,
            &db,
            "test-node",
        );

        let rec = db.get_job(job.id).unwrap().unwrap();
        assert_eq!(rec.state, JobState::Failed);
        assert!(rec.last_error.as_deref().unwrap_or("").contains("panicked"));
        assert!(active_task_jobs.is_empty());

        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn claim_release_allows_reclaim_after_mark_jit_failure_rollback() {
        let tmp = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join(".tmp")
            .join(format!("sched-claim-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&tmp).unwrap();
        let db = StateDb::open(&tmp.join("state.db")).unwrap();
        let job = QueuedJob {
            id: 555_666,
            run_id: 1,
            repo: "org/repo".into(),
            name: "claim-job".into(),
            labels: vec!["self-hosted".into()],
            html_url: String::new(),
        };
        assert!(matches!(
            db.try_claim_job(&job, "p1", now_ms()).unwrap(),
            ClaimDecision::Claimed(_)
        ));
        assert!(matches!(
            db.try_claim_job(&job, "p1", now_ms()).unwrap(),
            ClaimDecision::AlreadyActive
        ));
        db.release_claim(job.id);
        // After release_claim, job is no longer stuck in active_claims.
        assert!(matches!(
            db.try_claim_job(&job, "p1", now_ms()).unwrap(),
            ClaimDecision::Claimed(_)
        ));
        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn drr_deferred_queue_fairly_interleaves_repos_and_enforces_ttl_cap_reconcile() {
        let mut q = DrrDeferredQueue::new(256, Duration::from_secs(600));
        let now = Instant::now();

        // Flood 20 jobs from Repo A, then 3 jobs from Repo B.
        for i in 1..=20u64 {
            assert!(q.push(
                QueuedJob {
                    id: i,
                    run_id: 1,
                    repo: "org/repo-a".into(),
                    name: format!("a-{i}"),
                    labels: vec!["self-hosted".into(), "linux".into()],
                    html_url: String::new(),
                },
                now,
            ));
        }
        for i in 101..=103u64 {
            assert!(q.push(
                QueuedJob {
                    id: i,
                    run_id: 2,
                    repo: "org/repo-b".into(),
                    name: format!("b-{i}"),
                    labels: vec!["self-hosted".into(), "linux".into()],
                    html_url: String::new(),
                },
                now,
            ));
        }
        assert_eq!(q.len(), 23);

        let drained: Vec<(String, u64)> = q
            .drain_fair()
            .into_iter()
            .map(|(j, _)| (j.repo, j.id))
            .collect();
        assert_eq!(drained.len(), 23);
        // First 6 dequeues MUST strictly interleave Repo A and Repo B so Repo B is never starved.
        assert_eq!(
            &drained[..6],
            &[
                ("org/repo-a".to_string(), 1),
                ("org/repo-b".to_string(), 101),
                ("org/repo-a".to_string(), 2),
                ("org/repo-b".to_string(), 102),
                ("org/repo-a".to_string(), 3),
                ("org/repo-b".to_string(), 103),
            ]
        );
        // Remaining 17 jobs are Repo A #4..=#20 in FIFO order.
        let rest_ids: Vec<u64> = drained[6..].iter().map(|(_, id)| *id).collect();
        assert_eq!(rest_ids, (4..=20).collect::<Vec<u64>>());

        // Verify TTL expiry, poll reconciliation, and max capacity (256).
        let mut bounded = DrrDeferredQueue::new(3, Duration::from_secs(60));
        let expired_ts = now - Duration::from_secs(120);
        for (id, repo, ts) in [
            (1, "org/r1", expired_ts),
            (2, "org/r1", now),
            (3, "org/r2", now),
        ] {
            assert!(bounded.push(
                QueuedJob {
                    id,
                    run_id: 1,
                    repo: repo.into(),
                    name: format!("j-{id}"),
                    labels: vec!["self-hosted".into()],
                    html_url: String::new(),
                },
                ts,
            ));
        }
        // 4th job rejected due to cap = 3.
        assert!(!bounded.push(
            QueuedJob {
                id: 4,
                run_id: 1,
                repo: "org/r2".into(),
                name: "j-4".into(),
                labels: vec!["self-hosted".into()],
                html_url: String::new(),
            },
            now,
        ));
        // Poll shows org/r2 has no queued jobs -> job 3 reconciled away; job 1 expired by TTL.
        let mut polled = HashMap::new();
        polled.insert("org/r2".to_string(), HashSet::new());
        let dropped = bounded.prune_and_reconcile(now, &polled);
        assert_eq!(dropped, 2);
        let remaining: Vec<u64> = bounded
            .drain_fair()
            .into_iter()
            .map(|(j, _)| j.id)
            .collect();
        assert_eq!(remaining, vec![2]);
    }
}
