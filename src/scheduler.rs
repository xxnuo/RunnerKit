use crate::budget::{HostProbeFn, ResourceBudget};
use crate::cache_server::{cache_router, CacheServerState};
use crate::config::{FleetRole, PoolConfig, RunnerKitConfig, RuntimePaths};
use crate::control::{bind_control_listener, control_router, ControlState};
use crate::dashboard::{dashboard_router, DashboardState, LocalNodeSource, LocalSource};
use crate::fleet::{run_worker_heartbeat_loop, spawn_hub_wakeup_push, FleetRegistry};
use crate::github::{GitHubClient, QueuedJob};
use crate::matcher::matching_pools;
use crate::oskit_runner::{LogHub, OskitRunner, PoolWarmupState};
use crate::statedb::{now_ms, ClaimDecision, StateDb, DEFAULT_MAX_RETAINED_JOBS};
use crate::webhook::{webhook_router, WebhookRepoFilter, WebhookState};
use anyhow::{bail, Result};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio::sync::{watch, Notify};
use tokio::task::{Id as TaskId, JoinSet};

const DEFERRED_JOB_TTL: Duration = Duration::from_secs(600);
const MAX_DEFERRED_JOBS: usize = 256;

struct DeferredJob {
    job: QueuedJob,
    first_deferred_at: Instant,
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
        for pool in &cfg.pools {
            match oskit.prepare_pool(pool).await {
                Ok(ws) => {
                    let needs_retry = pool.auto_warmup && !ws.ready;
                    warmup_states
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .insert(pool.name.clone(), ws);
                    if needs_retry {
                        retry_pools.push(pool.clone());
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
                        retry_pools.push(pool.clone());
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

    // 2. Start L2 actions/cache HTTP server (with HMAC JWT + SAS URL authentication).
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
    )?;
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
                let targets = reg_cb.enqueue_wakeup_for_matching_workers(job.clone());
                spawn_hub_wakeup_push(targets, job, tok_cb.clone());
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
    let local_source = LocalNodeSource {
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
    };
    if let Some(payload) = local_source.snapshot() {
        fleet_registry.set_local_node(payload);
    }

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
        let mut src_with_adv = local_source.clone();
        if src_with_adv.advertise_url.is_none() {
            src_with_adv.advertise_url = Some(format!("http://{dash_local}"));
        }
        let dash_state = DashboardState::new(
            fleet_registry.clone(),
            LocalSource::InProcess(Box::new(src_with_adv)),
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

    // 6. Start Fleet Worker heartbeat loop if configured as worker.
    if cfg.fleet.role == FleetRole::Worker {
        if let Some(hub_url) = cfg.fleet.hub_url.clone().filter(|s| !s.trim().is_empty()) {
            let mut worker_src = local_source.clone();
            if worker_src.advertise_url.is_none() {
                if let Some(ref dash_addr) = bound_dashboard_addr {
                    worker_src.advertise_url = Some(format!("http://{dash_addr}"));
                }
            }
            let hb_queue = high_prio_queue.clone();
            let hb_wakeup = wakeup.clone();
            let hb_change = fleet_change_notify.clone();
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
                hb_shutdown_rx,
            ));
        }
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
    let mut deferred_jobs: VecDeque<DeferredJob> = VecDeque::new();
    let mut tasks: JoinSet<u64> = JoinSet::new();
    let mut active_task_jobs: HashMap<TaskId, u64> = HashMap::new();

    loop {
        if *main_shutdown_rx.borrow() {
            break;
        }
        while let Some(res) = tasks.try_join_next() {
            handle_finished_task(res, &mut active_task_jobs, &db, &cfg.node.name);
        }

        if last_token_refresh.elapsed() > Duration::from_secs(1800) {
            if let Err(err) = gh.refresh_token().await {
                tracing::warn!("[runnerkit:{}] token refresh warning: {err}", cfg.node.name);
            } else {
                last_token_refresh = Instant::now();
            }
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

        // Prune expired deferred jobs before merging with fresh polls.
        let now_inst = Instant::now();
        let mut pending_deferred: Vec<DeferredJob> = Vec::new();
        while let Some(dj) = deferred_jobs.pop_front() {
            if now_inst.saturating_duration_since(dj.first_deferred_at) <= DEFERRED_JOB_TTL {
                pending_deferred.push(dj);
            } else {
                tracing::debug!(
                    "[runnerkit:{}] dropping expired deferred job #{} (TTL {:?})",
                    cfg.node.name,
                    dj.job.id,
                    DEFERRED_JOB_TTL
                );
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

        // Reconcile deferred jobs against fresh authoritative per-repo poll results:
        // if a repo was successfully polled and a deferred job is no longer queued, drop it.
        let mut deferred_origin: HashMap<u64, Instant> = HashMap::new();
        for dj in pending_deferred {
            if let Some(live_ids) = polled_repo_queued_ids.get(&dj.job.repo) {
                if !live_ids.contains(&dj.job.id) {
                    tracing::debug!(
                        "[runnerkit:{}] reconciling away cancelled/completed deferred job #{} ({})",
                        cfg.node.name,
                        dj.job.id,
                        dj.job.repo
                    );
                    continue;
                }
            }
            deferred_origin.insert(dj.job.id, dj.first_deferred_at);
            if seen_ids.insert(dj.job.id) {
                candidate_jobs.push(dj.job);
            }
        }
        for job in polled_jobs {
            if seen_ids.insert(job.id) {
                candidate_jobs.push(job);
            }
        }

        for job in candidate_jobs {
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
                if deferred_jobs.len() < MAX_DEFERRED_JOBS {
                    let first_deferred_at = deferred_origin
                        .get(&job.id)
                        .copied()
                        .unwrap_or_else(Instant::now);
                    deferred_jobs.push_back(DeferredJob {
                        job,
                        first_deferred_at,
                    });
                }
                continue;
            }

            let (Some(pool), Some(lease)) = (claimed_pool, acquired_lease) else {
                continue;
            };

            let runner_name = format_runner_name(&cfg.node.name, &pool.name, job.id);
            let labels = pool.normalized_labels();

            let jit = match gh
                .generate_jit_config(&job.repo, &runner_name, &labels, "_work")
                .await
            {
                Ok(j) => j,
                Err(err) => {
                    tracing::error!(
                        "[runnerkit:{}] generate-jitconfig failed for {}#{}: {err}",
                        cfg.node.name,
                        job.repo,
                        job.id
                    );
                    drop(lease);
                    let _ = db.record_transient_error(job.id, err.to_string(), now_ms());
                    continue;
                }
            };

            if let Err(err) = db.mark_jit_issued(job.id, &runner_name, now_ms()) {
                tracing::error!(
                    "[runnerkit:{}] mark_jit_issued failed for job #{}: {err}",
                    cfg.node.name,
                    job.id
                );
                db.release_claim(job.id);
                let _ = db.mark_finished(
                    job.id,
                    None,
                    0,
                    Some(format!("mark_jit_issued failed: {err}")),
                    now_ms(),
                );
                drop(lease);
                continue;
            }

            tracing::info!(
                "[runnerkit:{}] dispatching job #{} ({}) -> pool {} ({})",
                cfg.node.name,
                job.id,
                job.repo,
                pool.name,
                runner_name
            );

            let oskit_c = oskit.clone();
            let db_c = db.clone();
            let pool_c = pool.clone();
            let node_name = cfg.node.name.clone();
            let cache_url = cache_advertise_url.clone();
            let local_src_c = local_source.clone();
            let fleet_reg_c = fleet_registry.clone();
            let hb_change_c = fleet_change_notify.clone();
            let spawned_job_id = job.id;

            let abort_handle = tasks.spawn(async move {
                let _lease = lease; // Released immediately on return or panic, waking scheduler!
                let start = Instant::now();
                let db_started = db_c.clone();
                let local_src_started = local_src_c.clone();
                let fleet_reg_started = fleet_reg_c.clone();
                let hb_change_started = hb_change_c.clone();
                let jid = job.id;
                let res = oskit_c
                    .run_job(
                        &pool_c,
                        &job,
                        &runner_name,
                        &jit,
                        &cache_url,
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

                match res {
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
        handle_finished_task(res, &mut active_task_jobs, &db, &cfg.node.name);
    }
    tracing::info!("[runnerkit:{}] stopped", cfg.node.name);
    Ok(())
}

fn handle_finished_task(
    res: std::result::Result<u64, tokio::task::JoinError>,
    active_task_jobs: &mut HashMap<TaskId, u64>,
    db: &StateDb,
    node_name: &str,
) {
    match res {
        Ok(job_id) => {
            active_task_jobs.retain(|_, v| *v != job_id);
        }
        Err(join_err) => {
            let task_id = join_err.id();
            if let Some(job_id) = active_task_jobs.remove(&task_id) {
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
        let handle = tasks.spawn(async move {
            panic!("simulated runner task panic");
        });
        active_task_jobs.insert(handle.id(), job.id);

        let res = tasks.join_next().await.unwrap();
        handle_finished_task(res, &mut active_task_jobs, &db, "test-node");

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
}
