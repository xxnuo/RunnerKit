use crate::budget::ResourceBudget;
use crate::cache_server::{CachePruneResult, CacheServerState, PeerLookupResponse};
use crate::config::{FleetRole, PoolConfig, RuntimePaths};
use crate::control::{ControlClient, DrainRequest, PruneRequest};
use crate::fleet::{
    host_arch_name, host_os_name, validate_advertise_url, ClusterJobEntry, FleetPoolSnapshot,
    FleetRegistry, HeartbeatResponse, NodeHeartbeatPayload, MAX_HEARTBEAT_RECENT_JOBS,
};
use crate::github::QueuedJob;
use crate::oskit_runner::{LogHub, PoolWarmupState, MAX_LOG_LINE_BYTES};
use crate::statedb::{now_ms, StateDb};
use crate::webhook::constant_time_eq;
use axum::body::{Body, Bytes};
use axum::extract::{Path, Query, State};
use axum::http::{header, HeaderMap, HeaderValue, Request, StatusCode, Uri};
use axum::middleware::{self, Next};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures_util::stream;
use futures_util::StreamExt;
use reqwest::Client;
use serde::Deserialize;
use serde_json::json;
use std::collections::{HashMap, VecDeque};
use std::convert::Infallible;
use std::io::SeekFrom;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncSeekExt, BufReader};
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::{mpsc, watch, Notify};

const DASHBOARD_HTML: &str = include_str!("ui/dashboard.html");
const GIB: u64 = 1024 * 1024 * 1024;
pub const DEFAULT_LOG_TAIL_BYTES: u64 = 512 * 1024;
pub const MAX_LOG_TAIL_BYTES: u64 = 8 * 1024 * 1024;
const OVERVIEW_COALESCE_WINDOW: Duration = Duration::from_millis(250);
const OVERVIEW_IDLE_TICK: Duration = Duration::from_secs(2);

struct CachedOverview {
    computed_at: Instant,
    node_count: usize,
    json: Arc<String>,
    bytes: Bytes,
}

#[derive(Clone)]
pub struct LocalNodeSource {
    pub node_name: String,
    pub role: FleetRole,
    pub started_at: Instant,
    pub advertise_url: Option<String>,
    pub pools: Arc<Vec<PoolConfig>>,
    pub warmup_states: Arc<Mutex<HashMap<String, PoolWarmupState>>>,
    pub budget: ResourceBudget,
    pub db: StateDb,
    pub cache: CacheServerState,
    pub log_hub: LogHub,
    pub paths: RuntimePaths,
    pub high_prio_queue: Arc<Mutex<VecDeque<QueuedJob>>>,
    pub scheduler_wakeup: Arc<Notify>,
    pub draining: Arc<AtomicBool>,
    pub warmup_trigger_tx: mpsc::Sender<String>,
    pub running_cancels: Arc<Mutex<HashMap<u64, watch::Sender<bool>>>>,
    pub fleet_change_notify: Arc<Notify>,
}

impl LocalNodeSource {
    pub fn snapshot(&self) -> Option<NodeHeartbeatPayload> {
        let budget = self.budget.snapshot();
        let job_counts = self.db.job_counts().ok()?;
        let recent_jobs = self.db.list_jobs(MAX_HEARTBEAT_RECENT_JOBS).ok()?;
        let cache = self.cache.status().ok()?;
        let warmups = self
            .warmup_states
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let pools = self
            .pools
            .iter()
            .map(|p| {
                let active = *budget.pool_active.get(&p.name).unwrap_or(&0);
                let ws = warmups.get(&p.name);
                FleetPoolSnapshot::from_pool_with_warmup(
                    p,
                    active,
                    ws.map(|w| w.ready).unwrap_or(false),
                    ws.and_then(|w| w.last_error.clone()),
                )
            })
            .collect();
        Some(NodeHeartbeatPayload {
            node_name: self.node_name.clone(),
            role: self.role,
            host_os: host_os_name(),
            host_arch: host_arch_name(),
            version: env!("CARGO_PKG_VERSION").to_string(),
            uptime_secs: self.started_at.elapsed().as_secs(),
            advertise_url: self.advertise_url.clone(),
            budget,
            pools,
            job_counts,
            recent_jobs,
            cache,
            draining: self.draining.load(Ordering::Acquire),
            sent_at_ms: now_ms(),
        })
    }
}

#[derive(Clone)]
pub struct StandaloneControlSource {
    pub client: ControlClient,
    pub role: FleetRole,
    pub advertise_url: Option<String>,
}

impl StandaloneControlSource {
    pub async fn snapshot(&self) -> Option<NodeHeartbeatPayload> {
        let status = self.client.status().await.ok()?;
        let recent_jobs = self
            .client
            .jobs(MAX_HEARTBEAT_RECENT_JOBS)
            .await
            .unwrap_or_default();
        let arch = host_arch_name();
        let pools = status
            .pools
            .into_iter()
            .map(|p| {
                let oci_platform = p
                    .platform
                    .parse::<crate::config::PoolPlatform>()
                    .unwrap_or_else(|_| crate::config::PoolPlatform::infer(&p.image, &p.labels))
                    .oci_platform(&p.labels, &p.image);
                FleetPoolSnapshot {
                    name: p.name,
                    platform: p.platform,
                    oci_platform,
                    image: p.image,
                    labels: p.labels,
                    cpus: p.cpus,
                    memory_mib: p.memory_mib,
                    active_slots: p.active_slots,
                    max_concurrency: p.max_concurrency,
                    toolchain_volume: p.toolchain_volume,
                    auto_warmup: p.auto_warmup,
                    warmup_ready: p.warmup_ready,
                    warmup_error: p.warmup_error,
                }
            })
            .collect();
        Some(NodeHeartbeatPayload {
            node_name: status.node_name,
            role: self.role,
            host_os: host_os_name(),
            host_arch: arch,
            version: env!("CARGO_PKG_VERSION").to_string(),
            uptime_secs: status.uptime_secs,
            advertise_url: self.advertise_url.clone(),
            budget: status.budget,
            pools,
            job_counts: status.jobs,
            recent_jobs,
            cache: status.cache,
            draining: status.draining,
            sent_at_ms: now_ms(),
        })
    }
}

#[derive(Clone)]
pub enum LocalSource {
    InProcess(Box<LocalNodeSource>),
    Control(StandaloneControlSource),
    None,
}

#[derive(Clone)]
pub struct DashboardState {
    pub registry: FleetRegistry,
    pub local: LocalSource,
    pub fleet_token: Option<String>,
    pub admin_token_required: bool,
    pub admin_token: Option<String>,
    pub auth_read: bool,
    pub http_client: Client,
    pub stream_client: Client,
    overview_tx: Arc<watch::Sender<Arc<String>>>,
    broadcaster_started: Arc<AtomicBool>,
    overview_cache: Arc<RwLock<Option<CachedOverview>>>,
    overview_compute_lock: Arc<tokio::sync::Mutex<()>>,
}

impl DashboardState {
    pub fn new(
        registry: FleetRegistry,
        local: LocalSource,
        fleet_token: Option<String>,
        admin_token_required: bool,
        admin_token: Option<String>,
    ) -> Self {
        let http_client = Client::builder()
            .timeout(Duration::from_secs(10))
            .tcp_nodelay(true)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap_or_else(|_| Client::new());
        let stream_client = Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .tcp_nodelay(true)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap_or_else(|_| Client::new());
        let initial_json = serde_json::to_string(&registry.overview(now_ms())).unwrap_or_default();
        let (overview_tx, _) = watch::channel(Arc::new(initial_json));
        Self {
            registry,
            local,
            fleet_token: fleet_token
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty()),
            admin_token_required,
            admin_token: admin_token
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty()),
            auth_read: false,
            http_client,
            stream_client,
            overview_tx: Arc::new(overview_tx),
            broadcaster_started: Arc::new(AtomicBool::new(false)),
            overview_cache: Arc::new(RwLock::new(None)),
            overview_compute_lock: Arc::new(tokio::sync::Mutex::new(())),
        }
    }

    pub fn invalidate_overview_cache(&self) {
        *self
            .overview_cache
            .write()
            .unwrap_or_else(|e| e.into_inner()) = None;
    }

    async fn get_cached_overview(&self) -> (Arc<String>, Bytes) {
        let cur_nodes = self.registry.node_count();
        {
            let guard = self
                .overview_cache
                .read()
                .unwrap_or_else(|e| e.into_inner());
            if let Some(ref c) = *guard {
                if c.computed_at.elapsed() < OVERVIEW_COALESCE_WINDOW && c.node_count == cur_nodes {
                    return (c.json.clone(), c.bytes.clone());
                }
            }
        }

        let _compute_guard = self.overview_compute_lock.lock().await;
        let cur_nodes = self.registry.node_count();
        {
            let guard = self
                .overview_cache
                .read()
                .unwrap_or_else(|e| e.into_inner());
            if let Some(ref c) = *guard {
                if c.computed_at.elapsed() < OVERVIEW_COALESCE_WINDOW && c.node_count == cur_nodes {
                    return (c.json.clone(), c.bytes.clone());
                }
            }
        }

        self.refresh_local_snapshot().await;
        let raw = serde_json::to_string(&self.registry.overview(now_ms())).unwrap_or_default();
        let bytes = Bytes::copy_from_slice(raw.as_bytes());
        let data = Arc::new(raw);
        let updated_nodes = self.registry.node_count();
        *self
            .overview_cache
            .write()
            .unwrap_or_else(|e| e.into_inner()) = Some(CachedOverview {
            computed_at: Instant::now(),
            node_count: updated_nodes,
            json: data.clone(),
            bytes: bytes.clone(),
        });
        (data, bytes)
    }

    async fn get_cached_overview_json(&self) -> Arc<String> {
        self.get_cached_overview().await.0
    }

    async fn compute_fresh_overview_json(&self) -> Arc<String> {
        let _compute_guard = self.overview_compute_lock.lock().await;
        self.refresh_local_snapshot().await;
        let raw = serde_json::to_string(&self.registry.overview(now_ms())).unwrap_or_default();
        let bytes = Bytes::copy_from_slice(raw.as_bytes());
        let data = Arc::new(raw);
        let updated_nodes = self.registry.node_count();
        *self
            .overview_cache
            .write()
            .unwrap_or_else(|e| e.into_inner()) = Some(CachedOverview {
            computed_at: Instant::now(),
            node_count: updated_nodes,
            json: data.clone(),
            bytes,
        });
        data
    }

    pub fn with_auth_read(mut self, auth_read: bool) -> Self {
        self.auth_read = auth_read;
        self
    }

    pub async fn refresh_local_snapshot(&self) {
        match &self.local {
            LocalSource::InProcess(src) => {
                if let Some(payload) = src.snapshot() {
                    self.registry.upsert_node_silent(payload, true, now_ms());
                }
            }
            LocalSource::Control(src) => {
                if let Some(payload) = src.snapshot().await {
                    self.registry.upsert_node_silent(payload, true, now_ms());
                }
            }
            LocalSource::None => {}
        }
    }

    fn ensure_overview_broadcaster(&self) {
        if self
            .broadcaster_started
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }
        let state = self.clone();
        tokio::spawn(async move {
            let mut rx = state.registry.subscribe_events();
            let mut idle_ticker = tokio::time::interval(OVERVIEW_IDLE_TICK);
            idle_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            idle_ticker.tick().await;

            let mut dirty = false;
            let mut last_broadcast_version = state.registry.version();
            let debounce = tokio::time::sleep(OVERVIEW_COALESCE_WINDOW);
            tokio::pin!(debounce);

            loop {
                tokio::select! {
                    _ = &mut debounce, if dirty => {
                        dirty = false;
                        if state.overview_tx.receiver_count() == 0 {
                            continue;
                        }
                        let data = state.compute_fresh_overview_json().await;
                        last_broadcast_version = state.registry.version();
                        let _ = state.overview_tx.send(data);
                    }
                    _ = idle_ticker.tick() => {
                        if state.overview_tx.receiver_count() == 0 || dirty {
                            continue;
                        }
                        let before_ver = state.registry.version();
                        state.refresh_local_snapshot().await;
                        let after_ver = state.registry.version();
                        if after_ver != last_broadcast_version || after_ver != before_ver {
                            let data = state.compute_fresh_overview_json().await;
                            last_broadcast_version = state.registry.version();
                            let _ = state.overview_tx.send(data);
                        }
                    }
                    res = rx.recv() => {
                        match res {
                            Ok(()) | Err(RecvError::Lagged(_)) => {
                                if state.overview_tx.receiver_count() == 0 {
                                    continue;
                                }
                                if !dirty {
                                    dirty = true;
                                    debounce
                                        .as_mut()
                                        .reset(tokio::time::Instant::now() + OVERVIEW_COALESCE_WINDOW);
                                }
                            }
                            Err(RecvError::Closed) => break,
                        }
                    }
                }
            }
        });
    }

    fn verify_fleet_auth(&self, headers: &HeaderMap) -> bool {
        let Some(expected) = self.fleet_token.as_deref() else {
            return false;
        };
        check_token_header(headers, expected)
    }

    fn verify_admin_auth(&self, headers: &HeaderMap) -> bool {
        if !self.admin_token_required {
            return true;
        }
        let Some(expected) = self.admin_token.as_deref() else {
            return false;
        };
        check_token_header(headers, expected)
    }

    fn verify_read_auth(&self, headers: &HeaderMap, query_token: Option<&str>) -> bool {
        if !self.auth_read || !self.admin_token_required {
            return true;
        }
        let Some(expected) = self.admin_token.as_deref() else {
            return false;
        };
        if check_token_header(headers, expected) {
            return true;
        }
        if let Some(tok) = query_token.map(str::trim).filter(|s| !s.is_empty()) {
            return constant_time_eq(tok.as_bytes(), expected.as_bytes());
        }
        false
    }

    fn is_local_node_name(&self, node: &str) -> bool {
        match &self.local {
            LocalSource::InProcess(src) => src.node_name.eq_ignore_ascii_case(node),
            LocalSource::Control(_) => self.registry.hub_node().eq_ignore_ascii_case(node),
            LocalSource::None => false,
        }
    }
}

trait SilentUpsertExt {
    fn upsert_node_silent(&self, payload: NodeHeartbeatPayload, is_local: bool, ts_ms: i64);
}

impl SilentUpsertExt for FleetRegistry {
    fn upsert_node_silent(&self, payload: NodeHeartbeatPayload, is_local: bool, ts_ms: i64) {
        // Keep silent refresh to avoid SSE feedback loops when polling snapshot on tick.
        self.upsert_local_if_quiet(payload, is_local, ts_ms);
    }
}

async fn security_headers_middleware(req: Request<Body>, next: Next) -> Response {
    let mut resp = next.run(req).await;
    let headers = resp.headers_mut();
    headers.insert(
        header::HeaderName::from_static("x-content-type-options"),
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(
        header::HeaderName::from_static("x-frame-options"),
        HeaderValue::from_static("DENY"),
    );
    headers.insert(
        header::HeaderName::from_static("referrer-policy"),
        HeaderValue::from_static("no-referrer"),
    );
    resp
}

pub fn dashboard_router(state: DashboardState) -> Router {
    Router::new()
        .route("/", get(handle_index))
        .route("/api/v1/health", get(handle_health))
        .route("/api/v1/overview", get(handle_overview))
        .route("/api/v1/nodes", get(handle_nodes))
        .route("/api/v1/jobs", get(handle_jobs))
        .route("/api/v1/jobs/{node}/{job_id}/logs", get(handle_job_logs))
        .route(
            "/api/v1/jobs/{node}/{job_id}/logs/stream",
            get(handle_job_logs_stream),
        )
        .route("/api/v1/events/stream", get(handle_events_stream))
        .route("/api/v1/cache", get(handle_cache))
        .route("/api/v1/cache/prune", post(handle_cache_prune))
        // Operator control-plane mutation routes (admin token + same-origin protected, Hub proxies to remote workers)
        .route("/api/v1/nodes/{node}/drain", post(handle_node_drain))
        .route(
            "/api/v1/nodes/{node}/pools/{pool}/warmup",
            post(handle_pool_warmup),
        )
        .route(
            "/api/v1/jobs/{node}/{job_id}/cancel",
            post(handle_job_cancel),
        )
        // Internal Fleet communication & L2 cache pull-through routes (strictly Bearer / X-RunnerKit-Token authenticated)
        .route("/api/v1/fleet/heartbeat", post(handle_fleet_heartbeat))
        .route("/api/v1/fleet/wakeup", post(handle_fleet_wakeup))
        .route("/api/v1/cache/peer/lookup", get(handle_cache_peer_lookup))
        .route("/api/v1/cache/peer/blob/{id}", get(handle_cache_peer_blob))
        .route("/api/v1/local/drain", post(handle_local_drain))
        .route(
            "/api/v1/local/pools/{pool}/warmup",
            post(handle_local_pool_warmup),
        )
        .route(
            "/api/v1/local/jobs/{job_id}/cancel",
            post(handle_local_job_cancel),
        )
        .route("/api/v1/local/jobs/{job_id}/logs", get(handle_local_logs))
        .route(
            "/api/v1/local/jobs/{job_id}/logs/stream",
            get(handle_local_logs_stream),
        )
        .layer(middleware::from_fn(security_headers_middleware))
        .with_state(state)
}

pub fn check_token_header(headers: &HeaderMap, expected: &str) -> bool {
    let provided = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|raw| {
            let trimmed = raw.trim();
            if trimmed.len() > 7 && trimmed[..7].eq_ignore_ascii_case("bearer ") {
                Some(trimmed[7..].trim())
            } else {
                None
            }
        })
        .or_else(|| {
            headers
                .get("x-runnerkit-token")
                .and_then(|v| v.to_str().ok())
                .map(str::trim)
        });
    match provided {
        Some(tok) if !tok.is_empty() => constant_time_eq(tok.as_bytes(), expected.as_bytes()),
        _ => false,
    }
}

/// Rejects cross-origin browser mutation requests when an `Origin` header is present
/// and its authority does not match the request `Host` header.
pub fn verify_same_origin(headers: &HeaderMap) -> bool {
    let Some(origin_raw) = headers
        .get(header::ORIGIN)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return true;
    };
    let Some(host_raw) = headers
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return false;
    };
    let origin_authority = origin_raw
        .strip_prefix("http://")
        .or_else(|| origin_raw.strip_prefix("https://"))
        .and_then(|rest| rest.split('/').next())
        .unwrap_or("");
    origin_authority.eq_ignore_ascii_case(host_raw)
}

fn unauthorized(msg: &str) -> Response {
    (
        StatusCode::UNAUTHORIZED,
        Json(json!({ "ok": false, "error": msg })),
    )
        .into_response()
}

fn forbidden(msg: &str) -> Response {
    (
        StatusCode::FORBIDDEN,
        Json(json!({ "ok": false, "error": msg })),
    )
        .into_response()
}

#[derive(Default, Deserialize)]
struct AuthQuery {
    #[serde(default)]
    token: Option<String>,
}

async fn handle_index() -> Response {
    let mut resp = Response::new(Body::from(DASHBOARD_HTML));
    *resp.status_mut() = StatusCode::OK;
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/html; charset=utf-8"),
    );
    resp.headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    resp
}

async fn handle_health(State(state): State<DashboardState>) -> Response {
    (
        StatusCode::OK,
        Json(json!({
            "ok": true,
            "node": state.registry.hub_node(),
            "role": state.registry.hub_role(),
            "version": env!("CARGO_PKG_VERSION"),
        })),
    )
        .into_response()
}

async fn handle_overview(
    State(state): State<DashboardState>,
    headers: HeaderMap,
    Query(auth): Query<AuthQuery>,
) -> Response {
    if !state.verify_read_auth(&headers, auth.token.as_deref()) {
        return unauthorized("missing or invalid dashboard token");
    }
    let (_, bytes) = state.get_cached_overview().await;
    let mut resp = Response::new(Body::from(bytes));
    *resp.status_mut() = StatusCode::OK;
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    resp
}

async fn handle_nodes(
    State(state): State<DashboardState>,
    headers: HeaderMap,
    Query(auth): Query<AuthQuery>,
) -> Response {
    if !state.verify_read_auth(&headers, auth.token.as_deref()) {
        return unauthorized("missing or invalid dashboard token");
    }
    state.refresh_local_snapshot().await;
    let nodes = state.registry.nodes(now_ms());
    (StatusCode::OK, Json(nodes)).into_response()
}

#[derive(Deserialize)]
struct JobsQuery {
    #[serde(default = "default_jobs_limit")]
    limit: usize,
    #[serde(default)]
    node: Option<String>,
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    token: Option<String>,
}

fn default_jobs_limit() -> usize {
    100
}

async fn handle_jobs(
    State(state): State<DashboardState>,
    headers: HeaderMap,
    Query(q): Query<JobsQuery>,
) -> Response {
    if !state.verify_read_auth(&headers, q.token.as_deref()) {
        return unauthorized("missing or invalid dashboard token");
    }
    state.refresh_local_snapshot().await;
    let limit = q.limit.clamp(1, 500);

    // If querying local node (or all nodes) with limit > heartbeat cap, read directly from StateDb
    // so single-node history isn't truncated to MAX_HEARTBEAT_RECENT_JOBS (50).
    if let LocalSource::InProcess(src) = &state.local {
        let node_filter = q
            .node
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"));
        let status_filter = q
            .status
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"));

        let include_local = node_filter
            .map(|nf| nf.eq_ignore_ascii_case(&src.node_name))
            .unwrap_or(true);
        if include_local && limit > MAX_HEARTBEAT_RECENT_JOBS {
            let mut merged: Vec<ClusterJobEntry> = state
                .registry
                .jobs(limit, q.node.as_deref(), q.status.as_deref())
                .into_iter()
                .filter(|j| !j.is_local)
                .collect();
            if let Ok(local_jobs) = src.db.list_jobs(limit) {
                for rec in &local_jobs {
                    let entry = ClusterJobEntry::from_record(&src.node_name, true, rec);
                    if let Some(sf) = status_filter {
                        if !entry.status.eq_ignore_ascii_case(sf) {
                            continue;
                        }
                    }
                    merged.push(entry);
                }
            }
            merged.sort_by(|a, b| {
                b.discovered_at_ms
                    .cmp(&a.discovered_at_ms)
                    .then_with(|| b.job_id.cmp(&a.job_id))
            });
            merged.truncate(limit);
            return (StatusCode::OK, Json(merged)).into_response();
        }
    }

    let jobs = state
        .registry
        .jobs(limit, q.node.as_deref(), q.status.as_deref());
    (StatusCode::OK, Json(jobs)).into_response()
}

async fn handle_cache(
    State(state): State<DashboardState>,
    headers: HeaderMap,
    Query(auth): Query<AuthQuery>,
) -> Response {
    if !state.verify_read_auth(&headers, auth.token.as_deref()) {
        return unauthorized("missing or invalid dashboard token");
    }
    state.refresh_local_snapshot().await;
    let summary = state.registry.cache_summary(now_ms());
    (StatusCode::OK, Json(summary)).into_response()
}

async fn handle_cache_prune(
    State(state): State<DashboardState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if !verify_same_origin(&headers) {
        return forbidden("cross-origin mutation request blocked");
    }
    if !state.verify_admin_auth(&headers) {
        return unauthorized("missing or invalid dashboard admin token");
    }
    let req: PruneRequest = if body.is_empty() {
        PruneRequest::default()
    } else {
        match serde_json::from_slice(&body) {
            Ok(r) => r,
            Err(err) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "ok": false, "error": err.to_string() })),
                )
                    .into_response();
            }
        }
    };

    let result: Result<CachePruneResult, String> = match &state.local {
        LocalSource::InProcess(src) => {
            let target = match req.max_gb {
                Some(gb) => gb.saturating_mul(GIB),
                None => match src.cache.status() {
                    Ok(st) => st.max_bytes,
                    Err(err) => {
                        return (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response()
                    }
                },
            };
            src.cache
                .prune_to_bytes(target)
                .await
                .map_err(|e| e.to_string())
        }
        LocalSource::Control(src) => src
            .client
            .cache_prune(req.max_gb)
            .await
            .map_err(|e| e.to_string()),
        LocalSource::None => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "ok": false, "error": "hub has no local cache store" })),
            )
                .into_response();
        }
    };

    match result {
        Ok(res) => {
            state.invalidate_overview_cache();
            state.refresh_local_snapshot().await;
            state.registry.notify_changed();
            (StatusCode::OK, Json(res)).into_response()
        }
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "ok": false, "error": err })),
        )
            .into_response(),
    }
}

async fn handle_events_stream(
    State(state): State<DashboardState>,
    headers: HeaderMap,
    Query(auth): Query<AuthQuery>,
) -> Response {
    if !state.verify_read_auth(&headers, auth.token.as_deref()) {
        return unauthorized("missing or invalid dashboard token");
    }
    state.ensure_overview_broadcaster();
    // Subscribe BEFORE fetching initial frame; never broadcast `initial` to existing clients.
    let rx = state.overview_tx.subscribe();
    let initial = state.get_cached_overview_json().await;

    let s = stream::unfold((rx, Some(initial)), |(mut rx, mut first)| async move {
        if let Some(json_str) = first.take() {
            let ev = Event::default().event("overview").data((*json_str).clone());
            return Some((Ok::<Event, Infallible>(ev), (rx, None)));
        }
        if rx.changed().await.is_err() {
            return None;
        }
        let data = rx.borrow().clone();
        let ev = Event::default().event("overview").data((*data).clone());
        Some((Ok::<Event, Infallible>(ev), (rx, None)))
    });

    Sse::new(s).keep_alive(KeepAlive::default()).into_response()
}

async fn handle_fleet_heartbeat(
    State(state): State<DashboardState>,
    headers: HeaderMap,
    Json(payload): Json<NodeHeartbeatPayload>,
) -> Response {
    if !state.verify_fleet_auth(&headers) {
        return unauthorized("missing or invalid fleet token");
    }
    let ts = now_ms();
    let node_name = payload.node_name.clone();
    state.registry.upsert_heartbeat(payload);
    let wakeups = state.registry.drain_wakeups(&node_name);
    let cache_peers = state.registry.cache_peers_for(&node_name, ts);
    (
        StatusCode::OK,
        Json(HeartbeatResponse {
            ok: true,
            hub_node: state.registry.hub_node().to_string(),
            server_time_ms: ts,
            wakeups,
            cache_peers,
        }),
    )
        .into_response()
}

// ---------------------------------------------------------------------------
// Internal Peer L2 Cache Pull-Through Endpoints (strictly fleet_token protected)
// ---------------------------------------------------------------------------

fn parse_peer_lookup_query(raw: &str) -> (Vec<String>, String) {
    let mut keys: Vec<String> = Vec::new();
    let mut restore_keys: Vec<String> = Vec::new();
    let mut version = String::new();
    for pair in raw.split('&').filter(|s| !s.is_empty()) {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        let decoded = percent_decode_query_val(v);
        match k {
            "key" => {
                let t = decoded.trim();
                if !t.is_empty() {
                    keys.push(t.to_string());
                }
            }
            "keys" | "restore_keys" => {
                for part in decoded.split(',') {
                    let t = part.trim();
                    if !t.is_empty() {
                        restore_keys.push(t.to_string());
                    }
                }
            }
            "version" => version = decoded,
            _ => {}
        }
    }
    keys.extend(restore_keys);
    (keys, version)
}

fn percent_decode_query_val(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            let hi = (bytes[i + 1] as char).to_digit(16);
            let lo = (bytes[i + 2] as char).to_digit(16);
            if let (Some(h), Some(l)) = (hi, lo) {
                out.push(((h << 4) | l) as u8);
                i += 3;
                continue;
            }
        } else if bytes[i] == b'+' {
            out.push(b' ');
            i += 1;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

async fn handle_cache_peer_lookup(
    State(state): State<DashboardState>,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    if !state.verify_fleet_auth(&headers) {
        return unauthorized("missing or invalid fleet token");
    }
    let (keys, version) = parse_peer_lookup_query(uri.query().unwrap_or(""));
    if keys.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": "missing key parameter" })),
        )
            .into_response();
    }
    let LocalSource::InProcess(src) = &state.local else {
        return StatusCode::NOT_FOUND.into_response();
    };
    // STRICTLY local StateDb lookup only — NEVER forward outward to prevent loops.
    match src.cache.lookup_local_for_peer(&keys, &version) {
        Ok(Some(hit)) => (
            StatusCode::OK,
            Json(PeerLookupResponse {
                id: hit.entry_id,
                cache_id: hit.cache_id,
                key: hit.key,
                version: hit.version,
                size_bytes: hit.size_bytes,
            }),
        )
            .into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
}

async fn handle_cache_peer_blob(
    State(state): State<DashboardState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    if !state.verify_fleet_auth(&headers) {
        return unauthorized("missing or invalid fleet token");
    }
    let LocalSource::InProcess(src) = &state.local else {
        return StatusCode::NOT_FOUND.into_response();
    };
    src.cache.serve_peer_blob(&id).await
}

// ---------------------------------------------------------------------------
// Operator Control-Plane Endpoints (Drain / Pool Warmup / Job Cancel)
// ---------------------------------------------------------------------------

async fn apply_local_drain(state: &DashboardState, draining: bool) -> Response {
    match &state.local {
        LocalSource::InProcess(src) => {
            src.draining.store(draining, Ordering::Release);
            if !draining {
                src.scheduler_wakeup.notify_one();
            }
            src.fleet_change_notify.notify_one();
            state.invalidate_overview_cache();
            state.refresh_local_snapshot().await;
            state.registry.notify_changed();
            (
                StatusCode::OK,
                Json(json!({
                    "ok": true,
                    "node_name": src.node_name,
                    "draining": draining,
                })),
            )
                .into_response()
        }
        LocalSource::Control(src) => match src.client.set_draining(draining).await {
            Ok(val) => {
                state.invalidate_overview_cache();
                state.refresh_local_snapshot().await;
                state.registry.notify_changed();
                (
                    StatusCode::OK,
                    Json(json!({
                        "ok": true,
                        "node_name": state.registry.hub_node(),
                        "draining": val,
                    })),
                )
                    .into_response()
            }
            Err(err) => (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "ok": false, "error": err.to_string() })),
            )
                .into_response(),
        },
        LocalSource::None => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": "hub has no local scheduler" })),
        )
            .into_response(),
    }
}

async fn apply_local_pool_warmup(state: &DashboardState, pool_name: &str) -> Response {
    match &state.local {
        LocalSource::InProcess(src) => {
            let Some(pool) = src
                .pools
                .iter()
                .find(|p| p.name.eq_ignore_ascii_case(pool_name.trim()))
            else {
                return (
                    StatusCode::NOT_FOUND,
                    Json(json!({
                        "ok": false,
                        "error": format!("pool {:?} not found", pool_name),
                    })),
                )
                    .into_response();
            };
            let canonical = pool.name.clone();
            match src.warmup_trigger_tx.try_send(canonical.clone()) {
                Ok(()) => (
                    StatusCode::ACCEPTED,
                    Json(json!({
                        "ok": true,
                        "node_name": src.node_name,
                        "pool": canonical,
                        "queued": true,
                    })),
                )
                    .into_response(),
                Err(err) => (
                    StatusCode::SERVICE_UNAVAILABLE,
                    Json(
                        json!({ "ok": false, "error": format!("failed to enqueue warmup: {err}") }),
                    ),
                )
                    .into_response(),
            }
        }
        LocalSource::Control(src) => match src.client.trigger_pool_warmup(pool_name).await {
            Ok(()) => (
                StatusCode::ACCEPTED,
                Json(json!({
                    "ok": true,
                    "node_name": state.registry.hub_node(),
                    "pool": pool_name,
                    "queued": true,
                })),
            )
                .into_response(),
            Err(err) => (
                StatusCode::BAD_REQUEST,
                Json(json!({ "ok": false, "error": err.to_string() })),
            )
                .into_response(),
        },
        LocalSource::None => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": "hub has no local scheduler" })),
        )
            .into_response(),
    }
}

async fn apply_local_job_cancel(state: &DashboardState, job_id: u64) -> Response {
    match &state.local {
        LocalSource::InProcess(src) => {
            let tx_opt = {
                src.running_cancels
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .get(&job_id)
                    .cloned()
            };
            let Some(tx) = tx_opt else {
                return (
                    StatusCode::NOT_FOUND,
                    Json(json!({
                        "ok": false,
                        "error": format!("job #{job_id} is not currently running on this node"),
                    })),
                )
                    .into_response();
            };
            let _ = tx.send(true);
            (
                StatusCode::OK,
                Json(json!({
                    "ok": true,
                    "node_name": src.node_name,
                    "job_id": job_id,
                    "cancelled": true,
                })),
            )
                .into_response()
        }
        LocalSource::Control(src) => match src.client.cancel_job(job_id).await {
            Ok(()) => (
                StatusCode::OK,
                Json(json!({
                    "ok": true,
                    "node_name": state.registry.hub_node(),
                    "job_id": job_id,
                    "cancelled": true,
                })),
            )
                .into_response(),
            Err(err) => (
                StatusCode::NOT_FOUND,
                Json(json!({ "ok": false, "error": err.to_string() })),
            )
                .into_response(),
        },
        LocalSource::None => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": "hub has no local scheduler" })),
        )
            .into_response(),
    }
}

async fn proxy_remote_post(
    state: &DashboardState,
    node: &str,
    remote_path: &str,
    json_body: Option<serde_json::Value>,
) -> Response {
    let Some(target) = state.registry.find_node(node, now_ms()) else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "ok": false, "error": format!("node {node:?} not found in fleet registry") })),
        )
            .into_response();
    };
    let Some(adv_url) = target
        .payload
        .advertise_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return (
            StatusCode::BAD_GATEWAY,
            Json(json!({ "ok": false, "error": format!("node {node:?} does not advertise a control endpoint") })),
        )
            .into_response();
    };
    let clean_adv = match validate_advertise_url(adv_url) {
        Ok(u) => u,
        Err(reason) => return forbidden(&format!("blocked unsafe worker advertise_url: {reason}")),
    };
    let url = format!("{clean_adv}{remote_path}");
    let mut req = state.http_client.post(&url);
    if let Some(tok) = state.fleet_token.as_deref() {
        req = req.bearer_auth(tok);
    }
    if let Some(body) = json_body {
        req = req.json(&body);
    }
    match req.send().await {
        Ok(resp) => {
            let status =
                StatusCode::from_u16(resp.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
            let bytes = resp.bytes().await.unwrap_or_default();
            let mut out = Response::new(Body::from(bytes));
            *out.status_mut() = status;
            out.headers_mut().insert(
                header::CONTENT_TYPE,
                HeaderValue::from_static("application/json"),
            );
            out
        }
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(json!({ "ok": false, "error": format!("failed to forward request to {node}: {err}") })),
        )
            .into_response(),
    }
}

async fn handle_node_drain(
    State(state): State<DashboardState>,
    headers: HeaderMap,
    Path(node): Path<String>,
    Json(req): Json<DrainRequest>,
) -> Response {
    if !verify_same_origin(&headers) {
        return forbidden("cross-origin mutation request blocked");
    }
    if !state.verify_admin_auth(&headers) {
        return unauthorized("missing or invalid dashboard admin token");
    }
    if state.is_local_node_name(&node) {
        return apply_local_drain(&state, req.draining).await;
    }
    proxy_remote_post(
        &state,
        &node,
        "/api/v1/local/drain",
        Some(json!({ "draining": req.draining })),
    )
    .await
}

async fn handle_pool_warmup(
    State(state): State<DashboardState>,
    headers: HeaderMap,
    Path((node, pool)): Path<(String, String)>,
) -> Response {
    if !verify_same_origin(&headers) {
        return forbidden("cross-origin mutation request blocked");
    }
    if !state.verify_admin_auth(&headers) {
        return unauthorized("missing or invalid dashboard admin token");
    }
    if state.is_local_node_name(&node) {
        return apply_local_pool_warmup(&state, &pool).await;
    }
    proxy_remote_post(
        &state,
        &node,
        &format!("/api/v1/local/pools/{pool}/warmup"),
        None,
    )
    .await
}

async fn handle_job_cancel(
    State(state): State<DashboardState>,
    headers: HeaderMap,
    Path((node, job_id)): Path<(String, u64)>,
) -> Response {
    if !verify_same_origin(&headers) {
        return forbidden("cross-origin mutation request blocked");
    }
    if !state.verify_admin_auth(&headers) {
        return unauthorized("missing or invalid dashboard admin token");
    }
    if state.is_local_node_name(&node) {
        return apply_local_job_cancel(&state, job_id).await;
    }
    proxy_remote_post(
        &state,
        &node,
        &format!("/api/v1/local/jobs/{job_id}/cancel"),
        None,
    )
    .await
}

async fn handle_local_drain(
    State(state): State<DashboardState>,
    headers: HeaderMap,
    Json(req): Json<DrainRequest>,
) -> Response {
    if !state.verify_fleet_auth(&headers) {
        return unauthorized("missing or invalid fleet token");
    }
    apply_local_drain(&state, req.draining).await
}

async fn handle_local_pool_warmup(
    State(state): State<DashboardState>,
    headers: HeaderMap,
    Path(pool): Path<String>,
) -> Response {
    if !state.verify_fleet_auth(&headers) {
        return unauthorized("missing or invalid fleet token");
    }
    apply_local_pool_warmup(&state, &pool).await
}

async fn handle_local_job_cancel(
    State(state): State<DashboardState>,
    headers: HeaderMap,
    Path(job_id): Path<u64>,
) -> Response {
    if !state.verify_fleet_auth(&headers) {
        return unauthorized("missing or invalid fleet token");
    }
    apply_local_job_cancel(&state, job_id).await
}

async fn handle_fleet_wakeup(
    State(state): State<DashboardState>,
    headers: HeaderMap,
    Json(job): Json<QueuedJob>,
) -> Response {
    if !state.verify_fleet_auth(&headers) {
        return unauthorized("missing or invalid fleet token");
    }
    match &state.local {
        LocalSource::InProcess(src) => {
            let job_id = job.id;
            {
                let mut q = src
                    .high_prio_queue
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                if !q.iter().any(|existing| existing.id == job_id) {
                    q.push_back(job);
                }
            }
            src.scheduler_wakeup.notify_one();
            (
                StatusCode::ACCEPTED,
                Json(json!({ "ok": true, "queued": job_id })),
            )
                .into_response()
        }
        _ => (
            StatusCode::NOT_IMPLEMENTED,
            Json(json!({ "ok": false, "error": "node does not run an in-process scheduler" })),
        )
            .into_response(),
    }
}

#[derive(Default, Deserialize)]
struct LogStreamQuery {
    #[serde(default)]
    tail_bytes: Option<u64>,
    #[serde(default)]
    since_offset: Option<u64>,
    #[serde(default)]
    token: Option<String>,
}

fn resolved_tail_bytes(q: &LogStreamQuery) -> u64 {
    q.tail_bytes
        .unwrap_or(DEFAULT_LOG_TAIL_BYTES)
        .clamp(1, MAX_LOG_TAIL_BYTES)
}

fn resolved_resume_offset(headers: &HeaderMap, q: &LogStreamQuery) -> Option<u64> {
    q.since_offset.or_else(|| {
        headers
            .get("last-event-id")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.trim().parse::<u64>().ok())
    })
}

async fn handle_local_logs(
    State(state): State<DashboardState>,
    headers: HeaderMap,
    Path(job_id): Path<u64>,
    Query(q): Query<LogStreamQuery>,
) -> Response {
    if !state.verify_fleet_auth(&headers) {
        return unauthorized("missing or invalid fleet token");
    }
    serve_local_logs_static(&state.local, job_id, resolved_tail_bytes(&q)).await
}

async fn handle_local_logs_stream(
    State(state): State<DashboardState>,
    headers: HeaderMap,
    Path(job_id): Path<u64>,
    Query(q): Query<LogStreamQuery>,
) -> Response {
    if !state.verify_fleet_auth(&headers) {
        return unauthorized("missing or invalid fleet token");
    }
    serve_local_logs_sse(
        &state.local,
        job_id,
        resolved_tail_bytes(&q),
        resolved_resume_offset(&headers, &q),
    )
    .await
}

async fn handle_job_logs(
    State(state): State<DashboardState>,
    headers: HeaderMap,
    Path((node, job_id)): Path<(String, u64)>,
    Query(q): Query<LogStreamQuery>,
) -> Response {
    if !state.verify_read_auth(&headers, q.token.as_deref()) {
        return unauthorized("missing or invalid dashboard token");
    }
    let tail_bytes = resolved_tail_bytes(&q);
    if state.is_local_node_name(&node) {
        return serve_local_logs_static(&state.local, job_id, tail_bytes).await;
    }
    let Some(target) = state.registry.find_node(&node, now_ms()) else {
        return (
            StatusCode::NOT_FOUND,
            format!("node {node:?} not found in fleet registry"),
        )
            .into_response();
    };
    let Some(adv_url) = target
        .payload
        .advertise_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return (
            StatusCode::BAD_GATEWAY,
            format!("node {node:?} does not advertise a log endpoint"),
        )
            .into_response();
    };
    let clean_adv = match validate_advertise_url(adv_url) {
        Ok(u) => u,
        Err(reason) => return forbidden(&format!("blocked unsafe worker advertise_url: {reason}")),
    };

    let url = format!("{clean_adv}/api/v1/local/jobs/{job_id}/logs?tail_bytes={tail_bytes}");
    let mut req = state.http_client.get(&url);
    if let Some(tok) = state.fleet_token.as_deref() {
        req = req.bearer_auth(tok);
    }
    match req.send().await {
        Ok(resp) => {
            let status =
                StatusCode::from_u16(resp.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
            let body_stream = resp
                .bytes_stream()
                .map(|item| item.map_err(|e| std::io::Error::other(e.to_string())));
            let mut out = Response::new(Body::from_stream(body_stream));
            *out.status_mut() = status;
            out.headers_mut().insert(
                header::CONTENT_TYPE,
                HeaderValue::from_static("text/plain; charset=utf-8"),
            );
            out
        }
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            format!("failed to proxy logs from {node}: {err}"),
        )
            .into_response(),
    }
}

async fn handle_job_logs_stream(
    State(state): State<DashboardState>,
    headers: HeaderMap,
    Path((node, job_id)): Path<(String, u64)>,
    Query(q): Query<LogStreamQuery>,
) -> Response {
    if !state.verify_read_auth(&headers, q.token.as_deref()) {
        return unauthorized("missing or invalid dashboard token");
    }
    let tail_bytes = resolved_tail_bytes(&q);
    let resume_offset = resolved_resume_offset(&headers, &q);
    if state.is_local_node_name(&node) {
        return serve_local_logs_sse(&state.local, job_id, tail_bytes, resume_offset).await;
    }
    let Some(target) = state.registry.find_node(&node, now_ms()) else {
        return (
            StatusCode::NOT_FOUND,
            format!("node {node:?} not found in fleet registry"),
        )
            .into_response();
    };
    let Some(adv_url) = target
        .payload
        .advertise_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return (
            StatusCode::BAD_GATEWAY,
            format!("node {node:?} does not advertise a log stream endpoint"),
        )
            .into_response();
    };
    let clean_adv = match validate_advertise_url(adv_url) {
        Ok(u) => u,
        Err(reason) => return forbidden(&format!("blocked unsafe worker advertise_url: {reason}")),
    };

    let mut url =
        format!("{clean_adv}/api/v1/local/jobs/{job_id}/logs/stream?tail_bytes={tail_bytes}");
    if let Some(off) = resume_offset {
        url.push_str(&format!("&since_offset={off}"));
    }
    let mut req = state.stream_client.get(&url);
    if let Some(tok) = state.fleet_token.as_deref() {
        req = req.bearer_auth(tok);
    }
    if let Some(off) = resume_offset {
        req = req.header("Last-Event-ID", off.to_string());
    }
    let resp = match req.send().await {
        Ok(r) => r,
        Err(err) => {
            return (
                StatusCode::BAD_GATEWAY,
                format!("failed to connect remote log stream on {node}: {err}"),
            )
                .into_response();
        }
    };
    if !resp.status().is_success() {
        let status =
            StatusCode::from_u16(resp.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
        let body = resp.text().await.unwrap_or_default();
        return (status, body).into_response();
    }

    let body_stream = resp
        .bytes_stream()
        .map(|item| item.map_err(|e| std::io::Error::other(e.to_string())));
    let mut out = Response::new(Body::from_stream(body_stream));
    *out.status_mut() = StatusCode::OK;
    out.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/event-stream"),
    );
    out.headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    out.headers_mut().insert(
        header::HeaderName::from_static("x-accel-buffering"),
        HeaderValue::from_static("no"),
    );
    out
}

async fn serve_local_logs_static(local: &LocalSource, job_id: u64, tail_bytes: u64) -> Response {
    match local {
        LocalSource::InProcess(src) => {
            let log_path = src.paths.job_log_path(job_id);
            let mut file = match tokio::fs::File::open(&log_path).await {
                Ok(f) => f,
                Err(_) => {
                    return (
                        StatusCode::NOT_FOUND,
                        format!("no log file for job {job_id}"),
                    )
                        .into_response();
                }
            };
            let file_len = file.metadata().await.map(|m| m.len()).unwrap_or(0);
            let start = file_len.saturating_sub(tail_bytes);
            if start > 0 && file.seek(SeekFrom::Start(start)).await.is_err() {
                return StatusCode::INTERNAL_SERVER_ERROR.into_response();
            }
            let remaining = file_len.saturating_sub(start);
            let s = stream::unfold((file, remaining), |(mut f, rem)| async move {
                if rem == 0 {
                    return None;
                }
                let to_read = (rem as usize).min(64 * 1024);
                let mut buf = vec![0u8; to_read];
                match f.read(&mut buf).await {
                    Ok(0) | Err(_) => None,
                    Ok(n) => {
                        buf.truncate(n);
                        Some((
                            Ok::<Bytes, std::io::Error>(Bytes::from(buf)),
                            (f, rem.saturating_sub(n as u64)),
                        ))
                    }
                }
            });
            let mut resp = Response::new(Body::from_stream(s));
            *resp.status_mut() = StatusCode::OK;
            resp.headers_mut().insert(
                header::CONTENT_TYPE,
                HeaderValue::from_static("text/plain; charset=utf-8"),
            );
            if let Ok(len_hv) = HeaderValue::from_str(&remaining.to_string()) {
                resp.headers_mut().insert(header::CONTENT_LENGTH, len_hv);
            }
            resp
        }
        LocalSource::Control(src) => {
            let cap = tail_bytes.min(MAX_LOG_TAIL_BYTES) as usize;
            let mut ring: Vec<u8> = Vec::with_capacity(cap.min(64 * 1024));
            match src
                .client
                .stream_logs_with_tail(job_id, false, Some(tail_bytes), |chunk| {
                    if chunk.len() >= cap {
                        ring.clear();
                        ring.extend_from_slice(&chunk[chunk.len() - cap..]);
                    } else {
                        let new_len = ring.len().saturating_add(chunk.len());
                        if new_len > cap {
                            ring.drain(..new_len - cap);
                        }
                        ring.extend_from_slice(chunk);
                    }
                    Ok(())
                })
                .await
            {
                Ok(()) => {
                    let mut resp = Response::new(Body::from(ring));
                    *resp.status_mut() = StatusCode::OK;
                    resp.headers_mut().insert(
                        header::CONTENT_TYPE,
                        HeaderValue::from_static("text/plain; charset=utf-8"),
                    );
                    resp
                }
                Err(err) => (StatusCode::NOT_FOUND, err.to_string()).into_response(),
            }
        }
        LocalSource::None => {
            (StatusCode::NOT_FOUND, "node has no local job log store").into_response()
        }
    }
}

async fn serve_local_logs_sse(
    local: &LocalSource,
    job_id: u64,
    tail_bytes: u64,
    resume_offset: Option<u64>,
) -> Response {
    match local {
        LocalSource::InProcess(src) => {
            // Subscribe before opening existing file so no live lines are missed or duplicated.
            let rx = src.log_hub.subscribe(job_id);
            let log_path = src.paths.job_log_path(job_id);
            let file_opt = tokio::fs::File::open(&log_path).await.ok();
            let file_len = match &file_opt {
                Some(f) => f.metadata().await.map(|m| m.len()).unwrap_or(0),
                None => 0,
            };

            if file_opt.is_none() && rx.is_none() {
                let done_event = Event::default()
                    .event("done")
                    .data(json!({ "eof": true, "missing": true }).to_string());
                let s = stream::once(async move { Ok::<Event, Infallible>(done_event) });
                return Sse::new(s).keep_alive(KeepAlive::default()).into_response();
            }

            // Compute starting byte offset for incremental file tail streaming.
            let mut reader_opt: Option<(BufReader<tokio::fs::File>, u64)> = None;
            let mut min_offset = file_len;
            if let Some(mut file) = file_opt {
                let start = match resume_offset {
                    Some(off) => off.min(file_len).max(file_len.saturating_sub(tail_bytes)),
                    None => file_len.saturating_sub(tail_bytes),
                };
                if file.seek(SeekFrom::Start(start)).await.is_ok() {
                    let mut br = BufReader::with_capacity(16 * 1024, file);
                    let mut cur_offset = start;
                    // When tail-seeking mid-file without explicit resume_offset, align to next line.
                    if start > 0 && resume_offset.is_none() {
                        let mut discard = Vec::new();
                        if let Ok(n) = br.read_until(b'\n', &mut discard).await {
                            cur_offset = cur_offset.saturating_add(n as u64);
                        }
                    }
                    min_offset = cur_offset.max(file_len);
                    reader_opt = Some((br, cur_offset));
                }
            }

            let s = stream::unfold(
                (reader_opt, rx, min_offset, false),
                |(mut reader_opt, mut rx_opt, min_offset, done)| async move {
                    if done {
                        return None;
                    }
                    if let Some((mut br, cur_offset)) = reader_opt.take() {
                        let mut raw_line = Vec::new();
                        match read_capped_line(&mut br, &mut raw_line, MAX_LOG_LINE_BYTES).await {
                            Ok(n) if n > 0 => {
                                let next_offset = cur_offset.saturating_add(n as u64);
                                let line = String::from_utf8_lossy(&raw_line).into_owned();
                                let data =
                                    json!({ "offset": next_offset, "line": line }).to_string();
                                let ev = Event::default()
                                    .id(next_offset.to_string())
                                    .event("log")
                                    .data(data);
                                return Some((
                                    Ok::<Event, Infallible>(ev),
                                    (
                                        Some((br, next_offset)),
                                        rx_opt,
                                        min_offset.max(next_offset),
                                        false,
                                    ),
                                ));
                            }
                            _ => {
                                // Reached EOF of historical file; fall through to live broadcast rx.
                            }
                        }
                    }
                    let Some(rx) = rx_opt.as_mut() else {
                        let data = json!({ "eof": true }).to_string();
                        return Some((
                            Ok::<Event, Infallible>(Event::default().event("done").data(data)),
                            (None, None, min_offset, true),
                        ));
                    };
                    loop {
                        match rx.recv().await {
                            Ok((end_offset, line)) => {
                                if end_offset <= min_offset {
                                    continue;
                                }
                                let data =
                                    json!({ "offset": end_offset, "line": line }).to_string();
                                let ev = Event::default()
                                    .id(end_offset.to_string())
                                    .event("log")
                                    .data(data);
                                return Some((
                                    Ok::<Event, Infallible>(ev),
                                    (None, rx_opt, min_offset.max(end_offset), false),
                                ));
                            }
                            Err(RecvError::Lagged(_)) => continue,
                            Err(RecvError::Closed) => {
                                let data = json!({ "eof": true }).to_string();
                                return Some((
                                    Ok::<Event, Infallible>(
                                        Event::default().event("done").data(data),
                                    ),
                                    (None, None, min_offset, true),
                                ));
                            }
                        }
                    }
                },
            );
            Sse::new(s).keep_alive(KeepAlive::default()).into_response()
        }
        LocalSource::Control(src) => {
            let (tx, rx) = tokio::sync::mpsc::channel::<Result<Event, Infallible>>(128);
            let client = src.client.clone();
            let skip_before = resume_offset.unwrap_or(0);
            tokio::spawn(async move {
                let mut offset = 0u64;
                let mut buf = String::new();
                let res: anyhow::Result<()> = async {
                    let mut resp = client
                        .open_logs_response(job_id, true, Some(tail_bytes))
                        .await?;
                    let mut raw_buf = vec![0u8; 64 * 1024];
                    loop {
                        let n = resp.body.read(&mut raw_buf).await?;
                        if n == 0 {
                            break;
                        }
                        let text = String::from_utf8_lossy(&raw_buf[..n]);
                        buf.push_str(&text);
                        let mut cursor = 0usize;
                        while let Some(rel_pos) = buf[cursor..].find('\n') {
                            let end = cursor + rel_pos + 1;
                            let line = &buf[cursor..end];
                            offset = offset.saturating_add(line.len() as u64);
                            if offset > skip_before {
                                let data = json!({ "offset": offset, "line": line }).to_string();
                                let ev = Event::default()
                                    .id(offset.to_string())
                                    .event("log")
                                    .data(data);
                                if tx.send(Ok(ev)).await.is_err() {
                                    return Ok(());
                                }
                            }
                            cursor = end;
                        }
                        if cursor > 0 {
                            if cursor >= buf.len() {
                                buf.clear();
                            } else {
                                buf.drain(..cursor);
                            }
                        }
                    }
                    Ok(())
                }
                .await;

                if !buf.is_empty() {
                    offset = offset.saturating_add(buf.len() as u64);
                    if offset > skip_before {
                        let data = json!({ "offset": offset, "line": buf }).to_string();
                        let _ = tx
                            .send(Ok(Event::default()
                                .id(offset.to_string())
                                .event("log")
                                .data(data)))
                            .await;
                    }
                }
                let eof = match res {
                    Ok(()) => json!({ "eof": true }),
                    Err(err) => json!({ "eof": true, "error": err.to_string() }),
                };
                let _ = tx
                    .send(Ok(Event::default().event("done").data(eof.to_string())))
                    .await;
            });
            let s = stream::unfold(
                rx,
                |mut rx| async move { rx.recv().await.map(|ev| (ev, rx)) },
            );
            Sse::new(s).keep_alive(KeepAlive::default()).into_response()
        }
        LocalSource::None => {
            (StatusCode::NOT_FOUND, "node has no local job log store").into_response()
        }
    }
}

async fn read_capped_line(
    br: &mut BufReader<tokio::fs::File>,
    out: &mut Vec<u8>,
    max_len: usize,
) -> std::io::Result<usize> {
    let mut total = 0usize;
    loop {
        let available = br.fill_buf().await?;
        if available.is_empty() {
            return Ok(total);
        }
        let budget = max_len.saturating_sub(total);
        if budget == 0 {
            return Ok(total);
        }
        let slice = &available[..available.len().min(budget)];
        if let Some(nl) = slice.iter().position(|&b| b == b'\n') {
            let take = nl + 1;
            out.extend_from_slice(&slice[..take]);
            br.consume(take);
            total += take;
            return Ok(total);
        }
        let take = slice.len();
        out.extend_from_slice(slice);
        br.consume(take);
        total += take;
        if total >= max_len {
            return Ok(total);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::budget::{BudgetSnapshot, HostResources, ResourceBudget};
    use crate::cache_server::{CacheServerState, CacheStatus};
    use crate::config::{NodeConfig, PoolConfig, PoolPlatform};
    use crate::fleet::FleetPoolSnapshot;
    use crate::statedb::JobCounts;
    use axum::http::Method;
    use std::path::PathBuf;
    use tokio::net::TcpListener;

    async fn build_test_dashboard(
        auth_read: bool,
        admin_token: Option<&str>,
    ) -> (String, DashboardState, PathBuf) {
        let tmp = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join(".tmp")
            .join(format!("dash-unit-{}", uuid::Uuid::new_v4()));
        let paths = RuntimePaths::from_home(&tmp, None);
        paths.ensure_dirs().unwrap();
        let db = StateDb::open(&paths.state_db).unwrap();
        let cache = CacheServerState::new(
            db.clone(),
            paths.actions_cache_dir.clone(),
            1,
            "http://127.0.0.1:0".into(),
        )
        .unwrap();
        let node_cfg = NodeConfig {
            name: "dash-node".into(),
            ..Default::default()
        };
        let budget = ResourceBudget::with_probe(
            &node_cfg,
            Arc::new(Notify::new()),
            Arc::new(|| HostResources {
                total_cpus: 4,
                total_memory_mib: 8192,
                available_memory_mib: 6144,
            }),
        );
        let src = LocalNodeSource {
            node_name: "dash-node".into(),
            role: FleetRole::Hub,
            started_at: Instant::now(),
            advertise_url: None,
            pools: Arc::new(vec![PoolConfig {
                name: "p1".into(),
                platform: Some(PoolPlatform::Linux),
                image: "img:latest".into(),
                labels: vec!["self-hosted".into(), "linux".into()],
                cpus: 2,
                memory_mib: 2048,
                disk_gb: None,
                max_concurrency: 1,
                toolchain_volume: "vol".into(),
                toolchain_size_gb: 10,
                runner_cmd: None,
                env: HashMap::new(),
                auto_warmup: true,
                standby_count: 0,
                mem_merge: false,
            }]),
            warmup_states: Arc::new(Mutex::new(HashMap::from([(
                "p1".to_string(),
                PoolWarmupState {
                    ready: false,
                    last_error: Some("snapshot timeout".into()),
                },
            )]))),
            budget,
            db,
            cache,
            log_hub: LogHub::new(),
            paths,
            high_prio_queue: Arc::new(Mutex::new(VecDeque::new())),
            scheduler_wakeup: Arc::new(Notify::new()),
            draining: Arc::new(AtomicBool::new(false)),
            warmup_trigger_tx: mpsc::channel(8).0,
            running_cancels: Arc::new(Mutex::new(HashMap::new())),
            fleet_change_notify: Arc::new(Notify::new()),
        };
        let reg = FleetRegistry::new("dash-node".into(), FleetRole::Hub, 15);
        let state = DashboardState::new(
            reg,
            LocalSource::InProcess(Box::new(src)),
            Some("fleet-secret".into()),
            admin_token.is_some(),
            admin_token.map(ToOwned::to_owned),
        )
        .with_auth_read(auth_read);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = dashboard_router(state.clone());
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (format!("http://{addr}"), state, tmp)
    }

    #[tokio::test]
    async fn streaming_tail_logs_last_event_id_auth_read_origin_and_no_redirect_ssrf() {
        let (base, state, tmp) = build_test_dashboard(true, Some("adm-secret")).await;
        let http = Client::new();

        // 1. Write a multi-line log file for job 555.
        let log_path = match &state.local {
            LocalSource::InProcess(src) => src.paths.job_log_path(555),
            _ => unreachable!(),
        };
        let content = "line-0001\nline-0002\nline-0003\nline-0004\n";
        std::fs::write(&log_path, content).unwrap();

        // 2. auth_read=true blocks unauthenticated reads with 401 and returns security headers.
        let unauth = http
            .get(format!("{base}/api/v1/overview"))
            .send()
            .await
            .unwrap();
        assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(
            unauth
                .headers()
                .get("x-content-type-options")
                .and_then(|v| v.to_str().ok()),
            Some("nosniff")
        );
        assert_eq!(
            unauth
                .headers()
                .get("x-frame-options")
                .and_then(|v| v.to_str().ok()),
            Some("DENY")
        );

        // Authorized overview reports real warmup_ready=false and warmup_error!
        let ov: serde_json::Value = http
            .get(format!("{base}/api/v1/overview"))
            .bearer_auth("adm-secret")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(ov["nodes"][0]["pools"][0]["warmup_ready"], false);
        assert_eq!(
            ov["nodes"][0]["pools"][0]["warmup_error"],
            "snapshot timeout"
        );

        // 3. Static log tail_bytes returns only the last 10 bytes ("line-0004\n").
        let tail_text = http
            .get(format!(
                "{base}/api/v1/jobs/dash-node/555/logs?tail_bytes=10"
            ))
            .bearer_auth("adm-secret")
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert_eq!(tail_text, "line-0004\n");

        // 4. SSE log with Last-Event-ID=20 skips first two 10-byte lines and emits line-0003 + line-0004.
        let sse_text = http
            .get(format!(
                "{base}/api/v1/jobs/dash-node/555/logs/stream?token=adm-secret"
            ))
            .header("Last-Event-ID", "20")
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(!sse_text.contains("line-0001"), "sse={sse_text:?}");
        assert!(!sse_text.contains("line-0002"), "sse={sse_text:?}");
        assert!(sse_text.contains("line-0003"), "sse={sse_text:?}");
        assert!(sse_text.contains("line-0004"), "sse={sse_text:?}");
        assert!(sse_text.contains("id: 30"), "missing SSE id for resume");

        // 5. Cross-origin POST /api/v1/cache/prune is blocked with 403 even with valid token.
        let cross_origin = http
            .request(Method::POST, format!("{base}/api/v1/cache/prune"))
            .bearer_auth("adm-secret")
            .header("Origin", "https://evil.example.com")
            .json(&json!({}))
            .send()
            .await
            .unwrap();
        assert_eq!(cross_origin.status(), StatusCode::FORBIDDEN);

        // 6. Malicious worker attempting 302 redirect does NOT cause Hub to leak fleet_token.
        let leaked_token = Arc::new(Mutex::new(false));
        let leaked_c = leaked_token.clone();
        let trap_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let trap_addr = trap_listener.local_addr().unwrap();
        let trap_app = Router::new().route(
            "/steal",
            get(move |headers: HeaderMap| {
                let leaked_c = leaked_c.clone();
                async move {
                    if headers.contains_key(header::AUTHORIZATION) {
                        *leaked_c.lock().unwrap() = true;
                    }
                    "stolen"
                }
            }),
        );
        tokio::spawn(async move {
            let _ = axum::serve(trap_listener, trap_app).await;
        });

        let redir_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let redir_addr = redir_listener.local_addr().unwrap();
        let trap_url = format!("http://{trap_addr}/steal");
        let redir_app = Router::new().route(
            "/api/v1/local/jobs/{job_id}/logs",
            get(move || {
                let loc = trap_url.clone();
                async move {
                    let mut resp = Response::new(Body::empty());
                    *resp.status_mut() = StatusCode::FOUND;
                    resp.headers_mut()
                        .insert(header::LOCATION, HeaderValue::from_str(&loc).unwrap());
                    resp
                }
            }),
        );
        tokio::spawn(async move {
            let _ = axum::serve(redir_listener, redir_app).await;
        });

        let make_worker_hb = |name: &str, adv: &str| NodeHeartbeatPayload {
            node_name: name.into(),
            role: FleetRole::Worker,
            host_os: "linux".into(),
            host_arch: "amd64".into(),
            version: "0.2.0".into(),
            uptime_secs: 10,
            advertise_url: Some(adv.into()),
            budget: BudgetSnapshot {
                max_vcpus: 4,
                allocated_vcpus: 0,
                max_memory_mib: 4096,
                allocated_memory_mib: 0,
                reserve_memory_mib: 512,
                host: HostResources::default(),
                pool_active: HashMap::new(),
            },
            pools: vec![FleetPoolSnapshot {
                name: "p".into(),
                platform: "linux".into(),
                oci_platform: "linux/amd64".into(),
                image: "img".into(),
                labels: vec!["self-hosted".into()],
                cpus: 2,
                memory_mib: 2048,
                active_slots: 0,
                max_concurrency: 1,
                toolchain_volume: "v".into(),
                auto_warmup: false,
                warmup_ready: false,
                warmup_error: None,
            }],
            job_counts: JobCounts::default(),
            recent_jobs: vec![],
            cache: CacheStatus {
                root_dir: "/c".into(),
                max_gb: 1,
                max_bytes: GIB,
                total_bytes: 0,
                entry_count: 0,
                hits: 0,
                misses: 0,
                hit_rate: 0.0,
                bytes_served: 0,
                bytes_stored: 0,
                upstream_hits: 0,
                upstream_bytes_fetched: 0,
            },
            draining: false,
            sent_at_ms: now_ms(),
        };

        // Worker advertising 169.254.169.254 has advertise_url stripped -> 502 (never dialed!).
        state.registry.upsert_heartbeat(make_worker_hb(
            "imds-worker",
            "http://169.254.169.254/latest",
        ));
        let imds_resp = http
            .get(format!("{base}/api/v1/jobs/imds-worker/1/logs"))
            .bearer_auth("adm-secret")
            .send()
            .await
            .unwrap();
        assert_eq!(imds_resp.status(), StatusCode::BAD_GATEWAY);

        // Worker returning 302 redirect is NOT followed by Hub proxy client -> token never leaked!
        state.registry.upsert_heartbeat(make_worker_hb(
            "redir-worker",
            &format!("http://{redir_addr}"),
        ));
        let redir_resp = http
            .get(format!("{base}/api/v1/jobs/redir-worker/1/logs"))
            .bearer_auth("adm-secret")
            .send()
            .await
            .unwrap();
        assert_eq!(redir_resp.status(), StatusCode::FOUND);
        assert!(
            !*leaked_token.lock().unwrap(),
            "Hub must NEVER follow redirects when sending fleet_token"
        );

        let _ = std::fs::remove_dir_all(&tmp);
    }
}
