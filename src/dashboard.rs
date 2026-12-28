use crate::budget::ResourceBudget;
use crate::cache_server::{CachePruneResult, CacheServerState};
use crate::config::{FleetRole, PoolConfig, RuntimePaths};
use crate::control::{ControlClient, PruneRequest};
use crate::fleet::{
    host_arch_name, host_os_name, FleetPoolSnapshot, FleetRegistry, HeartbeatResponse,
    NodeHeartbeatPayload, MAX_HEARTBEAT_RECENT_JOBS,
};
use crate::github::QueuedJob;
use crate::oskit_runner::LogHub;
use crate::statedb::{now_ms, StateDb};
use crate::webhook::constant_time_eq;
use axum::body::{Body, Bytes};
use axum::extract::{Path, Query, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures_util::stream::{self, Stream};
use futures_util::StreamExt;
use reqwest::Client;
use serde::Deserialize;
use serde_json::json;
use std::collections::VecDeque;
use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::Notify;

const DASHBOARD_HTML: &str = include_str!("ui/dashboard.html");
const GIB: u64 = 1024 * 1024 * 1024;

#[derive(Clone)]
pub struct LocalNodeSource {
    pub node_name: String,
    pub role: FleetRole,
    pub started_at: Instant,
    pub advertise_url: Option<String>,
    pub pools: Arc<Vec<PoolConfig>>,
    pub budget: ResourceBudget,
    pub db: StateDb,
    pub cache: CacheServerState,
    pub log_hub: LogHub,
    pub paths: RuntimePaths,
    pub high_prio_queue: Arc<Mutex<VecDeque<QueuedJob>>>,
    pub scheduler_wakeup: Arc<Notify>,
}

impl LocalNodeSource {
    pub fn snapshot(&self) -> Option<NodeHeartbeatPayload> {
        let budget = self.budget.snapshot();
        let job_counts = self.db.job_counts().ok()?;
        let recent_jobs = self.db.list_jobs(MAX_HEARTBEAT_RECENT_JOBS).ok()?;
        let cache = self.cache.status().ok()?;
        let pools = self
            .pools
            .iter()
            .map(|p| {
                let active = *budget.pool_active.get(&p.name).unwrap_or(&0);
                FleetPoolSnapshot::from_pool(p, active)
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
                let os_part = match p.platform.as_str() {
                    "macos" => "darwin",
                    other => other,
                };
                let oci_platform = format!("{os_part}/{arch}");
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
                    auto_warmup: false,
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
            sent_at_ms: now_ms(),
        })
    }
}

#[derive(Clone)]
pub enum LocalSource {
    InProcess(LocalNodeSource),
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
    pub http_client: Client,
    pub stream_client: Client,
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
            .build()
            .unwrap_or_else(|_| Client::new());
        let stream_client = Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .build()
            .unwrap_or_else(|_| Client::new());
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
            http_client,
            stream_client,
        }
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
        // Internal Fleet communication routes (strictly Bearer / X-RunnerKit-Token authenticated)
        .route("/api/v1/fleet/heartbeat", post(handle_fleet_heartbeat))
        .route("/api/v1/fleet/wakeup", post(handle_fleet_wakeup))
        .route("/api/v1/local/jobs/{job_id}/logs", get(handle_local_logs))
        .route(
            "/api/v1/local/jobs/{job_id}/logs/stream",
            get(handle_local_logs_stream),
        )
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

fn unauthorized(msg: &str) -> Response {
    (
        StatusCode::UNAUTHORIZED,
        Json(json!({ "ok": false, "error": msg })),
    )
        .into_response()
}

async fn handle_index() -> Response {
    let mut resp = Response::new(Body::from(DASHBOARD_HTML));
    *resp.status_mut() = StatusCode::OK;
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/html; charset=utf-8"),
    );
    resp.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("no-cache"),
    );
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

async fn handle_overview(State(state): State<DashboardState>) -> Response {
    state.refresh_local_snapshot().await;
    let overview = state.registry.overview(now_ms());
    (StatusCode::OK, Json(overview)).into_response()
}

async fn handle_nodes(State(state): State<DashboardState>) -> Response {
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
}

fn default_jobs_limit() -> usize {
    100
}

async fn handle_jobs(State(state): State<DashboardState>, Query(q): Query<JobsQuery>) -> Response {
    state.refresh_local_snapshot().await;
    let limit = q.limit.clamp(1, 500);
    let jobs = state
        .registry
        .jobs(limit, q.node.as_deref(), q.status.as_deref());
    (StatusCode::OK, Json(jobs)).into_response()
}

async fn handle_cache(State(state): State<DashboardState>) -> Response {
    state.refresh_local_snapshot().await;
    let summary = state.registry.cache_summary(now_ms());
    (StatusCode::OK, Json(summary)).into_response()
}

async fn handle_cache_prune(
    State(state): State<DashboardState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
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
                    Err(err) => return (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response(),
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
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let rx = state.registry.subscribe_events();
    state.refresh_local_snapshot().await;
    let initial = serde_json::to_string(&state.registry.overview(now_ms())).unwrap_or_default();

    let s = stream::unfold(
        (state, rx, Some(initial), tokio::time::interval(Duration::from_secs(1))),
        |(state, mut rx, mut first, mut ticker)| async move {
            if let Some(json_str) = first.take() {
                ticker.tick().await;
                let ev = Event::default().event("overview").data(json_str);
                return Some((Ok(ev), (state, rx, None, ticker)));
            }
            loop {
                tokio::select! {
                    _ = ticker.tick() => {
                        state.refresh_local_snapshot().await;
                        let data = serde_json::to_string(&state.registry.overview(now_ms()))
                            .unwrap_or_default();
                        let ev = Event::default().event("overview").data(data);
                        return Some((Ok(ev), (state, rx, None, ticker)));
                    }
                    res = rx.recv() => {
                        match res {
                            Ok(()) => {
                                let data = serde_json::to_string(&state.registry.overview(now_ms()))
                                    .unwrap_or_default();
                                let ev = Event::default().event("overview").data(data);
                                return Some((Ok(ev), (state, rx, None, ticker)));
                            }
                            Err(RecvError::Lagged(_)) => continue,
                            Err(RecvError::Closed) => return None,
                        }
                    }
                }
            }
        },
    );

    Sse::new(s).keep_alive(KeepAlive::default())
}

async fn handle_fleet_heartbeat(
    State(state): State<DashboardState>,
    headers: HeaderMap,
    Json(payload): Json<NodeHeartbeatPayload>,
) -> Response {
    if !state.verify_fleet_auth(&headers) {
        return unauthorized("missing or invalid fleet token");
    }
    let node_name = payload.node_name.clone();
    state.registry.upsert_heartbeat(payload);
    let wakeups = state.registry.drain_wakeups(&node_name);
    (
        StatusCode::OK,
        Json(HeartbeatResponse {
            ok: true,
            hub_node: state.registry.hub_node().to_string(),
            server_time_ms: now_ms(),
            wakeups,
        }),
    )
        .into_response()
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
                let mut q = src.high_prio_queue.lock().unwrap();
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

async fn handle_local_logs(
    State(state): State<DashboardState>,
    headers: HeaderMap,
    Path(job_id): Path<u64>,
) -> Response {
    if !state.verify_fleet_auth(&headers) {
        return unauthorized("missing or invalid fleet token");
    }
    serve_local_logs_static(&state.local, job_id).await
}

async fn handle_local_logs_stream(
    State(state): State<DashboardState>,
    headers: HeaderMap,
    Path(job_id): Path<u64>,
) -> Response {
    if !state.verify_fleet_auth(&headers) {
        return unauthorized("missing or invalid fleet token");
    }
    serve_local_logs_sse(&state.local, job_id).await
}

async fn handle_job_logs(
    State(state): State<DashboardState>,
    Path((node, job_id)): Path<(String, u64)>,
) -> Response {
    if state.is_local_node_name(&node) {
        return serve_local_logs_static(&state.local, job_id).await;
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

    let url = format!(
        "{}/api/v1/local/jobs/{job_id}/logs",
        adv_url.trim_end_matches('/')
    );
    let mut req = state.http_client.get(&url);
    if let Some(tok) = state.fleet_token.as_deref() {
        req = req.bearer_auth(tok);
    }
    match req.send().await {
        Ok(resp) => {
            let status = StatusCode::from_u16(resp.status().as_u16())
                .unwrap_or(StatusCode::BAD_GATEWAY);
            let bytes = resp.bytes().await.unwrap_or_default();
            let mut out = Response::new(Body::from(bytes));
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
    Path((node, job_id)): Path<(String, u64)>,
) -> Response {
    if state.is_local_node_name(&node) {
        return serve_local_logs_sse(&state.local, job_id).await;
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

    let url = format!(
        "{}/api/v1/local/jobs/{job_id}/logs/stream",
        adv_url.trim_end_matches('/')
    );
    let mut req = state.stream_client.get(&url);
    if let Some(tok) = state.fleet_token.as_deref() {
        req = req.bearer_auth(tok);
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
        let status = StatusCode::from_u16(resp.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
        let body = resp.text().await.unwrap_or_default();
        return (status, body).into_response();
    }

    let body_stream = resp.bytes_stream().map(|item| {
        item.map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e.to_string()))
    });
    let mut out = Response::new(Body::from_stream(body_stream));
    *out.status_mut() = StatusCode::OK;
    out.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/event-stream"),
    );
    out.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("no-cache"),
    );
    out.headers_mut().insert(
        header::HeaderName::from_static("x-accel-buffering"),
        HeaderValue::from_static("no"),
    );
    out
}

async fn serve_local_logs_static(local: &LocalSource, job_id: u64) -> Response {
    match local {
        LocalSource::InProcess(src) => {
            let log_path = src.paths.job_log_path(job_id);
            match tokio::fs::read(&log_path).await {
                Ok(bytes) => {
                    let mut resp = Response::new(Body::from(bytes));
                    *resp.status_mut() = StatusCode::OK;
                    resp.headers_mut().insert(
                        header::CONTENT_TYPE,
                        HeaderValue::from_static("text/plain; charset=utf-8"),
                    );
                    resp
                }
                Err(_) => (
                    StatusCode::NOT_FOUND,
                    format!("no log file for job {job_id}"),
                )
                    .into_response(),
            }
        }
        LocalSource::Control(src) => {
            let mut buf = Vec::new();
            match src
                .client
                .stream_logs(job_id, false, |chunk| {
                    buf.extend_from_slice(chunk);
                    Ok(())
                })
                .await
            {
                Ok(()) => {
                    let mut resp = Response::new(Body::from(buf));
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
        LocalSource::None => (
            StatusCode::NOT_FOUND,
            "node has no local job log store",
        )
            .into_response(),
    }
}

async fn serve_local_logs_sse(local: &LocalSource, job_id: u64) -> Response {
    match local {
        LocalSource::InProcess(src) => {
            // Subscribe before reading existing file so no lines are missed or duplicated.
            let rx = src.log_hub.subscribe(job_id);
            let log_path = src.paths.job_log_path(job_id);
            let initial = tokio::fs::read(&log_path).await.unwrap_or_default();
            if initial.is_empty() && rx.is_none() {
                let done_event = Event::default()
                    .event("done")
                    .data(json!({ "eof": true, "missing": true }).to_string());
                let s = stream::once(async move { Ok::<Event, Infallible>(done_event) });
                return Sse::new(s).keep_alive(KeepAlive::default()).into_response();
            }

            let initial_len = initial.len() as u64;
            let initial_lines = split_initial_lines(&initial);

            let s = stream::unfold(
                (initial_lines, rx, initial_len, false),
                |(mut pending, mut rx_opt, min_offset, done)| async move {
                    if done {
                        return None;
                    }
                    if let Some((off, line)) = pending.pop_front() {
                        let data = json!({ "offset": off, "line": line }).to_string();
                        return Some((
                            Ok::<Event, Infallible>(Event::default().event("log").data(data)),
                            (pending, rx_opt, min_offset, false),
                        ));
                    }
                    let Some(rx) = rx_opt.as_mut() else {
                        let data = json!({ "eof": true }).to_string();
                        return Some((
                            Ok::<Event, Infallible>(Event::default().event("done").data(data)),
                            (pending, None, min_offset, true),
                        ));
                    };
                    loop {
                        match rx.recv().await {
                            Ok((end_offset, line)) => {
                                if end_offset <= min_offset {
                                    continue;
                                }
                                let data = json!({ "offset": end_offset, "line": line }).to_string();
                                return Some((
                                    Ok::<Event, Infallible>(
                                        Event::default().event("log").data(data),
                                    ),
                                    (pending, rx_opt, min_offset.max(end_offset), false),
                                ));
                            }
                            Err(RecvError::Lagged(_)) => continue,
                            Err(RecvError::Closed) => {
                                let data = json!({ "eof": true }).to_string();
                                return Some((
                                    Ok::<Event, Infallible>(
                                        Event::default().event("done").data(data),
                                    ),
                                    (pending, None, min_offset, true),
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
            tokio::spawn(async move {
                let mut offset = 0u64;
                let mut buf = String::new();
                let res = client
                    .stream_logs(job_id, true, |chunk| {
                        let text = String::from_utf8_lossy(chunk);
                        buf.push_str(&text);
                        while let Some(pos) = buf.find('\n') {
                            let line = buf[..=pos].to_string();
                            buf.drain(..=pos);
                            offset = offset.saturating_add(line.len() as u64);
                            let data = json!({ "offset": offset, "line": line }).to_string();
                            let _ = tx.try_send(Ok(Event::default().event("log").data(data)));
                        }
                        Ok(())
                    })
                    .await;
                if !buf.is_empty() {
                    offset = offset.saturating_add(buf.len() as u64);
                    let data = json!({ "offset": offset, "line": buf }).to_string();
                    let _ = tx.send(Ok(Event::default().event("log").data(data))).await;
                }
                let eof = match res {
                    Ok(()) => json!({ "eof": true }),
                    Err(err) => json!({ "eof": true, "error": err.to_string() }),
                };
                let _ = tx
                    .send(Ok(Event::default().event("done").data(eof.to_string())))
                    .await;
            });
            let s = stream::unfold(rx, |mut rx| async move {
                rx.recv().await.map(|ev| (ev, rx))
            });
            Sse::new(s).keep_alive(KeepAlive::default()).into_response()
        }
        LocalSource::None => (
            StatusCode::NOT_FOUND,
            "node has no local job log store",
        )
            .into_response(),
    }
}

fn split_initial_lines(initial: &[u8]) -> VecDeque<(u64, String)> {
    let text = String::from_utf8_lossy(initial);
    let mut out = VecDeque::new();
    let mut offset = 0u64;
    for part in text.split_inclusive('\n') {
        offset = offset.saturating_add(part.len() as u64);
        out.push_back((offset, part.to_string()));
    }
    out
}
