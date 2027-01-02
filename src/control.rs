use crate::budget::{BudgetSnapshot, ResourceBudget};
use crate::cache_server::{CachePruneResult, CacheServerState, CacheStatus};
use crate::config::{PoolConfig, RuntimePaths};
use crate::oskit_runner::{LogHub, PoolWarmupState};
use crate::statedb::{JobCounts, JobRecord, StateDb};
use anyhow::{bail, Result};
use axum::body::{Body, Bytes};
use axum::extract::{Path, Query, State};
use axum::http::{header, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures_util::stream;
use oskit_client::{Endpoint, Transport};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::io::SeekFrom;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::{mpsc, watch, Notify};

const GIB: u64 = 1024 * 1024 * 1024;
const CONTROL_LOG_READ_BUF: usize = 64 * 1024;
pub const MAX_CONTROL_LOG_TAIL_BYTES: u64 = 16 * 1024 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PoolStatus {
    pub name: String,
    pub platform: String,
    pub image: String,
    pub labels: Vec<String>,
    pub cpus: u32,
    pub memory_mib: u64,
    pub active_slots: usize,
    pub max_concurrency: usize,
    pub toolchain_volume: String,
    #[serde(default)]
    pub auto_warmup: bool,
    #[serde(default)]
    pub warmup_ready: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub warmup_error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DaemonStatus {
    pub node_name: String,
    pub uptime_secs: u64,
    pub budget: BudgetSnapshot,
    pub pools: Vec<PoolStatus>,
    pub jobs: JobCounts,
    pub cache: CacheStatus,
    pub cache_listen_addr: String,
    pub webhook_listen_addr: Option<String>,
    #[serde(default)]
    pub draining: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DrainRequest {
    pub draining: bool,
}

#[derive(Clone)]
pub struct ControlState {
    pub node_name: String,
    pub started_at: Instant,
    pub pools: Arc<Vec<PoolConfig>>,
    pub warmup_states: Arc<Mutex<HashMap<String, PoolWarmupState>>>,
    pub budget: ResourceBudget,
    pub db: StateDb,
    pub cache: CacheServerState,
    pub log_hub: LogHub,
    pub paths: RuntimePaths,
    pub cache_listen_addr: String,
    pub webhook_listen_addr: Option<String>,
    pub draining: Arc<AtomicBool>,
    pub warmup_trigger_tx: mpsc::Sender<String>,
    pub running_cancels: Arc<Mutex<HashMap<u64, watch::Sender<bool>>>>,
    pub scheduler_wakeup: Arc<Notify>,
    pub fleet_change_notify: Arc<Notify>,
}

pub fn control_router(state: ControlState) -> Router {
    Router::new()
        .route("/v1/status", get(handle_status))
        .route("/v1/jobs", get(handle_jobs))
        .route("/v1/logs/{job_id}", get(handle_logs))
        .route("/v1/cache/status", get(handle_cache_status))
        .route("/v1/cache/prune", post(handle_cache_prune))
        .route("/v1/node/drain", post(handle_node_drain))
        .route("/v1/pools/{name}/warmup", post(handle_pool_warmup))
        .route("/v1/jobs/{job_id}/cancel", post(handle_job_cancel))
        .with_state(state)
}

async fn handle_status(State(state): State<ControlState>) -> Response {
    let budget = state.budget.snapshot();
    let jobs = match state.db.job_counts() {
        Ok(c) => c,
        Err(err) => return (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response(),
    };
    let cache = match state.cache.status() {
        Ok(c) => c,
        Err(err) => return (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response(),
    };
    let warmups = state
        .warmup_states
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clone();
    let pools = state
        .pools
        .iter()
        .map(|p| {
            let ws = warmups.get(&p.name);
            PoolStatus {
                name: p.name.clone(),
                platform: p.resolved_platform().to_string(),
                image: p.image.clone(),
                labels: p.normalized_labels(),
                cpus: p.cpus,
                memory_mib: p.memory_mib,
                active_slots: *budget.pool_active.get(&p.name).unwrap_or(&0),
                max_concurrency: p.max_concurrency,
                toolchain_volume: p.toolchain_volume.clone(),
                auto_warmup: p.auto_warmup,
                warmup_ready: ws.map(|w| w.ready).unwrap_or(false),
                warmup_error: ws.and_then(|w| w.last_error.clone()),
            }
        })
        .collect();

    (
        StatusCode::OK,
        Json(DaemonStatus {
            node_name: state.node_name.clone(),
            uptime_secs: state.started_at.elapsed().as_secs(),
            budget,
            pools,
            jobs,
            cache,
            cache_listen_addr: state.cache_listen_addr.clone(),
            webhook_listen_addr: state.webhook_listen_addr.clone(),
            draining: state.draining.load(Ordering::Acquire),
        }),
    )
        .into_response()
}

#[derive(Deserialize)]
struct JobsQuery {
    #[serde(default = "default_jobs_limit")]
    limit: usize,
}

fn default_jobs_limit() -> usize {
    50
}

async fn handle_jobs(State(state): State<ControlState>, Query(q): Query<JobsQuery>) -> Response {
    match state.db.list_jobs(q.limit) {
        Ok(items) => (StatusCode::OK, Json(items)).into_response(),
        Err(err) => (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response(),
    }
}

#[derive(Deserialize)]
struct LogsQuery {
    #[serde(default)]
    follow: bool,
    #[serde(default)]
    tail_bytes: Option<u64>,
}

async fn handle_logs(
    State(state): State<ControlState>,
    Path(job_id): Path<u64>,
    Query(q): Query<LogsQuery>,
) -> Response {
    // Subscribe BEFORE opening existing file to guarantee zero gap and zero duplication.
    let rx = if q.follow {
        state.log_hub.subscribe(job_id)
    } else {
        None
    };

    let tail_limit = q
        .tail_bytes
        .unwrap_or(MAX_CONTROL_LOG_TAIL_BYTES)
        .clamp(1, MAX_CONTROL_LOG_TAIL_BYTES);

    let log_path = state.paths.job_log_path(job_id);
    let file_opt = match tokio::fs::File::open(&log_path).await {
        Ok(f) => Some(f),
        Err(_) if rx.is_some() => None,
        Err(_) => {
            return (
                StatusCode::NOT_FOUND,
                format!("no log file for job {job_id}"),
            )
                .into_response();
        }
    };

    let (file_stream_opt, file_len) = match file_opt {
        Some(mut file) => {
            let total_len = file.metadata().await.map(|m| m.len()).unwrap_or(0);
            let start = total_len.saturating_sub(tail_limit);
            if start > 0 && file.seek(SeekFrom::Start(start)).await.is_err() {
                return StatusCode::INTERNAL_SERVER_ERROR.into_response();
            }
            let remaining = total_len.saturating_sub(start);
            (Some((file, remaining)), total_len)
        }
        None => (None, 0),
    };

    let live_rx = rx.filter(|_| q.follow);
    let s = stream::unfold(
        (file_stream_opt, live_rx, file_len),
        |(mut file_opt, mut rx_opt, min_offset)| async move {
            if let Some((mut file, rem)) = file_opt.take() {
                if rem > 0 {
                    let to_read = (rem as usize).min(CONTROL_LOG_READ_BUF);
                    let mut buf = vec![0u8; to_read];
                    match file.read(&mut buf).await {
                        Ok(n) if n > 0 => {
                            buf.truncate(n);
                            let next_rem = rem.saturating_sub(n as u64);
                            let next_file = if next_rem > 0 {
                                Some((file, next_rem))
                            } else {
                                None
                            };
                            return Some((
                                Ok::<Bytes, std::io::Error>(Bytes::from(buf)),
                                (next_file, rx_opt, min_offset),
                            ));
                        }
                        _ => {}
                    }
                }
            }
            let rx = rx_opt.as_mut()?;
            loop {
                match rx.recv().await {
                    Ok((end_offset, line)) => {
                        if end_offset <= min_offset {
                            continue;
                        }
                        return Some((
                            Ok::<Bytes, std::io::Error>(Bytes::from(line)),
                            (None, rx_opt, min_offset.max(end_offset)),
                        ));
                    }
                    Err(RecvError::Lagged(_)) => continue,
                    Err(RecvError::Closed) => return None,
                }
            }
        },
    );

    let mut resp = Response::new(Body::from_stream(s));
    *resp.status_mut() = StatusCode::OK;
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    resp
}

async fn handle_cache_status(State(state): State<ControlState>) -> Response {
    match state.cache.status() {
        Ok(st) => (StatusCode::OK, Json(st)).into_response(),
        Err(err) => (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response(),
    }
}

#[derive(Default, Deserialize)]
pub struct PruneRequest {
    #[serde(default)]
    pub max_gb: Option<u64>,
}

async fn handle_cache_prune(State(state): State<ControlState>, body: Bytes) -> Response {
    let req: PruneRequest = if body.is_empty() {
        PruneRequest::default()
    } else {
        match serde_json::from_slice(&body) {
            Ok(r) => r,
            Err(err) => return (StatusCode::BAD_REQUEST, err.to_string()).into_response(),
        }
    };
    let target = match req.max_gb {
        Some(gb) => gb.saturating_mul(GIB),
        None => match state.cache.status() {
            Ok(st) => st.max_bytes,
            Err(err) => {
                return (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response()
            }
        },
    };
    match state.cache.prune_to_bytes(target).await {
        Ok(res) => (StatusCode::OK, Json(res)).into_response(),
        Err(err) => (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response(),
    }
}

async fn handle_node_drain(
    State(state): State<ControlState>,
    Json(req): Json<DrainRequest>,
) -> Response {
    state.draining.store(req.draining, Ordering::Release);
    if !req.draining {
        state.scheduler_wakeup.notify_one();
    }
    state.fleet_change_notify.notify_one();
    (
        StatusCode::OK,
        Json(serde_json::json!({
            "ok": true,
            "node_name": state.node_name,
            "draining": req.draining,
        })),
    )
        .into_response()
}

async fn handle_pool_warmup(
    State(state): State<ControlState>,
    Path(name): Path<String>,
) -> Response {
    let Some(pool) = state
        .pools
        .iter()
        .find(|p| p.name.eq_ignore_ascii_case(name.trim()))
    else {
        return (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({
                "ok": false,
                "error": format!("pool {:?} not found", name),
            })),
        )
            .into_response();
    };
    let canonical = pool.name.clone();
    match state.warmup_trigger_tx.try_send(canonical.clone()) {
        Ok(()) => (
            StatusCode::ACCEPTED,
            Json(serde_json::json!({
                "ok": true,
                "pool": canonical,
                "queued": true,
            })),
        )
            .into_response(),
        Err(err) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({
                "ok": false,
                "error": format!("failed to enqueue warmup: {err}"),
            })),
        )
            .into_response(),
    }
}

async fn handle_job_cancel(State(state): State<ControlState>, Path(job_id): Path<u64>) -> Response {
    let tx_opt = {
        state
            .running_cancels
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&job_id)
            .cloned()
    };
    let Some(tx) = tx_opt else {
        return (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({
                "ok": false,
                "error": format!("job #{job_id} is not currently running on this node"),
            })),
        )
            .into_response();
    };
    let _ = tx.send(true);
    (
        StatusCode::OK,
        Json(serde_json::json!({
            "ok": true,
            "job_id": job_id,
            "cancelled": true,
        })),
    )
        .into_response()
}

/// Bind and serve the control HTTP API on a Unix socket, Windows Named Pipe, or TCP address.
pub async fn bind_control_listener(endpoint_str: &str) -> Result<ControlListener> {
    let ep = Endpoint::parse(endpoint_str)?;
    match ep {
        Endpoint::Unix(path) => {
            #[cfg(unix)]
            {
                if let Some(parent) = path.parent() {
                    tokio::fs::create_dir_all(parent).await?;
                }
                let _ = tokio::fs::remove_file(&path).await;
                let listener = tokio::net::UnixListener::bind(&path)?;
                Ok(ControlListener::Unix(listener, path))
            }
            #[cfg(not(unix))]
            {
                let _ = path;
                bail!("unix control socket is not supported on this platform")
            }
        }
        Endpoint::Tcp { host, port, .. } => {
            let listener = tokio::net::TcpListener::bind((host.as_str(), port)).await?;
            Ok(ControlListener::Tcp(listener))
        }
        Endpoint::NamedPipe(pipe_path) => {
            #[cfg(windows)]
            {
                let listener = WindowsNamedPipeListener::bind(pipe_path)?;
                Ok(ControlListener::NamedPipe(listener))
            }
            #[cfg(not(windows))]
            {
                let _ = pipe_path;
                bail!("named pipe control listener is only supported on Windows")
            }
        }
    }
}

#[cfg(windows)]
pub struct WindowsNamedPipeListener {
    pipe_path: String,
    current: tokio::net::windows::named_pipe::NamedPipeServer,
}

#[cfg(windows)]
impl WindowsNamedPipeListener {
    pub fn bind(pipe_path: String) -> Result<Self> {
        use tokio::net::windows::named_pipe::ServerOptions;
        let current = ServerOptions::new()
            .first_pipe_instance(true)
            .create(&pipe_path)?;
        Ok(Self { pipe_path, current })
    }

    pub fn uri(&self) -> String {
        let clean = self.pipe_path.replace('\\', "/");
        let stripped = clean.trim_start_matches('/');
        format!("npipe:////{stripped}")
    }
}

#[cfg(windows)]
impl axum::serve::Listener for WindowsNamedPipeListener {
    type Io = tokio::net::windows::named_pipe::NamedPipeServer;
    type Addr = String;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        use tokio::net::windows::named_pipe::ServerOptions;
        loop {
            match self.current.connect().await {
                Ok(()) => match ServerOptions::new().create(&self.pipe_path) {
                    Ok(next) => {
                        let connected = std::mem::replace(&mut self.current, next);
                        return (connected, self.pipe_path.clone());
                    }
                    Err(err) => {
                        tracing::warn!(
                            pipe = %self.pipe_path,
                            error = %err,
                            "failed rotating next Windows named pipe server instance"
                        );
                        let _ = self.current.disconnect();
                        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                    }
                },
                Err(err) => {
                    tracing::warn!(
                        pipe = %self.pipe_path,
                        error = %err,
                        "Windows named pipe accept error"
                    );
                    if let Ok(fresh) = ServerOptions::new().create(&self.pipe_path) {
                        self.current = fresh;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                }
            }
        }
    }

    fn local_addr(&self) -> std::io::Result<Self::Addr> {
        Ok(self.pipe_path.clone())
    }
}

pub enum ControlListener {
    #[cfg(unix)]
    Unix(tokio::net::UnixListener, std::path::PathBuf),
    #[cfg(windows)]
    NamedPipe(WindowsNamedPipeListener),
    Tcp(tokio::net::TcpListener),
}

impl ControlListener {
    pub fn endpoint_str(&self) -> String {
        match self {
            #[cfg(unix)]
            Self::Unix(_, path) => format!("unix://{}", path.display()),
            #[cfg(windows)]
            Self::NamedPipe(l) => l.uri(),
            Self::Tcp(l) => match l.local_addr() {
                Ok(addr) => format!("http://{addr}"),
                Err(_) => String::new(),
            },
        }
    }

    pub async fn serve(
        self,
        router: Router,
        shutdown: impl std::future::Future<Output = ()> + Send + 'static,
    ) -> Result<()> {
        match self {
            #[cfg(unix)]
            Self::Unix(listener, path) => {
                let res = axum::serve(listener, router)
                    .with_graceful_shutdown(shutdown)
                    .await;
                let _ = std::fs::remove_file(&path);
                res?;
            }
            #[cfg(windows)]
            Self::NamedPipe(listener) => {
                axum::serve(listener, router)
                    .with_graceful_shutdown(shutdown)
                    .await?;
            }
            Self::Tcp(listener) => {
                axum::serve(listener, router)
                    .with_graceful_shutdown(shutdown)
                    .await?;
            }
        }
        Ok(())
    }
}

/// Client for communicating with the running `runnerkit daemon` control endpoint.
#[derive(Clone)]
pub struct ControlClient {
    transport: Transport,
}

impl ControlClient {
    pub fn from_endpoint_str(endpoint_str: &str) -> Result<Self> {
        let ep = Endpoint::parse(endpoint_str)?;
        Ok(Self {
            transport: Transport::new(ep, ""),
        })
    }

    pub async fn status(&self) -> Result<DaemonStatus> {
        let resp = self
            .transport
            .request("GET", "/v1/status", &[], None)
            .await?;
        if !resp.is_success() {
            return Err(resp.into_api_error().await.into());
        }
        let bytes = resp.read_all_bytes().await?;
        Ok(serde_json::from_slice(&bytes)?)
    }

    pub async fn jobs(&self, limit: usize) -> Result<Vec<JobRecord>> {
        let path = format!("/v1/jobs?limit={limit}");
        let resp = self.transport.request("GET", &path, &[], None).await?;
        if !resp.is_success() {
            return Err(resp.into_api_error().await.into());
        }
        let bytes = resp.read_all_bytes().await?;
        Ok(serde_json::from_slice(&bytes)?)
    }

    pub async fn cache_status(&self) -> Result<CacheStatus> {
        let resp = self
            .transport
            .request("GET", "/v1/cache/status", &[], None)
            .await?;
        if !resp.is_success() {
            return Err(resp.into_api_error().await.into());
        }
        let bytes = resp.read_all_bytes().await?;
        Ok(serde_json::from_slice(&bytes)?)
    }

    pub async fn cache_prune(&self, max_gb: Option<u64>) -> Result<CachePruneResult> {
        let payload = serde_json::to_vec(&serde_json::json!({ "max_gb": max_gb }))?;
        let resp = self
            .transport
            .request(
                "POST",
                "/v1/cache/prune",
                &[("Content-Type", "application/json")],
                Some(&payload),
            )
            .await?;
        if !resp.is_success() {
            return Err(resp.into_api_error().await.into());
        }
        let bytes = resp.read_all_bytes().await?;
        Ok(serde_json::from_slice(&bytes)?)
    }

    pub async fn set_draining(&self, draining: bool) -> Result<bool> {
        let payload = serde_json::to_vec(&DrainRequest { draining })?;
        let resp = self
            .transport
            .request(
                "POST",
                "/v1/node/drain",
                &[("Content-Type", "application/json")],
                Some(&payload),
            )
            .await?;
        if !resp.is_success() {
            return Err(resp.into_api_error().await.into());
        }
        let bytes = resp.read_all_bytes().await?;
        let v: serde_json::Value = serde_json::from_slice(&bytes)?;
        Ok(v.get("draining")
            .and_then(|b| b.as_bool())
            .unwrap_or(draining))
    }

    pub async fn trigger_pool_warmup(&self, pool_name: &str) -> Result<()> {
        let path = format!("/v1/pools/{pool_name}/warmup");
        let resp = self.transport.request("POST", &path, &[], None).await?;
        if !resp.is_success() {
            return Err(resp.into_api_error().await.into());
        }
        Ok(())
    }

    pub async fn cancel_job(&self, job_id: u64) -> Result<()> {
        let path = format!("/v1/jobs/{job_id}/cancel");
        let resp = self.transport.request("POST", &path, &[], None).await?;
        if !resp.is_success() {
            return Err(resp.into_api_error().await.into());
        }
        Ok(())
    }

    pub async fn stream_logs(
        &self,
        job_id: u64,
        follow: bool,
        on_chunk: impl FnMut(&[u8]) -> Result<()>,
    ) -> Result<()> {
        self.stream_logs_with_tail(job_id, follow, None, on_chunk)
            .await
    }

    pub async fn stream_logs_with_tail(
        &self,
        job_id: u64,
        follow: bool,
        tail_bytes: Option<u64>,
        mut on_chunk: impl FnMut(&[u8]) -> Result<()>,
    ) -> Result<()> {
        let mut resp = self.open_logs_response(job_id, follow, tail_bytes).await?;
        let mut buf = vec![0u8; CONTROL_LOG_READ_BUF];
        loop {
            let n = resp.body.read(&mut buf).await?;
            if n == 0 {
                break;
            }
            on_chunk(&buf[..n])?;
        }
        Ok(())
    }

    pub async fn open_logs_response(
        &self,
        job_id: u64,
        follow: bool,
        tail_bytes: Option<u64>,
    ) -> Result<oskit_client::transport::HttpResponse> {
        let path = match tail_bytes {
            Some(tb) => format!("/v1/logs/{job_id}?follow={follow}&tail_bytes={tb}"),
            None => format!("/v1/logs/{job_id}?follow={follow}"),
        };
        let resp = self.transport.request("GET", &path, &[], None).await?;
        if !resp.is_success() {
            return Err(resp.into_api_error().await.into());
        }
        Ok(resp)
    }
}
