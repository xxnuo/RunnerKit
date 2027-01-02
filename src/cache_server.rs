use crate::fleet::{validate_advertise_url, CachePeerInfo};
use crate::oskit_runner::mint_runtime_jwt_with_secret;
use crate::statedb::{now_ms, CacheEntryRecord, StateDb};
use crate::webhook::{constant_time_eq, hmac_sha256};
use anyhow::Result;
use axum::body::{Body, Bytes};
use axum::extract::{DefaultBodyLimit, Path, Query, State};
use axum::http::{header, HeaderMap, HeaderValue, Method, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, patch, post, put};
use axum::{Json, Router};
use base64::Engine as _;
use bytes::BytesMut;
use futures_util::{stream, StreamExt};
use reqwest::Client;
use serde::{Deserialize, Deserializer, Serialize};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::io::{Read as _, Seek as _, SeekFrom, Write as _};
use std::path::{Path as FsPath, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncSeekExt, AsyncWriteExt, BufWriter};
use tokio::sync::{mpsc, watch, Notify};

const GIB: u64 = 1024 * 1024 * 1024;
const IO_BUF_CAPACITY: usize = 512 * 1024;
const SMALL_BLOB_INLINE_LIMIT: u64 = 256 * 1024;
pub const NO_FORWARD_HEADER: &str = "x-runnerkit-no-forward";

/// Maximum body size accepted by JSON / Protobuf / XML metadata endpoints.
pub const MAX_META_BODY_BYTES: usize = 2 * 1024 * 1024;
/// Maximum single chunk or direct PUT blob body size (128 MiB).
pub const MAX_CHUNK_BODY_BYTES: u64 = 128 * 1024 * 1024;
/// Maximum concurrent in-flight pending uploads tracked in memory.
pub const MAX_PENDING_UPLOADS: usize = 1024;
/// Time-to-live for abandoned staging uploads before background GC reclaims them (1 hour).
pub const PENDING_UPLOAD_TTL_MS: i64 = 3_600_000;
const SAS_URL_TTL_SECS: u64 = 3600;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CacheStatus {
    pub root_dir: String,
    pub max_gb: u64,
    pub max_bytes: u64,
    pub total_bytes: u64,
    pub entry_count: usize,
    pub hits: u64,
    pub misses: u64,
    pub hit_rate: f64,
    pub bytes_served: u64,
    pub bytes_stored: u64,
    #[serde(default)]
    pub upstream_hits: u64,
    #[serde(default)]
    pub upstream_bytes_fetched: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PeerLookupResponse {
    pub id: String,
    #[serde(default)]
    pub cache_id: u64,
    pub key: String,
    #[serde(default)]
    pub version: String,
    pub size_bytes: u64,
}

type SingleflightRx = watch::Receiver<Option<Option<CacheEntryRecord>>>;
type SingleflightTx = watch::Sender<Option<Option<CacheEntryRecord>>>;

struct UpstreamPullThrough {
    enabled: AtomicBool,
    hub_url: Mutex<Option<String>>,
    fleet_token: Mutex<Option<String>>,
    peers: Mutex<Vec<CachePeerInfo>>,
    lookup_client: Client,
    download_client: Client,
    in_flight: Mutex<HashMap<String, SingleflightRx>>,
}

struct SingleflightLeaderGuard {
    upstream: Arc<UpstreamPullThrough>,
    sf_key: String,
    tx: Option<SingleflightTx>,
}

impl SingleflightLeaderGuard {
    fn finish(&mut self, result: Option<CacheEntryRecord>) {
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(Some(result));
        }
        self.upstream
            .in_flight
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.sf_key);
    }
}

impl Drop for SingleflightLeaderGuard {
    fn drop(&mut self) {
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(Some(None));
        }
        self.upstream
            .in_flight
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.sf_key);
    }
}

impl UpstreamPullThrough {
    fn new() -> Self {
        let lookup_client = Client::builder()
            .timeout(Duration::from_secs(3))
            .tcp_nodelay(true)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap_or_else(|_| Client::new());
        let download_client = Client::builder()
            .connect_timeout(Duration::from_secs(3))
            .timeout(Duration::from_secs(60))
            .tcp_nodelay(true)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap_or_else(|_| Client::new());
        Self {
            enabled: AtomicBool::new(false),
            hub_url: Mutex::new(None),
            fleet_token: Mutex::new(None),
            peers: Mutex::new(Vec::new()),
            lookup_client,
            download_client,
            in_flight: Mutex::new(HashMap::new()),
        }
    }

    fn candidate_urls(&self) -> Vec<String> {
        let mut out = Vec::new();
        let hub = self
            .hub_url
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if let Some(u) = hub.as_deref().and_then(|s| validate_advertise_url(s).ok()) {
            out.push(u);
        }
        let peers = self.peers.lock().unwrap_or_else(|e| e.into_inner()).clone();
        for peer in peers {
            if let Ok(clean) = validate_advertise_url(&peer.base_url) {
                if !out
                    .iter()
                    .any(|existing| existing.eq_ignore_ascii_case(&clean))
                {
                    out.push(clean);
                }
            }
        }
        out
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CachePruneResult {
    pub evicted_entries: usize,
    pub freed_bytes: u64,
    pub remaining_bytes: u64,
    pub remaining_entries: usize,
}

struct PendingV1 {
    key: String,
    version: String,
    staging_path: PathBuf,
    write_lock: Arc<tokio::sync::Mutex<()>>,
    last_activity_ms: i64,
}

struct PendingV2 {
    upload_id: String,
    cache_id: u64,
    key: String,
    version: String,
    blocks_dir: PathBuf,
    assembled_path: PathBuf,
    assembled: bool,
    assembled_size: u64,
    last_activity_ms: i64,
}

#[derive(Clone)]
pub struct CacheServerState {
    db: StateDb,
    root_dir: PathBuf,
    staging_dir: PathBuf,
    max_bytes: u64,
    fallback_base_url: String,
    auth_secret: Option<Arc<Vec<u8>>>,
    pending_v1: Arc<Mutex<HashMap<u64, PendingV1>>>,
    pending_v2: Arc<Mutex<HashMap<String, PendingV2>>>,
    prune_lock: Arc<tokio::sync::Mutex<()>>,
    prune_notify: Arc<Notify>,
    prune_bg_started: Arc<AtomicBool>,
    upstream: Arc<UpstreamPullThrough>,
}

impl CacheServerState {
    /// Creates a cache server state without authentication (for backward-compatible unit tests
    /// and offline cache inspection/pruning). Daemon startup uses [`Self::new_with_auth`].
    pub fn new(
        db: StateDb,
        root_dir: PathBuf,
        max_gb: u64,
        fallback_base_url: String,
    ) -> Result<Self> {
        Self::new_without_auth(db, root_dir, max_gb, fallback_base_url)
    }

    pub fn new_without_auth(
        db: StateDb,
        root_dir: PathBuf,
        max_gb: u64,
        fallback_base_url: String,
    ) -> Result<Self> {
        Self::new_inner(db, root_dir, max_gb, fallback_base_url, None)
    }

    pub fn new_with_auth(
        db: StateDb,
        root_dir: PathBuf,
        max_gb: u64,
        fallback_base_url: String,
        secret: impl Into<Vec<u8>>,
    ) -> Result<Self> {
        let bytes = secret.into();
        let auth_secret = if bytes.is_empty() {
            None
        } else {
            Some(Arc::new(bytes))
        };
        Self::new_inner(db, root_dir, max_gb, fallback_base_url, auth_secret)
    }

    fn new_inner(
        db: StateDb,
        root_dir: PathBuf,
        max_gb: u64,
        fallback_base_url: String,
        auth_secret: Option<Arc<Vec<u8>>>,
    ) -> Result<Self> {
        let blobs_dir = root_dir.join("blobs");
        let staging_dir = root_dir.join("staging");
        std::fs::create_dir_all(&blobs_dir)?;
        std::fs::create_dir_all(&staging_dir)?;
        clear_staging_dir(&staging_dir);
        Ok(Self {
            db,
            root_dir,
            staging_dir,
            max_bytes: max_gb.saturating_mul(GIB),
            fallback_base_url: fallback_base_url.trim_end_matches('/').to_string(),
            auth_secret,
            pending_v1: Arc::new(Mutex::new(HashMap::new())),
            pending_v2: Arc::new(Mutex::new(HashMap::new())),
            prune_lock: Arc::new(tokio::sync::Mutex::new(())),
            prune_notify: Arc::new(Notify::new()),
            prune_bg_started: Arc::new(AtomicBool::new(false)),
            upstream: Arc::new(UpstreamPullThrough::new()),
        })
    }

    pub fn with_pull_through(
        self,
        enabled: bool,
        hub_url: Option<String>,
        fleet_token: Option<String>,
    ) -> Self {
        self.upstream.enabled.store(enabled, Ordering::Release);
        *self
            .upstream
            .hub_url
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = hub_url
            .as_deref()
            .and_then(|s| validate_advertise_url(s).ok());
        *self
            .upstream
            .fleet_token
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = fleet_token
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        self
    }

    pub fn update_cache_peers(&self, peers: Vec<CachePeerInfo>) {
        let mut clean = Vec::with_capacity(peers.len());
        for mut p in peers {
            if let Ok(url) = validate_advertise_url(&p.base_url) {
                p.base_url = url;
                clean.push(p);
            }
        }
        *self
            .upstream
            .peers
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = clean;
    }

    pub fn pull_through_enabled(&self) -> bool {
        self.upstream.enabled.load(Ordering::Acquire)
    }

    /// Local-only cache lookup used by `/api/v1/cache/peer/lookup`. NEVER forwards outward.
    pub fn lookup_local_for_peer(
        &self,
        keys: &[String],
        version: &str,
    ) -> Result<Option<CacheEntryRecord>> {
        let Some(hit) =
            self.db
                .lookup_cache_entry_with_metrics(keys, version, now_ms(), false, false)?
        else {
            return Ok(None);
        };
        let path = self.root_dir.join(&hit.rel_path);
        if !path.exists() {
            let _ = self.db.remove_cache_entry(&hit.entry_id);
            return Ok(None);
        }
        Ok(Some(hit))
    }

    /// Streams a local cache blob to an authenticated peer node (`/api/v1/cache/peer/blob/{id}`).
    pub async fn serve_peer_blob(&self, id: &str) -> Response {
        let entry = match self.db.get_cache_entry_by_id_or_cache_id(id) {
            Ok(Some(e)) => e,
            Ok(None) => return StatusCode::NOT_FOUND.into_response(),
            Err(err) => {
                return (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response()
            }
        };
        let path = self.root_dir.join(&entry.rel_path);
        let meta = match tokio::fs::metadata(&path).await {
            Ok(m) => m,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                let db_c = self.db.clone();
                let eid = entry.entry_id.clone();
                let _ = tokio::task::spawn_blocking(move || db_c.remove_cache_entry(&eid)).await;
                return StatusCode::NOT_FOUND.into_response();
            }
            Err(_) => return StatusCode::NOT_FOUND.into_response(),
        };
        let total_size = meta.len();
        let body = match build_file_range_body(
            path,
            0,
            total_size,
            self.db.clone(),
            entry.entry_id.clone(),
        )
        .await
        {
            Ok(b) => b,
            Err(_) => return StatusCode::NOT_FOUND.into_response(),
        };
        let mut resp = Response::new(body);
        *resp.status_mut() = StatusCode::OK;
        resp.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/octet-stream"),
        );
        if let Ok(len) = HeaderValue::from_str(&total_size.to_string()) {
            resp.headers_mut().insert(header::CONTENT_LENGTH, len);
        }
        resp
    }

    async fn resolve_lookup_with_pull_through(
        &self,
        keys: &[String],
        version: &str,
        headers: &HeaderMap,
    ) -> Result<Option<CacheEntryRecord>> {
        if let Some(hit) =
            self.db
                .lookup_cache_entry_with_metrics(keys, version, now_ms(), true, false)?
        {
            let path = self.root_dir.join(&hit.rel_path);
            if tokio::fs::metadata(&path).await.is_ok() {
                return Ok(Some(hit));
            }
            let db_c = self.db.clone();
            let eid = hit.entry_id.clone();
            let _ = tokio::task::spawn_blocking(move || db_c.remove_cache_entry(&eid)).await;
        }

        if !keys.is_empty() && self.pull_through_enabled() && !has_no_forward_header(headers) {
            let primary_key = keys.first().map(String::as_str).unwrap_or("");
            let restore_keys = if keys.len() > 1 { &keys[1..] } else { &[] };
            let sf_key = format!("{version}\0{primary_key}");

            // Singleflight deduplication: coalesce concurrent misses for the same `(version, primary_key)`
            // so only one upstream lookup + blob download runs per node.
            enum SfRole {
                Leader(SingleflightLeaderGuard),
                Follower(SingleflightRx),
            }

            let role = {
                let mut map = self
                    .upstream
                    .in_flight
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                if let Some(existing_rx) = map.get(&sf_key) {
                    SfRole::Follower(existing_rx.clone())
                } else {
                    let (tx, rx) = watch::channel(None);
                    map.insert(sf_key.clone(), rx);
                    SfRole::Leader(SingleflightLeaderGuard {
                        upstream: self.upstream.clone(),
                        sf_key: sf_key.clone(),
                        tx: Some(tx),
                    })
                }
            };

            match role {
                SfRole::Follower(mut rx) => {
                    let shared_res = loop {
                        if let Some(done) = rx.borrow().clone() {
                            break done;
                        }
                        if rx.changed().await.is_err() {
                            break None;
                        }
                    };
                    if let Some(entry) = shared_res {
                        self.db.record_cache_hit();
                        return Ok(Some(entry));
                    }
                    // If leader missed on primary_key, re-check local index once before falling back.
                    if let Some(hit) = self.db.lookup_cache_entry_with_metrics(
                        keys,
                        version,
                        now_ms(),
                        true,
                        false,
                    )? {
                        let path = self.root_dir.join(&hit.rel_path);
                        if tokio::fs::metadata(&path).await.is_ok() {
                            return Ok(Some(hit));
                        }
                    }
                }
                SfRole::Leader(mut guard) => {
                    // Double-check local cache in case a previous leader just populated it.
                    if let Some(hit) = self.db.lookup_cache_entry_with_metrics(
                        keys,
                        version,
                        now_ms(),
                        true,
                        false,
                    )? {
                        let path = self.root_dir.join(&hit.rel_path);
                        if tokio::fs::metadata(&path).await.is_ok() {
                            guard.finish(Some(hit.clone()));
                            return Ok(Some(hit));
                        }
                    }

                    let candidates = self.upstream.candidate_urls();
                    let mut fetched: Option<CacheEntryRecord> = None;
                    for base_url in candidates {
                        match self
                            .fetch_from_peer(&base_url, primary_key, restore_keys, version)
                            .await
                        {
                            Ok(Some(entry)) => {
                                tracing::info!(
                                    "[cache] pull-through hit from {base_url}: key={:?} ({} bytes)",
                                    entry.key,
                                    entry.size_bytes
                                );
                                fetched = Some(entry);
                                break;
                            }
                            Ok(None) => {}
                            Err(err) => {
                                tracing::debug!(
                                    "[cache] pull-through peer {base_url} skipped: {err}"
                                );
                            }
                        }
                    }
                    guard.finish(fetched.clone());
                    if let Some(entry) = fetched {
                        return Ok(Some(entry));
                    }
                }
            }
        }

        self.db.record_cache_miss()?;
        Ok(None)
    }

    async fn fetch_from_peer(
        &self,
        base_url: &str,
        primary_key: &str,
        restore_keys: &[String],
        version: &str,
    ) -> Result<Option<CacheEntryRecord>> {
        let token = self
            .upstream
            .fleet_token
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();

        let lookup_url = format!("{base_url}/api/v1/cache/peer/lookup");
        let mut query_pairs: Vec<(&str, String)> = vec![
            ("key", primary_key.to_string()),
            ("version", version.to_string()),
        ];
        if !restore_keys.is_empty() {
            query_pairs.push(("restore_keys", restore_keys.join(",")));
        }

        let mut req = self
            .upstream
            .lookup_client
            .get(&lookup_url)
            .query(&query_pairs)
            .header(NO_FORWARD_HEADER, "1");
        if let Some(tok) = token.as_deref() {
            req = req.bearer_auth(tok);
        }

        let resp = req.send().await?;
        if !resp.status().is_success() {
            return Ok(None);
        }
        let peer_hit: PeerLookupResponse = resp.json().await?;
        if peer_hit.id.is_empty() {
            return Ok(None);
        }

        let blob_url = format!("{base_url}/api/v1/cache/peer/blob/{}", peer_hit.id);
        let mut blob_req = self
            .upstream
            .download_client
            .get(&blob_url)
            .header(NO_FORWARD_HEADER, "1");
        if let Some(tok) = token.as_deref() {
            blob_req = blob_req.bearer_auth(tok);
        }
        let blob_resp = blob_req.send().await?;
        if !blob_resp.status().is_success() {
            return Ok(None);
        }

        let staging_path = self
            .staging_dir
            .join(format!("pull-{}.bin", uuid::Uuid::new_v4()));
        let download_res: Result<u64> = async {
            let file = tokio::fs::File::create(&staging_path).await?;
            let mut writer = BufWriter::with_capacity(IO_BUF_CAPACITY, file);
            let mut body_stream = blob_resp.bytes_stream();
            let mut total: u64 = 0;
            let limit = self.max_bytes.max(MAX_CHUNK_BODY_BYTES);
            while let Some(chunk_res) = body_stream.next().await {
                let chunk = chunk_res?;
                total = total.saturating_add(chunk.len() as u64);
                if total > limit {
                    anyhow::bail!("peer cache blob exceeds local cache limit ({limit} bytes)");
                }
                writer.write_all(&chunk).await?;
            }
            writer.flush().await?;
            Ok(total)
        }
        .await;

        let written = match download_res {
            Ok(n) => n,
            Err(err) => {
                let _ = tokio::fs::remove_file(&staging_path).await;
                return Err(err);
            }
        };

        if peer_hit.size_bytes > 0 && written != peer_hit.size_bytes {
            let _ = tokio::fs::remove_file(&staging_path).await;
            anyhow::bail!(
                "peer cache blob size mismatch: expected {}, got {written}",
                peer_hit.size_bytes
            );
        }

        let entry_id = uuid::Uuid::new_v4().to_string();
        let rel_path = format!("blobs/{entry_id}.bin");
        let dst = self.root_dir.join(&rel_path);
        if let Err(err) = tokio::fs::rename(&staging_path, &dst).await {
            let _ = tokio::fs::remove_file(&staging_path).await;
            return Err(err.into());
        }

        let cache_id = self.db.next_cache_id()?;
        let ts = now_ms();
        let entry = CacheEntryRecord {
            entry_id,
            cache_id,
            key: peer_hit.key,
            version: if peer_hit.version.is_empty() {
                version.to_string()
            } else {
                peer_hit.version
            },
            size_bytes: written,
            created_at_ms: ts,
            last_access_ms: ts,
            rel_path,
        };
        let db_c = self.db.clone();
        let entry_c = entry.clone();
        let put_res = tokio::task::spawn_blocking(move || db_c.put_cache_entry(&entry_c))
            .await
            .map_err(|e| anyhow::anyhow!("put_cache_entry task failed: {e}"))?;
        if let Err(err) = put_res {
            let _ = tokio::fs::remove_file(&dst).await;
            return Err(err);
        }
        let _ = self.db.record_upstream_fetch(written);
        self.schedule_prune_after_commit().await;
        Ok(Some(entry))
    }

    pub fn with_max_bytes(mut self, max_bytes: u64) -> Self {
        self.max_bytes = max_bytes;
        self
    }

    pub fn with_auth_secret(mut self, secret: impl Into<Vec<u8>>) -> Self {
        let bytes = secret.into();
        self.auth_secret = if bytes.is_empty() {
            None
        } else {
            Some(Arc::new(bytes))
        };
        self
    }

    pub fn auth_enabled(&self) -> bool {
        self.auth_secret.is_some()
    }

    /// Mints a valid 3-segment HS256 JWT signed by this server's shared HMAC secret.
    pub fn mint_jwt(&self) -> Option<String> {
        self.auth_secret
            .as_deref()
            .map(|s| mint_runtime_jwt_with_secret(s))
    }

    pub fn status(&self) -> Result<CacheStatus> {
        let m = self.db.cache_metrics()?;
        let total = m.hits.saturating_add(m.misses);
        let hit_rate = if total == 0 {
            0.0
        } else {
            m.hits as f64 / total as f64
        };
        Ok(CacheStatus {
            root_dir: self.root_dir.to_string_lossy().to_string(),
            max_gb: self.max_bytes / GIB,
            max_bytes: self.max_bytes,
            total_bytes: m.total_bytes,
            entry_count: m.entry_count,
            hits: m.hits,
            misses: m.misses,
            hit_rate,
            bytes_served: m.bytes_served,
            bytes_stored: m.bytes_stored,
            upstream_hits: m.upstream_hits,
            upstream_bytes_fetched: m.upstream_bytes_fetched,
        })
    }

    /// Reclaims abandoned pending uploads whose last activity is older than `ttl_ms`.
    pub async fn gc_expired_pending(&self, ttl_ms: i64) -> usize {
        let cutoff = now_ms().saturating_sub(ttl_ms.max(0));
        let mut stale_files: Vec<PathBuf> = Vec::new();
        let mut stale_dirs: Vec<PathBuf> = Vec::new();
        let mut removed = 0usize;

        {
            let mut v1 = self.pending_v1.lock().unwrap_or_else(|e| e.into_inner());
            let expired_ids: Vec<u64> = v1
                .iter()
                .filter(|(_, p)| p.last_activity_ms <= cutoff)
                .map(|(id, _)| *id)
                .collect();
            for id in expired_ids {
                if let Some(p) = v1.remove(&id) {
                    stale_files.push(p.staging_path);
                    removed += 1;
                }
            }
        }

        {
            let mut v2 = self.pending_v2.lock().unwrap_or_else(|e| e.into_inner());
            let expired_ids: Vec<String> = v2
                .iter()
                .filter(|(_, p)| p.last_activity_ms <= cutoff)
                .map(|(id, _)| id.clone())
                .collect();
            for id in expired_ids {
                if let Some(p) = v2.remove(&id) {
                    stale_files.push(p.assembled_path);
                    stale_dirs.push(p.blocks_dir);
                    removed += 1;
                }
            }
        }

        for f in stale_files {
            let _ = tokio::fs::remove_file(f).await;
        }
        for d in stale_dirs {
            let _ = tokio::fs::remove_dir_all(d).await;
        }
        removed
    }

    /// Spawns a background task that periodically cleans up expired staging uploads (1h TTL)
    /// and handles asynchronous cache LRU eviction signals.
    pub fn spawn_background_gc(&self, mut shutdown_rx: watch::Receiver<bool>) {
        self.prune_bg_started.store(true, Ordering::Release);
        let state = self.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(300));
            interval.tick().await;
            loop {
                tokio::select! {
                    res = shutdown_rx.changed() => {
                        if res.is_err() || *shutdown_rx.borrow() {
                            break;
                        }
                    }
                    _ = state.prune_notify.notified() => {
                        if let Err(err) = state.prune_to_bytes(state.max_bytes).await {
                            tracing::warn!("background cache LRU prune error: {err}");
                        }
                    }
                    _ = interval.tick() => {
                        let cleaned = state.gc_expired_pending(PENDING_UPLOAD_TTL_MS).await;
                        if cleaned > 0 {
                            tracing::info!(
                                "cache staging GC reclaimed {cleaned} abandoned upload(s)"
                            );
                        }
                    }
                }
            }
        });
    }

    fn ensure_background_prune_task(&self) {
        if self
            .prune_bg_started
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }
        let state = self.clone();
        tokio::spawn(async move {
            loop {
                state.prune_notify.notified().await;
                if let Err(err) = state.prune_to_bytes(state.max_bytes).await {
                    tracing::warn!("background cache LRU prune error: {err}");
                }
            }
        });
    }

    /// Post-commit LRU maintenance: O(1) skip below 95% watermark, background prune in the
    /// 95%..=100% band, and synchronous hard-cap enforcement only when `max_bytes` is exceeded.
    async fn schedule_prune_after_commit(&self) {
        let cur = self.db.cache_total_bytes();
        let soft_watermark = self.max_bytes.saturating_mul(95) / 100;
        if cur <= soft_watermark {
            return;
        }
        if cur > self.max_bytes {
            if let Err(err) = self.prune_to_bytes(self.max_bytes).await {
                tracing::warn!("cache LRU prune error: {err}");
            }
        } else {
            self.ensure_background_prune_task();
            self.prune_notify.notify_one();
        }
    }

    /// Evicts least-recently-used cache entries until total size fits within `target_bytes`.
    /// Serialized by an async mutex, removes blob files, and deletes all evicted index entries
    /// in a single batched `redb` write transaction.
    pub async fn prune_to_bytes(&self, target_bytes: u64) -> Result<CachePruneResult> {
        let _prune_guard = self.prune_lock.lock().await;
        let mut entries = self.db.list_cache_entries()?;
        let mut total_bytes: u64 = entries.iter().map(|e| e.size_bytes).sum();
        if total_bytes <= target_bytes {
            return Ok(CachePruneResult {
                evicted_entries: 0,
                freed_bytes: 0,
                remaining_bytes: total_bytes,
                remaining_entries: entries.len(),
            });
        }

        // Oldest last_access_ms first (tie-break by created_at_ms).
        entries.sort_by_key(|e| (e.last_access_ms, e.created_at_ms));
        let mut evicted_ids: Vec<String> = Vec::new();
        let mut evicted_entries = 0usize;
        let mut freed_bytes = 0u64;
        let mut remaining_entries = entries.len();

        for entry in entries {
            if total_bytes <= target_bytes {
                break;
            }
            let full_path = self.root_dir.join(&entry.rel_path);
            match tokio::fs::remove_file(&full_path).await {
                Ok(()) => {}
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => {
                    tracing::warn!(
                        "failed to remove cache blob {} during LRU prune ({err}); keeping index entry",
                        full_path.display()
                    );
                    continue;
                }
            }
            evicted_ids.push(entry.entry_id);
            total_bytes = total_bytes.saturating_sub(entry.size_bytes);
            freed_bytes = freed_bytes.saturating_add(entry.size_bytes);
            evicted_entries += 1;
            remaining_entries = remaining_entries.saturating_sub(1);
        }

        if !evicted_ids.is_empty() {
            let db_c = self.db.clone();
            tokio::task::spawn_blocking(move || db_c.remove_cache_entries_batch(&evicted_ids))
                .await
                .map_err(|e| anyhow::anyhow!("batch cache prune task failed: {e}"))??;
        }

        Ok(CachePruneResult {
            evicted_entries,
            freed_bytes,
            remaining_bytes: total_bytes,
            remaining_entries,
        })
    }

    fn base_url(&self, headers: &HeaderMap) -> String {
        if let Some(host) = headers.get(header::HOST).and_then(|v| v.to_str().ok()) {
            let trimmed = host.trim();
            if is_valid_host_header(trimmed) {
                return format!("http://{trimmed}");
            }
        }
        self.fallback_base_url.clone()
    }

    fn verify_api_auth(&self, headers: &HeaderMap) -> bool {
        let Some(secret) = self.auth_secret.as_deref() else {
            return true;
        };
        let Some(token) = extract_bearer_token(headers) else {
            return false;
        };
        verify_hs256_jwt(secret, token)
    }

    fn verify_blob_auth(
        &self,
        headers: &HeaderMap,
        raw_query: Option<&str>,
        id: &str,
        scope: &str,
    ) -> bool {
        let Some(secret) = self.auth_secret.as_deref() else {
            return true;
        };
        if let Some(token) = extract_bearer_token(headers) {
            if verify_hs256_jwt(secret, token) {
                return true;
            }
        }
        let Some(query) = raw_query else {
            return false;
        };
        let mut exp_str: Option<String> = None;
        let mut sig_str: Option<String> = None;
        for (k, v) in iter_query_pairs_lenient(query) {
            match k {
                "exp" => exp_str = Some(v),
                "sig" => sig_str = Some(v),
                _ => {}
            }
        }
        let (Some(exp_s), Some(sig_s)) = (exp_str, sig_str) else {
            return false;
        };
        let Ok(exp) = exp_s.parse::<u64>() else {
            return false;
        };
        let now = now_secs();
        if exp < now {
            return false;
        }
        let Ok(provided) = hex::decode(sig_s.trim()) else {
            return false;
        };
        if provided.len() != 32 {
            return false;
        }
        let expected = hmac_sha256(secret, format!("{scope}:{id}:{exp}").as_bytes());
        constant_time_eq(&expected, &provided)
    }

    fn sign_blob_url(&self, base: &str, prefix: &str, id: &str, scope: &str) -> String {
        let plain = format!("{base}{prefix}/{id}");
        let Some(secret) = self.auth_secret.as_deref() else {
            return plain;
        };
        let exp = now_secs().saturating_add(SAS_URL_TTL_SECS);
        let sig = hex::encode(hmac_sha256(
            secret,
            format!("{scope}:{id}:{exp}").as_bytes(),
        ));
        format!("{plain}?exp={exp}&sig={sig}")
    }
}

fn has_no_forward_header(headers: &HeaderMap) -> bool {
    headers
        .get(NO_FORWARD_HEADER)
        .and_then(|v| v.to_str().ok())
        .map(|s| {
            let trimmed = s.trim();
            trimmed == "1" || trimmed.eq_ignore_ascii_case("true")
        })
        .unwrap_or(false)
}

fn clear_staging_dir(staging_dir: &FsPath) {
    let Ok(entries) = std::fs::read_dir(staging_dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            let _ = std::fs::remove_dir_all(&path);
        } else {
            let _ = std::fs::remove_file(&path);
        }
    }
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn is_valid_host_header(host: &str) -> bool {
    if host.is_empty() || host.len() > 255 {
        return false;
    }
    if host.contains('/')
        || host.contains('\\')
        || host.contains('@')
        || host.contains('?')
        || host.contains('#')
        || host.chars().any(|c| c.is_whitespace() || c.is_control())
    {
        return false;
    }
    host.chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | ':' | '[' | ']'))
}

fn extract_bearer_token(headers: &HeaderMap) -> Option<&str> {
    let raw = headers.get(header::AUTHORIZATION)?.to_str().ok()?.trim();
    if raw.len() > 7 && raw[..7].eq_ignore_ascii_case("bearer ") {
        let tok = raw[7..].trim();
        if !tok.is_empty() {
            return Some(tok);
        }
    }
    None
}

/// Verifies a 3-segment Base64URL HS256 JWT signed with `secret` without allocating signing input.
pub fn verify_hs256_jwt(secret: &[u8], token: &str) -> bool {
    let Some(dot1) = token.find('.') else {
        return false;
    };
    let rest = &token[dot1 + 1..];
    let Some(rel_dot2) = rest.find('.') else {
        return false;
    };
    let dot2 = dot1 + 1 + rel_dot2;
    let sig_b64 = &token[dot2 + 1..];
    if sig_b64.contains('.') {
        return false;
    }
    let hdr_b64 = &token[..dot1];
    let pay_b64 = &token[dot1 + 1..dot2];

    let Ok(provided_sig) = base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(sig_b64) else {
        return false;
    };
    if provided_sig.len() != 32 {
        return false;
    }
    let signing_input = &token[..dot2];
    let expected_sig = hmac_sha256(secret, signing_input.as_bytes());
    if !constant_time_eq(&expected_sig, &provided_sig) {
        return false;
    }

    #[derive(Deserialize)]
    struct JwtHeader<'a> {
        alg: &'a str,
    }
    #[derive(Deserialize)]
    struct JwtPayload {
        exp: u64,
        #[serde(default)]
        nbf: Option<u64>,
    }

    let Ok(hdr_bytes) = base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(hdr_b64) else {
        return false;
    };
    let Ok(hdr) = serde_json::from_slice::<JwtHeader<'_>>(&hdr_bytes) else {
        return false;
    };
    if hdr.alg != "HS256" {
        return false;
    }

    let Ok(pay_bytes) = base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(pay_b64) else {
        return false;
    };
    let Ok(pay) = serde_json::from_slice::<JwtPayload>(&pay_bytes) else {
        return false;
    };
    let now = now_secs();
    if pay.exp <= now {
        return false;
    }
    if let Some(nbf) = pay.nbf {
        if nbf > now.saturating_add(60) {
            return false;
        }
    }
    true
}

fn unauthorized_response(twirp: bool) -> Response {
    if twirp {
        (
            StatusCode::UNAUTHORIZED,
            Json(serde_json::json!({
                "code": "unauthenticated",
                "msg": "missing or invalid cache authorization token",
            })),
        )
            .into_response()
    } else {
        (StatusCode::UNAUTHORIZED, "unauthorized").into_response()
    }
}

async fn read_limited_body(body: Body, max_bytes: usize) -> std::result::Result<Bytes, Response> {
    axum::body::to_bytes(body, max_bytes).await.map_err(|_| {
        (
            StatusCode::PAYLOAD_TOO_LARGE,
            format!("request body exceeds limit of {max_bytes} bytes"),
        )
            .into_response()
    })
}

pub fn cache_router(state: CacheServerState) -> Router {
    Router::new()
        // v1 REST protocol (both singular `/cache` used by `@actions/cache` getCacheEntry
        // and plural `/caches` used by reserveCache / diagnostics / tests)
        .route("/_apis/artifactcache/cache", get(v1_find_cache))
        .route(
            "/_apis/artifactcache/caches",
            get(v1_find_cache).post(v1_reserve_cache),
        )
        .route(
            "/_apis/artifactcache/caches/{id}",
            patch(v1_upload_chunk).post(v1_commit_cache),
        )
        .route(
            "/_apis/artifactcache/artifacts/{id}",
            get(v1_get_artifact).head(v1_head_artifact),
        )
        // v2 Twirp protocol (root `/twirp/...` and `/_apis/twirp/...`, JSON & Protobuf wire format)
        .route(
            "/twirp/github.actions.results.api.v1.CacheService/GetCacheEntryDownloadURL",
            post(v2_get_download_url),
        )
        .route(
            "/twirp/github.actions.results.api.v1.CacheService/CreateCacheEntry",
            post(v2_create_entry),
        )
        .route(
            "/twirp/github.actions.results.api.v1.CacheService/FinalizeCacheEntryUpload",
            post(v2_finalize_entry),
        )
        .route(
            "/_apis/twirp/github.actions.results.api.v1.CacheService/GetCacheEntryDownloadURL",
            post(v2_get_download_url),
        )
        .route(
            "/_apis/twirp/github.actions.results.api.v1.CacheService/CreateCacheEntry",
            post(v2_create_entry),
        )
        .route(
            "/_apis/twirp/github.actions.results.api.v1.CacheService/FinalizeCacheEntryUpload",
            post(v2_finalize_entry),
        )
        // Local Azure-compatible blob upload/download endpoints
        .route("/_blobs/{id}", put(blob_put).get(blob_get).head(blob_head))
        // Fallback normalizes duplicate slashes (`//twirp/...`, `//_apis/...`) and optional URL path prefixes.
        .fallback(fallback_normalized_dispatch)
        // Individual handlers enforce explicit per-route limits (2 MiB metadata, 128 MiB streaming upload).
        .layer(DefaultBodyLimit::disable())
        .with_state(state)
}

pub fn normalize_request_path(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len() + 1);
    let mut prev_slash = false;
    for ch in raw.chars() {
        if ch == '/' {
            if !prev_slash {
                out.push('/');
                prev_slash = true;
            }
        } else {
            out.push(ch);
            prev_slash = false;
        }
    }
    while out.len() > 1 && out.ends_with('/') {
        out.pop();
    }
    if out.is_empty() {
        out.push('/');
    }
    out
}

async fn fallback_normalized_dispatch(
    State(state): State<CacheServerState>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Body,
) -> Response {
    let norm = normalize_request_path(uri.path());

    // Twirp v2 endpoints under any prefix (e.g. `//twirp/...`, `/prefix/twirp/...`, `/prefix/_apis/twirp/...`)
    const TWIRP_SVC: &str = "/twirp/github.actions.results.api.v1.CacheService/";
    if method == Method::POST {
        if let Some(pos) = norm.rfind(TWIRP_SVC) {
            let rpc = &norm[pos + TWIRP_SVC.len()..];
            return match rpc {
                "GetCacheEntryDownloadURL" => {
                    v2_get_download_url(State(state), headers, body).await
                }
                "CreateCacheEntry" => v2_create_entry(State(state), headers, body).await,
                "FinalizeCacheEntryUpload" => v2_finalize_entry(State(state), headers, body).await,
                _ => StatusCode::NOT_FOUND.into_response(),
            };
        }
    }

    // v1 REST endpoints under any prefix or double-slash path
    const V1_PREFIX: &str = "/_apis/artifactcache/";
    if let Some(pos) = norm.rfind(V1_PREFIX) {
        let sub = &norm[pos + V1_PREFIX.len()..];
        if (sub == "cache" || sub == "caches") && method == Method::GET {
            let q = parse_v1_find_query_str(uri.query().unwrap_or(""));
            return v1_find_cache(State(state), headers, Query(q)).await;
        }
        if sub == "caches" && method == Method::POST {
            return v1_reserve_cache(State(state), headers, body).await;
        }
        if let Some(id_str) = sub.strip_prefix("caches/") {
            if let Ok(id) = id_str.parse::<u64>() {
                if method == Method::PATCH {
                    return v1_upload_chunk(State(state), Path(id), headers, body).await;
                }
                if method == Method::POST {
                    return v1_commit_cache(State(state), Path(id), headers, body).await;
                }
            }
        }
        if let Some(id_str) = sub.strip_prefix("artifacts/") {
            if !id_str.is_empty() && !id_str.contains('/') {
                if method == Method::HEAD {
                    return serve_blob(&state, id_str, true, &headers, uri.query()).await;
                }
                if method == Method::GET {
                    return serve_blob(&state, id_str, false, &headers, uri.query()).await;
                }
            }
        }
    }

    // Blob upload/download under any prefix or double-slash path
    const BLOB_PREFIX: &str = "/_blobs/";
    if let Some(pos) = norm.rfind(BLOB_PREFIX) {
        let id_str = &norm[pos + BLOB_PREFIX.len()..];
        if !id_str.is_empty() && !id_str.contains('/') {
            if method == Method::PUT {
                return blob_put(State(state), Path(id_str.to_string()), uri, headers, body).await;
            }
            if method == Method::HEAD {
                return serve_blob(&state, id_str, true, &headers, uri.query()).await;
            }
            if method == Method::GET {
                return serve_blob(&state, id_str, false, &headers, uri.query()).await;
            }
        }
    }

    // Unrecognized paths immediately return 404 without reading the request body.
    StatusCode::NOT_FOUND.into_response()
}

// ---------------------------------------------------------------------------
// Query parsing helpers (lenient against `?` appended to signed query URLs)
// ---------------------------------------------------------------------------

fn iter_query_pairs_lenient(raw: &str) -> impl Iterator<Item = (&str, String)> {
    raw.split(['&', '?']).filter(|s| !s.is_empty()).map(|pair| {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        (k, percent_decode(v))
    })
}

#[derive(Default, Deserialize)]
struct V1FindQuery {
    #[serde(default)]
    keys: Option<String>,
    #[serde(default)]
    key: Option<String>,
    #[serde(default)]
    version: String,
}

fn parse_v1_find_query_str(raw: &str) -> V1FindQuery {
    let mut out = V1FindQuery::default();
    for (k, decoded) in iter_query_pairs_lenient(raw) {
        match k {
            "keys" => out.keys = Some(decoded),
            "key" => out.key = Some(decoded),
            "version" => out.version = decoded,
            _ => {}
        }
    }
    out
}

struct BlobPutQuery {
    comp: Option<String>,
    blockid: Option<String>,
}

fn parse_blob_put_query_str(raw: &str) -> BlobPutQuery {
    let mut comp = None;
    let mut blockid = None;
    for (k, decoded) in iter_query_pairs_lenient(raw) {
        match k {
            "comp" => comp = Some(decoded),
            "blockid" => blockid = Some(decoded),
            _ => {}
        }
    }
    BlobPutQuery { comp, blockid }
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let (Some(h), Some(l)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2])) {
                out.push((h << 4) | l);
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

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// v1 REST handlers
// ---------------------------------------------------------------------------

async fn v1_find_cache(
    State(state): State<CacheServerState>,
    headers: HeaderMap,
    Query(q): Query<V1FindQuery>,
) -> Response {
    if !state.verify_api_auth(&headers) {
        return unauthorized_response(false);
    }
    let Some(raw_keys) = q.keys else {
        // Diagnostics list endpoint: `GET /_apis/artifactcache/caches?key=...`
        if q.key.is_some() {
            return (
                StatusCode::OK,
                Json(serde_json::json!({
                    "totalCount": 0,
                    "artifactCaches": [],
                })),
            )
                .into_response();
        }
        return (StatusCode::BAD_REQUEST, "missing keys query parameter").into_response();
    };
    let keys: Vec<String> = raw_keys
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .collect();
    let hit = match state
        .resolve_lookup_with_pull_through(&keys, &q.version, &headers)
        .await
    {
        Ok(Some(e)) => e,
        Ok(None) => return StatusCode::NO_CONTENT.into_response(),
        Err(err) => {
            return (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response();
        }
    };
    let base = state.base_url(&headers);
    let archive_location = state.sign_blob_url(
        &base,
        "/_apis/artifactcache/artifacts",
        &hit.cache_id.to_string(),
        "download",
    );
    (
        StatusCode::OK,
        Json(serde_json::json!({
            "cacheKey": hit.key,
            "scope": "",
            "archiveLocation": archive_location,
        })),
    )
        .into_response()
}

#[derive(Deserialize)]
struct V1ReserveReq {
    key: String,
    #[serde(default)]
    version: String,
}

async fn v1_reserve_cache(
    State(state): State<CacheServerState>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    if !state.verify_api_auth(&headers) {
        return unauthorized_response(false);
    }
    let bytes = match read_limited_body(body, MAX_META_BODY_BYTES).await {
        Ok(b) => b,
        Err(resp) => return resp,
    };
    let req: V1ReserveReq = match serde_json::from_slice(&bytes) {
        Ok(r) => r,
        Err(err) => return (StatusCode::BAD_REQUEST, err.to_string()).into_response(),
    };

    if state
        .pending_v1
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .len()
        >= MAX_PENDING_UPLOADS
    {
        return (
            StatusCode::TOO_MANY_REQUESTS,
            "too many concurrent pending v1 cache uploads",
        )
            .into_response();
    }

    let cache_id = match state.db.next_cache_id() {
        Ok(id) => id,
        Err(err) => return (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response(),
    };
    let staging_path = state.staging_dir.join(format!("v1-{cache_id}.bin"));
    if let Err(err) = tokio::fs::File::create(&staging_path).await {
        return (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response();
    }
    state
        .pending_v1
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(
            cache_id,
            PendingV1 {
                key: req.key,
                version: req.version,
                staging_path,
                write_lock: Arc::new(tokio::sync::Mutex::new(())),
                last_activity_ms: now_ms(),
            },
        );
    (
        StatusCode::OK,
        Json(serde_json::json!({ "cacheId": cache_id })),
    )
        .into_response()
}

async fn v1_upload_chunk(
    State(state): State<CacheServerState>,
    Path(id): Path<u64>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    if !state.verify_api_auth(&headers) {
        return unauthorized_response(false);
    }
    let (staging_path, write_lock) = {
        let mut guard = state.pending_v1.lock().unwrap_or_else(|e| e.into_inner());
        let Some(p) = guard.get_mut(&id) else {
            return StatusCode::NOT_FOUND.into_response();
        };
        p.last_activity_ms = now_ms();
        (p.staging_path.clone(), p.write_lock.clone())
    };

    let (start, expected_len) = match parse_content_range(&headers) {
        Some(range) => range,
        None => {
            return (
                StatusCode::BAD_REQUEST,
                "invalid or missing Content-Range header",
            )
                .into_response();
        }
    };
    if let Some(len) = expected_len {
        if len > MAX_CHUNK_BODY_BYTES {
            return (
                StatusCode::PAYLOAD_TOO_LARGE,
                format!("chunk size {len} exceeds maximum {MAX_CHUNK_BODY_BYTES}"),
            )
                .into_response();
        }
    }

    let _g = write_lock.lock().await;
    let mut file = match tokio::fs::OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(&staging_path)
        .await
    {
        Ok(f) => f,
        Err(err) => return (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response(),
    };

    if let Err(err) = file.seek(SeekFrom::Start(start)).await {
        return (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response();
    }

    let mut writer = BufWriter::with_capacity(IO_BUF_CAPACITY, file);
    let mut data_stream = body.into_data_stream();
    let mut written: u64 = 0;
    while let Some(chunk_res) = data_stream.next().await {
        let chunk = match chunk_res {
            Ok(c) => c,
            Err(err) => {
                return (StatusCode::BAD_REQUEST, format!("body stream error: {err}"))
                    .into_response();
            }
        };
        written = written.saturating_add(chunk.len() as u64);
        if written > MAX_CHUNK_BODY_BYTES {
            return (
                StatusCode::PAYLOAD_TOO_LARGE,
                format!("chunk body exceeds maximum {MAX_CHUNK_BODY_BYTES} bytes"),
            )
                .into_response();
        }
        if let Err(err) = writer.write_all(&chunk).await {
            return (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response();
        }
    }
    if let Err(err) = writer.flush().await {
        return (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response();
    }

    if let Some(expected) = expected_len {
        if written != expected {
            return (
                StatusCode::BAD_REQUEST,
                format!("Content-Range length mismatch: expected {expected}, wrote {written}"),
            )
                .into_response();
        }
    }

    StatusCode::NO_CONTENT.into_response()
}

#[derive(Deserialize)]
struct V1CommitReq {
    #[serde(default)]
    size: u64,
}

async fn v1_commit_cache(
    State(state): State<CacheServerState>,
    Path(id): Path<u64>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    if !state.verify_api_auth(&headers) {
        return unauthorized_response(false);
    }
    let bytes = match read_limited_body(body, MAX_META_BODY_BYTES).await {
        Ok(b) => b,
        Err(resp) => return resp,
    };
    let req: V1CommitReq = match serde_json::from_slice(&bytes) {
        Ok(r) => r,
        Err(err) => return (StatusCode::BAD_REQUEST, err.to_string()).into_response(),
    };

    let pending = {
        state
            .pending_v1
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&id)
    };
    let Some(pending) = pending else {
        return StatusCode::NOT_FOUND.into_response();
    };

    let meta = match tokio::fs::metadata(&pending.staging_path).await {
        Ok(m) => m,
        Err(err) => {
            let _ = tokio::fs::remove_file(&pending.staging_path).await;
            return (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response();
        }
    };
    let actual_size = meta.len();
    if req.size > 0 && actual_size != req.size {
        let _ = tokio::fs::remove_file(&pending.staging_path).await;
        return (
            StatusCode::BAD_REQUEST,
            format!("size mismatch: expected {}, got {actual_size}", req.size),
        )
            .into_response();
    }

    let entry_id = uuid::Uuid::new_v4().to_string();
    let rel_path = format!("blobs/{entry_id}.bin");
    let dst = state.root_dir.join(&rel_path);
    if let Err(err) = tokio::fs::rename(&pending.staging_path, &dst).await {
        let _ = tokio::fs::remove_file(&pending.staging_path).await;
        return (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response();
    }

    let ts = now_ms();
    let entry = CacheEntryRecord {
        entry_id,
        cache_id: id,
        key: pending.key,
        version: pending.version,
        size_bytes: actual_size,
        created_at_ms: ts,
        last_access_ms: ts,
        rel_path,
    };
    let db_c = state.db.clone();
    let entry_c = entry;
    let put_res = tokio::task::spawn_blocking(move || db_c.put_cache_entry(&entry_c)).await;
    match put_res {
        Ok(Ok(())) => {}
        Ok(Err(err)) => {
            let _ = tokio::fs::remove_file(&dst).await;
            return (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response();
        }
        Err(err) => {
            let _ = tokio::fs::remove_file(&dst).await;
            return (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response();
        }
    }
    state.schedule_prune_after_commit().await;
    StatusCode::NO_CONTENT.into_response()
}

async fn v1_get_artifact(
    State(state): State<CacheServerState>,
    uri: Uri,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    serve_blob(&state, &id, false, &headers, uri.query()).await
}

async fn v1_head_artifact(
    State(state): State<CacheServerState>,
    uri: Uri,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    serve_blob(&state, &id, true, &headers, uri.query()).await
}

// ---------------------------------------------------------------------------
// v2 Twirp handlers (JSON + minimal Protobuf wire compatibility)
// ---------------------------------------------------------------------------

fn protobuf_response_content_type(headers: &HeaderMap) -> Option<&'static str> {
    let ct = headers.get(header::CONTENT_TYPE)?.to_str().ok()?;
    let lower = ct.to_ascii_lowercase();
    if lower.contains("application/protobuf") {
        Some("application/protobuf")
    } else if lower.contains("application/x-protobuf") {
        Some("application/x-protobuf")
    } else if lower.contains("application/proto")
        || lower.contains("application/vnd.google.protobuf")
    {
        Some("application/proto")
    } else {
        None
    }
}

fn deserialize_i64_flexible<'de, D>(deserializer: D) -> std::result::Result<i64, D::Error>
where
    D: Deserializer<'de>,
{
    let val = Option::<serde_json::Value>::deserialize(deserializer)?;
    match val {
        None | Some(serde_json::Value::Null) => Ok(0),
        Some(serde_json::Value::Number(n)) => n
            .as_i64()
            .or_else(|| n.as_u64().map(|u| u as i64))
            .ok_or_else(|| serde::de::Error::custom("invalid integer for size_bytes")),
        Some(serde_json::Value::String(s)) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                Ok(0)
            } else {
                trimmed.parse::<i64>().map_err(|e| {
                    serde::de::Error::custom(format!("invalid size_bytes string: {e}"))
                })
            }
        }
        Some(other) => Err(serde::de::Error::custom(format!(
            "unexpected JSON type for size_bytes: {other}"
        ))),
    }
}

#[derive(Default, Deserialize)]
struct V2GetUrlReq {
    #[serde(default)]
    key: String,
    #[serde(default, alias = "restoreKeys")]
    restore_keys: Vec<String>,
    #[serde(default)]
    version: String,
}

#[derive(Serialize)]
struct V2GetUrlResp {
    ok: bool,
    matched_key: String,
    #[serde(rename = "matchedKey")]
    matched_key_camel: String,
    signed_download_url: String,
    #[serde(rename = "signedDownloadUrl")]
    signed_download_url_camel: String,
}

async fn v2_get_download_url(
    State(state): State<CacheServerState>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    if !state.verify_api_auth(&headers) {
        return unauthorized_response(true);
    }
    let body = match read_limited_body(body, MAX_META_BODY_BYTES).await {
        Ok(b) => b,
        Err(resp) => return resp,
    };
    let proto_ct = protobuf_response_content_type(&headers);
    let req = if proto_ct.is_some() {
        decode_v2_get_url_proto(&body)
    } else {
        match serde_json::from_slice::<V2GetUrlReq>(&body) {
            Ok(r) => r,
            Err(err) => return (StatusCode::BAD_REQUEST, err.to_string()).into_response(),
        }
    };

    let mut keys = Vec::with_capacity(1 + req.restore_keys.len());
    if !req.key.is_empty() {
        keys.push(req.key);
    }
    keys.extend(req.restore_keys);

    let resp = match state
        .resolve_lookup_with_pull_through(&keys, &req.version, &headers)
        .await
    {
        Ok(Some(hit)) => {
            let base = state.base_url(&headers);
            let url = state.sign_blob_url(&base, "/_blobs", &hit.entry_id, "download");
            V2GetUrlResp {
                ok: true,
                matched_key_camel: hit.key.clone(),
                matched_key: hit.key,
                signed_download_url_camel: url.clone(),
                signed_download_url: url,
            }
        }
        Ok(None) => V2GetUrlResp {
            ok: false,
            matched_key: String::new(),
            matched_key_camel: String::new(),
            signed_download_url: String::new(),
            signed_download_url_camel: String::new(),
        },
        Err(err) => return (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response(),
    };

    if let Some(ct) = proto_ct {
        let mut out = Vec::new();
        pb_write_bool(&mut out, 1, resp.ok);
        pb_write_string(&mut out, 2, &resp.signed_download_url);
        pb_write_string(&mut out, 3, &resp.matched_key);
        proto_response_with_ct(out, ct)
    } else {
        (StatusCode::OK, Json(resp)).into_response()
    }
}

#[derive(Default, Deserialize)]
struct V2CreateReq {
    #[serde(default)]
    key: String,
    #[serde(default)]
    version: String,
}

#[derive(Serialize)]
struct V2CreateResp {
    ok: bool,
    signed_upload_url: String,
    #[serde(rename = "signedUploadUrl")]
    signed_upload_url_camel: String,
}

async fn v2_create_entry(
    State(state): State<CacheServerState>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    if !state.verify_api_auth(&headers) {
        return unauthorized_response(true);
    }
    let body = match read_limited_body(body, MAX_META_BODY_BYTES).await {
        Ok(b) => b,
        Err(resp) => return resp,
    };
    let proto_ct = protobuf_response_content_type(&headers);
    let req = if proto_ct.is_some() {
        decode_v2_create_proto(&body)
    } else {
        match serde_json::from_slice::<V2CreateReq>(&body) {
            Ok(r) => r,
            Err(err) => return (StatusCode::BAD_REQUEST, err.to_string()).into_response(),
        }
    };

    if state
        .pending_v2
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .len()
        >= MAX_PENDING_UPLOADS
    {
        return (
            StatusCode::TOO_MANY_REQUESTS,
            Json(serde_json::json!({
                "code": "resource_exhausted",
                "msg": "too many concurrent pending v2 cache uploads",
            })),
        )
            .into_response();
    }

    let cache_id = match state.db.next_cache_id() {
        Ok(id) => id,
        Err(err) => return (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response(),
    };
    let upload_id = uuid::Uuid::new_v4().to_string();
    let blocks_dir = state.staging_dir.join(format!("v2-{upload_id}-blocks"));
    let assembled_path = state.staging_dir.join(format!("v2-{upload_id}.bin"));
    if let Err(err) = tokio::fs::create_dir_all(&blocks_dir).await {
        return (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response();
    }

    state
        .pending_v2
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(
            upload_id.clone(),
            PendingV2 {
                upload_id: upload_id.clone(),
                cache_id,
                key: req.key,
                version: req.version,
                blocks_dir,
                assembled_path,
                assembled: false,
                assembled_size: 0,
                last_activity_ms: now_ms(),
            },
        );

    let base = state.base_url(&headers);
    let upload_url = state.sign_blob_url(&base, "/_blobs", &upload_id, "upload");
    let resp = V2CreateResp {
        ok: true,
        signed_upload_url_camel: upload_url.clone(),
        signed_upload_url: upload_url,
    };
    if let Some(ct) = proto_ct {
        let mut out = Vec::new();
        pb_write_bool(&mut out, 1, resp.ok);
        pb_write_string(&mut out, 2, &resp.signed_upload_url);
        proto_response_with_ct(out, ct)
    } else {
        (StatusCode::OK, Json(resp)).into_response()
    }
}

#[derive(Default, Deserialize)]
struct V2FinalizeReq {
    #[serde(default)]
    key: String,
    #[serde(
        default,
        alias = "sizeBytes",
        deserialize_with = "deserialize_i64_flexible"
    )]
    size_bytes: i64,
    #[serde(default)]
    version: String,
    #[serde(default, alias = "uploadId")]
    upload_id: Option<String>,
}

#[derive(Serialize)]
struct V2FinalizeResp {
    ok: bool,
    entry_id: u64,
    #[serde(rename = "entryId")]
    entry_id_camel: String,
}

async fn v2_finalize_entry(
    State(state): State<CacheServerState>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    if !state.verify_api_auth(&headers) {
        return unauthorized_response(true);
    }
    let body = match read_limited_body(body, MAX_META_BODY_BYTES).await {
        Ok(b) => b,
        Err(resp) => return resp,
    };
    let proto_ct = protobuf_response_content_type(&headers);
    let req = if proto_ct.is_some() {
        decode_v2_finalize_proto(&body)
    } else {
        match serde_json::from_slice::<V2FinalizeReq>(&body) {
            Ok(r) => r,
            Err(err) => return (StatusCode::BAD_REQUEST, err.to_string()).into_response(),
        }
    };

    let pending = {
        let mut guard = state.pending_v2.lock().unwrap_or_else(|e| e.into_inner());
        let selected_id = if let Some(uid) = req
            .upload_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            guard
                .get(uid)
                .filter(|p| p.assembled)
                .map(|p| p.upload_id.clone())
        } else {
            // Only pick COMPLETED (`assembled == true`) uploads so concurrent uploads for the
            // same key never steal an in-progress upload from another job.
            let exact_size = (req.size_bytes > 0).then_some(req.size_bytes as u64);
            let matching_assembled: Vec<&PendingV2> = guard
                .values()
                .filter(|p| {
                    p.assembled
                        && p.key == req.key
                        && (req.version.is_empty() || p.version == req.version)
                })
                .collect();

            if let Some(sz) = exact_size {
                matching_assembled
                    .iter()
                    .filter(|p| p.assembled_size == sz)
                    .min_by_key(|p| p.cache_id)
                    .or_else(|| matching_assembled.iter().min_by_key(|p| p.cache_id))
                    .map(|p| p.upload_id.clone())
            } else {
                matching_assembled
                    .iter()
                    .min_by_key(|p| p.cache_id)
                    .map(|p| p.upload_id.clone())
            }
        };
        selected_id.and_then(|k| guard.remove(&k))
    };

    let Some(pending) = pending else {
        return (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({
                "code": "not_found",
                "msg": "no completed pending upload matching key and version",
            })),
        )
            .into_response();
    };

    let cleanup_pending = |assembled_path: PathBuf, blocks_dir: PathBuf| async move {
        let _ = tokio::fs::remove_file(assembled_path).await;
        let _ = tokio::fs::remove_dir_all(blocks_dir).await;
    };

    let meta = match tokio::fs::metadata(&pending.assembled_path).await {
        Ok(m) => m,
        Err(err) => {
            cleanup_pending(pending.assembled_path, pending.blocks_dir).await;
            return (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response();
        }
    };
    let actual_size = meta.len();
    if req.size_bytes > 0 && actual_size != req.size_bytes as u64 {
        cleanup_pending(pending.assembled_path, pending.blocks_dir).await;
        return (
            StatusCode::BAD_REQUEST,
            format!(
                "size mismatch: expected {}, got {actual_size}",
                req.size_bytes
            ),
        )
            .into_response();
    }

    let entry_id = uuid::Uuid::new_v4().to_string();
    let rel_path = format!("blobs/{entry_id}.bin");
    let dst = state.root_dir.join(&rel_path);
    if let Err(err) = tokio::fs::rename(&pending.assembled_path, &dst).await {
        cleanup_pending(pending.assembled_path, pending.blocks_dir).await;
        return (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response();
    }
    let _ = tokio::fs::remove_dir_all(&pending.blocks_dir).await;

    let ts = now_ms();
    let entry = CacheEntryRecord {
        entry_id,
        cache_id: pending.cache_id,
        key: pending.key,
        version: pending.version,
        size_bytes: actual_size,
        created_at_ms: ts,
        last_access_ms: ts,
        rel_path,
    };
    let db_c = state.db.clone();
    let entry_c = entry;
    let put_res = tokio::task::spawn_blocking(move || db_c.put_cache_entry(&entry_c)).await;
    match put_res {
        Ok(Ok(())) => {}
        Ok(Err(err)) => {
            let _ = tokio::fs::remove_file(&dst).await;
            return (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response();
        }
        Err(err) => {
            let _ = tokio::fs::remove_file(&dst).await;
            return (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response();
        }
    }
    state.schedule_prune_after_commit().await;

    let resp = V2FinalizeResp {
        ok: true,
        entry_id: pending.cache_id,
        entry_id_camel: pending.cache_id.to_string(),
    };
    if let Some(ct) = proto_ct {
        let mut out = Vec::new();
        pb_write_bool(&mut out, 1, resp.ok);
        pb_write_varint_field(&mut out, 2, resp.entry_id);
        proto_response_with_ct(out, ct)
    } else {
        (StatusCode::OK, Json(resp)).into_response()
    }
}

// ---------------------------------------------------------------------------
// Local Blob endpoints (Azure Block Blob compatible)
// ---------------------------------------------------------------------------

async fn stream_body_to_new_file(
    body: Body,
    path: &FsPath,
    max_bytes: u64,
) -> std::result::Result<u64, Response> {
    let file = tokio::fs::File::create(path)
        .await
        .map_err(|err| (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response())?;
    let mut writer = BufWriter::with_capacity(IO_BUF_CAPACITY, file);
    let mut stream = body.into_data_stream();
    let mut total: u64 = 0;

    while let Some(chunk_res) = stream.next().await {
        let chunk = match chunk_res {
            Ok(c) => c,
            Err(err) => {
                drop(writer);
                let _ = tokio::fs::remove_file(path).await;
                return Err(
                    (StatusCode::BAD_REQUEST, format!("body stream error: {err}")).into_response(),
                );
            }
        };
        total = total.saturating_add(chunk.len() as u64);
        if total > max_bytes {
            drop(writer);
            let _ = tokio::fs::remove_file(path).await;
            return Err((
                StatusCode::PAYLOAD_TOO_LARGE,
                format!("upload exceeds maximum {max_bytes} bytes"),
            )
                .into_response());
        }
        if let Err(err) = writer.write_all(&chunk).await {
            drop(writer);
            let _ = tokio::fs::remove_file(path).await;
            return Err((StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response());
        }
    }

    if let Err(err) = writer.flush().await {
        drop(writer);
        let _ = tokio::fs::remove_file(path).await;
        return Err((StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response());
    }
    Ok(total)
}

async fn blob_put(
    State(state): State<CacheServerState>,
    Path(upload_id): Path<String>,
    uri: Uri,
    headers: HeaderMap,
    body: Body,
) -> Response {
    if !state.verify_blob_auth(&headers, uri.query(), &upload_id, "upload") {
        return unauthorized_response(false);
    }

    let q = parse_blob_put_query_str(uri.query().unwrap_or(""));
    let (blocks_dir, assembled_path) = {
        let mut guard = state.pending_v2.lock().unwrap_or_else(|e| e.into_inner());
        let Some(p) = guard.get_mut(&upload_id) else {
            return StatusCode::NOT_FOUND.into_response();
        };
        p.last_activity_ms = now_ms();
        (p.blocks_dir.clone(), p.assembled_path.clone())
    };

    match q.comp.as_deref() {
        Some("block") => {
            let Some(block_id) = q.blockid.as_deref().filter(|s| !s.is_empty()) else {
                return (StatusCode::BAD_REQUEST, "missing blockid").into_response();
            };
            let part_path = blocks_dir.join(block_part_name(block_id));
            match stream_body_to_new_file(body, &part_path, MAX_CHUNK_BODY_BYTES).await {
                Ok(written) => azure_created_response(&upload_id, written, now_ms()),
                Err(resp) => resp,
            }
        }
        Some("blocklist") => {
            let bytes = match read_limited_body(body, MAX_META_BODY_BYTES).await {
                Ok(b) => b,
                Err(resp) => return resp,
            };
            let xml = String::from_utf8_lossy(&bytes);
            let block_ids = parse_block_list_xml(&xml);
            if block_ids.is_empty() {
                return (StatusCode::BAD_REQUEST, "empty or invalid BlockList XML").into_response();
            }
            let assembled_c = assembled_path.clone();
            let blocks_dir_c = blocks_dir.clone();
            let res: Result<u64> = tokio::task::spawn_blocking(move || {
                // Use a single reusable 1 MiB userspace buffer rather than `std::io::copy`
                // (`copy_file_range`), which on CoW filesystems like Btrfs forces synchronous
                // dirty-page writeback (`filemap_write_and_wait_range`) on freshly written blocks
                // that are deleted immediately on finalize.
                let mut out = std::fs::File::create(&assembled_c)?;
                let mut buf = vec![0u8; 1024 * 1024];
                let mut total_bytes = 0u64;
                for bid in block_ids {
                    let part_path = blocks_dir_c.join(block_part_name(&bid));
                    let mut part = std::fs::File::open(&part_path)?;
                    loop {
                        let n = part.read(&mut buf)?;
                        if n == 0 {
                            break;
                        }
                        out.write_all(&buf[..n])?;
                        total_bytes = total_bytes.saturating_add(n as u64);
                    }
                }
                out.flush()?;
                Ok(total_bytes)
            })
            .await
            .map_err(|e| anyhow::anyhow!("blocklist assemble task failed: {e}"))
            .and_then(|r| r);
            match res {
                Ok(total_bytes) => {
                    let ts = now_ms();
                    if let Some(p) = state
                        .pending_v2
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .get_mut(&upload_id)
                    {
                        p.assembled = true;
                        p.assembled_size = total_bytes;
                        p.last_activity_ms = ts;
                    }
                    azure_created_response(&upload_id, total_bytes, ts)
                }
                Err(err) => {
                    let _ = tokio::fs::remove_file(&assembled_path).await;
                    (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response()
                }
            }
        }
        _ => match stream_body_to_new_file(body, &assembled_path, MAX_CHUNK_BODY_BYTES).await {
            Ok(total_bytes) => {
                let ts = now_ms();
                if let Some(p) = state
                    .pending_v2
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .get_mut(&upload_id)
                {
                    p.assembled = true;
                    p.assembled_size = total_bytes;
                    p.last_activity_ms = ts;
                }
                azure_created_response(&upload_id, total_bytes, ts)
            }
            Err(resp) => resp,
        },
    }
}

fn compute_etag(id: &str, size_bytes: u64, ts_ms: i64) -> String {
    let mut hasher = Sha256::new();
    hasher.update(id.as_bytes());
    hasher.update(b":");
    hasher.update(size_bytes.to_le_bytes());
    hasher.update(b":");
    hasher.update(ts_ms.to_le_bytes());
    let digest = hasher.finalize();
    format!("\"0x{}\"", hex::encode(&digest[..8]).to_ascii_uppercase())
}

fn format_http_date(ts_ms: i64) -> String {
    let secs = (ts_ms / 1000).max(0);
    let days = secs / 86_400;
    let rem = secs % 86_400;
    let hour = rem / 3600;
    let min = (rem % 3600) / 60;
    let sec = rem % 60;

    // Howard Hinnant's civil-from-days algorithm (UTC, 1970-01-01 = day 0, Thursday).
    let wday = ["Thu", "Fri", "Sat", "Sun", "Mon", "Tue", "Wed"][(days % 7) as usize];
    let z = days + 719_468;
    let era = z / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if month <= 2 { y + 1 } else { y };
    let mon = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ][(month - 1) as usize];
    format!("{wday}, {day:02} {mon} {year:04} {hour:02}:{min:02}:{sec:02} GMT")
}

fn azure_created_response(id: &str, size_bytes: u64, ts_ms: i64) -> Response {
    let mut resp = Response::new(Body::empty());
    *resp.status_mut() = StatusCode::CREATED;
    insert_azure_common_headers(
        resp.headers_mut(),
        &compute_etag(id, size_bytes, ts_ms),
        ts_ms,
    );
    resp.headers_mut()
        .insert(header::CONTENT_LENGTH, HeaderValue::from_static("0"));
    resp
}

fn insert_azure_common_headers(headers: &mut HeaderMap, etag: &str, ts_ms: i64) {
    if let Ok(v) = HeaderValue::from_str(etag) {
        headers.insert(header::ETAG, v);
    }
    if let Ok(v) = HeaderValue::from_str(&format_http_date(ts_ms)) {
        headers.insert(header::LAST_MODIFIED, v);
    }
    headers.insert("x-ms-blob-type", HeaderValue::from_static("BlockBlob"));
    headers.insert("x-ms-version", HeaderValue::from_static("2021-12-02"));
    if let Ok(req_id) = HeaderValue::from_str(&uuid::Uuid::new_v4().to_string()) {
        headers.insert("x-ms-request-id", req_id);
    }
}

async fn blob_get(
    State(state): State<CacheServerState>,
    uri: Uri,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    serve_blob(&state, &id, false, &headers, uri.query()).await
}

async fn blob_head(
    State(state): State<CacheServerState>,
    uri: Uri,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    serve_blob(&state, &id, true, &headers, uri.query()).await
}

fn parse_http_byte_range(
    headers: &HeaderMap,
    total_size: u64,
) -> Option<std::result::Result<(u64, u64), ()>> {
    let raw = headers
        .get(header::RANGE)
        .or_else(|| headers.get("x-ms-range"))
        .and_then(|v| v.to_str().ok())?;
    let spec = raw.trim().strip_prefix("bytes=")?;
    let first_range = spec.split(',').next()?.trim();
    let (start_s, end_s) = first_range.split_once('-')?;
    if total_size == 0 {
        return Some(Err(()));
    }
    if start_s.trim().is_empty() {
        let suffix: u64 = end_s.trim().parse().ok()?;
        if suffix == 0 {
            return Some(Err(()));
        }
        let start = total_size.saturating_sub(suffix);
        return Some(Ok((start, total_size - 1)));
    }
    let start: u64 = start_s.trim().parse().ok()?;
    if start >= total_size {
        return Some(Err(()));
    }
    let end: u64 = if end_s.trim().is_empty() {
        total_size - 1
    } else {
        end_s.trim().parse::<u64>().ok()?.min(total_size - 1)
    };
    if end < start {
        return Some(Err(()));
    }
    Some(Ok((start, end)))
}

struct ServedBytesTracker {
    db: StateDb,
    entry_id: String,
    sent: u64,
    flushed: bool,
}

impl ServedBytesTracker {
    fn new(db: StateDb, entry_id: String) -> Self {
        Self {
            db,
            entry_id,
            sent: 0,
            flushed: false,
        }
    }

    fn record(&mut self, n: u64) {
        self.sent = self.sent.saturating_add(n);
    }

    fn flush(&mut self) {
        if !self.flushed {
            self.flushed = true;
            if self.sent > 0 {
                let _ = self
                    .db
                    .record_cache_download(&self.entry_id, self.sent, now_ms());
            }
        }
    }
}

impl Drop for ServedBytesTracker {
    fn drop(&mut self) {
        self.flush();
    }
}

async fn build_file_range_body(
    path: PathBuf,
    start: u64,
    length: u64,
    db: StateDb,
    entry_id: String,
) -> std::io::Result<Body> {
    if length == 0 {
        return Ok(Body::empty());
    }

    // Fast inline path for small blobs (<= 256 KiB): single blocking read into one Bytes buffer
    // with zero channel overhead.
    if length <= SMALL_BLOB_INLINE_LIMIT {
        let len_usize = length as usize;
        let data = tokio::task::spawn_blocking(move || -> std::io::Result<Vec<u8>> {
            let mut file = std::fs::File::open(&path)?;
            if start > 0 {
                file.seek(SeekFrom::Start(start))?;
            }
            let mut buf = Vec::with_capacity(len_usize);
            file.take(length).read_to_end(&mut buf)?;
            Ok(buf)
        })
        .await
        .map_err(std::io::Error::other)??;
        let _ = db.record_cache_download(&entry_id, data.len() as u64, now_ms());
        return Ok(Body::from(Bytes::from(data)));
    }

    // Large blobs: single dedicated blocking reader thread streaming 512 KiB chunks over
    // a bounded channel so Tokio workers never allocate per-chunk buffers or bounce threads.
    let path_verify = path.clone();
    let file = tokio::task::spawn_blocking(move || -> std::io::Result<std::fs::File> {
        let mut f = std::fs::File::open(&path_verify)?;
        if start > 0 {
            f.seek(SeekFrom::Start(start))?;
        }
        Ok(f)
    })
    .await
    .map_err(std::io::Error::other)??;

    let (tx, rx) = mpsc::channel::<std::io::Result<Bytes>>(8);
    let tracker = ServedBytesTracker::new(db, entry_id);

    tokio::task::spawn_blocking(move || {
        let mut f = file;
        let mut remaining = length;
        let mut tracker = tracker;
        let mut buf = BytesMut::with_capacity(IO_BUF_CAPACITY);
        while remaining > 0 {
            let to_read = (remaining as usize).min(IO_BUF_CAPACITY);
            if buf.capacity() < to_read {
                buf.reserve(to_read - buf.len());
            }
            buf.resize(to_read, 0);
            match f.read(&mut buf[..to_read]) {
                Ok(0) => break,
                Ok(n) => {
                    buf.truncate(n);
                    let chunk = buf.split().freeze();
                    remaining = remaining.saturating_sub(n as u64);
                    tracker.record(n as u64);
                    if tx.blocking_send(Ok(chunk)).is_err() {
                        break;
                    }
                }
                Err(err) => {
                    let _ = tx.blocking_send(Err(err));
                    break;
                }
            }
        }
        tracker.flush();
    });

    let s = stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|item| (item, rx))
    });
    Ok(Body::from_stream(s))
}

async fn serve_blob(
    state: &CacheServerState,
    id: &str,
    head_only: bool,
    req_headers: &HeaderMap,
    raw_query: Option<&str>,
) -> Response {
    if !state.verify_blob_auth(req_headers, raw_query, id, "download") {
        return unauthorized_response(false);
    }

    let entry = match state.db.get_cache_entry_by_id_or_cache_id(id) {
        Ok(Some(e)) => e,
        Ok(None) => return StatusCode::NOT_FOUND.into_response(),
        Err(err) => return (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response(),
    };
    let path = state.root_dir.join(&entry.rel_path);
    let meta = match tokio::fs::metadata(&path).await {
        Ok(m) => m,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            // Reconcile ghost index entry whose underlying blob is missing.
            let db_c = state.db.clone();
            let eid = entry.entry_id.clone();
            let _ = tokio::task::spawn_blocking(move || db_c.remove_cache_entry(&eid)).await;
            return StatusCode::NOT_FOUND.into_response();
        }
        Err(_) => return StatusCode::NOT_FOUND.into_response(),
    };
    let total_size = meta.len();
    let etag = compute_etag(&entry.entry_id, total_size, entry.created_at_ms);

    if head_only {
        let mut resp = Response::new(Body::empty());
        *resp.status_mut() = StatusCode::OK;
        insert_azure_common_headers(resp.headers_mut(), &etag, entry.created_at_ms);
        resp.headers_mut()
            .insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
        resp.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/octet-stream"),
        );
        if let Ok(len) = HeaderValue::from_str(&total_size.to_string()) {
            resp.headers_mut().insert(header::CONTENT_LENGTH, len);
        }
        return resp;
    }

    if let Some(range_res) = parse_http_byte_range(req_headers, total_size) {
        let (start, end) = match range_res {
            Ok(pair) => pair,
            Err(()) => {
                let mut resp = Response::new(Body::empty());
                *resp.status_mut() = StatusCode::RANGE_NOT_SATISFIABLE;
                if let Ok(cr) = HeaderValue::from_str(&format!("bytes */{total_size}")) {
                    resp.headers_mut().insert(header::CONTENT_RANGE, cr);
                }
                return resp;
            }
        };
        let chunk_len = end - start + 1;
        let body = match build_file_range_body(
            path,
            start,
            chunk_len,
            state.db.clone(),
            entry.entry_id.clone(),
        )
        .await
        {
            Ok(b) => b,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                let db_c = state.db.clone();
                let eid = entry.entry_id.clone();
                let _ = tokio::task::spawn_blocking(move || db_c.remove_cache_entry(&eid)).await;
                return StatusCode::NOT_FOUND.into_response();
            }
            Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
        };

        let mut resp = Response::new(body);
        *resp.status_mut() = StatusCode::PARTIAL_CONTENT;
        insert_azure_common_headers(resp.headers_mut(), &etag, entry.created_at_ms);
        resp.headers_mut()
            .insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
        resp.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/octet-stream"),
        );
        if let Ok(cr) = HeaderValue::from_str(&format!("bytes {start}-{end}/{total_size}")) {
            resp.headers_mut().insert(header::CONTENT_RANGE, cr);
        }
        if let Ok(len) = HeaderValue::from_str(&chunk_len.to_string()) {
            resp.headers_mut().insert(header::CONTENT_LENGTH, len);
        }
        return resp;
    }

    let body = match build_file_range_body(
        path,
        0,
        total_size,
        state.db.clone(),
        entry.entry_id.clone(),
    )
    .await
    {
        Ok(b) => b,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            let db_c = state.db.clone();
            let eid = entry.entry_id.clone();
            let _ = tokio::task::spawn_blocking(move || db_c.remove_cache_entry(&eid)).await;
            return StatusCode::NOT_FOUND.into_response();
        }
        Err(_) => return StatusCode::NOT_FOUND.into_response(),
    };

    let mut resp = Response::new(body);
    *resp.status_mut() = StatusCode::OK;
    insert_azure_common_headers(resp.headers_mut(), &etag, entry.created_at_ms);
    resp.headers_mut()
        .insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/octet-stream"),
    );
    if let Ok(len) = HeaderValue::from_str(&total_size.to_string()) {
        resp.headers_mut().insert(header::CONTENT_LENGTH, len);
    }
    resp
}

fn parse_content_range(headers: &HeaderMap) -> Option<(u64, Option<u64>)> {
    let raw = headers.get(header::CONTENT_RANGE)?.to_str().ok()?;
    let rest = raw.trim().strip_prefix("bytes ")?;
    let range_part = rest.split('/').next()?;
    let (start_str, end_str) = range_part.split_once('-')?;
    let start = start_str.trim().parse::<u64>().ok()?;
    let end_trimmed = end_str.trim();
    if end_trimmed.is_empty() {
        return Some((start, None));
    }
    let end = end_trimmed.parse::<u64>().ok()?;
    if end < start {
        return None;
    }
    let len = end.checked_sub(start)?.checked_add(1)?;
    Some((start, Some(len)))
}

fn block_part_name(block_id: &str) -> String {
    let digest = Sha256::digest(block_id.as_bytes());
    format!("blk-{}.part", hex::encode(digest))
}

fn xml_unescape(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(amp_idx) = rest.find('&') {
        out.push_str(&rest[..amp_idx]);
        let after = &rest[amp_idx + 1..];
        if let Some(semi_idx) = after.find(';') {
            let entity = &after[..semi_idx];
            let decoded = match entity {
                "amp" => Some('&'),
                "lt" => Some('<'),
                "gt" => Some('>'),
                "quot" => Some('"'),
                "apos" => Some('\''),
                _ if entity.starts_with("#x") || entity.starts_with("#X") => {
                    u32::from_str_radix(&entity[2..], 16)
                        .ok()
                        .and_then(char::from_u32)
                }
                _ if entity.starts_with('#') => {
                    entity[1..].parse::<u32>().ok().and_then(char::from_u32)
                }
                _ => None,
            };
            if let Some(ch) = decoded {
                out.push(ch);
                rest = &after[semi_idx + 1..];
                continue;
            }
        }
        out.push('&');
        rest = after;
    }
    out.push_str(rest);
    out
}

fn parse_block_list_xml(xml: &str) -> Vec<String> {
    let mut ids = Vec::new();
    let mut rest = xml;
    while let Some(start_tag_idx) = rest.find('<') {
        let after_lt = &rest[start_tag_idx + 1..];
        let Some(end_tag_idx) = after_lt.find('>') else {
            break;
        };
        let tag = after_lt[..end_tag_idx].trim();
        let inner = &after_lt[end_tag_idx + 1..];
        if matches!(tag, "Latest" | "Committed" | "Uncommitted") {
            let close = format!("</{tag}>");
            if let Some(close_idx) = inner.find(&close) {
                let val = xml_unescape(inner[..close_idx].trim());
                if !val.is_empty() {
                    ids.push(val);
                }
                rest = &inner[close_idx + close.len()..];
                continue;
            }
        }
        rest = inner;
    }
    ids
}

// ---------------------------------------------------------------------------
// Minimal Protobuf wire codec for Twirp CacheService v2
// ---------------------------------------------------------------------------

fn proto_response_with_ct(bytes: Vec<u8>, content_type: &'static str) -> Response {
    let mut resp = Response::new(Body::from(bytes));
    *resp.status_mut() = StatusCode::OK;
    resp.headers_mut()
        .insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
    resp
}

fn pb_write_varint(out: &mut Vec<u8>, mut val: u64) {
    loop {
        let byte = (val & 0x7f) as u8;
        val >>= 7;
        if val == 0 {
            out.push(byte);
            break;
        }
        out.push(byte | 0x80);
    }
}

fn pb_write_varint_field(out: &mut Vec<u8>, field_num: u64, val: u64) {
    pb_write_varint(out, field_num << 3);
    pb_write_varint(out, val);
}

fn pb_write_bool(out: &mut Vec<u8>, field_num: u64, val: bool) {
    if val {
        pb_write_varint_field(out, field_num, 1);
    }
}

fn pb_write_string(out: &mut Vec<u8>, field_num: u64, val: &str) {
    if val.is_empty() {
        return;
    }
    pb_write_varint(out, (field_num << 3) | 2);
    pb_write_varint(out, val.len() as u64);
    out.extend_from_slice(val.as_bytes());
}

fn pb_read_varint(buf: &[u8], pos: &mut usize) -> Option<u64> {
    let mut shift = 0u32;
    let mut out = 0u64;
    while *pos < buf.len() && shift <= 63 {
        let b = buf[*pos];
        *pos += 1;
        out |= ((b & 0x7f) as u64) << shift;
        if (b & 0x80) == 0 {
            return Some(out);
        }
        shift += 7;
    }
    None
}

fn pb_iter_fields(buf: &[u8], mut on_field: impl FnMut(u64, u64, &[u8], u64)) {
    let mut pos = 0usize;
    while pos < buf.len() {
        let Some(tag) = pb_read_varint(buf, &mut pos) else {
            break;
        };
        let field_num = tag >> 3;
        let wire_type = tag & 0x07;
        match wire_type {
            0 => {
                let Some(v) = pb_read_varint(buf, &mut pos) else {
                    break;
                };
                on_field(field_num, wire_type, &[], v);
            }
            2 => {
                let Some(len) = pb_read_varint(buf, &mut pos) else {
                    break;
                };
                let len = len as usize;
                if pos.saturating_add(len) > buf.len() {
                    break;
                }
                let slice = &buf[pos..pos + len];
                pos += len;
                on_field(field_num, wire_type, slice, 0);
            }
            1 => {
                if pos + 8 > buf.len() {
                    break;
                }
                pos += 8;
            }
            5 => {
                if pos + 4 > buf.len() {
                    break;
                }
                pos += 4;
            }
            _ => break,
        }
    }
}

fn decode_v2_get_url_proto(buf: &[u8]) -> V2GetUrlReq {
    let mut req = V2GetUrlReq::default();
    pb_iter_fields(buf, |field, wt, bytes, _| {
        if wt == 2 {
            let s = String::from_utf8_lossy(bytes).into_owned();
            match field {
                2 => req.key = s,
                3 => req.restore_keys.push(s),
                4 => req.version = s,
                _ => {}
            }
        }
    });
    req
}

fn decode_v2_create_proto(buf: &[u8]) -> V2CreateReq {
    let mut req = V2CreateReq::default();
    pb_iter_fields(buf, |field, wt, bytes, _| {
        if wt == 2 {
            let s = String::from_utf8_lossy(bytes).into_owned();
            match field {
                2 => req.key = s,
                3 => req.version = s,
                _ => {}
            }
        }
    });
    req
}

fn decode_v2_finalize_proto(buf: &[u8]) -> V2FinalizeReq {
    let mut req = V2FinalizeReq::default();
    pb_iter_fields(buf, |field, wt, bytes, varint| match (field, wt) {
        (2, 2) => req.key = String::from_utf8_lossy(bytes).into_owned(),
        (3, 0) => req.size_bytes = varint as i64,
        (4, 2) => req.version = String::from_utf8_lossy(bytes).into_owned(),
        _ => {}
    });
    req
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn v2_blob_upload_exceeding_2mib_axum_default_limit_succeeds() {
        let tmp = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join(".tmp")
            .join(format!("rk-cache-large-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&tmp).unwrap();
        let db = StateDb::open(&tmp.join("state.db")).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let base_url = format!("http://{addr}");
        let state = CacheServerState::new(db, tmp.join("cache"), 10, base_url.clone()).unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, cache_router(state)).await;
        });

        let client = reqwest::Client::new();
        let create_resp: serde_json::Value = client
            .post(format!(
                "{base_url}/twirp/github.actions.results.api.v1.CacheService/CreateCacheEntry"
            ))
            .json(&serde_json::json!({
                "key": "large-rust-target-v1",
                "version": "ver-sha256"
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(create_resp["ok"], true);
        let upload_url = create_resp["signed_upload_url"].as_str().unwrap();

        // 5 MiB payload (> Axum's 2 MiB DefaultBodyLimit)
        let payload = vec![0x5Au8; 5 * 1024 * 1024];
        let put_status = client
            .put(upload_url)
            .body(payload.clone())
            .send()
            .await
            .unwrap()
            .status();
        assert_eq!(put_status, StatusCode::CREATED);

        let fin_resp: serde_json::Value = client
            .post(format!(
                "{base_url}/twirp/github.actions.results.api.v1.CacheService/FinalizeCacheEntryUpload"
            ))
            .json(&serde_json::json!({
                "key": "large-rust-target-v1",
                "version": "ver-sha256",
                "size_bytes": payload.len()
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(fin_resp["ok"], true);

        let dl_resp: serde_json::Value = client
            .post(format!(
                "{base_url}/twirp/github.actions.results.api.v1.CacheService/GetCacheEntryDownloadURL"
            ))
            .json(&serde_json::json!({
                "key": "large-rust-target-v1",
                "version": "ver-sha256"
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(dl_resp["ok"], true);
        let dl_bytes = client
            .get(dl_resp["signed_download_url"].as_str().unwrap())
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        assert_eq!(dl_bytes.len(), payload.len());
        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[tokio::test]
    async fn auth_enforces_jwt_on_api_and_sas_on_blobs_plus_concurrent_v2_and_gc() {
        let tmp = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join(".tmp")
            .join(format!("rk-cache-sec-{}", uuid::Uuid::new_v4()));
        let cache_dir = tmp.join("cache");
        let stale_staging = cache_dir.join("staging");
        std::fs::create_dir_all(&stale_staging).unwrap();
        std::fs::write(stale_staging.join("orphan.bin"), b"stale").unwrap();

        let db = StateDb::open(&tmp.join("state.db")).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let base_url = format!("http://{addr}");
        let secret = b"super-secret-cache-hmac-key-0123456789";
        let state = CacheServerState::new_with_auth(
            db,
            cache_dir.clone(),
            1,
            base_url.clone(),
            secret.to_vec(),
        )
        .unwrap();

        // Startup must clear stale staging files.
        assert!(!stale_staging.join("orphan.bin").exists());

        let state_c = state.clone();
        tokio::spawn(async move {
            let _ = axum::serve(listener, cache_router(state_c)).await;
        });

        let client = reqwest::Client::new();
        let jwt = state.mint_jwt().unwrap();

        // 1. Unauthenticated & forged Twirp calls rejected with 401.
        let unauth = client
            .post(format!(
                "{base_url}/twirp/github.actions.results.api.v1.CacheService/CreateCacheEntry"
            ))
            .json(&serde_json::json!({ "key": "k1", "version": "v1" }))
            .send()
            .await
            .unwrap();
        assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

        let wrong_jwt = mint_runtime_jwt_with_secret(b"wrong-secret");
        let forged = client
            .post(format!(
                "{base_url}/twirp/github.actions.results.api.v1.CacheService/CreateCacheEntry"
            ))
            .bearer_auth(&wrong_jwt)
            .json(&serde_json::json!({ "key": "k1", "version": "v1" }))
            .send()
            .await
            .unwrap();
        assert_eq!(forged.status(), StatusCode::UNAUTHORIZED);

        // 2. Concurrent v2 uploads for the SAME key: A finishes while B is still uploading.
        let create_a: serde_json::Value = client
            .post(format!(
                "{base_url}/twirp/github.actions.results.api.v1.CacheService/CreateCacheEntry"
            ))
            .bearer_auth(&jwt)
            .json(&serde_json::json!({ "key": "race-key", "version": "v1" }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let create_b: serde_json::Value = client
            .post(format!(
                "{base_url}/twirp/github.actions.results.api.v1.CacheService/CreateCacheEntry"
            ))
            .bearer_auth(&jwt)
            .json(&serde_json::json!({ "key": "race-key", "version": "v1" }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();

        let upload_a = create_a["signed_upload_url"].as_str().unwrap();
        let upload_b = create_b["signed_upload_url"].as_str().unwrap();
        assert!(upload_a.contains("sig=") && upload_a.contains("exp="));

        // Tampered blob URL signature rejected with 401.
        let tampered_url = upload_a.replace("sig=", "sig=00");
        assert_eq!(
            client
                .put(&tampered_url)
                .body("bad")
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::UNAUTHORIZED
        );

        // Upload A with XML-escaped block ID (`a&b`), do NOT upload B yet!
        let bid = "blk-a&b";
        let put_blk = client
            .put(format!("{upload_a}&comp=block&blockid=blk-a%26b"))
            .body("PAYLOAD-A-1234")
            .send()
            .await
            .unwrap();
        assert_eq!(put_blk.status(), StatusCode::CREATED);
        let xml = "<BlockList><Latest>blk-a&amp;b</Latest></BlockList>";
        assert_eq!(
            client
                .put(format!("{upload_a}&comp=blocklist"))
                .body(xml)
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::CREATED
        );
        let _ = bid;

        // Finalize A must pick A (assembled=true) and NOT steal in-progress B!
        let fin_a = client
            .post(format!(
                "{base_url}/twirp/github.actions.results.api.v1.CacheService/FinalizeCacheEntryUpload"
            ))
            .bearer_auth(&jwt)
            .json(&serde_json::json!({
                "key": "race-key",
                "version": "v1",
                "size_bytes": 14
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(fin_a.status(), StatusCode::OK);

        // Download A via signed URL without Bearer header -> succeeds and has real ETag.
        let dl_meta: serde_json::Value = client
            .post(format!(
                "{base_url}/twirp/github.actions.results.api.v1.CacheService/GetCacheEntryDownloadURL"
            ))
            .bearer_auth(&jwt)
            .json(&serde_json::json!({ "key": "race-key", "version": "v1" }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let dl_url = dl_meta["signed_download_url"].as_str().unwrap();
        let dl_resp = client.get(dl_url).send().await.unwrap();
        assert_eq!(dl_resp.status(), StatusCode::OK);
        let etag = dl_resp
            .headers()
            .get(header::ETAG)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        assert_ne!(etag, "\"0x8DC000000000001\"");
        let data = dl_resp.bytes().await.unwrap();
        assert_eq!(data.as_ref(), b"PAYLOAD-A-1234");

        // B is still pending; GC with ttl=0 reclaims B and removes its staging directory!
        let _ = upload_b;
        let reclaimed = state.gc_expired_pending(0).await;
        assert_eq!(reclaimed, 1);

        // Metadata endpoint > 2 MiB must return 413 Payload Too Large.
        let huge_meta = vec![b'a'; MAX_META_BODY_BYTES + 1024];
        let meta_413 = client
            .post(format!(
                "{base_url}/twirp/github.actions.results.api.v1.CacheService/CreateCacheEntry"
            ))
            .bearer_auth(&jwt)
            .body(huge_meta)
            .send()
            .await
            .unwrap();
        assert_eq!(meta_413.status(), StatusCode::PAYLOAD_TOO_LARGE);

        // Unknown path on fallback must immediately return 404 without buffering.
        let nf = client
            .post(format!("{base_url}/unknown/path"))
            .body("hello")
            .send()
            .await
            .unwrap();
        assert_eq!(nf.status(), StatusCode::NOT_FOUND);

        let st = state.status().unwrap();
        assert_eq!(st.bytes_served, 14);
        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn xml_unescape_handles_entities() {
        assert_eq!(
            xml_unescape("a&amp;b&lt;c&gt;&quot;d&quot;&apos;e&#65;&#x42;"),
            "a&b<c>\"d\"'eAB"
        );
    }

    #[tokio::test]
    async fn pull_through_singleflight_coalesces_concurrent_misses() {
        use std::sync::atomic::AtomicU64;

        let tmp = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join(".tmp")
            .join(format!("rk-sf-{}", uuid::Uuid::new_v4()));
        let dir_a = tmp.join("node-a");
        let dir_b = tmp.join("node-b");

        let db_a = StateDb::open(&tmp.join("a.db")).unwrap();
        let listener_a = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr_a = listener_a.local_addr().unwrap();
        let base_a = format!("http://{addr_a}");
        let state_a =
            CacheServerState::new_without_auth(db_a.clone(), dir_a.clone(), 1, base_a.clone())
                .unwrap();

        let payload = vec![0xABu8; 512 * 1024];
        let eid = "sf-entry-1".to_string();
        let rel = format!("blobs/{eid}.bin");
        std::fs::write(dir_a.join(&rel), &payload).unwrap();
        let cid = db_a.next_cache_id().unwrap();
        db_a.put_cache_entry(&CacheEntryRecord {
            entry_id: eid,
            cache_id: cid,
            key: "sf-key".into(),
            version: "v1".into(),
            size_bytes: payload.len() as u64,
            created_at_ms: now_ms(),
            last_access_ms: now_ms(),
            rel_path: rel,
        })
        .unwrap();

        let lookups = Arc::new(AtomicU64::new(0));
        let downloads = Arc::new(AtomicU64::new(0));
        let l_c = lookups.clone();
        let d_c = downloads.clone();
        let st_a_l = state_a.clone();
        let st_a_b = state_a.clone();
        let app_a = Router::new()
            .route(
                "/api/v1/cache/peer/lookup",
                get(move |Query(q): Query<HashMap<String, String>>| {
                    let l_c = l_c.clone();
                    let st = st_a_l.clone();
                    async move {
                        l_c.fetch_add(1, Ordering::Relaxed);
                        tokio::time::sleep(Duration::from_millis(30)).await;
                        let key = q.get("key").cloned().unwrap_or_default();
                        let version = q.get("version").cloned().unwrap_or_default();
                        match st.lookup_local_for_peer(&[key], &version) {
                            Ok(Some(hit)) => Json(PeerLookupResponse {
                                id: hit.entry_id,
                                cache_id: hit.cache_id,
                                key: hit.key,
                                version: hit.version,
                                size_bytes: hit.size_bytes,
                            })
                            .into_response(),
                            _ => StatusCode::NOT_FOUND.into_response(),
                        }
                    }
                }),
            )
            .route(
                "/api/v1/cache/peer/blob/{id}",
                get(move |Path(id): Path<String>| {
                    let d_c = d_c.clone();
                    let st = st_a_b.clone();
                    async move {
                        d_c.fetch_add(1, Ordering::Relaxed);
                        tokio::time::sleep(Duration::from_millis(30)).await;
                        st.serve_peer_blob(&id).await
                    }
                }),
            );
        tokio::spawn(async move {
            let _ = axum::serve(listener_a, app_a).await;
        });

        let db_b = StateDb::open(&tmp.join("b.db")).unwrap();
        let listener_b = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr_b = listener_b.local_addr().unwrap();
        let base_b = format!("http://{addr_b}");
        let state_b = CacheServerState::new_without_auth(db_b, dir_b, 1, base_b.clone())
            .unwrap()
            .with_pull_through(true, Some(base_a), None);
        tokio::spawn(async move {
            let _ = axum::serve(listener_b, cache_router(state_b)).await;
        });

        let client = reqwest::Client::new();
        let barrier = Arc::new(tokio::sync::Barrier::new(8));
        let mut handles = Vec::with_capacity(8);
        for _ in 0..8 {
            let c = client.clone();
            let u = format!(
                "{base_b}/twirp/github.actions.results.api.v1.CacheService/GetCacheEntryDownloadURL"
            );
            let b = barrier.clone();
            handles.push(tokio::spawn(async move {
                b.wait().await;
                let resp: serde_json::Value = c
                    .post(&u)
                    .json(&serde_json::json!({ "key": "sf-key", "version": "v1" }))
                    .send()
                    .await
                    .unwrap()
                    .json()
                    .await
                    .unwrap();
                assert_eq!(resp["ok"], true);
                let dl_url = resp["signed_download_url"].as_str().unwrap();
                let bytes = c.get(dl_url).send().await.unwrap().bytes().await.unwrap();
                assert_eq!(bytes.len(), 512 * 1024);
            }));
        }
        for h in handles {
            h.await.unwrap();
        }
        assert_eq!(lookups.load(Ordering::Relaxed), 1);
        assert_eq!(downloads.load(Ordering::Relaxed), 1);
        let _ = std::fs::remove_dir_all(&tmp);
    }
}
