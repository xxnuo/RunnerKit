use crate::statedb::{now_ms, CacheEntryRecord, StateDb};
use anyhow::Result;
use axum::body::{Body, Bytes};
use axum::extract::{DefaultBodyLimit, Path, Query, State};
use axum::http::{header, HeaderMap, HeaderValue, Method, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, patch, post, put};
use axum::{Json, Router};
use futures_util::stream;
use serde::{Deserialize, Deserializer, Serialize};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::io::SeekFrom;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};

const GIB: u64 = 1024 * 1024 * 1024;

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
}

struct PendingV2 {
    upload_id: String,
    cache_id: u64,
    key: String,
    version: String,
    blocks_dir: PathBuf,
    assembled_path: PathBuf,
}

#[derive(Clone)]
pub struct CacheServerState {
    db: StateDb,
    root_dir: PathBuf,
    staging_dir: PathBuf,
    max_bytes: u64,
    fallback_base_url: String,
    pending_v1: Arc<Mutex<HashMap<u64, PendingV1>>>,
    pending_v2: Arc<Mutex<HashMap<String, PendingV2>>>,
}

impl CacheServerState {
    pub fn new(
        db: StateDb,
        root_dir: PathBuf,
        max_gb: u64,
        fallback_base_url: String,
    ) -> Result<Self> {
        let blobs_dir = root_dir.join("blobs");
        let staging_dir = root_dir.join("staging");
        std::fs::create_dir_all(&blobs_dir)?;
        std::fs::create_dir_all(&staging_dir)?;
        Ok(Self {
            db,
            root_dir,
            staging_dir,
            max_bytes: max_gb.saturating_mul(GIB),
            fallback_base_url: fallback_base_url.trim_end_matches('/').to_string(),
            pending_v1: Arc::new(Mutex::new(HashMap::new())),
            pending_v2: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    pub fn with_max_bytes(mut self, max_bytes: u64) -> Self {
        self.max_bytes = max_bytes;
        self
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
        })
    }

    /// Evicts least-recently-used cache entries until total size fits within `target_bytes`.
    pub async fn prune_to_bytes(&self, target_bytes: u64) -> Result<CachePruneResult> {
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
        let mut evicted_entries = 0usize;
        let mut freed_bytes = 0u64;
        let mut remaining_entries = entries.len();

        for entry in entries {
            if total_bytes <= target_bytes {
                break;
            }
            let full_path = self.root_dir.join(&entry.rel_path);
            let _ = tokio::fs::remove_file(&full_path).await;
            let _ = self.db.remove_cache_entry(&entry.entry_id)?;
            total_bytes = total_bytes.saturating_sub(entry.size_bytes);
            freed_bytes = freed_bytes.saturating_add(entry.size_bytes);
            evicted_entries += 1;
            remaining_entries = remaining_entries.saturating_sub(1);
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
            if !trimmed.is_empty() {
                return format!("http://{trimmed}");
            }
        }
        self.fallback_base_url.clone()
    }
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
        .route(
            "/_blobs/{id}",
            put(blob_put).get(blob_get).head(blob_head),
        )
        // Fallback normalizes duplicate slashes (`//twirp/...`, `//_apis/...`) and optional URL path prefixes.
        .fallback(fallback_normalized_dispatch)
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
    body: Bytes,
) -> Response {
    let norm = normalize_request_path(uri.path());

    // Twirp v2 endpoints under any prefix (e.g. `//twirp/...`, `/prefix/twirp/...`, `/prefix/_apis/twirp/...`)
    const TWIRP_SVC: &str = "/twirp/github.actions.results.api.v1.CacheService/";
    if method == Method::POST {
        if let Some(pos) = norm.rfind(TWIRP_SVC) {
            let rpc = &norm[pos + TWIRP_SVC.len()..];
            return match rpc {
                "GetCacheEntryDownloadURL" => v2_get_download_url(State(state), headers, body).await,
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
            return match serde_json::from_slice::<V1ReserveReq>(&body) {
                Ok(req) => v1_reserve_cache(State(state), Json(req)).await,
                Err(err) => (StatusCode::BAD_REQUEST, err.to_string()).into_response(),
            };
        }
        if let Some(id_str) = sub.strip_prefix("caches/") {
            if let Ok(id) = id_str.parse::<u64>() {
                if method == Method::PATCH {
                    return v1_upload_chunk(State(state), Path(id), headers, body).await;
                }
                if method == Method::POST {
                    return match serde_json::from_slice::<V1CommitReq>(&body) {
                        Ok(req) => v1_commit_cache(State(state), Path(id), Json(req)).await,
                        Err(err) => (StatusCode::BAD_REQUEST, err.to_string()).into_response(),
                    };
                }
            }
        }
        if let Some(id_str) = sub.strip_prefix("artifacts/") {
            if !id_str.is_empty() && !id_str.contains('/') {
                if method == Method::HEAD {
                    return serve_blob(&state, id_str, true, &headers).await;
                }
                if method == Method::GET {
                    return serve_blob(&state, id_str, false, &headers).await;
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
                let q = parse_blob_put_query_str(uri.query().unwrap_or(""));
                return blob_put(State(state), Path(id_str.to_string()), Query(q), body).await;
            }
            if method == Method::HEAD {
                return serve_blob(&state, id_str, true, &headers).await;
            }
            if method == Method::GET {
                return serve_blob(&state, id_str, false, &headers).await;
            }
        }
    }

    StatusCode::NOT_FOUND.into_response()
}

// ---------------------------------------------------------------------------
// v1 REST handlers
// ---------------------------------------------------------------------------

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
    for pair in raw.split('&').filter(|s| !s.is_empty()) {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        let decoded = percent_decode(v);
        match k {
            "keys" => out.keys = Some(decoded),
            "key" => out.key = Some(decoded),
            "version" => out.version = decoded,
            _ => {}
        }
    }
    out
}

fn parse_blob_put_query_str(raw: &str) -> BlobPutQuery {
    let mut comp = None;
    let mut blockid = None;
    for pair in raw.split('&').filter(|s| !s.is_empty()) {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        let decoded = percent_decode(v);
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

async fn v1_find_cache(
    State(state): State<CacheServerState>,
    headers: HeaderMap,
    Query(q): Query<V1FindQuery>,
) -> Response {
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
    let hit = match state.db.lookup_cache_entry(&keys, &q.version, now_ms()) {
        Ok(Some(e)) => e,
        Ok(None) => return StatusCode::NO_CONTENT.into_response(),
        Err(err) => {
            return (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response();
        }
    };
    let base = state.base_url(&headers);
    let archive_location = format!("{base}/_apis/artifactcache/artifacts/{}", hit.cache_id);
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
    Json(req): Json<V1ReserveReq>,
) -> Response {
    let cache_id = match state.db.next_cache_id() {
        Ok(id) => id,
        Err(err) => return (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response(),
    };
    let staging_path = state.staging_dir.join(format!("v1-{cache_id}.bin"));
    if let Err(err) = tokio::fs::File::create(&staging_path).await {
        return (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response();
    }
    state.pending_v1.lock().unwrap().insert(
        cache_id,
        PendingV1 {
            key: req.key,
            version: req.version,
            staging_path,
            write_lock: Arc::new(tokio::sync::Mutex::new(())),
        },
    );
    (StatusCode::OK, Json(serde_json::json!({ "cacheId": cache_id }))).into_response()
}

async fn v1_upload_chunk(
    State(state): State<CacheServerState>,
    Path(id): Path<u64>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let (staging_path, write_lock) = {
        let guard = state.pending_v1.lock().unwrap();
        let Some(p) = guard.get(&id) else {
            return StatusCode::NOT_FOUND.into_response();
        };
        (p.staging_path.clone(), p.write_lock.clone())
    };

    let start = match parse_content_range_start(&headers) {
        Some(s) => s,
        None => {
            return (
                StatusCode::BAD_REQUEST,
                "invalid or missing Content-Range header",
            )
                .into_response();
        }
    };

    let _g = write_lock.lock().await;
    let res: Result<()> = async {
        let mut file = tokio::fs::OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .open(&staging_path)
            .await?;
        file.seek(SeekFrom::Start(start)).await?;
        file.write_all(&body).await?;
        file.flush().await?;
        Ok(())
    }
    .await;

    match res {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(err) => (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response(),
    }
}

#[derive(Deserialize)]
struct V1CommitReq {
    #[serde(default)]
    size: u64,
}

async fn v1_commit_cache(
    State(state): State<CacheServerState>,
    Path(id): Path<u64>,
    Json(req): Json<V1CommitReq>,
) -> Response {
    let pending = { state.pending_v1.lock().unwrap().remove(&id) };
    let Some(pending) = pending else {
        return StatusCode::NOT_FOUND.into_response();
    };

    let meta = match tokio::fs::metadata(&pending.staging_path).await {
        Ok(m) => m,
        Err(err) => return (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response(),
    };
    let actual_size = meta.len();
    if req.size > 0 && actual_size != req.size {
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
    if let Err(err) = state.db.put_cache_entry(&entry) {
        return (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response();
    }
    if let Err(err) = state.prune_to_bytes(state.max_bytes).await {
        tracing::warn!("cache LRU prune error: {err}");
    }
    StatusCode::NO_CONTENT.into_response()
}

async fn v1_get_artifact(
    State(state): State<CacheServerState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    serve_blob(&state, &id, false, &headers).await
}

async fn v1_head_artifact(
    State(state): State<CacheServerState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    serve_blob(&state, &id, true, &headers).await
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
    } else if lower.contains("application/proto") || lower.contains("application/vnd.google.protobuf")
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
                trimmed
                    .parse::<i64>()
                    .map_err(|e| serde::de::Error::custom(format!("invalid size_bytes string: {e}")))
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
    body: Bytes,
) -> Response {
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

    let resp = match state.db.lookup_cache_entry(&keys, &req.version, now_ms()) {
        Ok(Some(hit)) => {
            let base = state.base_url(&headers);
            let url = format!("{base}/_blobs/{}", hit.entry_id);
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
    body: Bytes,
) -> Response {
    let proto_ct = protobuf_response_content_type(&headers);
    let req = if proto_ct.is_some() {
        decode_v2_create_proto(&body)
    } else {
        match serde_json::from_slice::<V2CreateReq>(&body) {
            Ok(r) => r,
            Err(err) => return (StatusCode::BAD_REQUEST, err.to_string()).into_response(),
        }
    };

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

    state.pending_v2.lock().unwrap().insert(
        upload_id.clone(),
        PendingV2 {
            upload_id: upload_id.clone(),
            cache_id,
            key: req.key,
            version: req.version,
            blocks_dir,
            assembled_path,
        },
    );

    let base = state.base_url(&headers);
    let upload_url = format!("{base}/_blobs/{upload_id}");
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
    body: Bytes,
) -> Response {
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
        let mut guard = state.pending_v2.lock().unwrap();
        let found_key = guard
            .values()
            .filter(|p| p.key == req.key && (req.version.is_empty() || p.version == req.version))
            .max_by_key(|p| p.cache_id)
            .map(|p| p.upload_id.clone());
        found_key.and_then(|k| guard.remove(&k))
    };
    let Some(pending) = pending else {
        return (
            StatusCode::NOT_FOUND,
            "no pending upload matching key and version",
        )
            .into_response();
    };

    let meta = match tokio::fs::metadata(&pending.assembled_path).await {
        Ok(m) => m,
        Err(err) => return (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response(),
    };
    let actual_size = meta.len();
    if req.size_bytes > 0 && actual_size != req.size_bytes as u64 {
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
    if let Err(err) = state.db.put_cache_entry(&entry) {
        return (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response();
    }
    if let Err(err) = state.prune_to_bytes(state.max_bytes).await {
        tracing::warn!("cache LRU prune error: {err}");
    }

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

#[derive(Deserialize)]
struct BlobPutQuery {
    comp: Option<String>,
    blockid: Option<String>,
}

async fn blob_put(
    State(state): State<CacheServerState>,
    Path(upload_id): Path<String>,
    Query(q): Query<BlobPutQuery>,
    body: Bytes,
) -> Response {
    let (blocks_dir, assembled_path) = {
        let guard = state.pending_v2.lock().unwrap();
        let Some(p) = guard.get(&upload_id) else {
            return StatusCode::NOT_FOUND.into_response();
        };
        (p.blocks_dir.clone(), p.assembled_path.clone())
    };

    match q.comp.as_deref() {
        Some("block") => {
            let Some(block_id) = q.blockid.as_deref().filter(|s| !s.is_empty()) else {
                return (StatusCode::BAD_REQUEST, "missing blockid").into_response();
            };
            let part_path = blocks_dir.join(block_part_name(block_id));
            if let Err(err) = tokio::fs::write(&part_path, &body).await {
                return (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response();
            }
            azure_created_response()
        }
        Some("blocklist") => {
            let xml = String::from_utf8_lossy(&body);
            let block_ids = parse_block_list_xml(&xml);
            if block_ids.is_empty() {
                return (StatusCode::BAD_REQUEST, "empty or invalid BlockList XML").into_response();
            }
            let res: Result<()> = async {
                let mut out = tokio::fs::File::create(&assembled_path).await?;
                for bid in block_ids {
                    let part_path = blocks_dir.join(block_part_name(&bid));
                    let data = tokio::fs::read(&part_path).await?;
                    out.write_all(&data).await?;
                }
                out.flush().await?;
                Ok(())
            }
            .await;
            match res {
                Ok(()) => azure_created_response(),
                Err(err) => (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response(),
            }
        }
        _ => match tokio::fs::write(&assembled_path, &body).await {
            Ok(()) => azure_created_response(),
            Err(err) => (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response(),
        },
    }
}

fn azure_created_response() -> Response {
    let mut resp = Response::new(Body::empty());
    *resp.status_mut() = StatusCode::CREATED;
    insert_azure_common_headers(resp.headers_mut());
    resp.headers_mut()
        .insert(header::CONTENT_LENGTH, HeaderValue::from_static("0"));
    resp
}

fn insert_azure_common_headers(headers: &mut HeaderMap) {
    headers.insert(
        header::ETAG,
        HeaderValue::from_static("\"0x8DC000000000001\""),
    );
    headers.insert(
        header::LAST_MODIFIED,
        HeaderValue::from_static("Wed, 01 Jan 2026 00:00:00 GMT"),
    );
    headers.insert(
        "x-ms-blob-type",
        HeaderValue::from_static("BlockBlob"),
    );
    headers.insert(
        "x-ms-version",
        HeaderValue::from_static("2021-12-02"),
    );
    if let Ok(req_id) = HeaderValue::from_str(&uuid::Uuid::new_v4().to_string()) {
        headers.insert("x-ms-request-id", req_id);
    }
}

async fn blob_get(
    State(state): State<CacheServerState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    serve_blob(&state, &id, false, &headers).await
}

async fn blob_head(
    State(state): State<CacheServerState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    serve_blob(&state, &id, true, &headers).await
}

fn parse_http_byte_range(headers: &HeaderMap, total_size: u64) -> Option<std::result::Result<(u64, u64), ()>> {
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

async fn serve_blob(
    state: &CacheServerState,
    id: &str,
    head_only: bool,
    req_headers: &HeaderMap,
) -> Response {
    let entry = match state.db.get_cache_entry_by_id_or_cache_id(id) {
        Ok(Some(e)) => e,
        Ok(None) => return StatusCode::NOT_FOUND.into_response(),
        Err(err) => return (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response(),
    };
    let path = state.root_dir.join(&entry.rel_path);
    let total_size = entry.size_bytes;

    if head_only {
        if tokio::fs::metadata(&path).await.is_err() {
            return StatusCode::NOT_FOUND.into_response();
        }
        let mut resp = Response::new(Body::empty());
        *resp.status_mut() = StatusCode::OK;
        insert_azure_common_headers(resp.headers_mut());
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

    let mut file = match tokio::fs::File::open(&path).await {
        Ok(f) => f,
        Err(_) => return StatusCode::NOT_FOUND.into_response(),
    };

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
        if file.seek(SeekFrom::Start(start)).await.is_err() {
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        }
        let chunk_len = end - start + 1;
        let _ = state
            .db
            .record_cache_download(&entry.entry_id, chunk_len, now_ms());

        let s = stream::unfold((file, chunk_len), |(mut f, remaining)| async move {
            if remaining == 0 {
                return None;
            }
            let to_read = (remaining as usize).min(64 * 1024);
            let mut buf = vec![0u8; to_read];
            match f.read(&mut buf).await {
                Ok(0) | Err(_) => None,
                Ok(n) => {
                    buf.truncate(n);
                    Some((
                        Ok::<Bytes, std::io::Error>(Bytes::from(buf)),
                        (f, remaining.saturating_sub(n as u64)),
                    ))
                }
            }
        });

        let mut resp = Response::new(Body::from_stream(s));
        *resp.status_mut() = StatusCode::PARTIAL_CONTENT;
        insert_azure_common_headers(resp.headers_mut());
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

    let _ = state
        .db
        .record_cache_download(&entry.entry_id, total_size, now_ms());

    let s = stream::unfold(file, |mut f| async move {
        let mut buf = vec![0u8; 64 * 1024];
        match f.read(&mut buf).await {
            Ok(0) | Err(_) => None,
            Ok(n) => {
                buf.truncate(n);
                Some((Ok::<Bytes, std::io::Error>(Bytes::from(buf)), f))
            }
        }
    });

    let mut resp = Response::new(Body::from_stream(s));
    *resp.status_mut() = StatusCode::OK;
    insert_azure_common_headers(resp.headers_mut());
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

fn parse_content_range_start(headers: &HeaderMap) -> Option<u64> {
    let raw = headers.get(header::CONTENT_RANGE)?.to_str().ok()?;
    let rest = raw.trim().strip_prefix("bytes ")?;
    let range_part = rest.split('/').next()?;
    let start_str = range_part.split('-').next()?.trim();
    start_str.parse::<u64>().ok()
}

fn block_part_name(block_id: &str) -> String {
    let digest = Sha256::digest(block_id.as_bytes());
    format!("blk-{}.part", hex::encode(digest))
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
                let val = inner[..close_idx].trim();
                if !val.is_empty() {
                    ids.push(val.to_string());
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
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static(content_type),
    );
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
        let tmp = std::env::temp_dir().join(format!("rk-cache-large-{}", uuid::Uuid::new_v4()));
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
}
