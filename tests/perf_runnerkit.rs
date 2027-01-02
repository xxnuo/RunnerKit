use axum::body::Body;
use axum::extract::{Path, Query, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use base64::Engine as _;
use bytes::Bytes;
use futures_util::{stream, StreamExt};
use oskit_client::{encode_mux_frame, StreamType};
use reqwest::Client;
use runnerkit::budget::{BudgetSnapshot, HostResources, ResourceBudget};
use runnerkit::cache_server::{cache_router, CacheServerState, CacheStatus, PeerLookupResponse};
use runnerkit::config::{
    FleetRole, GitHubConfig, NodeConfig, PoolConfig, PoolPlatform, RunnerKitConfig, RuntimePaths,
    ScopeMode,
};
use runnerkit::dashboard::{dashboard_router, DashboardState, LocalNodeSource, LocalSource};
use runnerkit::fleet::{FleetPoolSnapshot, FleetRegistry, NodeHeartbeatPayload};
use runnerkit::github::{GitHubClient, QueuedJob};
use runnerkit::oskit_runner::LogHub;
use runnerkit::scheduler::{run_daemon_with_hooks, BoundAddrs, RunOptions};
use runnerkit::statedb::{now_ms, CacheEntryRecord, JobCounts, JobRecord, JobState, StateDb};
use runnerkit::webhook::sign_github_payload;
use serde_json::{json, Map, Value};
use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot, watch, Barrier, Notify, Semaphore};

static JSON_OUT_LOCK: Mutex<()> = Mutex::new(());

// ---------------------------------------------------------------------------
// Shared temp directory & JSON/percentile helpers
// ---------------------------------------------------------------------------

struct PerfTempDir(PathBuf);

impl PerfTempDir {
    fn new(prefix: &str) -> Self {
        let base = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .expect("RunnerKit parent dir")
            .join("OSKit")
            .join(".tmp")
            .join("scratch")
            .join("perf-runnerkit");
        let short_id = &uuid::Uuid::new_v4().simple().to_string()[..8];
        let dir = base.join(format!("{prefix}-{short_id}"));
        std::fs::create_dir_all(&dir).expect("create perf temp dir");
        Self(dir)
    }
}

impl Drop for PerfTempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[derive(Debug, Clone, Copy)]
struct LatencyStats {
    avg: f64,
    p50: f64,
    p99: f64,
    max: f64,
}

fn compute_stats(samples: &mut [f64]) -> LatencyStats {
    if samples.is_empty() {
        return LatencyStats {
            avg: 0.0,
            p50: 0.0,
            p99: 0.0,
            max: 0.0,
        };
    }
    samples.sort_by(|a, b| a.total_cmp(b));
    let sum: f64 = samples.iter().sum();
    let avg = sum / (samples.len() as f64);
    let pct = |p: f64| -> f64 {
        let idx = (((samples.len() - 1) as f64) * p).round() as usize;
        samples[idx.min(samples.len() - 1)]
    };
    LatencyStats {
        avg,
        p50: pct(0.50),
        p99: pct(0.99),
        max: samples[samples.len() - 1],
    }
}

fn round3(v: f64) -> f64 {
    (v * 1000.0).round() / 1000.0
}

fn record_perf_json(section: &str, payload: Value) {
    let Ok(out_path) = std::env::var("RUNNERKIT_PERF_OUT_JSON") else {
        return;
    };
    let trimmed = out_path.trim();
    if trimmed.is_empty() {
        return;
    }
    let path = PathBuf::from(trimmed);
    let _guard = JSON_OUT_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    let mut root: Map<String, Value> = std::fs::read_to_string(&path)
        .ok()
        .and_then(|s| serde_json::from_str::<Value>(&s).ok())
        .and_then(|v| v.as_object().cloned())
        .unwrap_or_default();

    root.insert(
        "meta".to_string(),
        json!({
            "runnerkit_version": env!("CARGO_PKG_VERSION"),
            "timestamp_ms": now_ms(),
            "release_build": !cfg!(debug_assertions),
        }),
    );
    root.insert(section.to_string(), payload);

    let tmp_path = path.with_extension(format!("json.tmp.{}", std::process::id()));
    let serialized = serde_json::to_string_pretty(&Value::Object(root)).expect("serialize json");
    std::fs::write(&tmp_path, serialized).expect("write perf json tmp");
    std::fs::rename(&tmp_path, &path).expect("rename perf json");
}

fn seed_statedb(db: &StateDb, job_count: usize, cache_count: usize) -> Vec<CacheEntryRecord> {
    let base_ts = now_ms() - 3_600_000;
    for i in 0..job_count {
        let jid = 100_000 + i as u64;
        let ts = base_ts + (i as i64) * 1000;
        let job = QueuedJob {
            id: jid,
            run_id: 50_000 + (i as u64 / 4),
            repo: format!("org/repo-{}", (i % 4) + 1),
            name: format!("ci-job-{i:04}"),
            labels: vec!["self-hosted".into(), "linux".into(), "x64".into()],
            html_url: format!("https://github.com/org/repo-{}/runs/{jid}", (i % 4) + 1),
        };
        let _ = db.try_claim_job(&job, "linux-fast", ts).unwrap();
        match i % 20 {
            0 => {
                db.mark_vm_started(jid, &format!("vm-{jid}"), 120, "", ts + 150)
                    .unwrap();
            }
            1 => {
                db.release_slot_full(jid).unwrap();
            }
            2 => {
                let _ = db
                    .record_transient_error(jid, "transient network error".into(), ts + 50)
                    .unwrap();
            }
            3 => {
                db.mark_finished(jid, Some(1), 5000, Some("test failed".into()), ts + 5000)
                    .unwrap();
            }
            _ => {
                db.mark_finished(jid, Some(0), 12_000, None, ts + 12_000)
                    .unwrap();
            }
        }
    }

    let mut entries = Vec::with_capacity(cache_count);
    for i in 0..cache_count {
        let cid = db.next_cache_id().unwrap();
        let entry_id = format!("entry-{i:04}-{}", uuid::Uuid::new_v4());
        let ts = base_ts + (i as i64) * 500;
        let rec = CacheEntryRecord {
            entry_id: entry_id.clone(),
            cache_id: cid,
            key: format!("cargo-linux-x64-proj{:02}-{:04}", i % 20, i),
            version: "v1-main".to_string(),
            size_bytes: 4096 + (i as u64) * 1024,
            created_at_ms: ts,
            last_access_ms: ts,
            rel_path: format!("blobs/{entry_id}.bin"),
        };
        db.put_cache_entry(&rec).unwrap();
        entries.push(rec);
    }
    entries
}

fn deterministic_payload(size: usize) -> Bytes {
    let mut buf = vec![0u8; size];
    for (idx, chunk) in buf.chunks_mut(8).enumerate() {
        let val = (idx as u64)
            .wrapping_mul(0x9E37_79B9_7F4A_7C15)
            .wrapping_add(0x517C_C1B7_2722_0A95)
            .to_le_bytes();
        let n = chunk.len();
        chunk.copy_from_slice(&val[..n]);
    }
    Bytes::from(buf)
}

fn url_encode_b64(s: &str) -> String {
    s.replace('+', "%2B")
        .replace('/', "%2F")
        .replace('=', "%3D")
}

// ---------------------------------------------------------------------------
// Benchmark 1: StateDb hotpaths + Tokio worker blocking jitter
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn perf_statedb_hotpaths_and_tokio_jitter() {
    let dir = PerfTempDir::new("statedb");
    let db = StateDb::open(&dir.0.join("state.db"))
        .unwrap()
        .with_job_retention(2500, None);

    let t_seed = Instant::now();
    let entries = seed_statedb(&db, 2000, 500);
    let seed_ms = t_seed.elapsed().as_secs_f64() * 1000.0;

    let counts_check = db.job_counts().unwrap();
    assert_eq!(counts_check.total, 2000);
    assert_eq!(db.cache_metrics().unwrap().entry_count, 500);

    // 1. 500 exact hits
    let mut exact_us = Vec::with_capacity(500);
    for i in 0..500usize {
        let key = entries[i % entries.len()].key.clone();
        let t0 = Instant::now();
        let hit = db
            .lookup_cache_entry_with_metrics(&[key], "v1-main", now_ms(), true, true)
            .unwrap();
        exact_us.push(t0.elapsed().as_secs_f64() * 1_000_000.0);
        assert!(hit.is_some());
    }
    let exact_stats = compute_stats(&mut exact_us);

    // 2. 200 prefix hits
    let mut prefix_us = Vec::with_capacity(200);
    for i in 0..200usize {
        let proj = i % 20;
        let keys = vec![
            format!("cargo-linux-x64-proj{proj:02}-miss-{i}"),
            format!("cargo-linux-x64-proj{proj:02}-"),
        ];
        let t0 = Instant::now();
        let hit = db
            .lookup_cache_entry_with_metrics(&keys, "v1-main", now_ms(), true, true)
            .unwrap();
        prefix_us.push(t0.elapsed().as_secs_f64() * 1_000_000.0);
        assert!(hit.is_some());
    }
    let prefix_stats = compute_stats(&mut prefix_us);

    // 3. 200 misses
    let mut miss_us = Vec::with_capacity(200);
    for i in 0..200usize {
        let keys = vec![format!("nonexistent-cache-key-{i}")];
        let t0 = Instant::now();
        let hit = db
            .lookup_cache_entry_with_metrics(&keys, "v1-main", now_ms(), true, true)
            .unwrap();
        miss_us.push(t0.elapsed().as_secs_f64() * 1_000_000.0);
        assert!(hit.is_none());
    }
    let miss_stats = compute_stats(&mut miss_us);

    // 4. 500 get_cache_entry_by_id_or_cache_id (numeric cache_id string)
    let mut cid_us = Vec::with_capacity(500);
    for entry in &entries {
        let cid_str = entry.cache_id.to_string();
        let t0 = Instant::now();
        let found = db.get_cache_entry_by_id_or_cache_id(&cid_str).unwrap();
        cid_us.push(t0.elapsed().as_secs_f64() * 1_000_000.0);
        assert!(found.is_some());
    }
    let cid_stats = compute_stats(&mut cid_us);

    // 5. 50 job_counts(), 50 list_jobs(50), 50 cache_metrics()
    let mut job_counts_ms = Vec::with_capacity(50);
    for _ in 0..50 {
        let t0 = Instant::now();
        let c = db.job_counts().unwrap();
        job_counts_ms.push(t0.elapsed().as_secs_f64() * 1000.0);
        assert_eq!(c.total, 2000);
    }
    let job_counts_stats = compute_stats(&mut job_counts_ms);

    let mut list_jobs_ms = Vec::with_capacity(50);
    for _ in 0..50 {
        let t0 = Instant::now();
        let jobs = db.list_jobs(50).unwrap();
        list_jobs_ms.push(t0.elapsed().as_secs_f64() * 1000.0);
        assert_eq!(jobs.len(), 50);
    }
    let list_jobs_stats = compute_stats(&mut list_jobs_ms);

    let mut cache_metrics_ms = Vec::with_capacity(50);
    for _ in 0..50 {
        let t0 = Instant::now();
        let m = db.cache_metrics().unwrap();
        cache_metrics_ms.push(t0.elapsed().as_secs_f64() * 1000.0);
        assert_eq!(m.entry_count, 500);
    }
    let cache_metrics_stats = compute_stats(&mut cache_metrics_ms);

    // 6. Tokio worker jitter: 5ms timer monitor during 16 concurrent tasks x 20 record_cache_download
    let stop_monitor = Arc::new(AtomicBool::new(false));
    let stop_flag = stop_monitor.clone();
    let monitor_handle = tokio::spawn(async move {
        let mut jitters_ms = Vec::new();
        let target = Duration::from_millis(5);
        while !stop_flag.load(Ordering::Acquire) {
            let t0 = Instant::now();
            tokio::time::sleep(target).await;
            let elapsed = t0.elapsed();
            let jitter_ms = elapsed.saturating_sub(target).as_secs_f64() * 1000.0;
            jitters_ms.push(jitter_ms);
        }
        jitters_ms
    });

    // Ensure monitor loop starts running
    tokio::time::sleep(Duration::from_millis(15)).await;

    let barrier = Arc::new(Barrier::new(16));
    let t_dl_start = Instant::now();
    let mut workers = Vec::with_capacity(16);
    for worker_idx in 0..16usize {
        let db_c = db.clone();
        let entry_ids: Vec<String> = (0..20)
            .map(|j| {
                entries[(worker_idx * 20 + j) % entries.len()]
                    .entry_id
                    .clone()
            })
            .collect();
        let b = barrier.clone();
        workers.push(tokio::spawn(async move {
            b.wait().await;
            for eid in &entry_ids {
                db_c.record_cache_download(eid, 65536, now_ms()).unwrap();
            }
        }));
    }
    for h in workers {
        h.await.unwrap();
    }
    let dl_wall_ms = t_dl_start.elapsed().as_secs_f64() * 1000.0;

    stop_monitor.store(true, Ordering::Release);
    let mut jitters_ms = monitor_handle.await.unwrap();
    let jitter_stats = compute_stats(&mut jitters_ms);

    let report = json!({
        "seed_jobs": 2000,
        "seed_cache_entries": 500,
        "seed_ms": round3(seed_ms),
        "lookup_exact_500": {
            "p50_us": round3(exact_stats.p50),
            "p99_us": round3(exact_stats.p99),
            "avg_us": round3(exact_stats.avg),
        },
        "lookup_prefix_200": {
            "p50_us": round3(prefix_stats.p50),
            "p99_us": round3(prefix_stats.p99),
            "avg_us": round3(prefix_stats.avg),
        },
        "lookup_miss_200": {
            "p50_us": round3(miss_stats.p50),
            "p99_us": round3(miss_stats.p99),
            "avg_us": round3(miss_stats.avg),
        },
        "get_by_numeric_cache_id_500": {
            "p50_us": round3(cid_stats.p50),
            "p99_us": round3(cid_stats.p99),
            "avg_us": round3(cid_stats.avg),
        },
        "job_counts_50": {
            "avg_ms": round3(job_counts_stats.avg),
            "p50_ms": round3(job_counts_stats.p50),
            "p99_ms": round3(job_counts_stats.p99),
        },
        "list_jobs_50": {
            "avg_ms": round3(list_jobs_stats.avg),
            "p50_ms": round3(list_jobs_stats.p50),
            "p99_ms": round3(list_jobs_stats.p99),
        },
        "cache_metrics_50": {
            "avg_ms": round3(cache_metrics_stats.avg),
            "p50_ms": round3(cache_metrics_stats.p50),
            "p99_ms": round3(cache_metrics_stats.p99),
        },
        "tokio_jitter_16x20_record_download": {
            "record_download_wall_ms": round3(dl_wall_ms),
            "monitor_samples": jitters_ms.len(),
            "p50_ms": round3(jitter_stats.p50),
            "p99_ms": round3(jitter_stats.p99),
            "max_ms": round3(jitter_stats.max),
            "avg_ms": round3(jitter_stats.avg),
        }
    });

    println!(
        "[perf_statedb_hotpaths_and_tokio_jitter]\n{}",
        serde_json::to_string_pretty(&report).unwrap()
    );
    record_perf_json("statedb_hotpaths_and_tokio_jitter", report);
}

// ---------------------------------------------------------------------------
// Benchmark 2: Cache Server throughput, v1 numeric lookup QPS & Pull-Through stampede
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct PeerNodeAState {
    cache: CacheServerState,
    fleet_token: String,
    upstream_lookups: Arc<AtomicU64>,
    upstream_downloads: Arc<AtomicU64>,
}

async fn peer_node_a_lookup(
    State(st): State<PeerNodeAState>,
    headers: HeaderMap,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let auth_ok = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "))
        .is_some_and(|tok| tok == st.fleet_token);
    if !auth_ok {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    st.upstream_lookups.fetch_add(1, Ordering::Relaxed);
    let key = q.get("key").cloned().unwrap_or_default();
    let version = q.get("version").cloned().unwrap_or_default();
    let mut keys = vec![key];
    if let Some(rk) = q.get("restore_keys") {
        for part in rk.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            keys.push(part.to_string());
        }
    }
    match st.cache.lookup_local_for_peer(&keys, &version) {
        Ok(Some(hit)) => Json(PeerLookupResponse {
            id: hit.entry_id,
            cache_id: hit.cache_id,
            key: hit.key,
            version: hit.version,
            size_bytes: hit.size_bytes,
        })
        .into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(err) => (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response(),
    }
}

async fn peer_node_a_blob(
    State(st): State<PeerNodeAState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    let auth_ok = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "))
        .is_some_and(|tok| tok == st.fleet_token);
    if !auth_ok {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    st.upstream_downloads.fetch_add(1, Ordering::Relaxed);
    st.cache.serve_peer_blob(&id).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn perf_cache_server_throughput_and_stampede() {
    let dir = PerfTempDir::new("cache");
    let http = Client::builder()
        .timeout(Duration::from_secs(120))
        .build()
        .unwrap();

    // --- Part A & B: 64 MiB v2 single PUT/download + 8x8 MiB chunked PUT/blocklist ---
    let db_main = StateDb::open(&dir.0.join("main-state.db")).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base = format!("http://{addr}");
    let state_main =
        CacheServerState::new_without_auth(db_main, dir.0.join("main-cache"), 2, base.clone())
            .unwrap();
    let server_main = tokio::spawn(async move {
        let _ = axum::serve(listener, cache_router(state_main)).await;
    });

    const SIZE_64M: usize = 64 * 1024 * 1024;
    const SIZE_8M: usize = 8 * 1024 * 1024;
    let payload_64m = deterministic_payload(SIZE_64M);

    // Part A1: 64 MiB v2 single PUT upload
    let create_single: Value = http
        .post(format!(
            "{base}/twirp/github.actions.results.api.v1.CacheService/CreateCacheEntry"
        ))
        .json(&json!({ "key": "perf-v2-single-64m", "version": "perf-v2" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(create_single["ok"], true);
    let single_upload_url = create_single["signed_upload_url"]
        .as_str()
        .unwrap()
        .to_string();

    let t_put = Instant::now();
    let put_resp = http
        .put(&single_upload_url)
        .body(payload_64m.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(put_resp.status(), 201);
    let single_put_ms = t_put.elapsed().as_secs_f64() * 1000.0;
    let single_put_mbps = 64.0 / (single_put_ms / 1000.0);

    let t_single_fin = Instant::now();
    let fin_single: Value = http
        .post(format!(
            "{base}/twirp/github.actions.results.api.v1.CacheService/FinalizeCacheEntryUpload"
        ))
        .json(&json!({
            "key": "perf-v2-single-64m",
            "version": "perf-v2",
            "size_bytes": SIZE_64M as u64,
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let single_fin_ms = t_single_fin.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(fin_single["ok"], true);

    // Part A2: 4 concurrent 64 MiB downloads
    let dl_lookup: Value = http
        .post(format!(
            "{base}/twirp/github.actions.results.api.v1.CacheService/GetCacheEntryDownloadURL"
        ))
        .json(&json!({ "key": "perf-v2-single-64m", "version": "perf-v2" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(dl_lookup["ok"], true);
    let dl_url = dl_lookup["signed_download_url"]
        .as_str()
        .unwrap()
        .to_string();

    let dl_barrier = Arc::new(Barrier::new(4));
    let t_dl4 = Instant::now();
    let mut dl_handles = Vec::with_capacity(4);
    for _ in 0..4 {
        let http_c = http.clone();
        let url_c = dl_url.clone();
        let b = dl_barrier.clone();
        dl_handles.push(tokio::spawn(async move {
            b.wait().await;
            let resp = http_c.get(&url_c).send().await.unwrap();
            assert_eq!(resp.status(), 200);
            let mut stream = resp.bytes_stream();
            let mut total = 0usize;
            while let Some(chunk) = stream.next().await {
                total += chunk.unwrap().len();
            }
            assert_eq!(total, SIZE_64M);
        }));
    }
    for h in dl_handles {
        h.await.unwrap();
    }
    let dl4_wall_ms = t_dl4.elapsed().as_secs_f64() * 1000.0;
    let dl4_agg_mbps = (4.0 * 64.0) / (dl4_wall_ms / 1000.0);

    // Part B: 64 MiB v2 chunked upload (8 x 8 MiB comp=block + comp=blocklist + Finalize)
    let create_chunked: Value = http
        .post(format!(
            "{base}/twirp/github.actions.results.api.v1.CacheService/CreateCacheEntry"
        ))
        .json(&json!({ "key": "perf-v2-chunked-64m", "version": "perf-v2" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(create_chunked["ok"], true);
    let chunked_upload_url = create_chunked["signed_upload_url"]
        .as_str()
        .unwrap()
        .to_string();

    let block_ids: Vec<String> = (0..8)
        .map(|i| base64::engine::general_purpose::STANDARD.encode(format!("blk-{i:04}")))
        .collect();

    let sem4 = Arc::new(Semaphore::new(4));
    let t_blocks = Instant::now();
    let mut blk_handles = Vec::with_capacity(8);
    for (i, bid) in block_ids.iter().enumerate() {
        let http_c = http.clone();
        let url_c = format!(
            "{chunked_upload_url}?comp=block&blockid={}",
            url_encode_b64(bid)
        );
        let slice = payload_64m.slice(i * SIZE_8M..(i + 1) * SIZE_8M);
        let sem = sem4.clone();
        blk_handles.push(tokio::spawn(async move {
            let _permit = sem.acquire_owned().await.unwrap();
            let resp = http_c.put(&url_c).body(slice).send().await.unwrap();
            assert_eq!(resp.status(), 201);
        }));
    }
    for h in blk_handles {
        h.await.unwrap();
    }
    let blocks_upload_ms = t_blocks.elapsed().as_secs_f64() * 1000.0;
    let blocks_upload_mbps = 64.0 / (blocks_upload_ms / 1000.0);

    let mut xml = String::from(r#"<?xml version="1.0" encoding="utf-8"?><BlockList>"#);
    for bid in &block_ids {
        xml.push_str("<Latest>");
        xml.push_str(bid);
        xml.push_str("</Latest>");
    }
    xml.push_str("</BlockList>");

    let t_blocklist = Instant::now();
    let bl_resp = http
        .put(format!("{chunked_upload_url}?comp=blocklist"))
        .body(xml)
        .send()
        .await
        .unwrap();
    assert_eq!(bl_resp.status(), 201);
    let blocklist_assemble_ms = t_blocklist.elapsed().as_secs_f64() * 1000.0;
    let blocklist_assemble_mbps = 64.0 / (blocklist_assemble_ms / 1000.0);

    let t_chunk_fin = Instant::now();
    let fin_chunked: Value = http
        .post(format!(
            "{base}/twirp/github.actions.results.api.v1.CacheService/FinalizeCacheEntryUpload"
        ))
        .json(&json!({
            "key": "perf-v2-chunked-64m",
            "version": "perf-v2",
            "size_bytes": SIZE_64M as u64,
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let chunk_fin_rpc_ms = t_chunk_fin.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(fin_chunked["ok"], true);
    let finalize_total_ms = blocklist_assemble_ms + chunk_fin_rpc_ms;
    let finalize_total_mbps = 64.0 / (finalize_total_ms / 1000.0);

    server_main.abort();

    // --- Part C: 500-entry pool + 200 concurrent v1 REST numeric cache_id HEAD/GET ---
    let v1_root = dir.0.join("v1-cache");
    let db_v1 = StateDb::open(&dir.0.join("v1-state.db")).unwrap();
    let v1_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let v1_addr = v1_listener.local_addr().unwrap();
    let v1_base = format!("http://{v1_addr}");
    let state_v1 =
        CacheServerState::new_without_auth(db_v1.clone(), v1_root.clone(), 2, v1_base.clone())
            .unwrap();

    let small_blob = deterministic_payload(4096);
    let mut cache_ids = Vec::with_capacity(500);
    let base_ts = now_ms() - 1_000_000;
    for i in 0..500usize {
        let cid = db_v1.next_cache_id().unwrap();
        let entry_id = format!("v1-entry-{i:04}-{}", uuid::Uuid::new_v4());
        let rel_path = format!("blobs/{entry_id}.bin");
        std::fs::write(v1_root.join(&rel_path), &small_blob).unwrap();
        let rec = CacheEntryRecord {
            entry_id,
            cache_id: cid,
            key: format!("v1-key-{i:04}"),
            version: "v1-pool".to_string(),
            size_bytes: 4096,
            created_at_ms: base_ts + (i as i64) * 100,
            last_access_ms: base_ts + (i as i64) * 100,
            rel_path,
        };
        db_v1.put_cache_entry(&rec).unwrap();
        cache_ids.push(cid);
    }

    let server_v1 = tokio::spawn(async move {
        let _ = axum::serve(v1_listener, cache_router(state_v1)).await;
    });

    let sem16 = Arc::new(Semaphore::new(16));
    let t_v1_start = Instant::now();
    let mut v1_handles = Vec::with_capacity(200);
    for i in 0..200usize {
        let http_c = http.clone();
        let cid = cache_ids[(i * 7 + 13) % cache_ids.len()];
        let url = format!("{v1_base}/_apis/artifactcache/artifacts/{cid}");
        let is_head = i % 2 == 0;
        let sem = sem16.clone();
        v1_handles.push(tokio::spawn(async move {
            let _permit = sem.acquire_owned().await.unwrap();
            let t0 = Instant::now();
            if is_head {
                let resp = http_c.head(&url).send().await.unwrap();
                assert_eq!(resp.status(), 200);
            } else {
                let resp = http_c.get(&url).send().await.unwrap();
                assert_eq!(resp.status(), 200);
                let body = resp.bytes().await.unwrap();
                assert_eq!(body.len(), 4096);
            }
            (is_head, t0.elapsed().as_secs_f64() * 1000.0)
        }));
    }

    let mut head_ms = Vec::with_capacity(100);
    let mut get_ms = Vec::with_capacity(100);
    let mut combined_ms = Vec::with_capacity(200);
    for h in v1_handles {
        let (is_head, ms) = h.await.unwrap();
        if is_head {
            head_ms.push(ms);
        } else {
            get_ms.push(ms);
        }
        combined_ms.push(ms);
    }
    let v1_wall_ms = t_v1_start.elapsed().as_secs_f64() * 1000.0;
    let v1_qps = 200.0 / (v1_wall_ms / 1000.0);
    let head_stats = compute_stats(&mut head_ms);
    let get_stats = compute_stats(&mut get_ms);
    let combined_stats = compute_stats(&mut combined_ms);

    server_v1.abort();

    // --- Part D: Dual-node Pull-Through stampede (16 MiB blob, 8 concurrent lookups) ---
    const SIZE_16M: usize = 16 * 1024 * 1024;
    let fleet_token = "perf-pull-through-secret".to_string();

    let node_a_root = dir.0.join("node-a-cache");
    let db_a = StateDb::open(&dir.0.join("node-a-state.db")).unwrap();
    let listener_a = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr_a = listener_a.local_addr().unwrap();
    let base_a = format!("http://{addr_a}");
    let state_a =
        CacheServerState::new_without_auth(db_a.clone(), node_a_root.clone(), 2, base_a.clone())
            .unwrap();

    let pt_entry_id = format!("pt-16m-{}", uuid::Uuid::new_v4());
    let pt_rel_path = format!("blobs/{pt_entry_id}.bin");
    std::fs::write(
        node_a_root.join(&pt_rel_path),
        deterministic_payload(SIZE_16M),
    )
    .unwrap();
    let pt_cid = db_a.next_cache_id().unwrap();
    let pt_ts = now_ms();
    db_a.put_cache_entry(&CacheEntryRecord {
        entry_id: pt_entry_id,
        cache_id: pt_cid,
        key: "perf-stampede-16m-key".to_string(),
        version: "pt-v1".to_string(),
        size_bytes: SIZE_16M as u64,
        created_at_ms: pt_ts,
        last_access_ms: pt_ts,
        rel_path: pt_rel_path,
    })
    .unwrap();

    let upstream_lookups = Arc::new(AtomicU64::new(0));
    let upstream_downloads = Arc::new(AtomicU64::new(0));
    let peer_a_state = PeerNodeAState {
        cache: state_a,
        fleet_token: fleet_token.clone(),
        upstream_lookups: upstream_lookups.clone(),
        upstream_downloads: upstream_downloads.clone(),
    };
    let router_a = Router::new()
        .route("/api/v1/cache/peer/lookup", get(peer_node_a_lookup))
        .route("/api/v1/cache/peer/blob/{id}", get(peer_node_a_blob))
        .with_state(peer_a_state);
    let server_a = tokio::spawn(async move {
        let _ = axum::serve(listener_a, router_a).await;
    });

    let db_b = StateDb::open(&dir.0.join("node-b-state.db")).unwrap();
    let listener_b = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr_b = listener_b.local_addr().unwrap();
    let base_b = format!("http://{addr_b}");
    let state_b =
        CacheServerState::new_without_auth(db_b, dir.0.join("node-b-cache"), 2, base_b.clone())
            .unwrap()
            .with_pull_through(true, Some(base_a), Some(fleet_token));
    let server_b = tokio::spawn(async move {
        let _ = axum::serve(listener_b, cache_router(state_b)).await;
    });

    let pt_barrier = Arc::new(Barrier::new(8));
    let t_pt_start = Instant::now();
    let mut pt_handles = Vec::with_capacity(8);
    for _ in 0..8 {
        let http_c = http.clone();
        let url_c = format!(
            "{base_b}/twirp/github.actions.results.api.v1.CacheService/GetCacheEntryDownloadURL"
        );
        let b = pt_barrier.clone();
        pt_handles.push(tokio::spawn(async move {
            b.wait().await;
            let t0 = Instant::now();
            let resp = http_c
                .post(&url_c)
                .json(&json!({ "key": "perf-stampede-16m-key", "version": "pt-v1" }))
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), 200);
            let body: Value = resp.json().await.unwrap();
            assert_eq!(body["ok"], true);
            t0.elapsed().as_secs_f64() * 1000.0
        }));
    }
    let mut pt_req_ms = Vec::with_capacity(8);
    for h in pt_handles {
        pt_req_ms.push(h.await.unwrap());
    }
    let pt_wall_ms = t_pt_start.elapsed().as_secs_f64() * 1000.0;
    let pt_stats = compute_stats(&mut pt_req_ms);
    let total_upstream_lookups = upstream_lookups.load(Ordering::Relaxed);
    let total_upstream_downloads = upstream_downloads.load(Ordering::Relaxed);

    server_b.abort();
    server_a.abort();

    let report = json!({
        "v2_single_64m": {
            "put_ms": round3(single_put_ms),
            "put_mbps": round3(single_put_mbps),
            "finalize_ms": round3(single_fin_ms),
            "download_4x_wall_ms": round3(dl4_wall_ms),
            "download_4x_agg_mbps": round3(dl4_agg_mbps),
            "download_4x_per_stream_mbps": round3(dl4_agg_mbps / 4.0),
        },
        "v2_chunked_8x8m": {
            "blocks_upload_ms": round3(blocks_upload_ms),
            "blocks_upload_mbps": round3(blocks_upload_mbps),
            "blocklist_assemble_ms": round3(blocklist_assemble_ms),
            "blocklist_assemble_mbps": round3(blocklist_assemble_mbps),
            "finalize_rpc_ms": round3(chunk_fin_rpc_ms),
            "finalize_total_ms": round3(finalize_total_ms),
            "finalize_total_mbps": round3(finalize_total_mbps),
        },
        "v1_numeric_cache_id_500pool_200req": {
            "wall_ms": round3(v1_wall_ms),
            "qps": round3(v1_qps),
            "head_p50_ms": round3(head_stats.p50),
            "head_p99_ms": round3(head_stats.p99),
            "get_p50_ms": round3(get_stats.p50),
            "get_p99_ms": round3(get_stats.p99),
            "combined_p50_ms": round3(combined_stats.p50),
            "combined_p99_ms": round3(combined_stats.p99),
        },
        "pull_through_stampede_8x16m": {
            "upstream_lookups": total_upstream_lookups,
            "upstream_downloads": total_upstream_downloads,
            "wall_ms": round3(pt_wall_ms),
            "req_p50_ms": round3(pt_stats.p50),
            "req_p99_ms": round3(pt_stats.p99),
        }
    });

    println!(
        "[perf_cache_server_throughput_and_stampede]\n{}",
        serde_json::to_string_pretty(&report).unwrap()
    );
    record_perf_json("cache_server_throughput_and_stampede", report);
}

// ---------------------------------------------------------------------------
// Benchmark 3: Scheduler burst dispatch (Mock GitHub 40ms + Mock OSKit Unix 15ms)
// ---------------------------------------------------------------------------

#[derive(Clone, Default)]
struct BenchMockGitHub {
    jit_calls: Arc<AtomicUsize>,
}

fn bench_mock_github_router(state: BenchMockGitHub) -> Router {
    Router::new()
        .route("/repos/{owner}/{repo}/actions/runs", get(bench_gh_runs))
        .route(
            "/repos/{owner}/{repo}/actions/runs/{run_id}/jobs",
            get(bench_gh_jobs),
        )
        .route(
            "/repos/{owner}/{repo}/actions/runners/generate-jitconfig",
            post(bench_gh_jit),
        )
        .with_state(state)
}

async fn bench_gh_runs() -> Response {
    Json(json!({ "workflow_runs": [] })).into_response()
}

async fn bench_gh_jobs() -> Response {
    Json(json!({ "jobs": [] })).into_response()
}

async fn bench_gh_jit(State(st): State<BenchMockGitHub>) -> Response {
    tokio::time::sleep(Duration::from_millis(40)).await;
    let idx = st.jit_calls.fetch_add(1, Ordering::Relaxed) + 1;
    Json(json!({ "encoded_jit_config": format!("perf-jit-{idx}") })).into_response()
}

#[derive(Clone)]
struct BenchMockOskit {
    containers: Arc<Mutex<HashMap<String, Value>>>,
    gate_tx: watch::Sender<bool>,
    started_at: Arc<Mutex<HashMap<u64, Instant>>>,
    started_notify: Arc<Notify>,
    next_id: Arc<AtomicU64>,
}

impl BenchMockOskit {
    fn new() -> Self {
        let (gate_tx, _) = watch::channel(false);
        Self {
            containers: Arc::new(Mutex::new(HashMap::new())),
            gate_tx,
            started_at: Arc::new(Mutex::new(HashMap::new())),
            started_notify: Arc::new(Notify::new()),
            next_id: Arc::new(AtomicU64::new(0)),
        }
    }
}

fn bench_mock_oskit_router(state: BenchMockOskit) -> Router {
    Router::new()
        .route("/v1.48/volumes/create", post(bench_ok_create_volume))
        .route("/v1.48/images/create", post(bench_ok_pull_image))
        .route("/oskit/v1/snapshots/warmup", post(bench_ok_warmup))
        .route("/v1.48/containers/json", get(bench_ok_list_containers))
        .route("/v1.48/containers/create", post(bench_ok_create_container))
        .route(
            "/v1.48/containers/{id}/start",
            post(bench_ok_start_container),
        )
        .route("/v1.48/containers/{id}/logs", get(bench_ok_container_logs))
        .route("/v1.48/containers/{id}/wait", post(bench_ok_wait_container))
        .route("/v1.48/containers/{id}", delete(bench_ok_remove_container))
        .with_state(state)
}

async fn bench_ok_create_volume(Json(body): Json<Value>) -> Response {
    let name = body["Name"].as_str().unwrap_or("vol").to_string();
    (
        StatusCode::CREATED,
        Json(json!({
            "Name": name,
            "Driver": body["Driver"],
            "Mountpoint": format!("/var/lib/oskit/volumes/{name}"),
        })),
    )
        .into_response()
}

async fn bench_ok_pull_image() -> Response {
    (StatusCode::OK, "{\"status\":\"Pull complete\"}\n").into_response()
}

async fn bench_ok_warmup(Json(body): Json<Value>) -> Response {
    Json(json!({
        "snapshot_id": "snap-perf",
        "image": body["image"],
        "cpus": body["cpus"],
        "memory_mib": body["memory_mib"],
        "size_bytes": 1024,
        "created_at": "2027-01-02T00:00:00Z",
        "reused": true
    }))
    .into_response()
}

async fn bench_ok_list_containers(State(st): State<BenchMockOskit>) -> Response {
    let items: Vec<Value> = st.containers.lock().unwrap().values().cloned().collect();
    Json(items).into_response()
}

async fn bench_ok_create_container(
    State(st): State<BenchMockOskit>,
    Json(body): Json<Value>,
) -> Response {
    // create (8ms) + start (7ms) = 15ms fixed container boot delay
    tokio::time::sleep(Duration::from_millis(8)).await;
    let id = format!("vm-{}", st.next_id.fetch_add(1, Ordering::Relaxed) + 1);
    let labels = body["Labels"].clone();
    st.containers.lock().unwrap().insert(
        id.clone(),
        json!({
            "Id": id,
            "Image": body["Image"],
            "Labels": labels,
            "State": "created",
        }),
    );
    (
        StatusCode::CREATED,
        Json(json!({ "Id": id, "Warnings": [] })),
    )
        .into_response()
}

async fn bench_ok_start_container(
    State(st): State<BenchMockOskit>,
    Path(id): Path<String>,
) -> Response {
    tokio::time::sleep(Duration::from_millis(7)).await;
    let job_id: Option<u64> = {
        let mut map = st.containers.lock().unwrap();
        let entry = map.get_mut(&id);
        let jid = entry
            .as_ref()
            .and_then(|v| v["Labels"]["io.runnerkit.job_id"].as_str())
            .and_then(|s| s.parse::<u64>().ok());
        if let Some(v) = entry {
            v["State"] = json!("running");
        }
        jid
    };
    if let Some(jid) = job_id {
        st.started_at.lock().unwrap().insert(jid, Instant::now());
        st.started_notify.notify_waiters();
    }
    StatusCode::NO_CONTENT.into_response()
}

async fn bench_ok_container_logs(State(st): State<BenchMockOskit>) -> Response {
    let mut gate_rx = st.gate_tx.subscribe();
    let s = stream::once(async move {
        Ok::<_, std::io::Error>(encode_mux_frame(StreamType::Stdout, b"started\n"))
    })
    .chain(stream::once(async move {
        while !*gate_rx.borrow() {
            if gate_rx.changed().await.is_err() {
                break;
            }
        }
        Ok::<_, std::io::Error>(encode_mux_frame(StreamType::Stdout, b"done\n"))
    }));
    let mut resp = Response::new(Body::from_stream(s));
    *resp.status_mut() = StatusCode::OK;
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/vnd.docker.multiplexed-stream"),
    );
    resp
}

async fn bench_ok_wait_container(State(st): State<BenchMockOskit>) -> Response {
    let mut gate_rx = st.gate_tx.subscribe();
    while !*gate_rx.borrow() {
        if gate_rx.changed().await.is_err() {
            break;
        }
    }
    Json(json!({ "StatusCode": 0 })).into_response()
}

async fn bench_ok_remove_container(
    State(st): State<BenchMockOskit>,
    Path(id): Path<String>,
) -> Response {
    st.containers.lock().unwrap().remove(&id);
    StatusCode::NO_CONTENT.into_response()
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn perf_scheduler_burst_dispatch() {
    let dir = PerfTempDir::new("sched");
    let paths = RuntimePaths::from_home(&dir.0, None);

    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let wh_env = format!("RK_PERF_WH_SECRET_{suffix}");
    let wh_secret = "perf-webhook-secret-xyz";
    std::env::set_var(&wh_env, wh_secret);

    // 1. Start Mock GitHub server (40ms generate-jitconfig delay)
    let mock_gh = BenchMockGitHub::default();
    let gh_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gh_addr = gh_listener.local_addr().unwrap();
    let gh_ref = mock_gh.clone();
    let gh_server = tokio::spawn(async move {
        let _ = axum::serve(gh_listener, bench_mock_github_router(gh_ref)).await;
    });

    // 2. Start Mock OSKit Unix Socket server (15ms create+start delay)
    let sock_path = dir.0.join("o.sock");
    let mock_oskit = BenchMockOskit::new();
    let unix_listener = tokio::net::UnixListener::bind(&sock_path).unwrap();
    let oskit_ref = mock_oskit.clone();
    let oskit_server = tokio::spawn(async move {
        let _ = axum::serve(unix_listener, bench_mock_oskit_router(oskit_ref)).await;
    });

    let repos = vec![
        "org/repo-1".to_string(),
        "org/repo-2".to_string(),
        "org/repo-3".to_string(),
        "org/repo-4".to_string(),
    ];

    let cfg = RunnerKitConfig {
        node: NodeConfig {
            name: "perf-node".to_string(),
            oskit_endpoint: Some(format!("unix://{}", sock_path.display())),
            max_vcpus: 32,
            max_memory_mib: 65536,
            reserve_memory_mib: 1024,
            local_actions_cache_max_gb: 2,
            cache_listen_addr: "127.0.0.1:0".to_string(),
            cache_advertise_host: "127.0.0.1".to_string(),
            cache_auth_token_env: None,
            cache_pull_through: false,
            control_addr: None,
            storage_reclaim_interval_secs: 0,
        },
        github: GitHubConfig {
            scope: ScopeMode::Repos,
            org: None,
            repos: repos.clone(),
            exclude_repos: vec![],
            recent_repos: 10,
            include_orgs: false,
            poll_interval_secs: 60,
            poll_concurrency: 4,
            token_env: None,
            token_file: None,
            gh_cli: false,
            api_base_url: Some(format!("http://{gh_addr}")),
            webhook_listen_addr: Some("127.0.0.1:0".to_string()),
            webhook_secret_env: Some(wh_env.clone()),
            runner_group_id: 1,
        },
        dashboard: Default::default(),
        fleet: Default::default(),
        pools: vec![PoolConfig {
            name: "linux-burst".to_string(),
            platform: Some(PoolPlatform::Linux),
            image: "127.0.0.1:5000/oskit/rk-linux-amd64:latest".to_string(),
            labels: vec!["self-hosted".into(), "linux".into(), "x64".into()],
            cpus: 1,
            memory_mib: 512,
            disk_gb: None,
            max_concurrency: 16,
            toolchain_volume: "rk-toolchain-perf".to_string(),
            toolchain_size_gb: 16,
            runner_cmd: None,
            env: HashMap::new(),
            auto_warmup: false,
            standby_count: 0,
            mem_merge: false,
        }],
    };

    let gh_client = GitHubClient::with_token(cfg.github.clone(), "perf-token".into()).unwrap();
    let probe = Arc::new(|| HostResources {
        total_cpus: 64,
        total_memory_mib: 131_072,
        available_memory_mib: 120_000,
    });
    let shutdown = Arc::new(Notify::new());
    let (ready_tx, ready_rx) = oneshot::channel::<BoundAddrs>();

    let daemon_task = tokio::spawn(run_daemon_with_hooks(
        cfg,
        paths,
        RunOptions {
            once: false,
            dry_run: false,
            dashboard_listen: None,
        },
        Some(gh_client),
        Some(probe),
        shutdown.clone(),
        Some(ready_tx),
    ));

    let addrs = ready_rx.await.unwrap();
    let wh_url = format!(
        "http://{}/webhook/github",
        addrs.webhook_addr.expect("webhook addr")
    );

    // Let initial idle poll complete so scheduler is parked waiting for webhook wakeup.
    tokio::time::sleep(Duration::from_millis(250)).await;

    const BURST_JOBS: usize = 16;
    let http = Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();

    // Pre-build signed payloads so injection itself is pure burst.
    let mut payloads = Vec::with_capacity(BURST_JOBS);
    for i in 0..BURST_JOBS {
        let jid = 5001 + i as u64;
        let repo = &repos[i % repos.len()];
        let body = serde_json::to_vec(&json!({
            "action": "queued",
            "workflow_job": {
                "id": jid,
                "run_id": 900 + (i as u64 / 4),
                "name": format!("burst-job-{i:02}"),
                "labels": ["self-hosted", "linux", "x64"],
                "html_url": format!("https://github.com/{repo}/runs/{jid}")
            },
            "repository": { "full_name": repo }
        }))
        .unwrap();
        let sig = sign_github_payload(wh_secret.as_bytes(), &body);
        payloads.push((jid, body, sig));
    }

    let t_inject_start = Instant::now();
    let sent_at_map = Arc::new(Mutex::new(HashMap::<u64, Instant>::new()));
    let mut wh_handles = Vec::with_capacity(BURST_JOBS);
    for (jid, body, sig) in payloads {
        let http_c = http.clone();
        let url_c = wh_url.clone();
        let sent_c = sent_at_map.clone();
        wh_handles.push(tokio::spawn(async move {
            let t_sent = Instant::now();
            sent_c.lock().unwrap().insert(jid, t_sent);
            let resp = http_c
                .post(&url_c)
                .header("X-GitHub-Event", "workflow_job")
                .header("X-Hub-Signature-256", sig)
                .body(body)
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), 202);
        }));
    }
    for h in wh_handles {
        h.await.unwrap();
    }
    let t_inject_done = Instant::now();
    let inject_wall_ms = t_inject_done.duration_since(t_inject_start).as_secs_f64() * 1000.0;

    // Wait for all 16 jobs to start in Mock OSKit
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if mock_oskit.started_at.lock().unwrap().len() >= BURST_JOBS {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "only {}/{} jobs started within 30s",
            mock_oskit.started_at.lock().unwrap().len(),
            BURST_JOBS
        );
        let notified = mock_oskit.started_notify.notified();
        if mock_oskit.started_at.lock().unwrap().len() >= BURST_JOBS {
            break;
        }
        let _ = tokio::time::timeout(Duration::from_millis(100), notified).await;
    }

    let started_snapshot = mock_oskit.started_at.lock().unwrap().clone();
    let sent_snapshot = sent_at_map.lock().unwrap().clone();
    assert_eq!(started_snapshot.len(), BURST_JOBS);

    let mut start_instants: Vec<Instant> = started_snapshot.values().copied().collect();
    start_instants.sort();
    let first_start = start_instants[0];
    let last_start = start_instants[start_instants.len() - 1];

    let first_from_inject_done_ms = first_start
        .saturating_duration_since(t_inject_done)
        .as_secs_f64()
        * 1000.0;
    let last_from_inject_done_ms = last_start
        .saturating_duration_since(t_inject_done)
        .as_secs_f64()
        * 1000.0;
    let first_from_inject_start_ms = first_start
        .saturating_duration_since(t_inject_start)
        .as_secs_f64()
        * 1000.0;
    let total_drain_from_inject_start_ms = last_start
        .saturating_duration_since(t_inject_start)
        .as_secs_f64()
        * 1000.0;

    let mut per_job_latencies_ms = Vec::with_capacity(BURST_JOBS);
    for (jid, st_time) in &started_snapshot {
        let sent_t = sent_snapshot[jid];
        per_job_latencies_ms.push(st_time.saturating_duration_since(sent_t).as_secs_f64() * 1000.0);
    }
    let dispatch_stats = compute_stats(&mut per_job_latencies_ms);
    let jit_calls = mock_gh.jit_calls.load(Ordering::Relaxed);
    assert_eq!(jit_calls, BURST_JOBS);

    // Release containers and gracefully shut down daemon
    mock_oskit.gate_tx.send_replace(true);
    let drain_deadline = Instant::now() + Duration::from_secs(10);
    while !mock_oskit.containers.lock().unwrap().is_empty() && Instant::now() < drain_deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    shutdown.notify_waiters();
    let _ = tokio::time::timeout(Duration::from_secs(5), daemon_task).await;
    oskit_server.abort();
    gh_server.abort();
    std::env::remove_var(&wh_env);

    let report = json!({
        "burst_jobs": BURST_JOBS,
        "repos": repos.len(),
        "mock_jit_delay_ms": 40,
        "mock_oskit_boot_delay_ms": 15,
        "jit_calls": jit_calls,
        "webhook_inject_wall_ms": round3(inject_wall_ms),
        "first_job_start_from_inject_done_ms": round3(first_from_inject_done_ms),
        "last_job_start_from_inject_done_ms": round3(last_from_inject_done_ms),
        "first_job_start_from_inject_start_ms": round3(first_from_inject_start_ms),
        "total_drain_from_inject_start_ms": round3(total_drain_from_inject_start_ms),
        "avg_dispatch_latency_ms": round3(dispatch_stats.avg),
        "p50_dispatch_latency_ms": round3(dispatch_stats.p50),
        "p99_dispatch_latency_ms": round3(dispatch_stats.p99),
        "max_dispatch_latency_ms": round3(dispatch_stats.max),
    });

    println!(
        "[perf_scheduler_burst_dispatch]\n{}",
        serde_json::to_string_pretty(&report).unwrap()
    );
    record_perf_json("scheduler_burst_dispatch", report);
}

// ---------------------------------------------------------------------------
// Benchmark 4: Dashboard SSE broadcast & Overview concurrency
// ---------------------------------------------------------------------------

fn make_worker_heartbeat(worker_idx: usize, seq: u64) -> NodeHeartbeatPayload {
    let ts = now_ms();
    let recent_jobs = (0..5)
        .map(|j| JobRecord {
            job_id: (worker_idx as u64) * 10_000 + seq * 10 + j,
            run_id: 1000 + j,
            repo: format!("org/repo-{}", (worker_idx % 4) + 1),
            name: format!("worker-{worker_idx:02}-job-{j}"),
            labels: vec!["self-hosted".into(), "linux".into(), "x64".into()],
            html_url: String::new(),
            pool: "linux-fast".to_string(),
            container_id: Some(format!("vm-{worker_idx}-{j}")),
            runner_name: Some(format!("rk-w{worker_idx}-{j}")),
            state: if j == 0 {
                JobState::Running
            } else {
                JobState::Completed
            },
            discovered_at_ms: ts - 5000,
            jit_issued_at_ms: Some(ts - 4800),
            vm_started_at_ms: Some(ts - 4500),
            finished_at_ms: if j == 0 { None } else { Some(ts - 1000) },
            vm_boot_ms: Some(150),
            duration_ms: if j == 0 { None } else { Some(3500) },
            exit_code: if j == 0 { None } else { Some(0) },
            log_path: None,
            last_error: None,
            retry_count: 0,
            next_retry_at_ms: None,
        })
        .collect();

    NodeHeartbeatPayload {
        node_name: format!("worker-node-{worker_idx:02}"),
        role: FleetRole::Worker,
        host_os: "linux".to_string(),
        host_arch: "amd64".to_string(),
        version: env!("CARGO_PKG_VERSION").to_string(),
        uptime_secs: 600 + seq * 3,
        advertise_url: Some(format!("http://127.0.0.1:{}", 19000 + worker_idx)),
        budget: BudgetSnapshot {
            max_vcpus: 8,
            allocated_vcpus: 2,
            max_memory_mib: 16384,
            allocated_memory_mib: 4096,
            reserve_memory_mib: 1024,
            host: HostResources {
                total_cpus: 16,
                total_memory_mib: 32768,
                available_memory_mib: 24576,
            },
            pool_active: HashMap::from([("linux-fast".to_string(), 1)]),
        },
        pools: vec![FleetPoolSnapshot {
            name: "linux-fast".to_string(),
            platform: "linux".to_string(),
            oci_platform: "linux/amd64".to_string(),
            image: "127.0.0.1:5000/oskit/rk-linux-amd64:latest".to_string(),
            labels: vec!["self-hosted".into(), "linux".into(), "x64".into()],
            cpus: 2,
            memory_mib: 4096,
            active_slots: 1,
            max_concurrency: 4,
            toolchain_volume: "rk-toolchain-linux".to_string(),
            auto_warmup: true,
            warmup_ready: true,
            warmup_error: None,
        }],
        job_counts: JobCounts {
            total: 100 + seq as usize,
            running: 1,
            dispatched: 0,
            waiting_slot: 0,
            retrying: 0,
            completed: 98 + seq as usize,
            failed: 1,
        },
        recent_jobs,
        cache: CacheStatus {
            root_dir: "/cache".to_string(),
            max_gb: 20,
            max_bytes: 20 * 1024 * 1024 * 1024,
            total_bytes: 1024 * 1024 * 128,
            entry_count: 50,
            hits: 200 + seq,
            misses: 10,
            hit_rate: 0.95,
            bytes_served: 1024 * 1024 * 512,
            bytes_stored: 1024 * 1024 * 128,
            upstream_hits: 5,
            upstream_bytes_fetched: 1024 * 1024 * 16,
        },
        draining: false,
        sent_at_ms: ts,
    }
}

fn spawn_sse_counter_client(
    client: Client,
    url: String,
    mut stop_rx: watch::Receiver<bool>,
    first_event_ready: Option<Arc<AtomicUsize>>,
    counting_active: Arc<AtomicBool>,
) -> tokio::task::JoinHandle<(u64, u64, u64)> {
    tokio::spawn(async move {
        let resp = client.get(&url).send().await.unwrap();
        assert_eq!(resp.status(), 200);
        let mut stream = resp.bytes_stream();
        let mut total_events = 0u64;
        let mut workload_events = 0u64;
        let mut total_bytes = 0u64;
        let mut pending = String::new();
        let mut saw_first = false;

        loop {
            tokio::select! {
                _ = stop_rx.changed() => {
                    if *stop_rx.borrow() {
                        break;
                    }
                }
                chunk = stream.next() => {
                    match chunk {
                        Some(Ok(bytes)) => {
                            total_bytes += bytes.len() as u64;
                            pending.push_str(&String::from_utf8_lossy(&bytes));
                            while let Some(pos) = pending.find("\n\n") {
                                let frame = &pending[..pos];
                                if frame.contains("event: overview") {
                                    total_events += 1;
                                    if counting_active.load(Ordering::Acquire) {
                                        workload_events += 1;
                                    }
                                    if !saw_first {
                                        saw_first = true;
                                        if let Some(ref ready) = first_event_ready {
                                            ready.fetch_add(1, Ordering::Release);
                                        }
                                    }
                                }
                                pending.drain(..pos + 2);
                            }
                        }
                        Some(Err(_)) | None => break,
                    }
                }
            }
        }
        (total_events, workload_events, total_bytes)
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn perf_dashboard_sse_and_overview() {
    let dir = PerfTempDir::new("dash");
    let paths = RuntimePaths::from_home(&dir.0, None);
    let db = StateDb::open(&dir.0.join("state.db"))
        .unwrap()
        .with_job_retention(2500, None);
    let _entries = seed_statedb(&db, 2000, 500);

    let cache = CacheServerState::new_without_auth(
        db.clone(),
        dir.0.join("actions-cache"),
        10,
        "http://127.0.0.1:0".to_string(),
    )
    .unwrap();

    let node_cfg = NodeConfig {
        name: "hub-perf-01".to_string(),
        oskit_endpoint: None,
        max_vcpus: 16,
        max_memory_mib: 32768,
        reserve_memory_mib: 1024,
        local_actions_cache_max_gb: 10,
        cache_listen_addr: "127.0.0.1:0".to_string(),
        cache_advertise_host: "127.0.0.1".to_string(),
        cache_auth_token_env: None,
        cache_pull_through: false,
        control_addr: None,
        storage_reclaim_interval_secs: 0,
    };
    let budget_notify = Arc::new(Notify::new());
    let budget = ResourceBudget::with_probe(
        &node_cfg,
        budget_notify,
        Arc::new(|| HostResources {
            total_cpus: 32,
            total_memory_mib: 65536,
            available_memory_mib: 49152,
        }),
    );

    let pool = PoolConfig {
        name: "linux-fast".to_string(),
        platform: Some(PoolPlatform::Linux),
        image: "127.0.0.1:5000/oskit/rk-linux-amd64:latest".to_string(),
        labels: vec!["self-hosted".into(), "linux".into(), "x64".into()],
        cpus: 2,
        memory_mib: 4096,
        disk_gb: None,
        max_concurrency: 8,
        toolchain_volume: "rk-toolchain-linux".to_string(),
        toolchain_size_gb: 32,
        runner_cmd: None,
        env: HashMap::new(),
        auto_warmup: false,
        standby_count: 0,
        mem_merge: false,
    };
    let (warmup_tx, _warmup_rx) = mpsc::channel(16);
    let local_src = LocalNodeSource {
        node_name: "hub-perf-01".to_string(),
        role: FleetRole::Hub,
        started_at: Instant::now(),
        advertise_url: None,
        pools: Arc::new(vec![pool]),
        warmup_states: Arc::new(Mutex::new(HashMap::new())),
        budget,
        db,
        cache,
        log_hub: LogHub::new(),
        paths,
        high_prio_queue: Arc::new(Mutex::new(VecDeque::new())),
        scheduler_wakeup: Arc::new(Notify::new()),
        draining: Arc::new(AtomicBool::new(false)),
        warmup_trigger_tx: warmup_tx,
        running_cancels: Arc::new(Mutex::new(HashMap::new())),
        fleet_change_notify: Arc::new(Notify::new()),
    };

    let fleet_token = "perf-dash-fleet-secret".to_string();
    let registry = FleetRegistry::new("hub-perf-01".to_string(), FleetRole::Hub, 60);
    let dash_state = DashboardState::new(
        registry,
        LocalSource::InProcess(Box::new(local_src)),
        Some(fleet_token.clone()),
        false,
        None,
    );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let dash_base = format!("http://{addr}");
    let dash_server = tokio::spawn(async move {
        let _ = axum::serve(listener, dashboard_router(dash_state)).await;
    });

    let http = Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .unwrap();
    let sse_http = Client::builder()
        .connect_timeout(Duration::from_secs(10))
        .build()
        .unwrap();

    // 1. Register 20 worker nodes
    for w in 0..20usize {
        let hb = make_worker_heartbeat(w, 0);
        let resp = http
            .post(format!("{dash_base}/api/v1/fleet/heartbeat"))
            .bearer_auth(&fleet_token)
            .json(&hb)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
    }

    // 2. Establish 16 long-lived SSE clients and wait until all receive initial frame
    let (stop_tx, stop_rx) = watch::channel(false);
    let initial_ready = Arc::new(AtomicUsize::new(0));
    let counting_active = Arc::new(AtomicBool::new(false));
    let mut sse_handles = Vec::with_capacity(24);
    let sse_url = format!("{dash_base}/api/v1/events/stream");

    for _ in 0..16 {
        sse_handles.push(spawn_sse_counter_client(
            sse_http.clone(),
            sse_url.clone(),
            stop_rx.clone(),
            Some(initial_ready.clone()),
            counting_active.clone(),
        ));
    }

    let ready_deadline = Instant::now() + Duration::from_secs(15);
    while initial_ready.load(Ordering::Acquire) < 16 {
        assert!(
            Instant::now() < ready_deadline,
            "SSE initial 16 clients not ready: {}/16",
            initial_ready.load(Ordering::Acquire)
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // 3. Workload phase: 60 heartbeats + 8 newly connecting SSE clients + 50 concurrent /api/v1/overview
    counting_active.store(true, Ordering::Release);
    let t_phase = Instant::now();

    // Task A: 60 heartbeats across 20 workers (3 rounds, 20ms interval = ~1.2s)
    let hb_http = http.clone();
    let hb_url = format!("{dash_base}/api/v1/fleet/heartbeat");
    let hb_tok = fleet_token.clone();
    let hb_task = tokio::spawn(async move {
        for i in 0..60usize {
            let worker = i % 20;
            let round = (i / 20) as u64 + 1;
            let hb = make_worker_heartbeat(worker, round);
            let resp = hb_http
                .post(&hb_url)
                .bearer_auth(&hb_tok)
                .json(&hb)
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), 200);
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    });

    // Task B: 8 newly connecting SSE clients staggered during heartbeat storm
    let new_sse_http = sse_http.clone();
    let new_sse_url = sse_url.clone();
    let new_stop_rx = stop_rx.clone();
    let new_counting = counting_active.clone();
    let new_sse_task = tokio::spawn(async move {
        let mut handles = Vec::with_capacity(8);
        for _ in 0..8 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            handles.push(spawn_sse_counter_client(
                new_sse_http.clone(),
                new_sse_url.clone(),
                new_stop_rx.clone(),
                None,
                new_counting.clone(),
            ));
        }
        handles
    });

    // Task C: 50 concurrent GET /api/v1/overview requests
    let ov_http = http.clone();
    let ov_url = format!("{dash_base}/api/v1/overview");
    let ov_task = tokio::spawn(async move {
        let t_ov = Instant::now();
        let mut req_handles = Vec::with_capacity(50);
        for _ in 0..50 {
            let c = ov_http.clone();
            let u = ov_url.clone();
            req_handles.push(tokio::spawn(async move {
                let t0 = Instant::now();
                let resp = c.get(&u).send().await.unwrap();
                assert_eq!(resp.status(), 200);
                let body = resp.bytes().await.unwrap();
                assert!(!body.is_empty());
                t0.elapsed().as_secs_f64() * 1000.0
            }));
        }
        let mut lats = Vec::with_capacity(50);
        for h in req_handles {
            lats.push(h.await.unwrap());
        }
        let wall_ms = t_ov.elapsed().as_secs_f64() * 1000.0;
        (lats, wall_ms)
    });

    let (hb_res, new_handles_res, ov_res) = tokio::join!(hb_task, new_sse_task, ov_task);
    hb_res.unwrap();
    let new_sse_handles = new_handles_res.unwrap();
    sse_handles.extend(new_sse_handles);
    let (mut ov_lats, ov_wall_ms) = ov_res.unwrap();
    let ov_stats = compute_stats(&mut ov_lats);

    // Allow in-flight SSE frames to flush before closing
    tokio::time::sleep(Duration::from_millis(200)).await;
    let phase_wall_ms = t_phase.elapsed().as_secs_f64() * 1000.0;

    stop_tx.send_replace(true);
    let mut total_sse_events = 0u64;
    let mut workload_sse_events = 0u64;
    let mut total_sse_bytes = 0u64;
    for h in sse_handles {
        let (tot, wk, bytes) = h.await.unwrap();
        total_sse_events += tot;
        workload_sse_events += wk;
        total_sse_bytes += bytes;
    }

    dash_server.abort();

    let report = json!({
        "seed_jobs": 2000,
        "seed_cache_entries": 500,
        "registered_workers": 20,
        "heartbeats_sent": 60,
        "sse_initial_clients": 16,
        "sse_newly_joined_clients": 8,
        "sse_total_events_delivered": total_sse_events,
        "sse_workload_events_delivered": workload_sse_events,
        "sse_total_bytes_delivered": total_sse_bytes,
        "overview_50_concurrent": {
            "p50_ms": round3(ov_stats.p50),
            "p99_ms": round3(ov_stats.p99),
            "avg_ms": round3(ov_stats.avg),
            "max_ms": round3(ov_stats.max),
            "wall_ms": round3(ov_wall_ms),
        },
        "phase_total_wall_ms": round3(phase_wall_ms),
    });

    println!(
        "[perf_dashboard_sse_and_overview]\n{}",
        serde_json::to_string_pretty(&report).unwrap()
    );
    record_perf_json("dashboard_sse_and_overview", report);
}
