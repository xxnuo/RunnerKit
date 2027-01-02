use axum::body::Body;
use axum::extract::{Path, State};
use axum::http::{header, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use futures_util::stream;
use futures_util::StreamExt;
use oskit_client::{encode_mux_frame, StreamType};
use reqwest::Client;
use runnerkit::budget::HostResources;
use runnerkit::cache_server::NO_FORWARD_HEADER;
use runnerkit::config::{
    DashboardConfig, FleetConfig, FleetRole, GitHubConfig, NodeConfig, PoolConfig, PoolPlatform,
    RunnerKitConfig, RuntimePaths, ScopeMode,
};
use runnerkit::control::ControlClient;
use runnerkit::github::GitHubClient;
use runnerkit::scheduler::{run_daemon_with_hooks, BoundAddrs, RunOptions};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio::sync::{oneshot, watch, Notify};

struct TempDir(PathBuf);

impl TempDir {
    fn new(prefix: &str) -> Self {
        let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join(".tmp")
            .join(format!("{prefix}-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

async fn wait_until(timeout: Duration, mut pred: impl FnMut() -> bool) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if pred() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("condition not met within {timeout:?}");
}

async fn wait_until_async<F, Fut>(timeout: Duration, mut pred: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if pred().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("async condition not met within {timeout:?}");
}

// ---------------------------------------------------------------------------
// Mock GitHub API
// ---------------------------------------------------------------------------

#[derive(Clone, Default)]
struct MockGitHub {
    queued_jobs: Arc<Mutex<Vec<Value>>>,
    jit_calls: Arc<Mutex<Vec<Value>>>,
}

fn mock_github_router(state: MockGitHub) -> Router {
    Router::new()
        .route("/repos/{owner}/{repo}/actions/runs", get(gh_list_runs))
        .route(
            "/repos/{owner}/{repo}/actions/runs/{run_id}/jobs",
            get(gh_list_jobs),
        )
        .route(
            "/repos/{owner}/{repo}/actions/runners/generate-jitconfig",
            post(gh_gen_jit),
        )
        .with_state(state)
}

async fn gh_list_runs(State(st): State<MockGitHub>) -> Response {
    if st.queued_jobs.lock().unwrap().is_empty() {
        return Json(json!({ "workflow_runs": [] })).into_response();
    }
    Json(json!({ "workflow_runs": [{ "id": 700, "status": "queued" }] })).into_response()
}

async fn gh_list_jobs(State(st): State<MockGitHub>) -> Response {
    Json(json!({ "jobs": st.queued_jobs.lock().unwrap().clone() })).into_response()
}

async fn gh_gen_jit(State(st): State<MockGitHub>, Json(body): Json<Value>) -> Response {
    let idx = {
        let mut calls = st.jit_calls.lock().unwrap();
        calls.push(body);
        calls.len()
    };
    Json(json!({ "encoded_jit_config": format!("ops-jit-{idx}") })).into_response()
}

// ---------------------------------------------------------------------------
// Mock OSKit Engine API (supports stop / kill / warmup tracking)
// ---------------------------------------------------------------------------

#[derive(Clone, Default)]
struct MockOskit {
    containers: Arc<Mutex<HashMap<String, Value>>>,
    warmups: Arc<Mutex<Vec<Value>>>,
    stopped_ids: Arc<Mutex<Vec<String>>>,
    killed_ids: Arc<Mutex<Vec<String>>>,
    removed_ids: Arc<Mutex<Vec<String>>>,
    job_gate: Arc<Mutex<HashMap<String, watch::Sender<bool>>>>,
    job_started: Arc<Mutex<HashSet<String>>>,
    next_id: Arc<Mutex<u64>>,
}

fn mock_oskit_router(state: MockOskit) -> Router {
    Router::new()
        .route("/v1.48/volumes/create", post(ok_create_volume))
        .route("/v1.48/images/create", post(ok_pull_image))
        .route("/oskit/v1/snapshots/warmup", post(ok_warmup))
        .route("/v1.48/containers/json", get(ok_list_containers))
        .route("/v1.48/containers/create", post(ok_create_container))
        .route("/v1.48/containers/{id}/start", post(ok_start_container))
        .route("/v1.48/containers/{id}/stop", post(ok_stop_container))
        .route("/v1.48/containers/{id}/kill", post(ok_kill_container))
        .route("/v1.48/containers/{id}/logs", get(ok_container_logs))
        .route("/v1.48/containers/{id}/wait", post(ok_wait_container))
        .route("/v1.48/containers/{id}", delete(ok_remove_container))
        .with_state(state)
}

async fn ok_create_volume(Json(body): Json<Value>) -> Response {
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

async fn ok_pull_image() -> Response {
    (StatusCode::OK, "{\"status\":\"Pull complete\"}\n").into_response()
}

async fn ok_warmup(State(st): State<MockOskit>, Json(body): Json<Value>) -> Response {
    st.warmups.lock().unwrap().push(body.clone());
    Json(json!({
        "snapshot_id": "snap-manual-01",
        "image": body["image"],
        "cpus": body["cpus"],
        "memory_mib": body["memory_mib"],
        "size_bytes": 1024,
        "created_at": "2027-01-01T00:00:00Z",
        "reused": false
    }))
    .into_response()
}

async fn ok_list_containers(State(st): State<MockOskit>) -> Response {
    let items: Vec<Value> = st.containers.lock().unwrap().values().cloned().collect();
    Json(items).into_response()
}

async fn ok_create_container(State(st): State<MockOskit>, Json(body): Json<Value>) -> Response {
    let id = {
        let mut n = st.next_id.lock().unwrap();
        *n += 1;
        format!("ops-vm-{}", *n)
    };
    let labels = body["Labels"].clone();
    let job_id = labels["io.runnerkit.job_id"]
        .as_str()
        .unwrap_or("")
        .to_string();
    st.job_gate
        .lock()
        .unwrap()
        .entry(job_id)
        .or_insert_with(|| watch::channel(false).0);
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

async fn ok_start_container(State(st): State<MockOskit>, Path(id): Path<String>) -> Response {
    let job_id = {
        let mut map = st.containers.lock().unwrap();
        let entry = map.get_mut(&id);
        let jid = entry
            .as_ref()
            .and_then(|v| v["Labels"]["io.runnerkit.job_id"].as_str())
            .unwrap_or("")
            .to_string();
        if let Some(v) = entry {
            v["State"] = json!("running");
        }
        jid
    };
    st.job_started.lock().unwrap().insert(job_id);
    StatusCode::NO_CONTENT.into_response()
}

async fn ok_stop_container(State(st): State<MockOskit>, Path(id): Path<String>) -> Response {
    st.stopped_ids.lock().unwrap().push(id.clone());
    let jid = st
        .containers
        .lock()
        .unwrap()
        .get(&id)
        .and_then(|v| v["Labels"]["io.runnerkit.job_id"].as_str())
        .map(ToOwned::to_owned);
    if let Some(j) = jid {
        if let Some(tx) = st.job_gate.lock().unwrap().get(&j) {
            let _ = tx.send(true);
        }
    }
    StatusCode::NO_CONTENT.into_response()
}

async fn ok_kill_container(State(st): State<MockOskit>, Path(id): Path<String>) -> Response {
    st.killed_ids.lock().unwrap().push(id.clone());
    let jid = st
        .containers
        .lock()
        .unwrap()
        .get(&id)
        .and_then(|v| v["Labels"]["io.runnerkit.job_id"].as_str())
        .map(ToOwned::to_owned);
    if let Some(j) = jid {
        if let Some(tx) = st.job_gate.lock().unwrap().get(&j) {
            let _ = tx.send(true);
        }
    }
    StatusCode::NO_CONTENT.into_response()
}

async fn ok_container_logs(State(st): State<MockOskit>, Path(id): Path<String>) -> Response {
    let (job_id, gate_rx) = {
        let map = st.containers.lock().unwrap();
        let jid = map
            .get(&id)
            .and_then(|v| v["Labels"]["io.runnerkit.job_id"].as_str())
            .unwrap_or("")
            .to_string();
        let rx = st
            .job_gate
            .lock()
            .unwrap()
            .entry(jid.clone())
            .or_insert_with(|| watch::channel(false).0)
            .subscribe();
        (jid, rx)
    };
    let s = stream::once(async move {
        Ok::<_, std::io::Error>(encode_mux_frame(
            StreamType::Stdout,
            format!("running job {job_id}\n").as_bytes(),
        ))
    })
    .chain(stream::once(async move {
        let mut rx = gate_rx;
        while !*rx.borrow() {
            if rx.changed().await.is_err() {
                break;
            }
        }
        Ok::<_, std::io::Error>(encode_mux_frame(StreamType::Stdout, b"exiting\n"))
    }));
    let mut resp = Response::new(Body::from_stream(s));
    *resp.status_mut() = StatusCode::OK;
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/vnd.docker.multiplexed-stream"),
    );
    resp
}

async fn ok_wait_container(State(st): State<MockOskit>, Path(id): Path<String>) -> Response {
    let gate_rx = {
        let map = st.containers.lock().unwrap();
        let jid = map
            .get(&id)
            .and_then(|v| v["Labels"]["io.runnerkit.job_id"].as_str())
            .unwrap_or("")
            .to_string();
        st.job_gate
            .lock()
            .unwrap()
            .get(&jid)
            .map(watch::Sender::subscribe)
    };
    if let Some(mut rx) = gate_rx {
        while !*rx.borrow() {
            if rx.changed().await.is_err() {
                break;
            }
        }
    }
    Json(json!({ "StatusCode": 0 })).into_response()
}

async fn ok_remove_container(State(st): State<MockOskit>, Path(id): Path<String>) -> Response {
    st.containers.lock().unwrap().remove(&id);
    st.removed_ids.lock().unwrap().push(id);
    StatusCode::NO_CONTENT.into_response()
}

// ---------------------------------------------------------------------------
// Test 1: Cross-Node L2 Cache Pull-Through (Hub + Worker real routers)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn cross_node_l2_cache_pull_through_backfill_loop_guard_and_peer_auth() {
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let fleet_env = format!("RK_PT_FLEET_{suffix}");
    let admin_env = format!("RK_PT_ADMIN_{suffix}");
    let fleet_token = "pull-through-fleet-secret-123";
    let admin_token = "pull-through-admin-secret-456";
    std::env::set_var(&fleet_env, fleet_token);
    std::env::set_var(&admin_env, admin_token);

    let mock_gh = MockGitHub::default();
    let gh_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gh_addr = gh_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(gh_listener, mock_github_router(mock_gh)).await;
    });

    let hub_oskit = MockOskit::default();
    let hub_oskit_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let hub_oskit_addr = hub_oskit_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(hub_oskit_listener, mock_oskit_router(hub_oskit)).await;
    });

    let worker_oskit = MockOskit::default();
    let worker_oskit_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let worker_oskit_addr = worker_oskit_listener.local_addr().unwrap();
    let worker_oskit_ref = worker_oskit.clone();
    tokio::spawn(async move {
        let _ = axum::serve(worker_oskit_listener, mock_oskit_router(worker_oskit)).await;
    });

    let hub_dir = TempDir::new("pt-hub");
    let worker_dir = TempDir::new("pt-worker");
    let probe = || HostResources {
        total_cpus: 8,
        total_memory_mib: 16384,
        available_memory_mib: 12288,
    };

    // Start Hub daemon
    let hub_cfg = RunnerKitConfig {
        node: NodeConfig {
            name: "hub-cache-01".into(),
            oskit_endpoint: Some(format!("http://{hub_oskit_addr}")),
            max_vcpus: 4,
            max_memory_mib: 8192,
            reserve_memory_mib: 512,
            local_actions_cache_max_gb: 2,
            cache_listen_addr: "127.0.0.1:0".into(),
            cache_advertise_host: "127.0.0.1".into(),
            cache_auth_token_env: None,
            cache_pull_through: true,
            control_addr: None,
            storage_reclaim_interval_secs: 0,
        },
        github: GitHubConfig {
            scope: ScopeMode::Repos,
            repos: vec!["org/repo".into()],
            poll_interval_secs: 60,
            gh_cli: false,
            api_base_url: Some(format!("http://{gh_addr}")),
            ..Default::default()
        },
        dashboard: DashboardConfig {
            enabled: true,
            listen_addr: "127.0.0.1:0".into(),
            auth_token_env: Some(admin_env.clone()),
            auth_read: false,
        },
        fleet: FleetConfig {
            role: FleetRole::Hub,
            hub_url: None,
            advertise_url: None,
            token_env: Some(fleet_env.clone()),
            heartbeat_interval_secs: 1,
            node_ttl_secs: 15,
        },
        pools: vec![PoolConfig {
            name: "hub-linux".into(),
            platform: Some(PoolPlatform::Linux),
            image: "img:latest".into(),
            labels: vec!["self-hosted".into(), "linux".into(), "x64".into()],
            cpus: 2,
            memory_mib: 2048,
            disk_gb: None,
            max_concurrency: 1,
            toolchain_volume: "vol-hub".into(),
            toolchain_size_gb: 16,
            runner_cmd: None,
            env: HashMap::new(),
            auto_warmup: false,
            standby_count: 0,
            mem_merge: false,
        }],
    };
    let hub_gh = GitHubClient::with_token(hub_cfg.github.clone(), "tok".into()).unwrap();
    let hub_shutdown = Arc::new(Notify::new());
    let (hub_ready_tx, hub_ready_rx) = oneshot::channel::<BoundAddrs>();
    let hub_task = tokio::spawn(run_daemon_with_hooks(
        hub_cfg,
        RuntimePaths::from_home(&hub_dir.0, None),
        RunOptions::default(),
        Some(hub_gh),
        Some(Arc::new(probe)),
        hub_shutdown.clone(),
        Some(hub_ready_tx),
    ));
    let hub_addrs = hub_ready_rx.await.unwrap();
    let hub_dash_base = format!("http://{}", hub_addrs.dashboard_addr.unwrap());
    let hub_cache_base = format!("http://{}", hub_addrs.cache_addr);
    let hub_jwt = hub_addrs.cache_token.unwrap();

    // Start Worker daemon pointing to Hub
    let worker_cfg = RunnerKitConfig {
        node: NodeConfig {
            name: "worker-cache-01".into(),
            oskit_endpoint: Some(format!("http://{worker_oskit_addr}")),
            max_vcpus: 4,
            max_memory_mib: 8192,
            reserve_memory_mib: 512,
            local_actions_cache_max_gb: 2,
            cache_listen_addr: "127.0.0.1:0".into(),
            cache_advertise_host: "127.0.0.1".into(),
            cache_auth_token_env: None,
            cache_pull_through: true,
            control_addr: None,
            storage_reclaim_interval_secs: 0,
        },
        github: GitHubConfig {
            scope: ScopeMode::Repos,
            repos: vec!["org/repo".into()],
            poll_interval_secs: 60,
            gh_cli: false,
            api_base_url: Some(format!("http://{gh_addr}")),
            ..Default::default()
        },
        dashboard: DashboardConfig {
            enabled: true,
            listen_addr: "127.0.0.1:0".into(),
            auth_token_env: Some(admin_env.clone()),
            auth_read: false,
        },
        fleet: FleetConfig {
            role: FleetRole::Worker,
            hub_url: Some(hub_dash_base.clone()),
            advertise_url: None,
            token_env: Some(fleet_env.clone()),
            heartbeat_interval_secs: 1,
            node_ttl_secs: 15,
        },
        pools: vec![PoolConfig {
            name: "worker-linux".into(),
            platform: Some(PoolPlatform::Linux),
            image: "img:latest".into(),
            labels: vec!["self-hosted".into(), "linux".into(), "x64".into()],
            cpus: 2,
            memory_mib: 2048,
            disk_gb: None,
            max_concurrency: 1,
            toolchain_volume: "vol-worker".into(),
            toolchain_size_gb: 16,
            runner_cmd: None,
            env: HashMap::new(),
            auto_warmup: false,
            standby_count: 0,
            mem_merge: false,
        }],
    };
    let worker_gh = GitHubClient::with_token(worker_cfg.github.clone(), "tok".into()).unwrap();
    let worker_shutdown = Arc::new(Notify::new());
    let (wk_ready_tx, wk_ready_rx) = oneshot::channel::<BoundAddrs>();
    let worker_task = tokio::spawn(run_daemon_with_hooks(
        worker_cfg,
        RuntimePaths::from_home(&worker_dir.0, None),
        RunOptions::default(),
        Some(worker_gh),
        Some(Arc::new(probe)),
        worker_shutdown.clone(),
        Some(wk_ready_tx),
    ));
    let wk_addrs = wk_ready_rx.await.unwrap();
    let wk_cache_base = format!("http://{}", wk_addrs.cache_addr);
    let wk_jwt = wk_addrs.cache_token.unwrap();
    let wk_ctrl = ControlClient::from_endpoint_str(&wk_addrs.control_endpoint).unwrap();

    let http = Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();

    // Wait for Worker to register with Hub via heartbeat
    wait_until_async(Duration::from_secs(5), || {
        let http = http.clone();
        let url = format!("{hub_dash_base}/api/v1/nodes");
        async move {
            match http.get(url).send().await {
                Ok(r) => r
                    .json::<Vec<Value>>()
                    .await
                    .map(|nodes| nodes.len() >= 2)
                    .unwrap_or(false),
                Err(_) => false,
            }
        }
    })
    .await;

    // 1. Verify peer endpoints reject missing / wrong fleet_token with 401.
    assert_eq!(
        http.get(format!(
            "{hub_dash_base}/api/v1/cache/peer/lookup?key=missing&version=v1"
        ))
        .send()
        .await
        .unwrap()
        .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        http.get(format!("{hub_dash_base}/api/v1/cache/peer/blob/any-id"))
            .bearer_auth("wrong-fleet-token")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );

    // 2. Upload a cache entry onto Hub's local L2 cache (v2 Twirp flow).
    let payload = b"CROSS-NODE-CARGO-TARGET-ARCHIVE-BYTES-0123456789".repeat(64);
    let create_hub: Value = http
        .post(format!(
            "{hub_cache_base}/twirp/github.actions.results.api.v1.CacheService/CreateCacheEntry"
        ))
        .bearer_auth(&hub_jwt)
        .json(&json!({ "key": "linux-cargo-lock-abc", "version": "sha-v2" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(create_hub["ok"], true);
    let put_status = http
        .put(create_hub["signed_upload_url"].as_str().unwrap())
        .body(payload.clone())
        .send()
        .await
        .unwrap()
        .status();
    assert_eq!(put_status, StatusCode::CREATED);
    let fin_hub: Value = http
        .post(format!(
            "{hub_cache_base}/twirp/github.actions.results.api.v1.CacheService/FinalizeCacheEntryUpload"
        ))
        .bearer_auth(&hub_jwt)
        .json(&json!({
            "key": "linux-cargo-lock-abc",
            "version": "sha-v2",
            "size_bytes": payload.len()
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(fin_hub["ok"], true);

    // 3. Request on Worker with `X-RunnerKit-No-Forward: 1` MUST NOT pull-through (loop guard).
    let no_fwd: Value = http
        .post(format!(
            "{wk_cache_base}/twirp/github.actions.results.api.v1.CacheService/GetCacheEntryDownloadURL"
        ))
        .bearer_auth(&wk_jwt)
        .header(NO_FORWARD_HEADER, "1")
        .json(&json!({ "key": "linux-cargo-lock-abc", "version": "sha-v2" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        no_fwd["ok"], false,
        "X-RunnerKit-No-Forward: 1 must block upstream pull-through"
    );
    let st_after_nofwd = wk_ctrl.cache_status().await.unwrap();
    assert_eq!(st_after_nofwd.upstream_hits, 0);
    assert_eq!(st_after_nofwd.misses, 1);

    // 4. Normal v2 lookup on Worker misses locally -> pulls through from Hub & backfills locally!
    let first_hit: Value = http
        .post(format!(
            "{wk_cache_base}/twirp/github.actions.results.api.v1.CacheService/GetCacheEntryDownloadURL"
        ))
        .bearer_auth(&wk_jwt)
        .json(&json!({
            "key": "linux-cargo-lock-abc-exact-miss",
            "restore_keys": ["linux-cargo-lock-"],
            "version": "sha-v2"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(first_hit["ok"], true, "first_hit={first_hit}");
    assert_eq!(first_hit["matched_key"], "linux-cargo-lock-abc");
    let dl1 = http
        .get(first_hit["signed_download_url"].as_str().unwrap())
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(dl1.as_ref(), payload.as_slice());

    let st_after_pull = wk_ctrl.cache_status().await.unwrap();
    assert_eq!(st_after_pull.upstream_hits, 1);
    assert_eq!(st_after_pull.upstream_bytes_fetched, payload.len() as u64);
    assert_eq!(st_after_pull.entry_count, 1);
    assert_eq!(st_after_pull.hits, 1);

    // 5. Second lookup on Worker hits locally directly (upstream_hits stays 1, hits increments to 2!).
    let second_hit: Value = http
        .post(format!(
            "{wk_cache_base}/twirp/github.actions.results.api.v1.CacheService/GetCacheEntryDownloadURL"
        ))
        .bearer_auth(&wk_jwt)
        .json(&json!({ "key": "linux-cargo-lock-abc", "version": "sha-v2" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(second_hit["ok"], true);
    let dl2 = http
        .get(second_hit["signed_download_url"].as_str().unwrap())
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(dl2.as_ref(), payload.as_slice());

    let st_after_local = wk_ctrl.cache_status().await.unwrap();
    assert_eq!(st_after_local.upstream_hits, 1);
    assert_eq!(st_after_local.hits, 2);

    // 6. Verify Hub can proxy remote Worker drain & manual warmup via Dashboard API!
    let proxy_drain = http
        .post(format!(
            "{hub_dash_base}/api/v1/nodes/worker-cache-01/drain"
        ))
        .bearer_auth(admin_token)
        .json(&json!({ "draining": true }))
        .send()
        .await
        .unwrap();
    assert_eq!(proxy_drain.status(), StatusCode::OK);
    assert!(wk_ctrl.status().await.unwrap().draining);

    let proxy_warm = http
        .post(format!(
            "{hub_dash_base}/api/v1/nodes/worker-cache-01/pools/worker-linux/warmup"
        ))
        .bearer_auth(admin_token)
        .send()
        .await
        .unwrap();
    assert_eq!(proxy_warm.status(), StatusCode::ACCEPTED);
    wait_until(Duration::from_secs(5), || {
        !worker_oskit_ref.warmups.lock().unwrap().is_empty()
    })
    .await;

    // Wait briefly for Worker heartbeat to report upstream_hits to Hub overview.
    tokio::time::sleep(Duration::from_millis(1200)).await;
    let ov: Value = http
        .get(format!("{hub_dash_base}/api/v1/overview"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ov["cache"]["upstream_hits"], 1);
    assert_eq!(ov["cache"]["upstream_bytes_fetched"], payload.len() as u64);

    worker_shutdown.notify_waiters();
    hub_shutdown.notify_waiters();
    let _ = tokio::time::timeout(Duration::from_secs(5), worker_task).await;
    let _ = tokio::time::timeout(Duration::from_secs(5), hub_task).await;
}

// ---------------------------------------------------------------------------
// Test 2: Drain (reject new jobs, keep active VM), Manual Pool Warmup, Cancel Running Job
// ---------------------------------------------------------------------------

#[tokio::test]
async fn ops_control_plane_drain_manual_warmup_and_cancel_running_job_e2e() {
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let admin_env = format!("RK_OPS_ADMIN_{suffix}");
    let admin_token = "ops-admin-secret-789";
    std::env::set_var(&admin_env, admin_token);

    let mock_gh = MockGitHub::default();
    *mock_gh.queued_jobs.lock().unwrap() = vec![json!({
        "id": 3001,
        "name": "long-build-1",
        "status": "queued",
        "labels": ["self-hosted", "linux", "x64"],
        "html_url": "https://github.com/org/repo/3001"
    })];
    let gh_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gh_addr = gh_listener.local_addr().unwrap();
    let gh_state = mock_gh.clone();
    tokio::spawn(async move {
        let _ = axum::serve(gh_listener, mock_github_router(gh_state)).await;
    });

    let mock_oskit = MockOskit::default();
    let oskit_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let oskit_addr = oskit_listener.local_addr().unwrap();
    let oskit_state = mock_oskit.clone();
    tokio::spawn(async move {
        let _ = axum::serve(oskit_listener, mock_oskit_router(oskit_state)).await;
    });

    let dir = TempDir::new("ops-e2e");
    let cfg = RunnerKitConfig {
        node: NodeConfig {
            name: "ops-node-01".into(),
            oskit_endpoint: Some(format!("http://{oskit_addr}")),
            max_vcpus: 4,
            max_memory_mib: 8192,
            reserve_memory_mib: 512,
            local_actions_cache_max_gb: 2,
            cache_listen_addr: "127.0.0.1:0".into(),
            cache_advertise_host: "127.0.0.1".into(),
            cache_auth_token_env: None,
            cache_pull_through: true,
            control_addr: None,
            storage_reclaim_interval_secs: 0,
        },
        github: GitHubConfig {
            scope: ScopeMode::Repos,
            repos: vec!["org/repo".into()],
            poll_interval_secs: 1,
            gh_cli: false,
            api_base_url: Some(format!("http://{gh_addr}")),
            ..Default::default()
        },
        dashboard: DashboardConfig {
            enabled: true,
            listen_addr: "127.0.0.1:0".into(),
            auth_token_env: Some(admin_env.clone()),
            auth_read: false,
        },
        fleet: FleetConfig::default(),
        pools: vec![PoolConfig {
            name: "linux-manual".into(),
            platform: Some(PoolPlatform::Linux),
            image: "img:latest".into(),
            labels: vec!["self-hosted".into(), "linux".into(), "x64".into()],
            cpus: 2,
            memory_mib: 2048,
            disk_gb: None,
            max_concurrency: 2,
            toolchain_volume: "vol-manual".into(),
            toolchain_size_gb: 16,
            runner_cmd: None,
            env: HashMap::new(),
            auto_warmup: false,
            standby_count: 0,
            mem_merge: false,
        }],
    };
    let gh_client = GitHubClient::with_token(cfg.github.clone(), "tok".into()).unwrap();
    let probe = Arc::new(|| HostResources {
        total_cpus: 8,
        total_memory_mib: 16384,
        available_memory_mib: 12288,
    });
    let shutdown = Arc::new(Notify::new());
    let (ready_tx, ready_rx) = oneshot::channel::<BoundAddrs>();

    let daemon_task = tokio::spawn(run_daemon_with_hooks(
        cfg,
        RuntimePaths::from_home(&dir.0, None),
        RunOptions::default(),
        Some(gh_client),
        Some(probe),
        shutdown.clone(),
        Some(ready_tx),
    ));
    let addrs = ready_rx.await.unwrap();
    let dash_base = format!("http://{}", addrs.dashboard_addr.unwrap());
    let ctrl = ControlClient::from_endpoint_str(&addrs.control_endpoint).unwrap();
    let http = Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();

    // Verify UI HTML contains new control-plane controls and metrics.
    let html = http
        .get(format!("{dash_base}/"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    for needle in [
        "维护排空中",
        "维护排空",
        "恢复调度",
        "手动预热",
        "跨节点回源命中与流量",
        "/api/v1/nodes/",
        "/cancel",
    ] {
        assert!(html.contains(needle), "dashboard HTML missing {needle:?}");
    }

    // 1. Wait until Job 3001 starts running.
    wait_until(Duration::from_secs(5), || {
        mock_oskit.job_started.lock().unwrap().contains("3001")
    })
    .await;

    // 2. Verify auth & same-origin enforcement on mutation endpoints.
    assert_eq!(
        http.post(format!("{dash_base}/api/v1/nodes/ops-node-01/drain"))
            .json(&json!({ "draining": true }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        http.post(format!("{dash_base}/api/v1/nodes/ops-node-01/drain"))
            .bearer_auth(admin_token)
            .header("Origin", "https://evil.example.com")
            .json(&json!({ "draining": true }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );

    // 3. Enable Drain via Dashboard API while Job 3001 is running.
    let drain_resp = http
        .post(format!("{dash_base}/api/v1/nodes/ops-node-01/drain"))
        .bearer_auth(admin_token)
        .json(&json!({ "draining": true }))
        .send()
        .await
        .unwrap();
    assert_eq!(drain_resp.status(), StatusCode::OK);
    assert!(ctrl.status().await.unwrap().draining);

    // Enqueue Job 3002 on GitHub while draining -> MUST NOT be claimed or minted a JIT!
    mock_gh.queued_jobs.lock().unwrap().push(json!({
        "id": 3002,
        "name": "blocked-while-draining",
        "status": "queued",
        "labels": ["self-hosted", "linux", "x64"],
        "html_url": "https://github.com/org/repo/3002"
    }));
    tokio::time::sleep(Duration::from_millis(1300)).await;
    assert!(
        !mock_oskit.job_started.lock().unwrap().contains("3002"),
        "draining node MUST NOT claim new job 3002"
    );
    assert_eq!(mock_gh.jit_calls.lock().unwrap().len(), 1);

    // 4. Cancel running Job 3001 via Dashboard API -> VM stopped & removed, budget freed, state=failed("cancelled by operator")!
    let cancel_resp = http
        .post(format!("{dash_base}/api/v1/jobs/ops-node-01/3001/cancel"))
        .bearer_auth(admin_token)
        .send()
        .await
        .unwrap();
    assert_eq!(cancel_resp.status(), StatusCode::OK);

    wait_until(Duration::from_secs(5), || {
        mock_oskit
            .removed_ids
            .lock()
            .unwrap()
            .contains(&"ops-vm-1".to_string())
    })
    .await;
    assert!(
        mock_oskit
            .stopped_ids
            .lock()
            .unwrap()
            .contains(&"ops-vm-1".to_string())
            || mock_oskit
                .killed_ids
                .lock()
                .unwrap()
                .contains(&"ops-vm-1".to_string()),
        "expected stop or kill on cancelled VM"
    );

    // Wait for StateDb & budget release after cancel.
    wait_until_async(Duration::from_secs(5), || {
        let ctrl_c = ctrl.clone();
        async move {
            ctrl_c
                .status()
                .await
                .map(|s| s.budget.allocated_vcpus == 0 && s.jobs.failed == 1)
                .unwrap_or(false)
        }
    })
    .await;
    let jobs_after_cancel = ctrl.jobs(20).await.unwrap();
    let j3001 = jobs_after_cancel
        .iter()
        .find(|j| j.job_id == 3001)
        .expect("job 3001 recorded");
    assert_eq!(j3001.last_error.as_deref(), Some("cancelled by operator"));
    // Cancelling an already finished job returns 404.
    assert_eq!(
        http.post(format!("{dash_base}/api/v1/jobs/ops-node-01/3001/cancel"))
            .bearer_auth(admin_token)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );

    // 5. Manual Pool Warmup on pool with auto_warmup=false!
    assert!(mock_oskit.warmups.lock().unwrap().is_empty());
    assert!(!ctrl.status().await.unwrap().pools[0].warmup_ready);

    // Unknown pool returns 404.
    assert_eq!(
        http.post(format!(
            "{dash_base}/api/v1/nodes/ops-node-01/pools/no-such-pool/warmup"
        ))
        .bearer_auth(admin_token)
        .send()
        .await
        .unwrap()
        .status(),
        StatusCode::NOT_FOUND
    );

    let warm_resp = http
        .post(format!(
            "{dash_base}/api/v1/nodes/ops-node-01/pools/linux-manual/warmup"
        ))
        .bearer_auth(admin_token)
        .send()
        .await
        .unwrap();
    assert_eq!(warm_resp.status(), StatusCode::ACCEPTED);

    wait_until_async(Duration::from_secs(5), || {
        let ctrl_c = ctrl.clone();
        async move {
            ctrl_c
                .status()
                .await
                .map(|s| s.pools[0].warmup_ready)
                .unwrap_or(false)
        }
    })
    .await;
    assert_eq!(mock_oskit.warmups.lock().unwrap().len(), 1);

    // 6. Resume scheduling via Control API -> Job 3002 is immediately picked up and completes!
    assert!(!ctrl.set_draining(false).await.unwrap());
    wait_until(Duration::from_secs(5), || {
        mock_oskit.job_started.lock().unwrap().contains("3002")
    })
    .await;
    mock_gh.queued_jobs.lock().unwrap().clear();
    let gate_3002 = mock_oskit.job_gate.lock().unwrap()["3002"].clone();
    gate_3002.send_replace(true);
    wait_until(Duration::from_secs(5), || {
        mock_oskit
            .removed_ids
            .lock()
            .unwrap()
            .contains(&"ops-vm-2".to_string())
    })
    .await;

    let final_st = ctrl.status().await.unwrap();
    assert!(!final_st.draining);
    assert_eq!(final_st.jobs.completed, 1);
    assert_eq!(final_st.jobs.failed, 1);

    shutdown.notify_waiters();
    let _ = tokio::time::timeout(Duration::from_secs(5), daemon_task).await;
}
