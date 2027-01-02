use axum::body::Body;
use axum::extract::{Path, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use futures_util::stream::{self, Stream};
use futures_util::StreamExt;
use oskit_client::{encode_mux_frame, StreamType};
use reqwest::Client;
use runnerkit::budget::{BudgetSnapshot, HostResources};
use runnerkit::cache_server::CacheStatus;
use runnerkit::config::{
    DashboardConfig, FleetConfig, FleetRole, GitHubConfig, NodeConfig, PoolConfig, PoolPlatform,
    RunnerKitConfig, RuntimePaths, ScopeMode,
};
use runnerkit::fleet::{FleetPoolSnapshot, NodeHeartbeatPayload};
use runnerkit::github::{GitHubClient, QueuedJob};
use runnerkit::scheduler::{run_daemon_with_hooks, BoundAddrs, RunOptions};
use runnerkit::statedb::{now_ms, JobCounts, JobRecord, JobState};
use runnerkit::webhook::sign_github_payload;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::convert::Infallible;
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

// ---------------------------------------------------------------------------
// Mock GitHub API
// ---------------------------------------------------------------------------

#[derive(Clone, Default)]
struct MockGitHub {
    queued_jobs: Arc<Mutex<Vec<Value>>>,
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
    Json(json!({ "workflow_runs": [{ "id": 500, "status": "queued" }] })).into_response()
}

async fn gh_list_jobs(State(st): State<MockGitHub>) -> Response {
    Json(json!({ "jobs": st.queued_jobs.lock().unwrap().clone() })).into_response()
}

async fn gh_gen_jit() -> Response {
    Json(json!({ "encoded_jit_config": "hub-jit-token" })).into_response()
}

// ---------------------------------------------------------------------------
// Mock OSKit Engine API (live multiplexed logs controlled by watch gate)
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct MockOskit {
    containers: Arc<Mutex<HashMap<String, Value>>>,
    gate_tx: watch::Sender<bool>,
    started: Arc<Mutex<bool>>,
    next_id: Arc<Mutex<u64>>,
}

impl MockOskit {
    fn new() -> Self {
        let (gate_tx, _) = watch::channel(false);
        Self {
            containers: Arc::new(Mutex::new(HashMap::new())),
            gate_tx,
            started: Arc::new(Mutex::new(false)),
            next_id: Arc::new(Mutex::new(0)),
        }
    }
}

fn mock_oskit_router(state: MockOskit) -> Router {
    Router::new()
        .route("/v1.48/volumes/create", post(ok_create_volume))
        .route("/v1.48/images/create", post(ok_pull_image))
        .route("/oskit/v1/snapshots/warmup", post(ok_warmup))
        .route("/v1.48/containers/json", get(ok_list_containers))
        .route("/v1.48/containers/create", post(ok_create_container))
        .route("/v1.48/containers/{id}/start", post(ok_start_container))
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

async fn ok_warmup(Json(body): Json<Value>) -> Response {
    Json(json!({
        "snapshot_id": "snap-hub",
        "image": body["image"],
        "cpus": body["cpus"],
        "memory_mib": body["memory_mib"],
        "size_bytes": 1024,
        "created_at": "2026-12-28T00:00:00Z",
        "reused": true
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
        format!("hub-vm-{}", *n)
    };
    st.containers.lock().unwrap().insert(id.clone(), body);
    (
        StatusCode::CREATED,
        Json(json!({ "Id": id, "Warnings": [] })),
    )
        .into_response()
}

async fn ok_start_container(State(st): State<MockOskit>) -> Response {
    *st.started.lock().unwrap() = true;
    StatusCode::NO_CONTENT.into_response()
}

async fn ok_container_logs(State(st): State<MockOskit>) -> Response {
    let mut gate_rx = st.gate_tx.subscribe();
    let s = stream::once(async move {
        let frame1 = encode_mux_frame(StreamType::Stdout, b"hub-live-line-1: cargo build\n");
        Ok::<_, std::io::Error>(frame1)
    })
    .chain(stream::once(async move {
        while !*gate_rx.borrow() {
            if gate_rx.changed().await.is_err() {
                break;
            }
        }
        let frame2 = encode_mux_frame(StreamType::Stdout, b"hub-live-line-2: build ok\n");
        Ok::<_, std::io::Error>(frame2)
    }));

    let mut resp = Response::new(Body::from_stream(s));
    *resp.status_mut() = StatusCode::OK;
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/vnd.docker.multiplexed-stream"),
    );
    resp
}

async fn ok_wait_container(State(st): State<MockOskit>) -> Response {
    let mut gate_rx = st.gate_tx.subscribe();
    while !*gate_rx.borrow() {
        if gate_rx.changed().await.is_err() {
            break;
        }
    }
    Json(json!({ "StatusCode": 0 })).into_response()
}

async fn ok_remove_container(State(st): State<MockOskit>, Path(id): Path<String>) -> Response {
    st.containers.lock().unwrap().remove(&id);
    StatusCode::NO_CONTENT.into_response()
}

// ---------------------------------------------------------------------------
// Simulated Heterogeneous Worker (darwin/arm64) for Wakeup + Log Proxy tests
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct MockWorker {
    expected_token: String,
    wakeups_received: Arc<Mutex<Vec<QueuedJob>>>,
    wakeup_notify: Arc<Notify>,
}

fn mock_worker_router(state: MockWorker) -> Router {
    Router::new()
        .route("/api/v1/fleet/wakeup", post(wk_wakeup))
        .route("/api/v1/local/jobs/{job_id}/logs", get(wk_logs_static))
        .route("/api/v1/local/jobs/{job_id}/logs/stream", get(wk_logs_sse))
        .with_state(state)
}

fn auth_matches(headers: &HeaderMap, expected: &str) -> bool {
    headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "))
        .map(|tok| tok == expected)
        .unwrap_or(false)
}

async fn wk_wakeup(
    State(st): State<MockWorker>,
    headers: HeaderMap,
    Json(job): Json<QueuedJob>,
) -> Response {
    if !auth_matches(&headers, &st.expected_token) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let jid = job.id;
    st.wakeups_received.lock().unwrap().push(job);
    st.wakeup_notify.notify_one();
    (
        StatusCode::ACCEPTED,
        Json(json!({ "ok": true, "queued": jid })),
    )
        .into_response()
}

async fn wk_logs_static(
    State(st): State<MockWorker>,
    headers: HeaderMap,
    Path(job_id): Path<u64>,
) -> Response {
    if !auth_matches(&headers, &st.expected_token) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    (
        StatusCode::OK,
        format!("remote-mac-line-1 job={job_id}\nremote-mac-line-2 done\n"),
    )
        .into_response()
}

async fn wk_logs_sse(
    State(st): State<MockWorker>,
    headers: HeaderMap,
    Path(job_id): Path<u64>,
) -> Response {
    if !auth_matches(&headers, &st.expected_token) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let items: Vec<Event> = vec![
        Event::default().event("log").data(
            json!({ "offset": 24, "line": format!("remote-sse-1 job={job_id}\n") }).to_string(),
        ),
        Event::default()
            .event("log")
            .data(json!({ "offset": 48, "line": "remote-sse-2 swift build ok\n" }).to_string()),
        Event::default()
            .event("done")
            .data(json!({ "eof": true }).to_string()),
    ];
    let s: std::pin::Pin<Box<dyn Stream<Item = Result<Event, Infallible>> + Send>> =
        Box::pin(stream::iter(items.into_iter().map(Ok)));
    Sse::new(s).keep_alive(KeepAlive::default()).into_response()
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn contains_emoji(text: &str) -> bool {
    text.chars().any(|c| {
        let u = c as u32;
        (0x1F300..=0x1FAFF).contains(&u)
            || (0x2600..=0x27BF).contains(&u)
            || (0xFE00..=0xFE0F).contains(&u)
            || u == 0x200D
            || u == 0x23F0
            || u == 0x231A
            || u == 0x231B
    })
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

async fn read_sse_until(
    resp: reqwest::Response,
    timeout: Duration,
    mut stop: impl FnMut(&str) -> bool,
) -> String {
    let mut collected = String::new();
    let mut byte_stream = resp.bytes_stream();
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        let remaining = deadline.saturating_duration_since(Instant::now());
        match tokio::time::timeout(remaining, byte_stream.next()).await {
            Ok(Some(Ok(chunk))) => {
                collected.push_str(&String::from_utf8_lossy(&chunk));
                if stop(&collected) {
                    return collected;
                }
            }
            Ok(Some(Err(err))) => panic!("SSE stream error: {err}"),
            Ok(None) | Err(_) => break,
        }
    }
    collected
}

#[tokio::test]
async fn fleet_hub_worker_auth_aggregation_sse_logs_and_cache_prune() {
    let dir = TempDir::new("fleet-dash-e2e");
    let paths = RuntimePaths::from_home(&dir.0, None);

    // Unique env var names avoid cross-test interference.
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let fleet_env = format!("RK_TEST_FLEET_TOKEN_{suffix}");
    let admin_env = format!("RK_TEST_ADMIN_TOKEN_{suffix}");
    let wh_env = format!("RK_TEST_WH_SECRET_{suffix}");
    let fleet_token = "fleet-secret-token-xyz";
    let admin_token = "dash-admin-token-abc";
    let wh_secret = "webhook-secret-999";
    std::env::set_var(&fleet_env, fleet_token);
    std::env::set_var(&admin_env, admin_token);
    std::env::set_var(&wh_env, wh_secret);

    // 1. Start mock GitHub with a local linux/amd64 queued job.
    let mock_gh = MockGitHub::default();
    *mock_gh.queued_jobs.lock().unwrap() = vec![json!({
        "id": 9001,
        "name": "linux-build",
        "status": "queued",
        "labels": ["self-hosted", "linux", "x64"],
        "html_url": "https://github.com/org/repo/9001"
    })];
    let gh_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gh_addr = gh_listener.local_addr().unwrap();
    let gh_state = mock_gh.clone();
    tokio::spawn(async move {
        let _ = axum::serve(gh_listener, mock_github_router(gh_state)).await;
    });

    // 2. Start mock OSKit API for the Hub's local linux/amd64 pool.
    let mock_oskit = MockOskit::new();
    let oskit_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let oskit_addr = oskit_listener.local_addr().unwrap();
    let oskit_state = mock_oskit.clone();
    tokio::spawn(async move {
        let _ = axum::serve(oskit_listener, mock_oskit_router(oskit_state)).await;
    });

    // 3. Start simulated heterogeneous darwin/arm64 Worker endpoint.
    let mock_worker = MockWorker {
        expected_token: fleet_token.to_string(),
        wakeups_received: Arc::new(Mutex::new(Vec::new())),
        wakeup_notify: Arc::new(Notify::new()),
    };
    let wk_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let wk_addr = wk_listener.local_addr().unwrap();
    let wk_state = mock_worker.clone();
    tokio::spawn(async move {
        let _ = axum::serve(wk_listener, mock_worker_router(wk_state)).await;
    });

    // 4. Start real Hub node with Dashboard + Webhook + Fleet Token + Admin Token.
    let cfg = RunnerKitConfig {
        node: NodeConfig {
            name: "hub-linux-01".to_string(),
            oskit_endpoint: Some(format!("http://{oskit_addr}")),
            max_vcpus: 8,
            max_memory_mib: 16384,
            reserve_memory_mib: 1024,
            local_actions_cache_max_gb: 10,
            cache_listen_addr: "127.0.0.1:0".to_string(),
            cache_advertise_host: "127.0.0.1".to_string(),
            cache_auth_token_env: None,
            cache_pull_through: true,
            control_addr: None,
            storage_reclaim_interval_secs: 0,
        },
        github: GitHubConfig {
            scope: ScopeMode::Repos,
            org: None,
            repos: vec!["org/repo".to_string()],
            exclude_repos: vec![],
            recent_repos: 10,
            include_orgs: false,
            poll_interval_secs: 1,
            poll_concurrency: 4,
            token_env: None,
            token_file: None,
            gh_cli: false,
            api_base_url: Some(format!("http://{gh_addr}")),
            webhook_listen_addr: Some("127.0.0.1:0".to_string()),
            webhook_secret_env: Some(wh_env.clone()),
            runner_group_id: 1,
        },
        dashboard: DashboardConfig {
            enabled: true,
            listen_addr: "127.0.0.1:0".to_string(),
            auth_token_env: Some(admin_env.clone()),
            auth_read: false,
        },
        fleet: FleetConfig {
            role: FleetRole::Hub,
            hub_url: None,
            advertise_url: None,
            token_env: Some(fleet_env.clone()),
            heartbeat_interval_secs: 2,
            node_ttl_secs: 15,
        },
        pools: vec![PoolConfig {
            name: "linux-x64-fast".to_string(),
            platform: Some(PoolPlatform::Linux),
            image: "127.0.0.1:5000/oskit/rk-linux-amd64:latest".to_string(),
            labels: vec!["self-hosted".into(), "linux".into(), "x64".into()],
            cpus: 2,
            memory_mib: 2048,
            disk_gb: None,
            max_concurrency: 2,
            toolchain_volume: "rk-toolchain-linux".to_string(),
            toolchain_size_gb: 32,
            runner_cmd: None,
            env: HashMap::new(),
            auto_warmup: true,
            standby_count: 0,
            mem_merge: false,
        }],
    };

    let gh_client = GitHubClient::with_token(cfg.github.clone(), "gh-tok".into()).unwrap();
    let probe = Arc::new(|| HostResources {
        total_cpus: 16,
        total_memory_mib: 32768,
        available_memory_mib: 24576,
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
    let dash_base = format!("http://{}", addrs.dashboard_addr.expect("dashboard addr"));
    let cache_base = format!("http://{}", addrs.cache_addr);
    let wh_base = format!("http://{}", addrs.webhook_addr.expect("webhook addr"));
    let http = Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();
    let sse_http = Client::builder()
        .connect_timeout(Duration::from_secs(5))
        .build()
        .unwrap();

    // Wait until Hub starts local job 9001 and keeps it alive via gate_tx.
    wait_until(Duration::from_secs(5), || {
        *mock_oskit.started.lock().unwrap()
    })
    .await;

    // 5. Verify HTML dashboard: Kiri dark tokens, Chinese text, security headers, zero CDN, zero Emoji.
    let html_resp = http.get(format!("{dash_base}/")).send().await.unwrap();
    assert_eq!(html_resp.status(), 200);
    assert_eq!(
        html_resp
            .headers()
            .get("x-content-type-options")
            .and_then(|v| v.to_str().ok()),
        Some("nosniff")
    );
    assert_eq!(
        html_resp
            .headers()
            .get("x-frame-options")
            .and_then(|v| v.to_str().ok()),
        Some("DENY")
    );
    assert!(html_resp
        .headers()
        .get(header::CONTENT_TYPE)
        .unwrap()
        .to_str()
        .unwrap()
        .contains("text/html"));
    let html = html_resp.text().await.unwrap();
    for expected in [
        "--bg:#0F1419",
        "--rail:#131920",
        "--surface:#171E26",
        "--ember:#E0B420",
        "--moss:#5CC99A",
        "--bad:#F28B82",
        "Cascadia Mono",
        "集群总览",
        "算力节点与构建池",
        "构建任务与终端",
        "双层缓存中心",
        "/api/v1/events/stream",
        "/logs/stream",
    ] {
        assert!(
            html.contains(expected),
            "dashboard HTML missing {expected:?}"
        );
    }
    assert!(
        !html.contains("https://cdn"),
        "dashboard must not reference external CDNs"
    );
    assert!(
        !html.contains("http://cdn"),
        "dashboard must not reference external CDNs"
    );
    assert!(
        !contains_emoji(&html),
        "dashboard HTML must not contain any emoji"
    );

    // 6. Verify Fleet heartbeat authentication: missing & forged tokens return 401.
    let worker_hb = NodeHeartbeatPayload {
        node_name: "mac-studio-arm64".to_string(),
        role: FleetRole::Worker,
        host_os: "darwin".to_string(),
        host_arch: "arm64".to_string(),
        version: "0.2.0".to_string(),
        uptime_secs: 120,
        advertise_url: Some(format!("http://{wk_addr}")),
        budget: BudgetSnapshot {
            max_vcpus: 12,
            allocated_vcpus: 4,
            max_memory_mib: 24576,
            allocated_memory_mib: 8192,
            reserve_memory_mib: 2048,
            host: HostResources {
                total_cpus: 16,
                total_memory_mib: 65536,
                available_memory_mib: 40960,
            },
            pool_active: HashMap::from([("macos-arm64-xcode".to_string(), 1)]),
        },
        pools: vec![FleetPoolSnapshot {
            name: "macos-arm64-xcode".to_string(),
            platform: "macos".to_string(),
            oci_platform: "darwin/arm64".to_string(),
            image: "127.0.0.1:5000/oskit/rk-macos-arm64:latest".to_string(),
            labels: vec![
                "self-hosted".into(),
                "macos".into(),
                "darwin".into(),
                "arm64".into(),
            ],
            cpus: 4,
            memory_mib: 8192,
            active_slots: 1,
            max_concurrency: 2,
            toolchain_volume: "rk-toolchain-macos".to_string(),
            auto_warmup: true,
            warmup_ready: true,
            warmup_error: None,
        }],
        job_counts: JobCounts {
            total: 3,
            running: 1,
            dispatched: 0,
            waiting_slot: 0,
            retrying: 0,
            completed: 2,
            failed: 0,
        },
        recent_jobs: vec![JobRecord {
            job_id: 7777,
            run_id: 12,
            repo: "org/ios-app".to_string(),
            name: "swift-release".to_string(),
            labels: vec!["self-hosted".into(), "macos".into(), "arm64".into()],
            html_url: String::new(),
            pool: "macos-arm64-xcode".to_string(),
            container_id: Some("vz-01".to_string()),
            runner_name: Some("rk-mac-7777".to_string()),
            state: JobState::Running,
            discovered_at_ms: now_ms() - 500,
            jit_issued_at_ms: Some(now_ms() - 450),
            vm_started_at_ms: Some(now_ms() - 250),
            finished_at_ms: None,
            vm_boot_ms: Some(180),
            duration_ms: None,
            exit_code: None,
            log_path: None,
            last_error: None,
            retry_count: 0,
            next_retry_at_ms: None,
        }],
        cache: CacheStatus {
            root_dir: "/cache".to_string(),
            max_gb: 40,
            max_bytes: 40 * 1024 * 1024 * 1024,
            total_bytes: 2048,
            entry_count: 4,
            hits: 9,
            misses: 1,
            hit_rate: 0.9,
            bytes_served: 10240,
            bytes_stored: 4096,
            upstream_hits: 0,
            upstream_bytes_fetched: 0,
        },
        draining: false,
        sent_at_ms: now_ms(),
    };

    let no_tok = http
        .post(format!("{dash_base}/api/v1/fleet/heartbeat"))
        .json(&worker_hb)
        .send()
        .await
        .unwrap();
    assert_eq!(no_tok.status(), 401);

    let bad_tok = http
        .post(format!("{dash_base}/api/v1/fleet/heartbeat"))
        .bearer_auth("wrong-token")
        .json(&worker_hb)
        .send()
        .await
        .unwrap();
    assert_eq!(bad_tok.status(), 401);

    let ok_hb = http
        .post(format!("{dash_base}/api/v1/fleet/heartbeat"))
        .bearer_auth(fleet_token)
        .json(&worker_hb)
        .send()
        .await
        .unwrap();
    assert_eq!(ok_hb.status(), 200);

    // 7. Verify /api/v1/overview and /api/v1/nodes aggregate Hub + Worker.
    let ov: Value = http
        .get(format!("{dash_base}/api/v1/overview"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ov["summary"]["total_nodes"], 2);
    assert_eq!(ov["summary"]["online_nodes"], 2);
    assert_eq!(ov["summary"]["total_vcpus"], 20); // 8 + 12
    assert_eq!(ov["summary"]["total_memory_mib"], 40960); // 16384 + 24576
    let plat_names: Vec<&str> = ov["summary"]["platforms"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|p| p["platform"].as_str())
        .collect();
    assert!(plat_names.contains(&"linux/amd64"), "plats={plat_names:?}");
    assert!(plat_names.contains(&"darwin/arm64"), "plats={plat_names:?}");

    let nodes: Vec<Value> = http
        .get(format!("{dash_base}/api/v1/nodes"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(nodes.len(), 2);

    // 8. Verify Hub webhook pushes instant wakeup to matching darwin/arm64 Worker.
    let wh_body = serde_json::to_vec(&json!({
        "action": "queued",
        "workflow_job": {
            "id": 8888,
            "run_id": 99,
            "name": "xcode-archive",
            "labels": ["self-hosted", "macos", "arm64"],
            "html_url": "https://github.com/org/ios-app/8888"
        },
        "repository": { "full_name": "org/ios-app" }
    }))
    .unwrap();
    let wh_sig = sign_github_payload(wh_secret.as_bytes(), &wh_body);
    let wh_resp = http
        .post(format!("{wh_base}/webhook/github"))
        .header("X-GitHub-Event", "workflow_job")
        .header("X-Hub-Signature-256", wh_sig)
        .body(wh_body)
        .send()
        .await
        .unwrap();
    assert_eq!(wh_resp.status(), 202);
    wait_until(Duration::from_secs(3), || {
        mock_worker
            .wakeups_received
            .lock()
            .unwrap()
            .iter()
            .any(|j| j.id == 8888)
    })
    .await;

    // 9. Verify SSE global telemetry stream (/api/v1/events/stream).
    let events_resp = sse_http
        .get(format!("{dash_base}/api/v1/events/stream"))
        .send()
        .await
        .unwrap();
    assert_eq!(events_resp.status(), 200);
    let events_text = read_sse_until(events_resp, Duration::from_secs(4), |s| {
        s.contains("event: overview") && s.contains("mac-studio-arm64")
    })
    .await;
    assert!(
        events_text.contains("event: overview"),
        "sse={events_text:?}"
    );
    assert!(events_text.contains("hub-linux-01"));
    assert!(events_text.contains("mac-studio-arm64"));

    // 10. Verify local live SSE log stream while job 9001 is STILL RUNNING.
    let local_sse_resp = sse_http
        .get(format!(
            "{dash_base}/api/v1/jobs/hub-linux-01/9001/logs/stream"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(local_sse_resp.status(), 200);
    let gate_tx = mock_oskit.gate_tx.clone();
    let log_reader = tokio::spawn(async move {
        read_sse_until(local_sse_resp, Duration::from_secs(5), |s| {
            s.contains("hub-live-line-2: build ok") && s.contains("event: done")
        })
        .await
    });
    tokio::time::sleep(Duration::from_millis(150)).await;
    mock_gh.queued_jobs.lock().unwrap().clear();
    gate_tx.send_replace(true);
    let local_sse_text = log_reader.await.unwrap();
    assert!(
        local_sse_text.contains("hub-live-line-1: cargo build"),
        "local_sse={local_sse_text:?}"
    );
    assert!(
        local_sse_text.contains("hub-live-line-2: build ok"),
        "local_sse={local_sse_text:?}"
    );
    assert!(local_sse_text.contains("event: done"));

    // 11. Verify cross-node static & SSE log proxy from Hub -> Worker.
    let remote_static = http
        .get(format!(
            "{dash_base}/api/v1/jobs/mac-studio-arm64/7777/logs"
        ))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(remote_static.contains("remote-mac-line-1 job=7777"));

    let remote_sse_resp = sse_http
        .get(format!(
            "{dash_base}/api/v1/jobs/mac-studio-arm64/7777/logs/stream"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(remote_sse_resp.status(), 200);
    let remote_sse_text = read_sse_until(remote_sse_resp, Duration::from_secs(4), |s| {
        s.contains("remote-sse-2 swift build ok") && s.contains("event: done")
    })
    .await;
    assert!(
        remote_sse_text.contains("remote-sse-1 job=7777"),
        "remote_sse={remote_sse_text:?}"
    );
    assert!(remote_sse_text.contains("remote-sse-2 swift build ok"));

    // 12. Verify daemon L2 cache enforces JWT auth and POST /api/v1/cache/prune admin auth & real eviction.
    let cache_jwt = addrs
        .cache_token
        .as_deref()
        .expect("daemon mints cache JWT");
    assert_eq!(
        http.post(format!("{cache_base}/_apis/artifactcache/caches"))
            .json(&json!({ "key": "cargo-prune-test", "version": "v1" }))
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    let cid: u64 = http
        .post(format!("{cache_base}/_apis/artifactcache/caches"))
        .bearer_auth(cache_jwt)
        .json(&json!({ "key": "cargo-prune-test", "version": "v1" }))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap()["cacheId"]
        .as_u64()
        .unwrap();
    http.patch(format!("{cache_base}/_apis/artifactcache/caches/{cid}"))
        .bearer_auth(cache_jwt)
        .header("Content-Range", "bytes 0-15/*")
        .body("0123456789abcdef")
        .send()
        .await
        .unwrap();
    http.post(format!("{cache_base}/_apis/artifactcache/caches/{cid}"))
        .bearer_auth(cache_jwt)
        .json(&json!({ "size": 16 }))
        .send()
        .await
        .unwrap();

    // Unauthenticated & wrong token -> 401.
    assert_eq!(
        http.post(format!("{dash_base}/api/v1/cache/prune"))
            .json(&json!({ "max_gb": 0 }))
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    assert_eq!(
        http.post(format!("{dash_base}/api/v1/cache/prune"))
            .header("X-RunnerKit-Token", "bad")
            .json(&json!({ "max_gb": 0 }))
            .send()
            .await
            .unwrap()
            .status(),
        401
    );

    // Valid Bearer token -> evicts the 16-byte entry.
    let prune_res: Value = http
        .post(format!("{dash_base}/api/v1/cache/prune"))
        .bearer_auth(admin_token)
        .json(&json!({ "max_gb": 0 }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(prune_res["evicted_entries"], 1);
    assert_eq!(prune_res["freed_bytes"], 16);

    let cache_summary: Value = http
        .get(format!("{dash_base}/api/v1/cache"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    // Global cache total reflects remaining remote worker cache (2048 B), local hub is 0 B.
    let hub_cache = cache_summary["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|n| n["node_name"] == "hub-linux-01")
        .unwrap();
    assert_eq!(hub_cache["total_bytes"], 0);

    std::env::remove_var(&fleet_env);
    std::env::remove_var(&admin_env);
    std::env::remove_var(&wh_env);
    shutdown.notify_waiters();
    let _ = tokio::time::timeout(Duration::from_secs(5), daemon_task)
        .await
        .unwrap();
}
