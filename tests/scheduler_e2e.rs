use axum::body::Body;
use axum::extract::{Path, Query, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use futures_util::stream;
use oskit_client::{encode_mux_frame, StreamType};
use runnerkit::budget::HostResources;
use runnerkit::config::{
    GitHubConfig, NodeConfig, PoolConfig, PoolPlatform, RunnerKitConfig, RuntimePaths, ScopeMode,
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

// ---------------------------------------------------------------------------
// Mock GitHub API (tracks ETag 304s, active jobs, and generate-jitconfig calls)
// ---------------------------------------------------------------------------

#[derive(Clone, Default)]
struct MockGitHub {
    queued_jobs: Arc<Mutex<Vec<Value>>>,
    jit_calls: Arc<Mutex<Vec<Value>>>,
    etag_304_count: Arc<Mutex<usize>>,
    runs_requests: Arc<Mutex<usize>>,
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

async fn gh_list_runs(State(st): State<MockGitHub>, headers: HeaderMap) -> Response {
    *st.runs_requests.lock().unwrap() += 1;
    let has_queued = !st.queued_jobs.lock().unwrap().is_empty();
    if !has_queued {
        if let Some(inm) = headers
            .get(header::IF_NONE_MATCH)
            .and_then(|v| v.to_str().ok())
        {
            if inm == "\"idle-etag-1\"" {
                *st.etag_304_count.lock().unwrap() += 1;
                return StatusCode::NOT_MODIFIED.into_response();
            }
        }
        let mut resp = Json(json!({ "workflow_runs": [] })).into_response();
        resp.headers_mut()
            .insert(header::ETAG, HeaderValue::from_static("\"idle-etag-1\""));
        return resp;
    }
    Json(json!({
        "workflow_runs": [{ "id": 100, "status": "queued" }]
    }))
    .into_response()
}

async fn gh_list_jobs(State(st): State<MockGitHub>) -> Response {
    let jobs = st.queued_jobs.lock().unwrap().clone();
    Json(json!({ "jobs": jobs })).into_response()
}

async fn gh_gen_jit(State(st): State<MockGitHub>, Json(body): Json<Value>) -> Response {
    let idx = {
        let mut calls = st.jit_calls.lock().unwrap();
        calls.push(body);
        calls.len()
    };
    Json(json!({ "encoded_jit_config": format!("jit-token-{idx}") })).into_response()
}

// ---------------------------------------------------------------------------
// Mock OSKit Engine API (Docker Engine API v1.48 + /oskit/v1/snapshots/warmup)
// ---------------------------------------------------------------------------

#[derive(Clone, Default)]
struct MockOskit {
    containers: Arc<Mutex<HashMap<String, Value>>>,
    created_requests: Arc<Mutex<Vec<Value>>>,
    volumes_created: Arc<Mutex<Vec<Value>>>,
    removed_ids: Arc<Mutex<Vec<String>>>,
    warmups: Arc<Mutex<Vec<Value>>>,
    pulls: Arc<Mutex<Vec<String>>>,
    job_gate: Arc<Mutex<HashMap<String, watch::Sender<bool>>>>,
    job_started: Arc<Mutex<HashSet<String>>>,
    started_notify: Arc<Notify>,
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
        .route("/v1.48/containers/{id}/logs", get(ok_container_logs))
        .route("/v1.48/containers/{id}/wait", post(ok_wait_container))
        .route("/v1.48/containers/{id}", delete(ok_remove_container))
        .with_state(state)
}

async fn ok_create_volume(State(st): State<MockOskit>, Json(body): Json<Value>) -> Response {
    st.volumes_created.lock().unwrap().push(body.clone());
    let name = body["Name"].as_str().unwrap_or("vol").to_string();
    (
        StatusCode::CREATED,
        Json(json!({
            "Name": name,
            "Driver": body["Driver"],
            "Mountpoint": format!("/var/lib/oskit/volumes/{name}"),
            "Options": body["DriverOpts"],
        })),
    )
        .into_response()
}

async fn ok_pull_image(
    State(st): State<MockOskit>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let from = q.get("fromImage").cloned().unwrap_or_default();
    st.pulls.lock().unwrap().push(from);
    (StatusCode::OK, "{\"status\":\"Pull complete\"}\n").into_response()
}

async fn ok_warmup(State(st): State<MockOskit>, Json(body): Json<Value>) -> Response {
    st.warmups.lock().unwrap().push(body.clone());
    Json(json!({
        "snapshot_id": "snap-001",
        "image": body["image"],
        "cpus": body["cpus"],
        "memory_mib": body["memory_mib"],
        "size_bytes": 1024,
        "created_at": "2026-12-28T00:00:00Z",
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
        format!("vm-{}", *n)
    };
    st.created_requests.lock().unwrap().push(body.clone());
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
    st.started_notify.notify_waiters();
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
        let frame1 = encode_mux_frame(
            StreamType::Stdout,
            format!("booted job {job_id}\n").as_bytes(),
        );
        Ok::<_, std::io::Error>(frame1)
    })
    .chain(stream::once(async move {
        let mut rx = gate_rx;
        while !*rx.borrow() {
            if rx.changed().await.is_err() {
                break;
            }
        }
        let frame2 = encode_mux_frame(StreamType::Stdout, b"finished job cleanly\n");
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

use futures_util::StreamExt;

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

#[tokio::test]
async fn end_to_end_orphan_reap_budget_gate_no_cooldown_and_control_api() {
    let dir = TempDir::new("sched-e2e");
    let paths = RuntimePaths::from_home(&dir.0, None);

    // Seed mock GitHub with 2 queued jobs matching linux-x64.
    let mock_gh = MockGitHub::default();
    *mock_gh.queued_jobs.lock().unwrap() = vec![
        json!({
            "id": 101,
            "name": "build-1",
            "status": "queued",
            "labels": ["self-hosted", "linux", "x64"],
            "html_url": "https://github.com/org/repo/101"
        }),
        json!({
            "id": 102,
            "name": "build-2",
            "status": "queued",
            "labels": ["self-hosted", "linux", "x64"],
            "html_url": "https://github.com/org/repo/102"
        }),
    ];
    let gh_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gh_addr = gh_listener.local_addr().unwrap();
    let gh_clone = mock_gh.clone();
    tokio::spawn(async move {
        let _ = axum::serve(gh_listener, mock_github_router(gh_clone)).await;
    });

    // Seed mock OSKit with 1 orphan VM for THIS node and 1 foreign VM for another node.
    let mock_oskit = MockOskit::default();
    mock_oskit.containers.lock().unwrap().insert(
        "orphan-mine".to_string(),
        json!({
            "Id": "orphan-mine",
            "Labels": {
                "io.runnerkit.managed": "true",
                "io.runnerkit.node": "test-node",
                "io.runnerkit.pool": "linux-fast",
                "io.runnerkit.job_id": "999"
            },
            "State": "running"
        }),
    );
    mock_oskit.containers.lock().unwrap().insert(
        "foreign-node-vm".to_string(),
        json!({
            "Id": "foreign-node-vm",
            "Labels": {
                "io.runnerkit.managed": "true",
                "io.runnerkit.node": "other-node",
            },
            "State": "running"
        }),
    );
    let oskit_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let oskit_addr = oskit_listener.local_addr().unwrap();
    let oskit_clone = mock_oskit.clone();
    tokio::spawn(async move {
        let _ = axum::serve(oskit_listener, mock_oskit_router(oskit_clone)).await;
    });

    let cfg = RunnerKitConfig {
        node: NodeConfig {
            name: "test-node".to_string(),
            oskit_endpoint: Some(format!("http://{oskit_addr}")),
            max_vcpus: 4,
            max_memory_mib: 4096,
            reserve_memory_mib: 1024,
            local_actions_cache_max_gb: 10,
            cache_listen_addr: "127.0.0.1:0".to_string(),
            cache_advertise_host: "host.oskit.internal".to_string(),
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
            webhook_listen_addr: None,
            webhook_secret_env: None,
            runner_group_id: 1,
        },
        dashboard: Default::default(),
        fleet: Default::default(),
        pools: vec![PoolConfig {
            name: "linux-fast".to_string(),
            platform: Some(PoolPlatform::Linux),
            image: "127.0.0.1:5000/oskit/rk-linux-amd64:latest".to_string(),
            labels: vec!["self-hosted".into(), "linux".into(), "x64".into()],
            cpus: 2,
            memory_mib: 2048,
            disk_gb: Some(20),
            max_concurrency: 1,
            toolchain_volume: "rk-toolchain-linux-amd64".to_string(),
            toolchain_size_gb: 32,
            runner_cmd: Some(vec![
                "/bin/custom-runner".into(),
                "--jitconfig".into(),
                "{jit}".into(),
            ]),
            env: HashMap::new(),
            auto_warmup: true,
            standby_count: 0,
            mem_merge: false,
        }],
    };

    let gh_client = GitHubClient::with_token(cfg.github.clone(), "test-token".into()).unwrap();
    let avail_mem = Arc::new(Mutex::new(8192u64));
    let avail_mem_c = avail_mem.clone();
    let probe = Arc::new(move || HostResources {
        total_cpus: 8,
        total_memory_mib: 16384,
        available_memory_mib: *avail_mem_c.lock().unwrap(),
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
    let ctrl = ControlClient::from_endpoint_str(&addrs.control_endpoint).unwrap();

    // 1. Orphan VM reaped, foreign VM preserved, L1 CoW volume created, image pulled & warmed up.
    {
        let removed = mock_oskit.removed_ids.lock().unwrap();
        assert!(removed.contains(&"orphan-mine".to_string()));
        assert!(!removed.contains(&"foreign-node-vm".to_string()));
    }
    assert!(mock_oskit
        .containers
        .lock()
        .unwrap()
        .contains_key("foreign-node-vm"));
    {
        let vols = mock_oskit.volumes_created.lock().unwrap();
        assert_eq!(vols.len(), 1);
        assert_eq!(vols[0]["Name"], "rk-toolchain-linux-amd64");
        assert_eq!(vols[0]["Driver"], "oskit");
        assert_eq!(vols[0]["DriverOpts"]["mode"], "cow");
    }
    assert_eq!(mock_oskit.warmups.lock().unwrap().len(), 1);
    assert_eq!(mock_oskit.pulls.lock().unwrap().len(), 1);

    // 2. Wait until job 101 starts running.
    wait_until(Duration::from_secs(5), || {
        mock_oskit.job_started.lock().unwrap().contains("101")
    })
    .await;

    // Wait briefly so job 102 is also evaluated and held back by pool concurrency (no JIT!).
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert_eq!(
        mock_oskit.job_started.lock().unwrap().len(),
        1,
        "only 1 job should run under max_concurrency=1"
    );
    assert_eq!(
        mock_gh.jit_calls.lock().unwrap().len(),
        1,
        "job 102 MUST NOT call generate-jitconfig while slot is full"
    );

    // Verify container create request invariants (AutoRemove=false, :cow bind, labels, L1+L2 env, runner_cmd).
    {
        let reqs = mock_oskit.created_requests.lock().unwrap();
        let r = &reqs[0];
        assert_eq!(r["HostConfig"]["AutoRemove"], false);
        assert_eq!(
            r["HostConfig"]["Binds"][0],
            "rk-toolchain-linux-amd64:/cache:cow"
        );
        assert_eq!(r["Labels"]["io.oskit.ephemeral"], "true");
        assert_eq!(r["Labels"]["io.runnerkit.managed"], "true");
        assert_eq!(r["Labels"]["io.runnerkit.node"], "test-node");
        assert_eq!(r["Labels"]["io.runnerkit.pool"], "linux-fast");
        assert_eq!(r["Labels"]["io.runnerkit.job_id"], "101");
        let ep = r["Entrypoint"].as_array().unwrap();
        assert_eq!(ep[0], "/bin/custom-runner");
        let cmd = r["Cmd"].as_array().unwrap();
        assert_eq!(cmd[0], "--jitconfig");
        assert_eq!(cmd[1], "jit-token-1");

        let env: Vec<&str> = r["Env"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(Value::as_str)
            .collect();
        for expected in [
            "RUNNER_TOOL_CACHE=/cache/toolcache",
            "CARGO_HOME=/cache/cargo",
            "RUSTUP_HOME=/cache/rustup",
            "GRADLE_USER_HOME=/cache/gradle",
            "GOMODCACHE=/cache/gomod",
            "GOCACHE=/cache/gocache",
            "PNPM_HOME=/cache/pnpm",
            "NPM_CONFIG_CACHE=/cache/npm",
            "SCCACHE_DIR=/cache/sccache",
            "UV_CACHE_DIR=/cache/uv",
            "HOMEBREW_CACHE=/cache/homebrew",
        ] {
            assert!(env.contains(&expected), "missing env {expected} in {env:?}");
        }
        assert!(env
            .iter()
            .any(|e| e.starts_with("ACTIONS_CACHE_URL=http://host.oskit.internal:")));
        assert!(env
            .iter()
            .any(|e| e.starts_with("ACTIONS_RESULTS_URL=http://host.oskit.internal:")));
        assert!(env
            .iter()
            .any(|e| e.starts_with("RUNNERKIT_CACHE_URL=http://host.oskit.internal:")));
        assert!(env.contains(&"ACTIONS_CACHE_SERVICE_V2=True"));
        assert!(env.contains(&"NODE_OPTIONS=--require /tmp/rk-cache-hook.cjs"));
        assert!(env.contains(&"ACTIONS_RUNNER_HOOK_JOB_STARTED=/tmp/rk-job-started.sh"));
        let token_entry = env
            .iter()
            .find_map(|e| e.strip_prefix("ACTIONS_RUNTIME_TOKEN="))
            .expect("ACTIONS_RUNTIME_TOKEN present");
        assert_eq!(
            token_entry.split('.').count(),
            3,
            "ACTIONS_RUNTIME_TOKEN must be a 3-segment JWT: {token_entry}"
        );
        let rk_token_entry = env
            .iter()
            .find_map(|e| e.strip_prefix("RUNNERKIT_CACHE_TOKEN="))
            .expect("RUNNERKIT_CACHE_TOKEN present");
        assert_eq!(token_entry, rk_token_entry);
    }

    // 3. Control status reflects active slot & budget while job 101 runs.
    let st = ctrl.status().await.unwrap();
    assert_eq!(st.node_name, "test-node");
    assert_eq!(st.budget.allocated_vcpus, 2);
    assert_eq!(st.budget.allocated_memory_mib, 2048);
    assert_eq!(st.pools[0].active_slots, 1);
    assert_eq!(st.jobs.waiting_slot, 1);

    // 4. Subscribe to live logs (-f) for job 101, then drop host memory low before releasing 101.
    let ctrl_logs = ctrl.clone();
    let log_reader = tokio::spawn(async move {
        let mut collected = Vec::new();
        ctrl_logs
            .stream_logs(101, true, |chunk| {
                collected.extend_from_slice(chunk);
                Ok(())
            })
            .await
            .unwrap();
        String::from_utf8_lossy(&collected).into_owned()
    });
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Simulate low host memory (< 2048 + 1024) when 101 finishes so 102 stays blocked by HostMemoryLow!
    *avail_mem.lock().unwrap() = 2000;
    let gate_101 = mock_oskit.job_gate.lock().unwrap()["101"].clone();
    gate_101.send_replace(true);

    let logs_101 = tokio::time::timeout(Duration::from_secs(5), log_reader)
        .await
        .unwrap()
        .unwrap();
    assert!(logs_101.contains("booted job 101"), "logs={logs_101:?}");
    assert!(
        logs_101.contains("finished job cleanly"),
        "logs={logs_101:?}"
    );

    // Confirm job 101 completed and job 102 is STILL blocked without calling generate-jitconfig.
    wait_until(Duration::from_secs(3), || {
        mock_oskit
            .removed_ids
            .lock()
            .unwrap()
            .contains(&"vm-1".to_string())
    })
    .await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        mock_gh.jit_calls.lock().unwrap().len(),
        1,
        "HostMemoryLow must prevent generate-jitconfig for job 102"
    );

    // 5. Restore host memory -> job 102 MUST dispatch immediately (NO 300s cooldown!).
    *avail_mem.lock().unwrap() = 8192;
    let t_release = Instant::now();
    // Wait up to 3s (much less than 300s cooldown).
    wait_until(Duration::from_secs(3), || {
        mock_oskit.job_started.lock().unwrap().contains("102")
    })
    .await;
    assert!(t_release.elapsed() < Duration::from_secs(3));
    assert_eq!(mock_gh.jit_calls.lock().unwrap().len(), 2);

    // Finish job 102 and clear mock GitHub queue so idle ETag polling also gets exercised.
    mock_gh.queued_jobs.lock().unwrap().clear();
    let gate_102 = mock_oskit.job_gate.lock().unwrap()["102"].clone();
    gate_102.send_replace(true);

    wait_until(Duration::from_secs(5), || {
        mock_oskit
            .removed_ids
            .lock()
            .unwrap()
            .contains(&"vm-2".to_string())
    })
    .await;

    // Wait for at least one ETag 304 response while idle.
    wait_until(Duration::from_secs(4), || {
        *mock_gh.etag_304_count.lock().unwrap() >= 1
    })
    .await;

    // 6. Verify structured control API endpoints (`status --json`, `jobs --json`).
    let jobs = ctrl.jobs(50).await.unwrap();
    assert_eq!(jobs.len(), 2);
    for j in &jobs {
        assert_eq!(j.exit_code, Some(0));
        assert!(j.vm_boot_ms.is_some());
        assert!(j.duration_ms.is_some());
    }
    let final_st = ctrl.status().await.unwrap();
    assert_eq!(final_st.jobs.completed, 2);
    assert_eq!(final_st.jobs.failed, 0);
    assert_eq!(final_st.budget.allocated_vcpus, 0);
    assert_eq!(final_st.budget.allocated_memory_mib, 0);

    shutdown.notify_waiters();
    let _ = tokio::time::timeout(Duration::from_secs(5), daemon_task)
        .await
        .unwrap();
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
