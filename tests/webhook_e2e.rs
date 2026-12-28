use reqwest::Client;
use runnerkit::webhook::{sign_github_payload, webhook_router, WebhookState};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio::sync::Notify;

#[tokio::test]
async fn webhook_hmac_verification_and_instant_wakeup() {
    let secret = "super-secret-key-123".to_string();
    let queue = Arc::new(Mutex::new(VecDeque::new()));
    let notify = Arc::new(Notify::new());

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let state = WebhookState::new(secret.clone(), queue.clone(), notify.clone());
    tokio::spawn(async move {
        let _ = axum::serve(listener, webhook_router(state)).await;
    });

    let http = Client::new();
    let url = format!("http://{addr}/webhook/github");
    let body = serde_json::to_vec(&serde_json::json!({
        "action": "queued",
        "workflow_job": {
            "id": 999111,
            "run_id": 42,
            "name": "build-linux",
            "labels": ["self-hosted", "linux", "x64"],
            "html_url": "https://github.com/org/repo/actions/runs/42"
        },
        "repository": {
            "full_name": "org/repo"
        }
    }))
    .unwrap();

    // 1. Forged signature -> 401 and empty queue.
    let bad = http
        .post(&url)
        .header("X-GitHub-Event", "workflow_job")
        .header(
            "X-Hub-Signature-256",
            "sha256=0000000000000000000000000000000000000000000000000000000000000000",
        )
        .body(body.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(bad.status(), 401);
    assert!(queue.lock().unwrap().is_empty());

    // 2. Missing signature -> 401.
    let missing = http
        .post(&url)
        .header("X-GitHub-Event", "workflow_job")
        .body(body.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(missing.status(), 401);
    assert!(queue.lock().unwrap().is_empty());

    // 3. Valid ping -> 200 without enqueuing.
    let ping_body = br#"{"zen":"keep it simple"}"#;
    let ping_sig = sign_github_payload(secret.as_bytes(), ping_body);
    let ping = http
        .post(&url)
        .header("X-GitHub-Event", "ping")
        .header("X-Hub-Signature-256", ping_sig)
        .body(ping_body.to_vec())
        .send()
        .await
        .unwrap();
    assert_eq!(ping.status(), 200);
    assert!(queue.lock().unwrap().is_empty());

    // 4. Valid workflow_job.queued -> 202 + instant Notify wakeup.
    let waiter_notify = notify.clone();
    let start = Instant::now();
    let waiter = tokio::spawn(async move {
        tokio::time::timeout(Duration::from_secs(2), waiter_notify.notified())
            .await
            .unwrap();
        start.elapsed()
    });
    tokio::task::yield_now().await;

    let good_sig = sign_github_payload(secret.as_bytes(), &body);
    let ok = http
        .post(&url)
        .header("X-GitHub-Event", "workflow_job")
        .header("X-Hub-Signature-256", good_sig)
        .body(body)
        .send()
        .await
        .unwrap();
    assert_eq!(ok.status(), 202);

    let elapsed = waiter.await.unwrap();
    assert!(elapsed < Duration::from_millis(500));
    let queued = queue.lock().unwrap().pop_front().expect("job enqueued");
    assert_eq!(queued.id, 999111);
    assert_eq!(queued.repo, "org/repo");
}
