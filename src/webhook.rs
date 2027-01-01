use crate::config::{GitHubConfig, ScopeMode};
use crate::github::QueuedJob;
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::post;
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::collections::{HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::Notify;

pub const MAX_WEBHOOK_QUEUE_LEN: usize = 256;
const MAX_DELIVERY_DEDUP: usize = 1024;
const DELIVERY_DEDUP_TTL: Duration = Duration::from_secs(600);
const MAX_WEBHOOK_BODY_BYTES: usize = 2 * 1024 * 1024;

/// RFC 2104 HMAC-SHA256 without an extra crate dependency.
pub fn hmac_sha256(key: &[u8], message: &[u8]) -> [u8; 32] {
    const BLOCK_SIZE: usize = 64;
    let mut key_block = [0u8; BLOCK_SIZE];
    if key.len() > BLOCK_SIZE {
        let hashed = Sha256::digest(key);
        key_block[..32].copy_from_slice(&hashed);
    } else {
        key_block[..key.len()].copy_from_slice(key);
    }

    let mut ipad = [0x36u8; BLOCK_SIZE];
    let mut opad = [0x5cu8; BLOCK_SIZE];
    for i in 0..BLOCK_SIZE {
        ipad[i] ^= key_block[i];
        opad[i] ^= key_block[i];
    }

    let mut inner = Sha256::new();
    inner.update(ipad);
    inner.update(message);
    let inner_hash = inner.finalize();

    let mut outer = Sha256::new();
    outer.update(opad);
    outer.update(inner_hash);
    let outer_hash = outer.finalize();

    let mut out = [0u8; 32];
    out.copy_from_slice(&outer_hash);
    out
}

/// Constant-time equality comparison to avoid timing side channels.
pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

pub fn verify_github_signature(secret: &[u8], header_value: &str, body: &[u8]) -> bool {
    let Some(hex_sig) = header_value.trim().strip_prefix("sha256=") else {
        return false;
    };
    let Ok(provided) = hex::decode(hex_sig) else {
        return false;
    };
    if provided.len() != 32 {
        return false;
    }
    let expected = hmac_sha256(secret, body);
    constant_time_eq(&expected, &provided)
}

pub fn sign_github_payload(secret: &[u8], body: &[u8]) -> String {
    let mac = hmac_sha256(secret, body);
    format!("sha256={}", hex::encode(mac))
}

pub type WakeupCallback = Arc<dyn Fn(QueuedJob) + Send + Sync>;

#[derive(Clone, Debug)]
pub struct WebhookRepoFilter {
    pub scope: ScopeMode,
    pub org: Option<String>,
    pub repos: HashSet<String>,
    pub exclude_repos: HashSet<String>,
}

impl WebhookRepoFilter {
    pub fn from_github_config(cfg: &GitHubConfig) -> Self {
        Self {
            scope: cfg.scope.clone(),
            org: cfg
                .org
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(|s| s.to_ascii_lowercase()),
            repos: cfg
                .repos
                .iter()
                .map(|r| r.trim().to_ascii_lowercase())
                .filter(|s| !s.is_empty())
                .collect(),
            exclude_repos: cfg
                .exclude_repos
                .iter()
                .map(|r| r.trim().to_ascii_lowercase())
                .filter(|s| !s.is_empty())
                .collect(),
        }
    }

    pub fn is_excluded(&self, repo_full_name: &str) -> bool {
        let lower = repo_full_name.trim().to_ascii_lowercase();
        lower.is_empty() || self.exclude_repos.contains(&lower)
    }

    pub fn allows(&self, repo_full_name: &str) -> bool {
        let lower = repo_full_name.trim().to_ascii_lowercase();
        if self.is_excluded(&lower) {
            return false;
        }
        match self.scope {
            ScopeMode::All => true,
            ScopeMode::Repos => self.repos.is_empty() || self.repos.contains(&lower),
            ScopeMode::Org => {
                if self.repos.contains(&lower) {
                    return true;
                }
                match &self.org {
                    Some(org) => lower
                        .split_once('/')
                        .map(|(owner, _)| owner == org.as_str())
                        .unwrap_or(false),
                    None => true,
                }
            }
        }
    }
}

#[derive(Default)]
struct DeliveryDedup {
    order: VecDeque<(String, Instant)>,
    seen: HashSet<String>,
}

impl DeliveryDedup {
    fn check_and_insert(&mut self, delivery_id: &str) -> bool {
        let now = Instant::now();
        while let Some((_, ts)) = self.order.front() {
            if now.saturating_duration_since(*ts) > DELIVERY_DEDUP_TTL {
                if let Some((old, _)) = self.order.pop_front() {
                    self.seen.remove(&old);
                }
            } else {
                break;
            }
        }
        if self.seen.contains(delivery_id) {
            return false;
        }
        while self.order.len() >= MAX_DELIVERY_DEDUP {
            if let Some((old, _)) = self.order.pop_front() {
                self.seen.remove(&old);
            }
        }
        self.seen.insert(delivery_id.to_string());
        self.order.push_back((delivery_id.to_string(), now));
        true
    }
}

#[derive(Clone)]
pub struct WebhookState {
    secret: Arc<Vec<u8>>,
    high_prio_queue: Arc<Mutex<VecDeque<QueuedJob>>>,
    notify: Arc<Notify>,
    on_queued: Option<WakeupCallback>,
    repo_filter: Option<WebhookRepoFilter>,
    deliveries: Arc<Mutex<DeliveryDedup>>,
}

impl WebhookState {
    pub fn new(
        secret: String,
        high_prio_queue: Arc<Mutex<VecDeque<QueuedJob>>>,
        notify: Arc<Notify>,
    ) -> Self {
        Self {
            secret: Arc::new(secret.into_bytes()),
            high_prio_queue,
            notify,
            on_queued: None,
            repo_filter: None,
            deliveries: Arc::new(Mutex::new(DeliveryDedup::default())),
        }
    }

    pub fn with_on_queued(mut self, cb: WakeupCallback) -> Self {
        self.on_queued = Some(cb);
        self
    }

    pub fn with_repo_filter(mut self, filter: WebhookRepoFilter) -> Self {
        self.repo_filter = Some(filter);
        self
    }
}

pub fn webhook_router(state: WebhookState) -> Router {
    Router::new()
        .route("/webhook/github", post(handle_github_webhook))
        .layer(DefaultBodyLimit::max(MAX_WEBHOOK_BODY_BYTES))
        .with_state(state)
}

#[derive(Deserialize)]
struct WebhookPayload {
    action: Option<String>,
    workflow_job: Option<WebhookWorkflowJob>,
    repository: Option<WebhookRepo>,
}

#[derive(Deserialize)]
struct WebhookWorkflowJob {
    id: u64,
    #[serde(default)]
    run_id: u64,
    #[serde(default)]
    name: String,
    #[serde(default)]
    labels: Vec<String>,
    #[serde(default)]
    html_url: String,
}

#[derive(Deserialize)]
struct WebhookRepo {
    full_name: String,
}

async fn handle_github_webhook(
    State(state): State<WebhookState>,
    headers: HeaderMap,
    body: Bytes,
) -> impl IntoResponse {
    let sig = headers
        .get("x-hub-signature-256")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !verify_github_signature(&state.secret, sig, &body) {
        tracing::warn!("rejected webhook request with invalid HMAC-SHA256 signature");
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "ok": false, "error": "invalid signature" })),
        );
    }

    let event = headers
        .get("x-github-event")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");

    if event == "ping" {
        return (StatusCode::OK, Json(json!({ "ok": true, "event": "ping" })));
    }

    if event != "workflow_job" {
        return (
            StatusCode::OK,
            Json(json!({ "ok": true, "ignored": true, "event": event })),
        );
    }

    if let Some(delivery_id) = headers
        .get("x-github-delivery")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let mut dedup = state.deliveries.lock().unwrap_or_else(|e| e.into_inner());
        if !dedup.check_and_insert(delivery_id) {
            return (
                StatusCode::OK,
                Json(json!({ "ok": true, "duplicate": true, "delivery": delivery_id })),
            );
        }
    }

    let payload: WebhookPayload = match serde_json::from_slice(&body) {
        Ok(p) => p,
        Err(err) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "ok": false, "error": format!("invalid payload: {err}") })),
            );
        }
    };

    if payload.action.as_deref() != Some("queued") {
        return (
            StatusCode::OK,
            Json(json!({ "ok": true, "ignored": true, "action": payload.action })),
        );
    }

    let (Some(job), Some(repo)) = (payload.workflow_job, payload.repository) else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": "missing workflow_job or repository" })),
        );
    };

    let mut allow_local = true;
    if let Some(filter) = &state.repo_filter {
        if filter.is_excluded(&repo.full_name) {
            return (
                StatusCode::OK,
                Json(json!({ "ok": true, "ignored": true, "reason": "repo_excluded" })),
            );
        }
        allow_local = filter.allows(&repo.full_name);
        if !allow_local && state.on_queued.is_none() {
            return (
                StatusCode::OK,
                Json(json!({ "ok": true, "ignored": true, "reason": "repo_out_of_scope" })),
            );
        }
    }

    let queued = QueuedJob {
        id: job.id,
        run_id: job.run_id,
        repo: repo.full_name,
        name: job.name,
        labels: job.labels,
        html_url: job.html_url,
    };

    if allow_local {
        let mut q = state
            .high_prio_queue
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if q.iter().any(|existing| existing.id == queued.id) {
            return (
                StatusCode::ACCEPTED,
                Json(json!({ "ok": true, "queued": job.id, "duplicate": true })),
            );
        }
        if q.len() >= MAX_WEBHOOK_QUEUE_LEN {
            tracing::warn!(
                "webhook high-priority queue full ({MAX_WEBHOOK_QUEUE_LEN}); rejecting job #{}",
                queued.id
            );
            return (
                StatusCode::TOO_MANY_REQUESTS,
                Json(json!({ "ok": false, "error": "webhook queue full" })),
            );
        }
        q.push_back(queued.clone());
    }

    if let Some(cb) = &state.on_queued {
        cb(queued);
    }
    if allow_local {
        state.notify.notify_one();
    }

    (
        StatusCode::ACCEPTED,
        Json(json!({ "ok": true, "queued": job.id })),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rfc2104_hmac_sha256_vector() {
        // RFC 4231 test case 2: key = "Jefe", data = "what do ya want for nothing?"
        let mac = hmac_sha256(b"Jefe", b"what do ya want for nothing?");
        assert_eq!(
            hex::encode(mac),
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );
    }

    #[test]
    fn verify_signature_accepts_valid_and_rejects_bad() {
        let body = br#"{"action":"queued"}"#;
        let sig = sign_github_payload(b"secret", body);
        assert!(verify_github_signature(b"secret", &sig, body));
        assert!(!verify_github_signature(b"wrong", &sig, body));
        assert!(!verify_github_signature(b"secret", "sha256=deadbeef", body));
        assert!(!verify_github_signature(b"secret", "", body));
    }

    #[tokio::test]
    async fn webhook_dedup_scope_filter_and_queue_cap() {
        use tokio::net::TcpListener;

        let secret = "wh-sec".to_string();
        let queue = Arc::new(Mutex::new(VecDeque::new()));
        let notify = Arc::new(Notify::new());
        let filter = WebhookRepoFilter::from_github_config(&GitHubConfig {
            scope: ScopeMode::Org,
            org: Some("acme".into()),
            exclude_repos: vec!["acme/blocked".into()],
            ..Default::default()
        });
        let state =
            WebhookState::new(secret.clone(), queue.clone(), notify).with_repo_filter(filter);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, webhook_router(state)).await;
        });

        let client = reqwest::Client::new();
        let url = format!("http://{addr}/webhook/github");
        let send_job = |id: u64, repo: &str, delivery: &str| {
            let client = client.clone();
            let url = url.clone();
            let secret = secret.clone();
            let delivery = delivery.to_string();
            let body = serde_json::to_vec(&json!({
                "action": "queued",
                "workflow_job": { "id": id, "run_id": 1, "name": "b", "labels": ["self-hosted"] },
                "repository": { "full_name": repo }
            }))
            .unwrap();
            let sig = sign_github_payload(secret.as_bytes(), &body);
            async move {
                client
                    .post(&url)
                    .header("X-GitHub-Event", "workflow_job")
                    .header("X-GitHub-Delivery", delivery)
                    .header("X-Hub-Signature-256", sig)
                    .body(body)
                    .send()
                    .await
                    .unwrap()
            }
        };

        // Excluded repo and out-of-org repo are ignored (200 OK, not enqueued).
        assert_eq!(
            send_job(1, "acme/blocked", "d-1").await.status(),
            StatusCode::OK
        );
        assert_eq!(
            send_job(2, "other/repo", "d-2").await.status(),
            StatusCode::OK
        );
        assert!(queue.lock().unwrap().is_empty());

        // Valid org repo enqueues once; duplicate delivery ID and duplicate job ID don't duplicate.
        assert_eq!(
            send_job(10, "acme/app", "d-10").await.status(),
            StatusCode::ACCEPTED
        );
        assert_eq!(
            send_job(10, "acme/app", "d-10").await.status(),
            StatusCode::OK
        );
        assert_eq!(
            send_job(10, "acme/app", "d-10-retry").await.status(),
            StatusCode::ACCEPTED
        );
        assert_eq!(queue.lock().unwrap().len(), 1);

        // Fill queue to MAX_WEBHOOK_QUEUE_LEN -> next job gets 429 Too Many Requests.
        for id in 100..(100 + MAX_WEBHOOK_QUEUE_LEN as u64 - 1) {
            queue.lock().unwrap().push_back(QueuedJob {
                id,
                run_id: 1,
                repo: "acme/app".into(),
                name: "fill".into(),
                labels: vec!["self-hosted".into()],
                html_url: String::new(),
            });
        }
        assert_eq!(
            send_job(9999, "acme/app", "d-overflow").await.status(),
            StatusCode::TOO_MANY_REQUESTS
        );
    }
}
