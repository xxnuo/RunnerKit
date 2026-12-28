use crate::github::QueuedJob;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::post;
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;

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

#[derive(Clone)]
pub struct WebhookState {
    secret: Arc<Vec<u8>>,
    high_prio_queue: Arc<Mutex<VecDeque<QueuedJob>>>,
    notify: Arc<Notify>,
    on_queued: Option<WakeupCallback>,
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
        }
    }

    pub fn with_on_queued(mut self, cb: WakeupCallback) -> Self {
        self.on_queued = Some(cb);
        self
    }
}

pub fn webhook_router(state: WebhookState) -> Router {
    Router::new()
        .route("/webhook/github", post(handle_github_webhook))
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
        return (
            StatusCode::OK,
            Json(json!({ "ok": true, "event": "ping" })),
        );
    }

    if event != "workflow_job" {
        return (
            StatusCode::OK,
            Json(json!({ "ok": true, "ignored": true, "event": event })),
        );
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

    let queued = QueuedJob {
        id: job.id,
        run_id: job.run_id,
        repo: repo.full_name,
        name: job.name,
        labels: job.labels,
        html_url: job.html_url,
    };
    if let Some(cb) = &state.on_queued {
        cb(queued.clone());
    }
    state.high_prio_queue.lock().unwrap().push_back(queued);
    state.notify.notify_one();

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
}
