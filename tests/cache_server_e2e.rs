use base64::Engine as _;
use reqwest::Client;
use runnerkit::cache_server::{cache_router, CacheServerState};
use runnerkit::statedb::StateDb;
use serde_json::{json, Value};
use std::path::PathBuf;
use tokio::net::TcpListener;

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

async fn start_cache_server(max_bytes: u64) -> (String, CacheServerState, TempDir) {
    let dir = TempDir::new("cache-e2e");
    let db = StateDb::open(&dir.0.join("state.db")).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base_url = format!("http://{addr}");
    let state = CacheServerState::new(db, dir.0.join("actions-cache"), 1, base_url.clone())
        .unwrap()
        .with_max_bytes(max_bytes);
    let router = cache_router(state.clone());
    tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    (base_url, state, dir)
}

#[tokio::test]
async fn v1_rest_out_of_order_chunks_prefix_restore_and_lru_eviction() {
    // Allow ~25 bytes so 3 entries of 10 bytes trigger LRU eviction.
    let (base, state, _dir) = start_cache_server(25).await;
    let http = Client::new();

    // 1. Reserve cache A (10 bytes: "0123456789") and upload out-of-order.
    let res = http
        .post(format!("{base}/_apis/artifactcache/caches"))
        .json(&json!({ "key": "cargo-linux-v1-aaa", "version": "ver1" }))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    let body: Value = res.json().await.unwrap();
    let id_a = body["cacheId"].as_u64().unwrap();

    // Send chunk 2 (bytes 5-9) BEFORE chunk 1 (bytes 0-4) concurrently.
    let (r2, r1) = tokio::join!(
        http.patch(format!("{base}/_apis/artifactcache/caches/{id_a}"))
            .header("Content-Range", "bytes 5-9/*")
            .body("56789")
            .send(),
        http.patch(format!("{base}/_apis/artifactcache/caches/{id_a}"))
            .header("Content-Range", "bytes 0-4/*")
            .body("01234")
            .send()
    );
    assert_eq!(r2.unwrap().status(), 204);
    assert_eq!(r1.unwrap().status(), 204);

    let commit = http
        .post(format!("{base}/_apis/artifactcache/caches/{id_a}"))
        .json(&json!({ "size": 10 }))
        .send()
        .await
        .unwrap();
    assert_eq!(commit.status(), 204);

    // 2. Reserve + upload cache B (10 bytes) -> total 20 bytes <= 25.
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    let id_b: u64 = http
        .post(format!("{base}/_apis/artifactcache/caches"))
        .json(&json!({ "key": "cargo-linux-v1-bbb", "version": "ver1" }))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap()["cacheId"]
        .as_u64()
        .unwrap();
    http.patch(format!("{base}/_apis/artifactcache/caches/{id_b}"))
        .header("Content-Range", "bytes 0-9/*")
        .body("bbbbbbbbbb")
        .send()
        .await
        .unwrap();
    http.post(format!("{base}/_apis/artifactcache/caches/{id_b}"))
        .json(&json!({ "size": 10 }))
        .send()
        .await
        .unwrap();

    // 3. Exact miss -> 204
    let miss = http
        .get(format!(
            "{base}/_apis/artifactcache/caches?keys=nonexistent&version=ver1"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(miss.status(), 204);

    // 4. Exact hit on A (bumps A's last_access_ms so B becomes LRU!).
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    let hit_a: Value = http
        .get(format!(
            "{base}/_apis/artifactcache/caches?keys=cargo-linux-v1-aaa&version=ver1"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(hit_a["cacheKey"], "cargo-linux-v1-aaa");
    let loc_a = hit_a["archiveLocation"].as_str().unwrap();
    let downloaded_a = http.get(loc_a).send().await.unwrap().bytes().await.unwrap();
    assert_eq!(downloaded_a.as_ref(), b"0123456789");

    // 5. Prefix restoreKeys hit finds A (or B — B is newer by created_at_ms).
    let prefix_hit: Value = http
        .get(format!(
            "{base}/_apis/artifactcache/caches?keys=cargo-linux-v1-miss,cargo-linux-v1-&version=ver1"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(prefix_hit["cacheKey"], "cargo-linux-v1-bbb");

    // Touch A again right before C is inserted so B is definitely the LRU entry.
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    let _ = http
        .get(format!(
            "{base}/_apis/artifactcache/caches?keys=cargo-linux-v1-aaa&version=ver1"
        ))
        .send()
        .await
        .unwrap();

    // 6. Insert C (10 bytes) -> total 30 > 25, evicts B (oldest last_access_ms)!
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    let id_c: u64 = http
        .post(format!("{base}/_apis/artifactcache/caches"))
        .json(&json!({ "key": "cargo-linux-v1-ccc", "version": "ver1" }))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap()["cacheId"]
        .as_u64()
        .unwrap();
    http.patch(format!("{base}/_apis/artifactcache/caches/{id_c}"))
        .header("Content-Range", "bytes 0-9/*")
        .body("cccccccccc")
        .send()
        .await
        .unwrap();
    http.post(format!("{base}/_apis/artifactcache/caches/{id_c}"))
        .json(&json!({ "size": 10 }))
        .send()
        .await
        .unwrap();

    // B must be evicted; A and C must remain.
    let status_b = http
        .get(format!(
            "{base}/_apis/artifactcache/caches?keys=cargo-linux-v1-bbb&version=ver1"
        ))
        .send()
        .await
        .unwrap()
        .status();
    assert_eq!(status_b, 204);

    let status_a = http
        .get(format!(
            "{base}/_apis/artifactcache/caches?keys=cargo-linux-v1-aaa&version=ver1"
        ))
        .send()
        .await
        .unwrap()
        .status();
    assert_eq!(status_a, 200);

    let st = state.status().unwrap();
    assert_eq!(st.entry_count, 2);
    assert_eq!(st.total_bytes, 20);
    assert!(st.hits >= 4);
    assert!(st.misses >= 2);
}

#[tokio::test]
async fn v2_twirp_json_blocklist_and_protobuf_wire_roundtrip() {
    let (base, _state, _dir) = start_cache_server(1024 * 1024).await;
    let http = Client::new();

    // --- JSON + Azure Block Blob (comp=block + comp=blocklist) ---
    let create: Value = http
        .post(format!(
            "{base}/twirp/github.actions.results.api.v1.CacheService/CreateCacheEntry"
        ))
        .json(&json!({ "key": "node-pnpm-linux-x64-1", "version": "v2hash" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(create["ok"], true);
    let upload_url = create["signed_upload_url"].as_str().unwrap();

    let b1 = base64::engine::general_purpose::STANDARD.encode("block-0001");
    let b2 = base64::engine::general_purpose::STANDARD.encode("block-0002");

    // Upload block 2 before block 1.
    let r2 = http
        .put(format!(
            "{upload_url}?comp=block&blockid={}",
            url_encode_b64(&b2)
        ))
        .body("WORLD!")
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status(), 201);
    let r1 = http
        .put(format!(
            "{upload_url}?comp=block&blockid={}",
            url_encode_b64(&b1)
        ))
        .body("HELLO ")
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status(), 201);

    let xml = format!(
        r#"<?xml version="1.0" encoding="utf-8"?><BlockList><Latest>{b1}</Latest><Latest>{b2}</Latest></BlockList>"#
    );
    let r_list = http
        .put(format!("{upload_url}?comp=blocklist"))
        .body(xml)
        .send()
        .await
        .unwrap();
    assert_eq!(r_list.status(), 201);

    let fin: Value = http
        .post(format!(
            "{base}/twirp/github.actions.results.api.v1.CacheService/FinalizeCacheEntryUpload"
        ))
        .json(&json!({
            "key": "node-pnpm-linux-x64-1",
            "version": "v2hash",
            "size_bytes": 12
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(fin["ok"], true);
    assert!(fin["entry_id"].as_u64().unwrap() >= 1);

    // Lookup with restore_keys prefix fallback.
    let dl: Value = http
        .post(format!(
            "{base}/twirp/github.actions.results.api.v1.CacheService/GetCacheEntryDownloadURL"
        ))
        .json(&json!({
            "key": "node-pnpm-linux-x64-2",
            "restore_keys": ["node-pnpm-linux-x64-"],
            "version": "v2hash"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(dl["ok"], true);
    assert_eq!(dl["matched_key"], "node-pnpm-linux-x64-1");
    let dl_url = dl["signed_download_url"].as_str().unwrap();
    let payload = http
        .get(dl_url)
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(payload.as_ref(), b"HELLO WORLD!");

    // --- Protobuf wire format + direct PUT ---
    let mut create_pb = Vec::new();
    pb_str(&mut create_pb, 2, "pb-key-1");
    pb_str(&mut create_pb, 3, "pb-ver");
    let pb_resp = http
        .post(format!(
            "{base}/twirp/github.actions.results.api.v1.CacheService/CreateCacheEntry"
        ))
        .header("Content-Type", "application/proto")
        .body(create_pb)
        .send()
        .await
        .unwrap();
    assert_eq!(pb_resp.status(), 200);
    let pb_bytes = pb_resp.bytes().await.unwrap();
    let pb_upload_url = extract_pb_string(&pb_bytes, 2).expect("signed_upload_url in proto");

    assert_eq!(
        http.put(&pb_upload_url)
            .body("PROTO-DATA")
            .send()
            .await
            .unwrap()
            .status(),
        201
    );

    let mut fin_pb = Vec::new();
    pb_str(&mut fin_pb, 2, "pb-key-1");
    pb_varint_field(&mut fin_pb, 3, 10);
    pb_str(&mut fin_pb, 4, "pb-ver");
    let fin_bytes = http
        .post(format!(
            "{base}/twirp/github.actions.results.api.v1.CacheService/FinalizeCacheEntryUpload"
        ))
        .header("Content-Type", "application/proto")
        .body(fin_pb)
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert!(!fin_bytes.is_empty());

    let mut get_pb = Vec::new();
    pb_str(&mut get_pb, 2, "pb-key-1");
    pb_str(&mut get_pb, 4, "pb-ver");
    let get_bytes = http
        .post(format!(
            "{base}/twirp/github.actions.results.api.v1.CacheService/GetCacheEntryDownloadURL"
        ))
        .header("Content-Type", "application/proto")
        .body(get_pb)
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let pb_dl_url = extract_pb_string(&get_bytes, 2).expect("signed_download_url in proto");
    let pb_data = http
        .get(pb_dl_url)
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(pb_data.as_ref(), b"PROTO-DATA");
}

fn url_encode_b64(s: &str) -> String {
    s.replace('+', "%2B")
        .replace('/', "%2F")
        .replace('=', "%3D")
}

fn pb_varint(out: &mut Vec<u8>, mut v: u64) {
    loop {
        let b = (v & 0x7f) as u8;
        v >>= 7;
        if v == 0 {
            out.push(b);
            break;
        }
        out.push(b | 0x80);
    }
}

fn pb_varint_field(out: &mut Vec<u8>, field: u64, v: u64) {
    pb_varint(out, field << 3);
    pb_varint(out, v);
}

fn pb_str(out: &mut Vec<u8>, field: u64, s: &str) {
    pb_varint(out, (field << 3) | 2);
    pb_varint(out, s.len() as u64);
    out.extend_from_slice(s.as_bytes());
}

fn extract_pb_string(buf: &[u8], target_field: u64) -> Option<String> {
    let mut pos = 0usize;
    while pos < buf.len() {
        let mut read_vi = || {
            let mut shift = 0;
            let mut out = 0u64;
            while pos < buf.len() {
                let b = buf[pos];
                pos += 1;
                out |= ((b & 0x7f) as u64) << shift;
                if (b & 0x80) == 0 {
                    return Some(out);
                }
                shift += 7;
            }
            None
        };
        let tag = read_vi()?;
        let field = tag >> 3;
        let wt = tag & 7;
        match wt {
            0 => {
                let _ = read_vi()?;
            }
            2 => {
                let len = read_vi()? as usize;
                let slice = &buf[pos..pos + len];
                pos += len;
                if field == target_field {
                    return Some(String::from_utf8_lossy(slice).into_owned());
                }
            }
            _ => return None,
        }
    }
    None
}
