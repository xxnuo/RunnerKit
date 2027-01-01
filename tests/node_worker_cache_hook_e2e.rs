use runnerkit::cache_server::{cache_router, CacheServerState};
use runnerkit::config::PoolPlatform;
use runnerkit::oskit_runner::{
    build_cache_env, build_cache_hooks_tar, merge_node_options, mint_runtime_jwt,
};
use runnerkit::statedb::StateDb;
use std::path::PathBuf;
use tokio::net::TcpListener;
use tokio::process::Command;

struct TempDir(PathBuf);

impl TempDir {
    fn new(prefix: &str) -> Self {
        let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join(".tmp")
            .join(format!("{prefix}-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

async fn start_cache_server() -> (String, CacheServerState, TempDir) {
    let dir = TempDir::new("node-hook-e2e");
    let db = StateDb::open(&dir.0.join("state.db")).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base_url = format!("http://{addr}");
    let state = CacheServerState::new(db, dir.0.join("actions-cache"), 1, base_url.clone())
        .unwrap()
        .with_max_bytes(64 * 1024 * 1024);
    let router = cache_router(state.clone());
    tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    (base_url, state, dir)
}

#[tokio::test]
async fn node_runner_worker_env_clobber_intercept_and_twirp_v2_json_roundtrip() {
    let (base_url, state, dir) = start_cache_server().await;

    // Unpack generated hook archive into a whitespace-free directory.
    let hooks_dir = dir.0.join("hooks");
    oskit_client::archive::unpack_tar_to_dir(
        bytes::Bytes::from(build_cache_hooks_tar(PoolPlatform::Linux)),
        &hooks_dir,
    )
    .await
    .unwrap();
    let hook_cjs = hooks_dir.join("rk-cache-hook.cjs");
    let job_hook_sh = hooks_dir.join("rk-job-started.sh");
    assert!(hook_cjs.is_file());
    assert!(job_hook_sh.is_file());

    let jwt = mint_runtime_jwt();
    let mut container_env = build_cache_env(PoolPlatform::Linux, &base_url, &jwt);
    // Simulate a pool that already defines NODE_OPTIONS; RunnerKit must append rather than clobber.
    container_env.insert(
        "NODE_OPTIONS".to_string(),
        merge_node_options(Some("--no-warnings"), &hook_cjs.to_string_lossy()),
    );

    // Verify job-started shell hook writes RUNNERKIT_CACHE_URL to $GITHUB_ENV.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&job_hook_sh, std::fs::Permissions::from_mode(0o755)).unwrap();
        let gh_env_file = dir.0.join("github_env.txt");
        let st = Command::new("/bin/sh")
            .arg(&job_hook_sh)
            .env("RUNNERKIT_CACHE_URL", &container_env["RUNNERKIT_CACHE_URL"])
            .env("GITHUB_ENV", &gh_env_file)
            .status()
            .await
            .unwrap();
        assert!(st.success());
        let gh_env_content = std::fs::read_to_string(&gh_env_file).unwrap();
        assert_eq!(
            gh_env_content.trim(),
            format!("RUNNERKIT_CACHE_URL={}/", base_url)
        );
    }

    // Write simulated `Runner.Worker` parent script and `@actions/cache` v4 Twirp JSON step script.
    let worker_js = dir.0.join("fake-runner-worker.cjs");
    let step_js = dir.0.join("fake-actions-cache-v4-json.cjs");

    std::fs::write(
        &worker_js,
        r#"'use strict';
const { spawnSync } = require('node:child_process');

// Simulate official GitHub Runner.Worker overwriting step env with cloud PlanEnvironment!
const stepEnv = Object.assign({}, process.env, {
  ACTIONS_CACHE_URL: 'https://results-receiver.actions.githubusercontent.com/',
  ACTIONS_RESULTS_URL: 'https://results-receiver.actions.githubusercontent.com/',
  ACTIONS_RUNTIME_TOKEN: 'cloud-plan-fake-token-without-jwt-segments',
});

const res = spawnSync(process.execPath, [process.argv[2], process.argv[3]], {
  env: stepEnv,
  stdio: 'inherit',
});
process.exit(res.status === null ? 1 : res.status);
"#,
    )
    .unwrap();

    std::fs::write(
        &step_js,
        r#"'use strict';
const assert = require('node:assert/strict');
const crypto = require('node:crypto');

async function main() {
  const expectedBase = process.argv[2].endsWith('/') ? process.argv[2] : process.argv[2] + '/';

  // 1. Preload hook must have restored local cache URL & JWT while preserving user NODE_OPTIONS.
  assert.ok(process.env.NODE_OPTIONS.includes('--no-warnings'), 'user NODE_OPTIONS lost');
  assert.equal(process.env.ACTIONS_CACHE_URL, expectedBase);
  assert.equal(process.env.ACTIONS_RESULTS_URL, expectedBase);
  assert.equal(process.env.ACTIONS_CACHE_SERVICE_V2, 'True');

  // 2. Decode 3-segment Base64URL JWT exactly as @actions/cache v4 / Results Twirp clients do.
  const token = process.env.ACTIONS_RUNTIME_TOKEN;
  const segments = token.split('.');
  assert.equal(segments.length, 3, 'JWT must have 3 segments');
  const header = JSON.parse(Buffer.from(segments[0], 'base64url').toString('utf8'));
  const payload = JSON.parse(Buffer.from(segments[1], 'base64url').toString('utf8'));
  assert.equal(header.alg, 'HS256');
  assert.equal(header.typ, 'JWT');
  assert.equal(payload.iss, 'runnerkit');
  assert.equal(payload.scp, 'Actions.Results:Read:Write');
  const scopes = JSON.parse(payload.ac);
  assert.ok(Array.isArray(scopes) && scopes.length >= 1);
  assert.equal(scopes[0].Scope, '*');
  assert.equal(scopes[0].Permission & 3, 3);
  assert.ok(payload.exp > payload.iat);

  const authHeaders = {
    'Authorization': `Bearer ${token}`,
    'Content-Type': 'application/json',
  };

  // 3. Initial lookup miss via `/_apis/twirp/...` path prefix & camelCase `restoreKeys`.
  const missRes = await fetch(
    new URL('/_apis/twirp/github.actions.results.api.v1.CacheService/GetCacheEntryDownloadURL', expectedBase),
    {
      method: 'POST',
      headers: authHeaders,
      body: JSON.stringify({
        key: 'rust-target-linux-x64-sha1',
        restoreKeys: ['rust-target-linux-x64-'],
        version: 'zstd-v4-ver-1',
      }),
    }
  );
  assert.equal(missRes.status, 200);
  const missBody = await missRes.json();
  assert.equal(missBody.ok, false);

  // 4. CreateCacheEntry via `/_apis/twirp/...` and verify both camelCase & snake_case URL fields.
  const createRes = await fetch(
    new URL('/_apis/twirp/github.actions.results.api.v1.CacheService/CreateCacheEntry', expectedBase),
    {
      method: 'POST',
      headers: authHeaders,
      body: JSON.stringify({
        key: 'rust-target-linux-x64-sha1',
        version: 'zstd-v4-ver-1',
      }),
    }
  );
  assert.equal(createRes.status, 200);
  const createBody = await createRes.json();
  assert.equal(createBody.ok, true);
  assert.ok(createBody.signedUploadUrl, 'missing signedUploadUrl');
  assert.equal(createBody.signedUploadUrl, createBody.signed_upload_url);
  const uploadUrl = createBody.signedUploadUrl;

  // 5. Upload 3 out-of-order Azure Block Blob chunks (`comp=block`) + `comp=blocklist`.
  const chunk1 = crypto.randomBytes(17 * 1024);
  const chunk2 = crypto.randomBytes(23 * 1024 + 19);
  const chunk3 = Buffer.from('RUNNERKIT-V2-TWIRP-CACHE-PAYLOAD-TAIL');
  const fullPayload = Buffer.concat([chunk1, chunk2, chunk3]);
  const expectedSha256 = crypto.createHash('sha256').update(fullPayload).digest('hex');

  const id1 = Buffer.from('block-000001').toString('base64');
  const id2 = Buffer.from('block-000002').toString('base64');
  const id3 = Buffer.from('block-000003').toString('base64');

  // Upload block 3, then block 1, then block 2 out of order.
  for (const [bid, buf] of [[id3, chunk3], [id1, chunk1], [id2, chunk2]]) {
    const u = `${uploadUrl}?comp=block&blockid=${encodeURIComponent(bid)}`;
    const putRes = await fetch(u, { method: 'PUT', body: buf });
    assert.equal(putRes.status, 201);
    assert.ok(putRes.headers.get('etag'), 'missing Azure ETag header');
    assert.equal(putRes.headers.get('x-ms-blob-type'), 'BlockBlob');
  }

  const blockListXml =
    `<?xml version="1.0" encoding="utf-8"?><BlockList>` +
    `<Latest>${id1}</Latest><Latest>${id2}</Latest><Latest>${id3}</Latest>` +
    `</BlockList>`;
  const listRes = await fetch(`${uploadUrl}?comp=blocklist`, {
    method: 'PUT',
    headers: { 'Content-Type': 'application/xml' },
    body: blockListXml,
  });
  assert.equal(listRes.status, 201);

  // 6. FinalizeCacheEntryUpload with proto3 canonical JSON string `sizeBytes` (exact @actions/cache@4.0.3 wire format).
  const finRes = await fetch(
    new URL('/twirp/github.actions.results.api.v1.CacheService/FinalizeCacheEntryUpload', expectedBase),
    {
      method: 'POST',
      headers: authHeaders,
      body: JSON.stringify({
        key: 'rust-target-linux-x64-sha1',
        version: 'zstd-v4-ver-1',
        sizeBytes: String(fullPayload.length),
      }),
    }
  );
  assert.equal(finRes.status, 200);
  const finBody = await finRes.json();
  assert.equal(finBody.ok, true);
  assert.ok(Number(finBody.entryId) >= 1);
  assert.equal(Number(finBody.entryId), finBody.entry_id);

  // 7. Restore via GetCacheEntryDownloadURL (exact hit #1) and verify downloaded bytes SHA-256.
  const dlMetaRes = await fetch(
    new URL('/twirp/github.actions.results.api.v1.CacheService/GetCacheEntryDownloadURL', expectedBase),
    {
      method: 'POST',
      headers: authHeaders,
      body: JSON.stringify({
        key: 'rust-target-linux-x64-sha2',
        restoreKeys: ['rust-target-linux-x64-'],
        version: 'zstd-v4-ver-1',
      }),
    }
  );
  assert.equal(dlMetaRes.status, 200);
  const dlMeta = await dlMetaRes.json();
  assert.equal(dlMeta.ok, true);
  assert.equal(dlMeta.matchedKey, 'rust-target-linux-x64-sha1');
  assert.equal(dlMeta.matched_key, 'rust-target-linux-x64-sha1');
  assert.ok(dlMeta.signedDownloadUrl);
  assert.equal(dlMeta.signedDownloadUrl, dlMeta.signed_download_url);

  // HEAD check (must NOT increment hit counter or corrupt state).
  const headRes = await fetch(dlMeta.signedDownloadUrl, { method: 'HEAD' });
  assert.equal(headRes.status, 200);
  assert.equal(Number(headRes.headers.get('content-length')), fullPayload.length);
  assert.equal(headRes.headers.get('x-ms-blob-type'), 'BlockBlob');

  const blobRes = await fetch(dlMeta.signedDownloadUrl);
  assert.equal(blobRes.status, 200);
  const downloaded = Buffer.from(await blobRes.arrayBuffer());
  const actualSha256 = crypto.createHash('sha256').update(downloaded).digest('hex');
  assert.equal(actualSha256, expectedSha256);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
"#,
    )
    .unwrap();

    let status = Command::new("node")
        .arg(&worker_js)
        .arg(&step_js)
        .arg(&base_url)
        .envs(&container_env)
        .status()
        .await
        .expect("failed to execute node binary");
    assert!(status.success(), "node worker simulation failed: {status}");

    let cache_st = state.status().unwrap();
    assert_eq!(cache_st.entry_count, 1);
    assert_eq!(cache_st.misses, 1);
    assert_eq!(
        cache_st.hits, 1,
        "expected exact local cache hit == 1, got {cache_st:?}"
    );
}

#[tokio::test]
async fn node_runner_worker_env_clobber_intercept_and_twirp_v2_protobuf_roundtrip() {
    let (base_url, state, dir) = start_cache_server().await;

    let hooks_dir = dir.0.join("hooks-pb");
    oskit_client::archive::unpack_tar_to_dir(
        bytes::Bytes::from(build_cache_hooks_tar(PoolPlatform::Linux)),
        &hooks_dir,
    )
    .await
    .unwrap();
    let hook_cjs = hooks_dir.join("rk-cache-hook.cjs");

    let jwt = mint_runtime_jwt();
    let mut container_env = build_cache_env(PoolPlatform::Linux, &base_url, &jwt);
    container_env.insert(
        "NODE_OPTIONS".to_string(),
        merge_node_options(None, &hook_cjs.to_string_lossy()),
    );

    let worker_js = dir.0.join("fake-runner-worker-pb.cjs");
    let step_pb_js = dir.0.join("fake-actions-cache-v4-proto.cjs");

    std::fs::write(
        &worker_js,
        r#"'use strict';
const { spawnSync } = require('node:child_process');

const stepEnv = Object.assign({}, process.env, {
  ACTIONS_CACHE_URL: 'https://results-receiver.actions.githubusercontent.com/',
  ACTIONS_RESULTS_URL: 'https://results-receiver.actions.githubusercontent.com/',
  ACTIONS_RUNTIME_TOKEN: 'overwritten-cloud-token',
});

const res = spawnSync(process.execPath, [process.argv[2], process.argv[3]], {
  env: stepEnv,
  stdio: 'inherit',
});
process.exit(res.status === null ? 1 : res.status);
"#,
    )
    .unwrap();

    std::fs::write(
        &step_pb_js,
        r#"'use strict';
const assert = require('node:assert/strict');

function encodeVarint(val) {
  const out = [];
  let v = BigInt(val);
  while (v >= 0x80n) {
    out.push(Number((v & 0x7fn) | 0x80n));
    v >>= 7n;
  }
  out.push(Number(v));
  return Buffer.from(out);
}

function encodeStringField(fieldNo, str) {
  const buf = Buffer.from(str, 'utf8');
  return Buffer.concat([encodeVarint((fieldNo << 3) | 2), encodeVarint(buf.length), buf]);
}

function encodeVarintField(fieldNo, val) {
  return Buffer.concat([encodeVarint(fieldNo << 3), encodeVarint(val)]);
}

function decodeProtoFields(buf) {
  let pos = 0;
  const fields = {};
  const readVarint = () => {
    let shift = 0n;
    let out = 0n;
    while (pos < buf.length) {
      const b = BigInt(buf[pos++]);
      out |= (b & 0x7fn) << shift;
      if ((b & 0x80n) === 0n) return out;
      shift += 7n;
    }
    throw new Error('truncated varint');
  };
  while (pos < buf.length) {
    const tag = Number(readVarint());
    const fieldNo = tag >> 3;
    const wt = tag & 7;
    if (wt === 0) {
      fields[fieldNo] = Number(readVarint());
    } else if (wt === 2) {
      const len = Number(readVarint());
      fields[fieldNo] = buf.subarray(pos, pos + len).toString('utf8');
      pos += len;
    } else {
      throw new Error(`unexpected wire type ${wt}`);
    }
  }
  return fields;
}

async function main() {
  const expectedBase = process.argv[2].endsWith('/') ? process.argv[2] : process.argv[2] + '/';
  assert.equal(process.env.ACTIONS_RESULTS_URL, expectedBase);
  const token = process.env.ACTIONS_RUNTIME_TOKEN;
  assert.equal(token.split('.').length, 3);

  const pbHeaders = {
    'Authorization': `Bearer ${token}`,
    'Content-Type': 'application/protobuf',
  };

  // Deliberately send duplicate leading slash `//twirp/...` to verify path normalization!
  const baseNoSlash = expectedBase.replace(/\/+$/, '');
  const createReq = Buffer.concat([
    encodeStringField(2, 'proto-cache-key-v1'),
    encodeStringField(3, 'proto-ver-1'),
  ]);
  const createRes = await fetch(
    `${baseNoSlash}//twirp/github.actions.results.api.v1.CacheService/CreateCacheEntry`,
    { method: 'POST', headers: pbHeaders, body: createReq }
  );
  assert.equal(createRes.status, 200);
  assert.equal(createRes.headers.get('content-type'), 'application/protobuf');
  const createFields = decodeProtoFields(Buffer.from(await createRes.arrayBuffer()));
  assert.equal(createFields[1], 1);
  const uploadUrl = createFields[2];
  assert.ok(uploadUrl && uploadUrl.includes('/_blobs/'));

  // Azure Block Blob two-block upload + blocklist commit.
  const b1 = Buffer.from('pb-blk-1').toString('base64');
  const b2 = Buffer.from('pb-blk-2').toString('base64');
  const data1 = Buffer.from('PROTOBUF-BLOCK-ONE::');
  const data2 = Buffer.from('PROTOBUF-BLOCK-TWO!!');
  const expected = Buffer.concat([data1, data2]);

  assert.equal(
    (await fetch(`${uploadUrl}?comp=block&blockid=${encodeURIComponent(b1)}`, { method: 'PUT', body: data1 })).status,
    201
  );
  assert.equal(
    (await fetch(`${uploadUrl}?comp=block&blockid=${encodeURIComponent(b2)}`, { method: 'PUT', body: data2 })).status,
    201
  );
  const xml = `<?xml version="1.0" encoding="utf-8"?><BlockList><Latest>${b1}</Latest><Latest>${b2}</Latest></BlockList>`;
  assert.equal(
    (await fetch(`${uploadUrl}?comp=blocklist`, { method: 'PUT', body: xml })).status,
    201
  );

  // Finalize via Protobuf wire format.
  const finReq = Buffer.concat([
    encodeStringField(2, 'proto-cache-key-v1'),
    encodeVarintField(3, expected.length),
    encodeStringField(4, 'proto-ver-1'),
  ]);
  const finRes = await fetch(
    `${baseNoSlash}/twirp/github.actions.results.api.v1.CacheService/FinalizeCacheEntryUpload`,
    { method: 'POST', headers: pbHeaders, body: finReq }
  );
  assert.equal(finRes.status, 200);
  const finFields = decodeProtoFields(Buffer.from(await finRes.arrayBuffer()));
  assert.equal(finFields[1], 1);
  assert.ok(finFields[2] >= 1);

  // GetCacheEntryDownloadURL via Protobuf wire format -> hit == 1.
  const getReq = Buffer.concat([
    encodeStringField(2, 'proto-cache-key-v1'),
    encodeStringField(4, 'proto-ver-1'),
  ]);
  const getRes = await fetch(
    `${baseNoSlash}/_apis/twirp/github.actions.results.api.v1.CacheService/GetCacheEntryDownloadURL`,
    { method: 'POST', headers: pbHeaders, body: getReq }
  );
  assert.equal(getRes.status, 200);
  const getFields = decodeProtoFields(Buffer.from(await getRes.arrayBuffer()));
  assert.equal(getFields[1], 1);
  assert.equal(getFields[3], 'proto-cache-key-v1');
  const dlUrl = getFields[2];

  // Test Azure Range GET (206 Partial Content) for the two halves.
  const part1Res = await fetch(dlUrl, { headers: { 'x-ms-range': 'bytes=0-19' } });
  assert.equal(part1Res.status, 206);
  const part1 = Buffer.from(await part1Res.arrayBuffer());
  const part2Res = await fetch(dlUrl, { headers: { 'Range': `bytes=20-${expected.length - 1}` } });
  assert.equal(part2Res.status, 206);
  const part2 = Buffer.from(await part2Res.arrayBuffer());
  assert.deepEqual(Buffer.concat([part1, part2]), expected);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
"#,
    )
    .unwrap();

    let status = Command::new("node")
        .arg(&worker_js)
        .arg(&step_pb_js)
        .arg(&base_url)
        .envs(&container_env)
        .status()
        .await
        .expect("failed to execute node binary");
    assert!(
        status.success(),
        "node protobuf simulation failed: {status}"
    );

    let cache_st = state.status().unwrap();
    assert_eq!(cache_st.entry_count, 1);
    assert_eq!(
        cache_st.hits, 1,
        "expected exact local cache hit == 1 for protobuf test, got {cache_st:?}"
    );
}

#[tokio::test]
async fn node_runner_worker_authenticated_twirp_v2_and_signed_sas_urls() {
    let dir = TempDir::new("node-hook-auth-e2e");
    let db = StateDb::open(&dir.0.join("state.db")).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base_url = format!("http://{addr}");
    let secret = b"node-worker-shared-hmac-secret-9999".to_vec();
    let state = CacheServerState::new_with_auth(
        db,
        dir.0.join("actions-cache"),
        1,
        base_url.clone(),
        secret.clone(),
    )
    .unwrap()
    .with_max_bytes(64 * 1024 * 1024);
    let router = cache_router(state.clone());
    tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    let hooks_dir = dir.0.join("hooks-auth");
    oskit_client::archive::unpack_tar_to_dir(
        bytes::Bytes::from(build_cache_hooks_tar(PoolPlatform::Linux)),
        &hooks_dir,
    )
    .await
    .unwrap();
    let hook_cjs = hooks_dir.join("rk-cache-hook.cjs");

    let jwt = runnerkit::oskit_runner::mint_runtime_jwt_with_secret(&secret);
    let mut container_env = build_cache_env(PoolPlatform::Linux, &base_url, &jwt);
    container_env.insert(
        "NODE_OPTIONS".to_string(),
        merge_node_options(None, &hook_cjs.to_string_lossy()),
    );

    let worker_js = dir.0.join("fake-runner-worker-auth.cjs");
    let step_js = dir.0.join("fake-actions-cache-v4-auth.cjs");

    std::fs::write(
        &worker_js,
        r#"'use strict';
const { spawnSync } = require('node:child_process');
const stepEnv = Object.assign({}, process.env, {
  ACTIONS_CACHE_URL: 'https://results-receiver.actions.githubusercontent.com/',
  ACTIONS_RESULTS_URL: 'https://results-receiver.actions.githubusercontent.com/',
  ACTIONS_RUNTIME_TOKEN: 'overwritten-cloud-token',
});
const res = spawnSync(process.execPath, [process.argv[2], process.argv[3]], {
  env: stepEnv,
  stdio: 'inherit',
});
process.exit(res.status === null ? 1 : res.status);
"#,
    )
    .unwrap();

    std::fs::write(
        &step_js,
        r#"'use strict';
const assert = require('node:assert/strict');

async function main() {
  const expectedBase = process.argv[2].endsWith('/') ? process.argv[2] : process.argv[2] + '/';
  const token = process.env.ACTIONS_RUNTIME_TOKEN;

  // Unauthenticated Twirp call must fail with 401.
  const unauthRes = await fetch(
    new URL('/twirp/github.actions.results.api.v1.CacheService/CreateCacheEntry', expectedBase),
    {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ key: 'auth-k1', version: 'v1' }),
    }
  );
  assert.equal(unauthRes.status, 401);

  const authHeaders = {
    'Authorization': `Bearer ${token}`,
    'Content-Type': 'application/json',
  };

  // CreateCacheEntry with valid JWT returns SAS-signed uploadUrl.
  const createRes = await fetch(
    new URL('/twirp/github.actions.results.api.v1.CacheService/CreateCacheEntry', expectedBase),
    { method: 'POST', headers: authHeaders, body: JSON.stringify({ key: 'auth-k1', version: 'v1' }) }
  );
  assert.equal(createRes.status, 200);
  const createBody = await createRes.json();
  const uploadUrl = createBody.signedUploadUrl;
  assert.ok(uploadUrl.includes('sig=') && uploadUrl.includes('exp='));

  // Simulate real Azure Storage Blob SDK appending &comp=block&blockid=... WITHOUT Bearer header!
  const b1 = Buffer.from('blk-auth-1').toString('base64');
  const putUrl = new URL(uploadUrl);
  putUrl.searchParams.set('comp', 'block');
  putUrl.searchParams.set('blockid', b1);
  assert.equal((await fetch(putUrl, { method: 'PUT', body: 'AUTH-PAYLOAD-OK' })).status, 201);

  const listUrl = new URL(uploadUrl);
  listUrl.searchParams.set('comp', 'blocklist');
  const xml = `<?xml version="1.0" encoding="utf-8"?><BlockList><Latest>${b1}</Latest></BlockList>`;
  assert.equal((await fetch(listUrl, { method: 'PUT', body: xml })).status, 201);

  const finRes = await fetch(
    new URL('/twirp/github.actions.results.api.v1.CacheService/FinalizeCacheEntryUpload', expectedBase),
    {
      method: 'POST',
      headers: authHeaders,
      body: JSON.stringify({ key: 'auth-k1', version: 'v1', sizeBytes: '15' }),
    }
  );
  assert.equal(finRes.status, 200);

  const dlRes = await fetch(
    new URL('/twirp/github.actions.results.api.v1.CacheService/GetCacheEntryDownloadURL', expectedBase),
    { method: 'POST', headers: authHeaders, body: JSON.stringify({ key: 'auth-k1', version: 'v1' }) }
  );
  assert.equal(dlRes.status, 200);
  const dlBody = await dlRes.json();
  assert.equal(dlBody.ok, true);
  const dlUrl = dlBody.signedDownloadUrl;
  assert.ok(dlUrl.includes('sig=') && dlUrl.includes('exp='));

  // Download without Bearer header succeeds via SAS query signature, while stripped query gets 401!
  const strippedUrl = dlUrl.split('?')[0];
  assert.equal((await fetch(strippedUrl)).status, 401);
  const blobRes = await fetch(dlUrl);
  assert.equal(blobRes.status, 200);
  assert.equal(await blobRes.text(), 'AUTH-PAYLOAD-OK');
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
"#,
    )
    .unwrap();

    let status = Command::new("node")
        .arg(&worker_js)
        .arg(&step_js)
        .arg(&base_url)
        .envs(&container_env)
        .status()
        .await
        .expect("failed to execute node binary");
    assert!(
        status.success(),
        "authenticated node worker test failed: {status}"
    );
}
