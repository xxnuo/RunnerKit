use crate::github::QueuedJob;
use anyhow::{Context, Result};
use redb::{Database, Durability, ReadableDatabase, ReadableTable, TableDefinition};
use serde::{Deserialize, Serialize};
use std::cmp::Reverse;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock, Weak};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const TABLE_JOBS: TableDefinition<u64, &str> = TableDefinition::new("jobs");
const TABLE_CACHE_ENTRIES: TableDefinition<&str, &str> = TableDefinition::new("cache_entries");
const TABLE_CACHE_BY_CID: TableDefinition<u64, &str> = TableDefinition::new("cache_by_cid");
const TABLE_CACHE_META: TableDefinition<&str, u64> = TableDefinition::new("cache_meta");

const META_NEXT_CACHE_ID: &str = "next_cache_id";
const META_CACHE_HITS: &str = "cache_hits";
const META_CACHE_MISSES: &str = "cache_misses";
const META_BYTES_SERVED: &str = "bytes_served";
const META_BYTES_STORED: &str = "bytes_stored";
const META_UPSTREAM_HITS: &str = "upstream_hits";
const META_UPSTREAM_BYTES_FETCHED: &str = "upstream_bytes_fetched";

pub const MAX_TRANSIENT_RETRIES: u32 = 3;
pub const DEFAULT_MAX_RETAINED_JOBS: usize = 2000;
const METRICS_FLUSH_INTERVAL: Duration = Duration::from_secs(2);

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum JobState {
    Queued,
    /// Slot or host resource budget was full; eligible immediately without cooldown.
    SlotOrBudgetFull,
    /// Transient API/pre-JIT error with exponential backoff (5s -> 15s -> 45s, max 3).
    TransientRetry {
        attempts: u32,
        next_retry_at_ms: i64,
        last_error: String,
    },
    /// JIT token was issued; deduplicated so the same job.id never gets a duplicate JIT.
    Dispatched,
    Running,
    Completed,
    Failed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobRecord {
    pub job_id: u64,
    pub run_id: u64,
    pub repo: String,
    pub name: String,
    pub labels: Vec<String>,
    pub html_url: String,
    pub pool: String,
    pub container_id: Option<String>,
    pub runner_name: Option<String>,
    pub state: JobState,
    pub discovered_at_ms: i64,
    pub jit_issued_at_ms: Option<i64>,
    pub vm_started_at_ms: Option<i64>,
    pub finished_at_ms: Option<i64>,
    pub vm_boot_ms: Option<u64>,
    pub duration_ms: Option<u64>,
    pub exit_code: Option<i64>,
    pub log_path: Option<String>,
    pub last_error: Option<String>,
    pub retry_count: u32,
    pub next_retry_at_ms: Option<i64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct JobCounts {
    pub total: usize,
    pub running: usize,
    pub dispatched: usize,
    pub waiting_slot: usize,
    pub retrying: usize,
    pub completed: usize,
    pub failed: usize,
}

#[derive(Debug, Clone)]
pub enum ClaimDecision {
    Claimed(Box<JobRecord>),
    AlreadyActive,
    AlreadyConsumed,
    InBackoff { next_retry_at_ms: i64 },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CacheEntryRecord {
    pub entry_id: String,
    pub cache_id: u64,
    pub key: String,
    pub version: String,
    pub size_bytes: u64,
    pub created_at_ms: i64,
    pub last_access_ms: i64,
    pub rel_path: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CacheMetrics {
    pub entry_count: usize,
    pub total_bytes: u64,
    pub hits: u64,
    pub misses: u64,
    pub bytes_served: u64,
    pub bytes_stored: u64,
    #[serde(default)]
    pub upstream_hits: u64,
    #[serde(default)]
    pub upstream_bytes_fetched: u64,
}

#[derive(Default)]
struct CacheMemIndex {
    by_entry_id: HashMap<String, CacheEntryRecord>,
    by_cache_id: HashMap<u64, String>,
    /// `version -> (key -> Vec<entry_id>)` for zero-allocation O(1) exact lookups.
    by_version_key: HashMap<String, HashMap<String, Vec<String>>>,
    /// `key -> Vec<entry_id>` for exact lookups when `version` is empty.
    by_key: HashMap<String, Vec<String>>,
    /// `version -> Vec<(key, created_at_ms, entry_id)>` for cache-friendly prefix scans.
    by_version_entries: HashMap<String, Vec<(String, i64, String)>>,
    total_bytes: u64,
}

impl CacheMemIndex {
    fn insert(&mut self, entry: CacheEntryRecord) {
        if self.by_entry_id.contains_key(&entry.entry_id) {
            self.remove(&entry.entry_id);
        }
        self.total_bytes = self.total_bytes.saturating_add(entry.size_bytes);
        self.by_cache_id
            .insert(entry.cache_id, entry.entry_id.clone());
        self.by_version_key
            .entry(entry.version.clone())
            .or_default()
            .entry(entry.key.clone())
            .or_default()
            .push(entry.entry_id.clone());
        self.by_key
            .entry(entry.key.clone())
            .or_default()
            .push(entry.entry_id.clone());
        self.by_version_entries
            .entry(entry.version.clone())
            .or_default()
            .push((
                entry.key.clone(),
                entry.created_at_ms,
                entry.entry_id.clone(),
            ));
        self.by_entry_id.insert(entry.entry_id.clone(), entry);
    }

    fn remove(&mut self, entry_id: &str) -> Option<CacheEntryRecord> {
        let old = self.by_entry_id.remove(entry_id)?;
        self.total_bytes = self.total_bytes.saturating_sub(old.size_bytes);
        if self.by_cache_id.get(&old.cache_id).map(String::as_str) == Some(entry_id) {
            self.by_cache_id.remove(&old.cache_id);
        }
        if let Some(ver_map) = self.by_version_key.get_mut(&old.version) {
            if let Some(ids) = ver_map.get_mut(&old.key) {
                ids.retain(|id| id != entry_id);
                if ids.is_empty() {
                    ver_map.remove(&old.key);
                }
            }
            if ver_map.is_empty() {
                self.by_version_key.remove(&old.version);
            }
        }
        if let Some(ids) = self.by_key.get_mut(&old.key) {
            ids.retain(|id| id != entry_id);
            if ids.is_empty() {
                self.by_key.remove(&old.key);
            }
        }
        if let Some(list) = self.by_version_entries.get_mut(&old.version) {
            list.retain(|(_, _, id)| id != entry_id);
            if list.is_empty() {
                self.by_version_entries.remove(&old.version);
            }
        }
        Some(old)
    }

    fn get_by_id_or_cache_id(&self, id: &str) -> Option<&CacheEntryRecord> {
        if let Some(rec) = self.by_entry_id.get(id) {
            return Some(rec);
        }
        let cid = id.parse::<u64>().ok()?;
        let eid = self.by_cache_id.get(&cid)?;
        self.by_entry_id.get(eid)
    }

    fn lookup(&self, keys: &[String], version: &str) -> Option<&CacheEntryRecord> {
        // 1. Exact match on primary/listed keys in order, newest created_at_ms wins.
        if !version.is_empty() {
            if let Some(key_map) = self.by_version_key.get(version) {
                for k in keys {
                    if let Some(ids) = key_map.get(k.as_str()) {
                        if let Some(hit) = ids
                            .iter()
                            .filter_map(|id| self.by_entry_id.get(id))
                            .max_by_key(|e| e.created_at_ms)
                        {
                            return Some(hit);
                        }
                    }
                }
            }
        } else {
            for k in keys {
                if let Some(ids) = self.by_key.get(k.as_str()) {
                    if let Some(hit) = ids
                        .iter()
                        .filter_map(|id| self.by_entry_id.get(id))
                        .max_by_key(|e| e.created_at_ms)
                    {
                        return Some(hit);
                    }
                }
            }
        }

        // 2. Prefix match (restoreKeys semantics), newest created_at_ms wins.
        if !version.is_empty() {
            let entries = self.by_version_entries.get(version)?;
            for prefix in keys {
                if prefix.is_empty() {
                    continue;
                }
                let mut best: Option<(i64, &str)> = None;
                for (key, created_at_ms, eid) in entries {
                    if key.starts_with(prefix.as_str())
                        && best.map(|(ts, _)| *created_at_ms > ts).unwrap_or(true)
                    {
                        best = Some((*created_at_ms, eid.as_str()));
                    }
                }
                if let Some((_, eid)) = best {
                    return self.by_entry_id.get(eid);
                }
            }
        } else {
            for prefix in keys {
                if prefix.is_empty() {
                    continue;
                }
                if let Some(hit) = self
                    .by_entry_id
                    .values()
                    .filter(|e| e.key.starts_with(prefix.as_str()))
                    .max_by_key(|e| e.created_at_ms)
                {
                    return Some(hit);
                }
            }
        }
        None
    }
}

#[derive(Default)]
struct JobMemIndex {
    by_id: HashMap<u64, JobRecord>,
    ordered: BTreeSet<(Reverse<i64>, Reverse<u64>)>,
    counts: JobCounts,
}

impl JobMemIndex {
    fn add_state(counts: &mut JobCounts, state: &JobState) {
        counts.total = counts.total.saturating_add(1);
        match state {
            JobState::Running => counts.running = counts.running.saturating_add(1),
            JobState::Dispatched => counts.dispatched = counts.dispatched.saturating_add(1),
            JobState::SlotOrBudgetFull => {
                counts.waiting_slot = counts.waiting_slot.saturating_add(1);
            }
            JobState::TransientRetry { .. } => counts.retrying = counts.retrying.saturating_add(1),
            JobState::Completed => counts.completed = counts.completed.saturating_add(1),
            JobState::Failed => counts.failed = counts.failed.saturating_add(1),
            JobState::Queued => {}
        }
    }

    fn sub_state(counts: &mut JobCounts, state: &JobState) {
        counts.total = counts.total.saturating_sub(1);
        match state {
            JobState::Running => counts.running = counts.running.saturating_sub(1),
            JobState::Dispatched => counts.dispatched = counts.dispatched.saturating_sub(1),
            JobState::SlotOrBudgetFull => {
                counts.waiting_slot = counts.waiting_slot.saturating_sub(1);
            }
            JobState::TransientRetry { .. } => counts.retrying = counts.retrying.saturating_sub(1),
            JobState::Completed => counts.completed = counts.completed.saturating_sub(1),
            JobState::Failed => counts.failed = counts.failed.saturating_sub(1),
            JobState::Queued => {}
        }
    }

    fn upsert(&mut self, rec: JobRecord) {
        if let Some(old) = self.by_id.remove(&rec.job_id) {
            Self::sub_state(&mut self.counts, &old.state);
            self.ordered
                .remove(&(Reverse(old.discovered_at_ms), Reverse(old.job_id)));
        }
        Self::add_state(&mut self.counts, &rec.state);
        self.ordered
            .insert((Reverse(rec.discovered_at_ms), Reverse(rec.job_id)));
        self.by_id.insert(rec.job_id, rec);
    }

    fn remove(&mut self, job_id: u64) -> Option<JobRecord> {
        let old = self.by_id.remove(&job_id)?;
        Self::sub_state(&mut self.counts, &old.state);
        self.ordered
            .remove(&(Reverse(old.discovered_at_ms), Reverse(old.job_id)));
        Some(old)
    }

    fn list(&self, limit: usize) -> Vec<JobRecord> {
        let cap = if limit > 0 {
            limit.min(self.ordered.len())
        } else {
            self.ordered.len()
        };
        let mut out = Vec::with_capacity(cap);
        for (_, Reverse(job_id)) in &self.ordered {
            if let Some(rec) = self.by_id.get(job_id) {
                out.push(rec.clone());
                if limit > 0 && out.len() >= limit {
                    break;
                }
            }
        }
        out
    }
}

struct CacheCounters {
    next_cache_id: AtomicU64,
    hits: AtomicU64,
    misses: AtomicU64,
    bytes_served: AtomicU64,
    bytes_stored: AtomicU64,
    upstream_hits: AtomicU64,
    upstream_bytes_fetched: AtomicU64,
    metrics_dirty: AtomicBool,
}

struct PendingJobWrite {
    job_id: u64,
    json: String,
    ack: std::sync::mpsc::SyncSender<std::result::Result<(), String>>,
}

struct StateDbInner {
    db: Database,
    active_claims: Mutex<HashSet<u64>>,
    cache_idx: RwLock<CacheMemIndex>,
    job_idx: RwLock<JobMemIndex>,
    dirty_access: Mutex<HashMap<String, i64>>,
    counters: CacheCounters,
    flush_lock: Mutex<()>,
    pending_job_writes: Mutex<Vec<PendingJobWrite>>,
    job_commit_lock: Mutex<()>,
}

impl StateDbInner {
    fn flush_pending_metrics(&self) -> Result<bool> {
        if !self.counters.metrics_dirty.load(Ordering::Acquire)
            && self
                .dirty_access
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .is_empty()
        {
            return Ok(false);
        }

        let _flush_guard = self.flush_lock.lock().unwrap_or_else(|e| e.into_inner());
        let dirty_meta = self.counters.metrics_dirty.swap(false, Ordering::AcqRel);
        let dirty_access = {
            let mut guard = self.dirty_access.lock().unwrap_or_else(|e| e.into_inner());
            std::mem::take(&mut *guard)
        };
        if !dirty_meta && dirty_access.is_empty() {
            return Ok(false);
        }

        // Apply pending last_access_ms timestamps into the in-memory index and serialize for redb.
        let mut updated_records: Vec<(String, String)> = Vec::with_capacity(dirty_access.len());
        if !dirty_access.is_empty() {
            let mut idx = self.cache_idx.write().unwrap_or_else(|e| e.into_inner());
            for (entry_id, ts_ms) in &dirty_access {
                if let Some(rec) = idx.by_entry_id.get_mut(entry_id) {
                    if *ts_ms > rec.last_access_ms {
                        rec.last_access_ms = *ts_ms;
                    }
                    if let Ok(json) = serde_json::to_string(rec) {
                        updated_records.push((entry_id.clone(), json));
                    }
                }
            }
        }

        let write_res: Result<()> = (|| {
            let wtx = self.db.begin_write()?;
            {
                if !updated_records.is_empty() {
                    let mut table = wtx.open_table(TABLE_CACHE_ENTRIES)?;
                    for (entry_id, json) in &updated_records {
                        table.insert(entry_id.as_str(), json.as_str())?;
                    }
                }
                let mut meta = wtx.open_table(TABLE_CACHE_META)?;
                meta.insert(
                    META_NEXT_CACHE_ID,
                    self.counters.next_cache_id.load(Ordering::Acquire),
                )?;
                meta.insert(META_CACHE_HITS, self.counters.hits.load(Ordering::Acquire))?;
                meta.insert(
                    META_CACHE_MISSES,
                    self.counters.misses.load(Ordering::Acquire),
                )?;
                meta.insert(
                    META_BYTES_SERVED,
                    self.counters.bytes_served.load(Ordering::Acquire),
                )?;
                meta.insert(
                    META_BYTES_STORED,
                    self.counters.bytes_stored.load(Ordering::Acquire),
                )?;
                meta.insert(
                    META_UPSTREAM_HITS,
                    self.counters.upstream_hits.load(Ordering::Acquire),
                )?;
                meta.insert(
                    META_UPSTREAM_BYTES_FETCHED,
                    self.counters.upstream_bytes_fetched.load(Ordering::Acquire),
                )?;
            }
            wtx.commit()?;
            Ok(())
        })();

        if let Err(err) = write_res {
            self.counters.metrics_dirty.store(true, Ordering::Release);
            if !dirty_access.is_empty() {
                let mut guard = self.dirty_access.lock().unwrap_or_else(|e| e.into_inner());
                for (k, v) in dirty_access {
                    guard
                        .entry(k)
                        .and_modify(|cur| *cur = (*cur).max(v))
                        .or_insert(v);
                }
            }
            return Err(err);
        }
        Ok(true)
    }
}

impl Drop for StateDbInner {
    fn drop(&mut self) {
        let _ = self.flush_pending_metrics();
    }
}

#[derive(Clone)]
pub struct StateDb {
    inner: Arc<StateDbInner>,
    max_retained_jobs: usize,
    job_logs_dir: Option<PathBuf>,
}

impl StateDb {
    pub fn open(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let db = Database::create(path)
            .with_context(|| format!("failed to open state db {}", path.display()))?;

        // Ensure all tables exist and initialize default metadata.
        {
            let wtx = db.begin_write()?;
            {
                let _ = wtx.open_table(TABLE_JOBS)?;
                let _ = wtx.open_table(TABLE_CACHE_ENTRIES)?;
                let _ = wtx.open_table(TABLE_CACHE_BY_CID)?;
                let mut meta = wtx.open_table(TABLE_CACHE_META)?;
                if meta.get(META_NEXT_CACHE_ID)?.is_none() {
                    meta.insert(META_NEXT_CACHE_ID, 1u64)?;
                }
            }
            wtx.commit()?;
        }

        // Load hot in-memory indexes & counters once at startup.
        let mut cache_idx = CacheMemIndex::default();
        let mut job_idx = JobMemIndex::default();
        let mut missing_cid_backfill: Vec<(u64, String)> = Vec::new();
        let mut max_existing_cid = 0u64;

        let (
            meta_next_cid,
            hits,
            misses,
            bytes_served,
            bytes_stored,
            upstream_hits,
            upstream_bytes_fetched,
        ) = {
            let rtx = db.begin_read()?;
            let jobs_table = rtx.open_table(TABLE_JOBS)?;
            for item in jobs_table.iter()? {
                let (_, v) = item?;
                if let Ok(rec) = serde_json::from_str::<JobRecord>(v.value()) {
                    job_idx.upsert(rec);
                }
            }

            let cache_table = rtx.open_table(TABLE_CACHE_ENTRIES)?;
            let cid_table = rtx.open_table(TABLE_CACHE_BY_CID)?;
            for item in cache_table.iter()? {
                let (_, v) = item?;
                if let Ok(rec) = serde_json::from_str::<CacheEntryRecord>(v.value()) {
                    max_existing_cid = max_existing_cid.max(rec.cache_id);
                    if cid_table.get(rec.cache_id)?.is_none() {
                        missing_cid_backfill.push((rec.cache_id, rec.entry_id.clone()));
                    }
                    cache_idx.insert(rec);
                }
            }

            let meta = rtx.open_table(TABLE_CACHE_META)?;
            let next_cid = meta
                .get(META_NEXT_CACHE_ID)?
                .map(|g| g.value())
                .unwrap_or(1);
            let hits = meta.get(META_CACHE_HITS)?.map(|g| g.value()).unwrap_or(0);
            let misses = meta.get(META_CACHE_MISSES)?.map(|g| g.value()).unwrap_or(0);
            let bytes_served = meta.get(META_BYTES_SERVED)?.map(|g| g.value()).unwrap_or(0);
            let bytes_stored = meta.get(META_BYTES_STORED)?.map(|g| g.value()).unwrap_or(0);
            let upstream_hits = meta
                .get(META_UPSTREAM_HITS)?
                .map(|g| g.value())
                .unwrap_or(0);
            let upstream_bytes_fetched = meta
                .get(META_UPSTREAM_BYTES_FETCHED)?
                .map(|g| g.value())
                .unwrap_or(0);
            (
                next_cid,
                hits,
                misses,
                bytes_served,
                bytes_stored,
                upstream_hits,
                upstream_bytes_fetched,
            )
        };

        // Backfill secondary cache_id table when upgrading an existing database.
        if !missing_cid_backfill.is_empty() {
            let wtx = db.begin_write()?;
            {
                let mut cid_table = wtx.open_table(TABLE_CACHE_BY_CID)?;
                for (cid, eid) in &missing_cid_backfill {
                    cid_table.insert(*cid, eid.as_str())?;
                }
            }
            wtx.commit()?;
        }

        let safe_next_cid = meta_next_cid.max(max_existing_cid.saturating_add(1)).max(1);
        let inner = Arc::new(StateDbInner {
            db,
            active_claims: Mutex::new(HashSet::new()),
            cache_idx: RwLock::new(cache_idx),
            job_idx: RwLock::new(job_idx),
            dirty_access: Mutex::new(HashMap::new()),
            counters: CacheCounters {
                next_cache_id: AtomicU64::new(safe_next_cid),
                hits: AtomicU64::new(hits),
                misses: AtomicU64::new(misses),
                bytes_served: AtomicU64::new(bytes_served),
                bytes_stored: AtomicU64::new(bytes_stored),
                upstream_hits: AtomicU64::new(upstream_hits),
                upstream_bytes_fetched: AtomicU64::new(upstream_bytes_fetched),
                metrics_dirty: AtomicBool::new(false),
            },
            flush_lock: Mutex::new(()),
            pending_job_writes: Mutex::new(Vec::new()),
            job_commit_lock: Mutex::new(()),
        });

        spawn_metrics_flusher(Arc::downgrade(&inner));

        Ok(Self {
            inner,
            max_retained_jobs: DEFAULT_MAX_RETAINED_JOBS,
            job_logs_dir: None,
        })
    }

    pub fn with_job_retention(
        mut self,
        max_retained_jobs: usize,
        job_logs_dir: Option<PathBuf>,
    ) -> Self {
        self.max_retained_jobs = max_retained_jobs.max(1);
        self.job_logs_dir = job_logs_dir;
        self
    }

    /// Flushes any buffered in-memory cache metrics and `last_access_ms` updates to `redb`
    /// in a single batched write transaction. Safe to call on graceful shutdown or in tests.
    pub fn flush_pending_metrics(&self) -> Result<()> {
        let _ = self.inner.flush_pending_metrics()?;
        Ok(())
    }

    pub fn try_claim_job(
        &self,
        job: &QueuedJob,
        pool_name: &str,
        ts_ms: i64,
    ) -> Result<ClaimDecision> {
        {
            let mut active = self
                .inner
                .active_claims
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if active.contains(&job.id) {
                return Ok(ClaimDecision::AlreadyActive);
            }
            active.insert(job.id);
        }

        let res = self.try_claim_job_inner(job, pool_name, ts_ms);
        match res {
            Ok(ClaimDecision::Claimed(rec)) => Ok(ClaimDecision::Claimed(rec)),
            Ok(other) => {
                self.inner
                    .active_claims
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&job.id);
                Ok(other)
            }
            Err(err) => {
                self.inner
                    .active_claims
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&job.id);
                Err(err)
            }
        }
    }

    fn try_claim_job_inner(
        &self,
        job: &QueuedJob,
        pool_name: &str,
        ts_ms: i64,
    ) -> Result<ClaimDecision> {
        // Fast-path reject from in-memory job index without touching redb.
        {
            let idx = self.inner.job_idx.read().unwrap_or_else(|e| e.into_inner());
            if let Some(rec) = idx.by_id.get(&job.id) {
                match &rec.state {
                    JobState::Dispatched
                    | JobState::Running
                    | JobState::Completed
                    | JobState::Failed => {
                        return Ok(ClaimDecision::AlreadyConsumed);
                    }
                    JobState::TransientRetry {
                        next_retry_at_ms, ..
                    } if ts_ms < *next_retry_at_ms => {
                        return Ok(ClaimDecision::InBackoff {
                            next_retry_at_ms: *next_retry_at_ms,
                        });
                    }
                    JobState::Queued
                    | JobState::SlotOrBudgetFull
                    | JobState::TransientRetry { .. } => {}
                }
            }
        }

        let mut wtx = self.inner.db.begin_write()?;
        wtx.set_durability(Durability::None)?;
        let decision = {
            let mut table = wtx.open_table(TABLE_JOBS)?;
            let existing = table
                .get(job.id)?
                .and_then(|g| serde_json::from_str::<JobRecord>(g.value()).ok());

            if let Some(mut rec) = existing {
                match &rec.state {
                    JobState::Dispatched
                    | JobState::Running
                    | JobState::Completed
                    | JobState::Failed => ClaimDecision::AlreadyConsumed,
                    JobState::TransientRetry {
                        next_retry_at_ms, ..
                    } if ts_ms < *next_retry_at_ms => ClaimDecision::InBackoff {
                        next_retry_at_ms: *next_retry_at_ms,
                    },
                    JobState::Queued
                    | JobState::SlotOrBudgetFull
                    | JobState::TransientRetry { .. } => {
                        rec.pool = pool_name.to_string();
                        rec.state = JobState::Queued;
                        rec.next_retry_at_ms = None;
                        let json = serde_json::to_string(&rec)?;
                        table.insert(job.id, json.as_str())?;
                        ClaimDecision::Claimed(Box::new(rec))
                    }
                }
            } else {
                let rec = JobRecord {
                    job_id: job.id,
                    run_id: job.run_id,
                    repo: job.repo.clone(),
                    name: job.name.clone(),
                    labels: job.labels.clone(),
                    html_url: job.html_url.clone(),
                    pool: pool_name.to_string(),
                    container_id: None,
                    runner_name: None,
                    state: JobState::Queued,
                    discovered_at_ms: ts_ms,
                    jit_issued_at_ms: None,
                    vm_started_at_ms: None,
                    finished_at_ms: None,
                    vm_boot_ms: None,
                    duration_ms: None,
                    exit_code: None,
                    log_path: None,
                    last_error: None,
                    retry_count: 0,
                    next_retry_at_ms: None,
                };
                let json = serde_json::to_string(&rec)?;
                table.insert(job.id, json.as_str())?;
                ClaimDecision::Claimed(Box::new(rec))
            }
        };
        wtx.commit()?;
        self.inner
            .counters
            .metrics_dirty
            .store(true, Ordering::Release);

        if let ClaimDecision::Claimed(ref rec) = decision {
            self.inner
                .job_idx
                .write()
                .unwrap_or_else(|e| e.into_inner())
                .upsert((**rec).clone());
        }
        Ok(decision)
    }

    /// Release claim lock when slot/CPU/RAM budget is exhausted; NO cooldown is applied.
    pub fn release_slot_full(&self, job_id: u64) -> Result<()> {
        self.inner
            .active_claims
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&job_id);
        self.update_job_with_durability(job_id, Durability::None, |rec| {
            rec.state = JobState::SlotOrBudgetFull;
            rec.next_retry_at_ms = None;
        })
    }

    /// Record a transient pre-JIT error with exponential backoff (5s -> 15s -> 45s, max 3).
    pub fn record_transient_error(&self, job_id: u64, err_msg: String, ts_ms: i64) -> Result<bool> {
        self.inner
            .active_claims
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&job_id);
        let mut will_retry = false;
        self.update_job_with_durability(job_id, Durability::Immediate, |rec| {
            rec.retry_count = rec.retry_count.saturating_add(1);
            rec.last_error = Some(err_msg.clone());
            if rec.retry_count <= MAX_TRANSIENT_RETRIES {
                let delay_ms = 5_000i64.saturating_mul(3i64.pow(rec.retry_count - 1));
                let next = ts_ms.saturating_add(delay_ms);
                rec.state = JobState::TransientRetry {
                    attempts: rec.retry_count,
                    next_retry_at_ms: next,
                    last_error: err_msg.clone(),
                };
                rec.next_retry_at_ms = Some(next);
                will_retry = true;
            } else {
                rec.state = JobState::Failed;
                rec.finished_at_ms = Some(ts_ms);
                rec.next_retry_at_ms = None;
            }
        })?;
        Ok(will_retry)
    }

    pub fn mark_jit_issued(&self, job_id: u64, runner_name: &str, ts_ms: i64) -> Result<()> {
        self.update_job_with_durability(job_id, Durability::Immediate, |rec| {
            rec.state = JobState::Dispatched;
            rec.runner_name = Some(runner_name.to_string());
            rec.jit_issued_at_ms = Some(ts_ms);
        })
    }

    pub fn mark_vm_started(
        &self,
        job_id: u64,
        container_id: &str,
        vm_boot_ms: u64,
        log_path: &str,
        ts_ms: i64,
    ) -> Result<()> {
        self.update_job_with_durability(job_id, Durability::None, |rec| {
            rec.state = JobState::Running;
            rec.container_id = Some(container_id.to_string());
            rec.vm_boot_ms = Some(vm_boot_ms);
            rec.vm_started_at_ms = Some(ts_ms);
            rec.log_path = Some(log_path.to_string());
        })
    }

    pub fn mark_finished(
        &self,
        job_id: u64,
        exit_code: Option<i64>,
        duration_ms: u64,
        error: Option<String>,
        ts_ms: i64,
    ) -> Result<()> {
        self.inner
            .active_claims
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&job_id);
        self.update_job_with_durability(job_id, Durability::Immediate, |rec| {
            rec.state = if exit_code == Some(0) && error.is_none() {
                JobState::Completed
            } else {
                JobState::Failed
            };
            rec.exit_code = exit_code;
            rec.duration_ms = Some(duration_ms);
            rec.finished_at_ms = Some(ts_ms);
            if error.is_some() {
                rec.last_error = error;
            }
        })?;
        let _ = self.prune_old_jobs(self.max_retained_jobs, self.job_logs_dir.as_deref());
        Ok(())
    }

    pub fn release_claim(&self, job_id: u64) {
        self.inner
            .active_claims
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&job_id);
    }

    /// Removes oldest completed/failed job records (and their log files) when the total
    /// stored job count exceeds `max_retained`. Active/queued/retrying jobs are never evicted.
    pub fn prune_old_jobs(
        &self,
        max_retained: usize,
        job_logs_dir: Option<&Path>,
    ) -> Result<usize> {
        let max_retained = max_retained.max(1);
        let candidates: Vec<(u64, Option<String>)> = {
            let idx = self.inner.job_idx.read().unwrap_or_else(|e| e.into_inner());
            let total = idx.by_id.len();
            if total <= max_retained {
                return Ok(0);
            }
            let excess = total - max_retained;
            let mut terminal: Vec<(i64, u64, Option<String>)> = idx
                .by_id
                .values()
                .filter(|rec| matches!(rec.state, JobState::Completed | JobState::Failed))
                .map(|rec| {
                    let sort_ts = rec.finished_at_ms.unwrap_or(rec.discovered_at_ms);
                    (sort_ts, rec.job_id, rec.log_path.clone())
                })
                .collect();
            terminal.sort_by_key(|(ts, id, _)| (*ts, *id));
            terminal
                .into_iter()
                .take(excess)
                .map(|(_, id, lp)| (id, lp))
                .collect()
        };

        if candidates.is_empty() {
            return Ok(0);
        }

        let wtx = self.inner.db.begin_write()?;
        let mut removed_ids: Vec<u64> = Vec::with_capacity(candidates.len());
        let mut logs_to_delete: Vec<PathBuf> = Vec::new();
        {
            let mut table = wtx.open_table(TABLE_JOBS)?;
            for (jid, log_path) in candidates {
                if table.remove(jid)?.is_some() {
                    removed_ids.push(jid);
                    if let Some(lp) = log_path {
                        logs_to_delete.push(PathBuf::from(lp));
                    }
                    if let Some(dir) = job_logs_dir {
                        logs_to_delete.push(dir.join(format!("{jid}.log")));
                    }
                }
            }
        }
        wtx.commit()?;

        if !removed_ids.is_empty() {
            let mut idx = self
                .inner
                .job_idx
                .write()
                .unwrap_or_else(|e| e.into_inner());
            for jid in &removed_ids {
                idx.remove(*jid);
            }
        }
        for path in logs_to_delete {
            let _ = std::fs::remove_file(path);
        }
        Ok(removed_ids.len())
    }

    fn update_job_with_durability(
        &self,
        job_id: u64,
        durability: Durability,
        f: impl FnOnce(&mut JobRecord),
    ) -> Result<()> {
        if matches!(durability, Durability::None) {
            let json = {
                let mut idx = self
                    .inner
                    .job_idx
                    .write()
                    .unwrap_or_else(|e| e.into_inner());
                let Some(mut rec) = idx.by_id.get(&job_id).cloned() else {
                    return Ok(());
                };
                f(&mut rec);
                let json = serde_json::to_string(&rec)?;
                idx.upsert(rec);
                json
            };
            let mut wtx = self.inner.db.begin_write()?;
            wtx.set_durability(Durability::None)?;
            {
                let mut table = wtx.open_table(TABLE_JOBS)?;
                table.insert(job_id, json.as_str())?;
            }
            wtx.commit()?;
            self.inner
                .counters
                .metrics_dirty
                .store(true, Ordering::Release);
            return Ok(());
        }

        // Leader-follower group commit for durable (`Durability::Immediate`) job transitions:
        // concurrent callers coalesce into a single redb write transaction + single fsync
        // while preserving strict durability upon return.
        let (ack_tx, ack_rx) = std::sync::mpsc::sync_channel(1);
        let enqueued = {
            let mut idx = self
                .inner
                .job_idx
                .write()
                .unwrap_or_else(|e| e.into_inner());
            if let Some(mut rec) = idx.by_id.get(&job_id).cloned() {
                f(&mut rec);
                let json = serde_json::to_string(&rec)?;
                idx.upsert(rec);
                self.inner
                    .pending_job_writes
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .push(PendingJobWrite {
                        job_id,
                        json,
                        ack: ack_tx,
                    });
                true
            } else {
                false
            }
        };
        if !enqueued {
            return Ok(());
        }

        let _commit_guard = self
            .inner
            .job_commit_lock
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Ok(res) = ack_rx.try_recv() {
            return res.map_err(|e| anyhow::anyhow!("{e}"));
        }

        let batch = {
            let mut q = self
                .inner
                .pending_job_writes
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            std::mem::take(&mut *q)
        };
        if !batch.is_empty() {
            let commit_res: Result<()> = (|| {
                let wtx = self.inner.db.begin_write()?;
                {
                    let mut table = wtx.open_table(TABLE_JOBS)?;
                    for item in &batch {
                        table.insert(item.job_id, item.json.as_str())?;
                    }
                }
                wtx.commit()?;
                Ok(())
            })();
            match commit_res {
                Ok(()) => {
                    for item in batch {
                        let _ = item.ack.send(Ok(()));
                    }
                }
                Err(err) => {
                    let msg = err.to_string();
                    for item in batch {
                        let _ = item.ack.send(Err(msg.clone()));
                    }
                }
            }
        }
        drop(_commit_guard);

        match ack_rx.recv() {
            Ok(Ok(())) => Ok(()),
            Ok(Err(msg)) => Err(anyhow::anyhow!("{msg}")),
            Err(_) => Ok(()),
        }
    }

    pub fn get_job(&self, job_id: u64) -> Result<Option<JobRecord>> {
        let idx = self.inner.job_idx.read().unwrap_or_else(|e| e.into_inner());
        Ok(idx.by_id.get(&job_id).cloned())
    }

    pub fn recover_interrupted_jobs(&self, ts_ms: i64) -> Result<usize> {
        let interrupted: Vec<JobRecord> = {
            let idx = self.inner.job_idx.read().unwrap_or_else(|e| e.into_inner());
            idx.by_id
                .values()
                .filter(|r| matches!(r.state, JobState::Dispatched | JobState::Running))
                .cloned()
                .collect()
        };
        if interrupted.is_empty() {
            return Ok(0);
        }

        let mut updated_records: Vec<JobRecord> = Vec::with_capacity(interrupted.len());
        let wtx = self.inner.db.begin_write()?;
        {
            let mut table = wtx.open_table(TABLE_JOBS)?;
            for mut rec in interrupted {
                rec.state = JobState::Failed;
                rec.finished_at_ms = Some(ts_ms);
                rec.last_error = Some("interrupted by daemon restart".to_string());
                let json = serde_json::to_string(&rec)?;
                table.insert(rec.job_id, json.as_str())?;
                updated_records.push(rec);
            }
        }
        wtx.commit()?;

        let recovered = updated_records.len();
        let mut idx = self
            .inner
            .job_idx
            .write()
            .unwrap_or_else(|e| e.into_inner());
        for rec in updated_records {
            idx.upsert(rec);
        }
        Ok(recovered)
    }

    pub fn list_jobs(&self, limit: usize) -> Result<Vec<JobRecord>> {
        let idx = self.inner.job_idx.read().unwrap_or_else(|e| e.into_inner());
        Ok(idx.list(limit))
    }

    pub fn job_counts(&self) -> Result<JobCounts> {
        let idx = self.inner.job_idx.read().unwrap_or_else(|e| e.into_inner());
        Ok(idx.counts.clone())
    }

    // -----------------------------------------------------------------------
    // L2 Actions Cache Index & Metrics (in-memory hot index + batched flush)
    // -----------------------------------------------------------------------

    pub fn next_cache_id(&self) -> Result<u64> {
        let id = self
            .inner
            .counters
            .next_cache_id
            .fetch_add(1, Ordering::AcqRel);
        self.inner
            .counters
            .metrics_dirty
            .store(true, Ordering::Release);
        Ok(id)
    }

    pub fn put_cache_entry(&self, entry: &CacheEntryRecord) -> Result<()> {
        let json = serde_json::to_string(entry)?;
        let next_cid = self
            .inner
            .counters
            .next_cache_id
            .load(Ordering::Acquire)
            .max(entry.cache_id.saturating_add(1));
        self.inner
            .counters
            .next_cache_id
            .fetch_max(next_cid, Ordering::AcqRel);
        let new_bytes_stored = self
            .inner
            .counters
            .bytes_stored
            .fetch_add(entry.size_bytes, Ordering::AcqRel)
            .saturating_add(entry.size_bytes);

        let wtx = self.inner.db.begin_write()?;
        {
            let mut table = wtx.open_table(TABLE_CACHE_ENTRIES)?;
            table.insert(entry.entry_id.as_str(), json.as_str())?;
            let mut cid_table = wtx.open_table(TABLE_CACHE_BY_CID)?;
            cid_table.insert(entry.cache_id, entry.entry_id.as_str())?;
            let mut meta = wtx.open_table(TABLE_CACHE_META)?;
            meta.insert(META_BYTES_STORED, new_bytes_stored)?;
            meta.insert(META_NEXT_CACHE_ID, next_cid)?;
        }
        wtx.commit()?;

        self.inner
            .cache_idx
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert(entry.clone());
        Ok(())
    }

    pub fn remove_cache_entry(&self, entry_id: &str) -> Result<Option<CacheEntryRecord>> {
        let mut batch = self.remove_cache_entries_batch(&[entry_id.to_string()])?;
        Ok(batch.pop())
    }

    /// Removes multiple cache entries in a single redb write transaction and updates the hot index.
    pub fn remove_cache_entries_batch(
        &self,
        entry_ids: &[String],
    ) -> Result<Vec<CacheEntryRecord>> {
        if entry_ids.is_empty() {
            return Ok(Vec::new());
        }
        let mut removed_records = Vec::with_capacity(entry_ids.len());
        let wtx = self.inner.db.begin_write()?;
        {
            let mut table = wtx.open_table(TABLE_CACHE_ENTRIES)?;
            let mut cid_table = wtx.open_table(TABLE_CACHE_BY_CID)?;
            for eid in entry_ids {
                if let Some(val) = table.remove(eid.as_str())? {
                    if let Ok(rec) = serde_json::from_str::<CacheEntryRecord>(val.value()) {
                        let _ = cid_table.remove(rec.cache_id)?;
                        removed_records.push(rec);
                    }
                }
            }
        }
        wtx.commit()?;

        if !removed_records.is_empty() {
            {
                let mut idx = self
                    .inner
                    .cache_idx
                    .write()
                    .unwrap_or_else(|e| e.into_inner());
                for rec in &removed_records {
                    idx.remove(&rec.entry_id);
                }
            }
            let mut dirty = self
                .inner
                .dirty_access
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            for rec in &removed_records {
                dirty.remove(&rec.entry_id);
            }
        }
        Ok(removed_records)
    }

    pub fn list_cache_entries(&self) -> Result<Vec<CacheEntryRecord>> {
        let mut out: Vec<CacheEntryRecord> = {
            let idx = self
                .inner
                .cache_idx
                .read()
                .unwrap_or_else(|e| e.into_inner());
            idx.by_entry_id.values().cloned().collect()
        };
        let dirty = self
            .inner
            .dirty_access
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if !dirty.is_empty() {
            for rec in &mut out {
                if let Some(&ts) = dirty.get(&rec.entry_id) {
                    if ts > rec.last_access_ms {
                        rec.last_access_ms = ts;
                    }
                }
            }
        }
        Ok(out)
    }

    pub fn lookup_cache_entry(
        &self,
        keys: &[String],
        version: &str,
        ts_ms: i64,
    ) -> Result<Option<CacheEntryRecord>> {
        self.lookup_cache_entry_with_metrics(keys, version, ts_ms, true, true)
    }

    pub fn lookup_cache_entry_with_metrics(
        &self,
        keys: &[String],
        version: &str,
        ts_ms: i64,
        record_hit: bool,
        record_miss: bool,
    ) -> Result<Option<CacheEntryRecord>> {
        if keys.is_empty() {
            if record_miss {
                self.inner.counters.misses.fetch_add(1, Ordering::Relaxed);
                self.inner
                    .counters
                    .metrics_dirty
                    .store(true, Ordering::Release);
            }
            return Ok(None);
        }

        let matched = {
            let idx = self
                .inner
                .cache_idx
                .read()
                .unwrap_or_else(|e| e.into_inner());
            idx.lookup(keys, version).cloned()
        };

        if let Some(mut hit) = matched {
            hit.last_access_ms = hit.last_access_ms.max(ts_ms);
            {
                let mut dirty = self
                    .inner
                    .dirty_access
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                dirty
                    .entry(hit.entry_id.clone())
                    .and_modify(|cur| *cur = (*cur).max(ts_ms))
                    .or_insert(ts_ms);
            }
            if record_hit {
                self.inner.counters.hits.fetch_add(1, Ordering::Relaxed);
            }
            self.inner
                .counters
                .metrics_dirty
                .store(true, Ordering::Release);
            Ok(Some(hit))
        } else {
            if record_miss {
                self.inner.counters.misses.fetch_add(1, Ordering::Relaxed);
                self.inner
                    .counters
                    .metrics_dirty
                    .store(true, Ordering::Release);
            }
            Ok(None)
        }
    }

    pub fn record_cache_hit(&self) {
        self.inner.counters.hits.fetch_add(1, Ordering::Relaxed);
        self.inner
            .counters
            .metrics_dirty
            .store(true, Ordering::Release);
    }

    pub fn record_cache_miss(&self) -> Result<()> {
        self.inner.counters.misses.fetch_add(1, Ordering::Relaxed);
        self.inner
            .counters
            .metrics_dirty
            .store(true, Ordering::Release);
        Ok(())
    }

    pub fn record_upstream_fetch(&self, bytes: u64) -> Result<()> {
        self.inner.counters.hits.fetch_add(1, Ordering::Relaxed);
        self.inner
            .counters
            .upstream_hits
            .fetch_add(1, Ordering::Relaxed);
        self.inner
            .counters
            .upstream_bytes_fetched
            .fetch_add(bytes, Ordering::Relaxed);
        self.inner
            .counters
            .metrics_dirty
            .store(true, Ordering::Release);
        Ok(())
    }

    pub fn get_cache_entry_by_id_or_cache_id(&self, id: &str) -> Result<Option<CacheEntryRecord>> {
        let mut found = {
            let idx = self
                .inner
                .cache_idx
                .read()
                .unwrap_or_else(|e| e.into_inner());
            idx.get_by_id_or_cache_id(id).cloned()
        };
        if let Some(ref mut rec) = found {
            let dirty = self
                .inner
                .dirty_access
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if let Some(&ts) = dirty.get(&rec.entry_id) {
                if ts > rec.last_access_ms {
                    rec.last_access_ms = ts;
                }
            }
        }
        Ok(found)
    }

    pub fn record_cache_download(&self, entry_id: &str, bytes: u64, ts_ms: i64) -> Result<()> {
        self.inner
            .counters
            .bytes_served
            .fetch_add(bytes, Ordering::Relaxed);
        {
            let mut dirty = self
                .inner
                .dirty_access
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            dirty
                .entry(entry_id.to_string())
                .and_modify(|cur| *cur = (*cur).max(ts_ms))
                .or_insert(ts_ms);
        }
        self.inner
            .counters
            .metrics_dirty
            .store(true, Ordering::Release);
        Ok(())
    }

    pub fn cache_total_bytes(&self) -> u64 {
        self.inner
            .cache_idx
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .total_bytes
    }

    pub fn cache_metrics(&self) -> Result<CacheMetrics> {
        let (entry_count, total_bytes) = {
            let idx = self
                .inner
                .cache_idx
                .read()
                .unwrap_or_else(|e| e.into_inner());
            (idx.by_entry_id.len(), idx.total_bytes)
        };
        Ok(CacheMetrics {
            entry_count,
            total_bytes,
            hits: self.inner.counters.hits.load(Ordering::Relaxed),
            misses: self.inner.counters.misses.load(Ordering::Relaxed),
            bytes_served: self.inner.counters.bytes_served.load(Ordering::Relaxed),
            bytes_stored: self.inner.counters.bytes_stored.load(Ordering::Relaxed),
            upstream_hits: self.inner.counters.upstream_hits.load(Ordering::Relaxed),
            upstream_bytes_fetched: self
                .inner
                .counters
                .upstream_bytes_fetched
                .load(Ordering::Relaxed),
        })
    }
}

fn spawn_metrics_flusher(weak: Weak<StateDbInner>) {
    let Ok(handle) = tokio::runtime::Handle::try_current() else {
        return;
    };
    handle.spawn(async move {
        let mut interval = tokio::time::interval(METRICS_FLUSH_INTERVAL);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        interval.tick().await;
        loop {
            interval.tick().await;
            let Some(inner) = weak.upgrade() else {
                break;
            };
            let needs_flush = inner.counters.metrics_dirty.load(Ordering::Acquire)
                || !inner
                    .dirty_access
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .is_empty();
            if needs_flush {
                let _ = tokio::task::spawn_blocking(move || {
                    let _ = inner.flush_pending_metrics();
                })
                .await;
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    fn test_db(name: &str) -> (StateDb, PathBuf) {
        let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join(".tmp")
            .join(format!("statedb-{name}-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let db = StateDb::open(&dir.join("state.db")).unwrap();
        (db, dir)
    }

    fn sample_job(id: u64) -> QueuedJob {
        QueuedJob {
            id,
            run_id: 10,
            repo: "owner/repo".into(),
            name: "build".into(),
            labels: vec!["self-hosted".into(), "linux".into()],
            html_url: "https://github.com/owner/repo".into(),
        }
    }

    #[test]
    fn slot_full_has_no_cooldown_and_transient_backs_off() {
        let (db, dir) = test_db("states");
        let job = sample_job(42);
        let t0 = 1_000_000i64;
        assert!(matches!(
            db.try_claim_job(&job, "p1", t0).unwrap(),
            ClaimDecision::Claimed(_)
        ));
        // Double claim while active is blocked.
        assert!(matches!(
            db.try_claim_job(&job, "p1", t0).unwrap(),
            ClaimDecision::AlreadyActive
        ));
        // Slot full releases immediately with zero cooldown.
        db.release_slot_full(42).unwrap();
        assert!(matches!(
            db.try_claim_job(&job, "p1", t0 + 1).unwrap(),
            ClaimDecision::Claimed(_)
        ));
        // Transient error applies 5s -> 15s -> 45s backoff.
        assert!(db.record_transient_error(42, "boom1".into(), t0).unwrap());
        assert!(matches!(
            db.try_claim_job(&job, "p1", t0 + 4_999).unwrap(),
            ClaimDecision::InBackoff { .. }
        ));
        assert!(matches!(
            db.try_claim_job(&job, "p1", t0 + 5_000).unwrap(),
            ClaimDecision::Claimed(_)
        ));
        db.mark_jit_issued(42, "rk-1", t0 + 5_001).unwrap();
        db.release_claim(42);
        assert!(matches!(
            db.try_claim_job(&job, "p1", t0 + 500_000).unwrap(),
            ClaimDecision::AlreadyConsumed
        ));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn prune_old_jobs_evicts_oldest_terminal_and_cleans_logs() {
        let (db, dir) = test_db("prune-jobs");
        let logs_dir = dir.join("logs");
        std::fs::create_dir_all(&logs_dir).unwrap();
        let db = db.with_job_retention(3, Some(logs_dir.clone()));

        for id in 1..=5u64 {
            let job = sample_job(id);
            let ts = 1_000 * id as i64;
            let log_file = logs_dir.join(format!("{id}.log"));
            std::fs::write(&log_file, format!("log-{id}\n")).unwrap();
            db.try_claim_job(&job, "p1", ts).unwrap();
            db.mark_jit_issued(id, &format!("rk-{id}"), ts + 10)
                .unwrap();
            db.mark_vm_started(
                id,
                &format!("vm-{id}"),
                50,
                &log_file.to_string_lossy(),
                ts + 20,
            )
            .unwrap();
            if id <= 4 {
                db.mark_finished(id, Some(0), 100, None, ts + 100).unwrap();
            }
        }
        // Job 5 is still Running; jobs 1..=4 completed -> retaining 3 jobs keeps 5 (Running), 4, 3;
        // oldest completed jobs 1 & 2 and their logs must be pruned!
        let removed = db.prune_old_jobs(3, Some(&logs_dir)).unwrap();
        let remaining = db.list_jobs(10).unwrap();
        assert_eq!(
            remaining.len(),
            3,
            "removed={removed}, remaining={remaining:?}"
        );
        assert!(db.get_job(1).unwrap().is_none());
        assert!(db.get_job(2).unwrap().is_none());
        assert!(db.get_job(3).unwrap().is_some());
        assert!(db.get_job(4).unwrap().is_some());
        assert!(db.get_job(5).unwrap().is_some());
        assert!(!logs_dir.join("1.log").exists());
        assert!(!logs_dir.join("2.log").exists());
        assert!(logs_dir.join("5.log").exists());

        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn cache_hot_index_batch_remove_and_metrics_persist_across_reopen() {
        let (db, dir) = test_db("cache-persist");
        let db_path = dir.join("state.db");

        let mut eids = Vec::new();
        for i in 0..5u64 {
            let cid = db.next_cache_id().unwrap();
            let eid = format!("eid-{i}");
            let rec = CacheEntryRecord {
                entry_id: eid.clone(),
                cache_id: cid,
                key: format!("cargo-proj-{i}"),
                version: "v1".into(),
                size_bytes: 1000 * (i + 1),
                created_at_ms: 10_000 + i as i64 * 100,
                last_access_ms: 10_000 + i as i64 * 100,
                rel_path: format!("blobs/{eid}.bin"),
            };
            db.put_cache_entry(&rec).unwrap();
            eids.push((eid, cid));
        }

        // Exact hit, prefix hit, miss, download, upstream fetch, numeric cache_id lookup.
        let hit = db
            .lookup_cache_entry_with_metrics(&["cargo-proj-2".into()], "v1", 50_000, true, true)
            .unwrap()
            .unwrap();
        assert_eq!(hit.entry_id, "eid-2");
        assert_eq!(hit.last_access_ms, 50_000);

        let prefix = db
            .lookup_cache_entry_with_metrics(&["cargo-proj-".into()], "v1", 51_000, true, true)
            .unwrap()
            .unwrap();
        assert_eq!(prefix.entry_id, "eid-4");

        assert!(db
            .lookup_cache_entry_with_metrics(&["no-such-key".into()], "v1", 52_000, true, true)
            .unwrap()
            .is_none());
        db.record_cache_download("eid-2", 4096, 53_000).unwrap();
        db.record_upstream_fetch(8192).unwrap();

        let by_cid = db
            .get_cache_entry_by_id_or_cache_id(&eids[3].1.to_string())
            .unwrap()
            .unwrap();
        assert_eq!(by_cid.entry_id, "eid-3");

        // Batch remove two entries in one transaction.
        let removed = db
            .remove_cache_entries_batch(&["eid-0".into(), "eid-1".into()])
            .unwrap();
        assert_eq!(removed.len(), 2);
        assert!(db
            .get_cache_entry_by_id_or_cache_id("eid-0")
            .unwrap()
            .is_none());
        assert!(db
            .get_cache_entry_by_id_or_cache_id(&eids[1].1.to_string())
            .unwrap()
            .is_none());

        db.flush_pending_metrics().unwrap();
        drop(db);

        // Reopen from disk and verify everything persisted accurately.
        let reopened = StateDb::open(&db_path).unwrap();
        let m = reopened.cache_metrics().unwrap();
        assert_eq!(m.entry_count, 3);
        assert_eq!(m.total_bytes, 3000 + 4000 + 5000);
        assert_eq!(m.hits, 3); // exact + prefix + upstream
        assert_eq!(m.misses, 1);
        assert_eq!(m.bytes_served, 4096);
        assert_eq!(m.upstream_hits, 1);
        assert_eq!(m.upstream_bytes_fetched, 8192);
        let e2 = reopened
            .get_cache_entry_by_id_or_cache_id("eid-2")
            .unwrap()
            .unwrap();
        assert_eq!(e2.last_access_ms, 53_000);
        let next_cid = reopened.next_cache_id().unwrap();
        assert!(next_cid > eids[4].1);

        let _ = std::fs::remove_dir_all(dir);
    }
}
