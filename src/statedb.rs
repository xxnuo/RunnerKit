use crate::github::QueuedJob;
use anyhow::{Context, Result};
use redb::{Database, ReadableDatabase, ReadableTable, ReadableTableMetadata, TableDefinition};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

const TABLE_JOBS: TableDefinition<u64, &str> = TableDefinition::new("jobs");
const TABLE_CACHE_ENTRIES: TableDefinition<&str, &str> = TableDefinition::new("cache_entries");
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

#[derive(Clone)]
pub struct StateDb {
    db: Arc<Database>,
    active_claims: Arc<Mutex<HashSet<u64>>>,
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
        {
            let wtx = db.begin_write()?;
            {
                let _ = wtx.open_table(TABLE_JOBS)?;
                let _ = wtx.open_table(TABLE_CACHE_ENTRIES)?;
                let mut meta = wtx.open_table(TABLE_CACHE_META)?;
                if meta.get(META_NEXT_CACHE_ID)?.is_none() {
                    meta.insert(META_NEXT_CACHE_ID, 1u64)?;
                }
            }
            wtx.commit()?;
        }
        Ok(Self {
            db: Arc::new(db),
            active_claims: Arc::new(Mutex::new(HashSet::new())),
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

    pub fn try_claim_job(
        &self,
        job: &QueuedJob,
        pool_name: &str,
        ts_ms: i64,
    ) -> Result<ClaimDecision> {
        {
            let mut active = self.active_claims.lock().unwrap_or_else(|e| e.into_inner());
            if active.contains(&job.id) {
                return Ok(ClaimDecision::AlreadyActive);
            }
            active.insert(job.id);
        }

        let res = self.try_claim_job_inner(job, pool_name, ts_ms);
        match res {
            Ok(ClaimDecision::Claimed(rec)) => Ok(ClaimDecision::Claimed(rec)),
            Ok(other) => {
                self.active_claims
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&job.id);
                Ok(other)
            }
            Err(err) => {
                self.active_claims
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
        let wtx = self.db.begin_write()?;
        let decision = {
            let mut table = wtx.open_table(TABLE_JOBS)?;
            let existing = table
                .get(job.id)?
                .and_then(|g| serde_json::from_str::<JobRecord>(g.value()).ok());

            if let Some(mut rec) = existing {
                match &rec.state {
                    JobState::Dispatched | JobState::Running | JobState::Completed => {
                        ClaimDecision::AlreadyConsumed
                    }
                    JobState::Failed => ClaimDecision::AlreadyConsumed,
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
        Ok(decision)
    }

    /// Release claim lock when slot/CPU/RAM budget is exhausted; NO cooldown is applied.
    pub fn release_slot_full(&self, job_id: u64) -> Result<()> {
        self.active_claims
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&job_id);
        self.update_job(job_id, |rec| {
            rec.state = JobState::SlotOrBudgetFull;
            rec.next_retry_at_ms = None;
        })
    }

    /// Record a transient pre-JIT error with exponential backoff (5s -> 15s -> 45s, max 3).
    pub fn record_transient_error(&self, job_id: u64, err_msg: String, ts_ms: i64) -> Result<bool> {
        self.active_claims
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&job_id);
        let mut will_retry = false;
        self.update_job(job_id, |rec| {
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
        self.update_job(job_id, |rec| {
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
        self.update_job(job_id, |rec| {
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
        self.active_claims
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&job_id);
        self.update_job(job_id, |rec| {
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
        self.active_claims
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
        let wtx = self.db.begin_write()?;
        let mut logs_to_delete: Vec<PathBuf> = Vec::new();
        let removed_count = {
            let mut table = wtx.open_table(TABLE_JOBS)?;
            let total = table.len()? as usize;
            if total <= max_retained {
                0
            } else {
                let excess = total - max_retained;
                let mut terminal: Vec<(i64, u64, Option<String>)> = Vec::new();
                for item in table.iter()? {
                    let (k, v) = item?;
                    if let Ok(rec) = serde_json::from_str::<JobRecord>(v.value()) {
                        if matches!(rec.state, JobState::Completed | JobState::Failed) {
                            let sort_ts = rec.finished_at_ms.unwrap_or(rec.discovered_at_ms);
                            terminal.push((sort_ts, k.value(), rec.log_path));
                        }
                    }
                }
                terminal.sort_by_key(|(ts, id, _)| (*ts, *id));
                let mut removed = 0usize;
                for (_, jid, log_path) in terminal.into_iter().take(excess) {
                    if table.remove(jid)?.is_some() {
                        removed += 1;
                        if let Some(lp) = log_path {
                            logs_to_delete.push(PathBuf::from(lp));
                        }
                        if let Some(dir) = job_logs_dir {
                            logs_to_delete.push(dir.join(format!("{jid}.log")));
                        }
                    }
                }
                removed
            }
        };
        wtx.commit()?;
        for path in logs_to_delete {
            let _ = std::fs::remove_file(path);
        }
        Ok(removed_count)
    }

    fn update_job(&self, job_id: u64, f: impl FnOnce(&mut JobRecord)) -> Result<()> {
        let wtx = self.db.begin_write()?;
        {
            let mut table = wtx.open_table(TABLE_JOBS)?;
            let existing = table
                .get(job_id)?
                .and_then(|g| serde_json::from_str::<JobRecord>(g.value()).ok());
            if let Some(mut rec) = existing {
                f(&mut rec);
                let json = serde_json::to_string(&rec)?;
                table.insert(job_id, json.as_str())?;
            }
        }
        wtx.commit()?;
        Ok(())
    }

    pub fn get_job(&self, job_id: u64) -> Result<Option<JobRecord>> {
        let rtx = self.db.begin_read()?;
        let table = rtx.open_table(TABLE_JOBS)?;
        let out = table
            .get(job_id)?
            .and_then(|g| serde_json::from_str::<JobRecord>(g.value()).ok());
        Ok(out)
    }

    pub fn recover_interrupted_jobs(&self, ts_ms: i64) -> Result<usize> {
        let wtx = self.db.begin_write()?;
        let mut recovered = 0usize;
        {
            let mut table = wtx.open_table(TABLE_JOBS)?;
            let mut updates: Vec<(u64, String)> = Vec::new();
            for item in table.iter()? {
                let (k, v) = item?;
                let mut rec: JobRecord = match serde_json::from_str(v.value()) {
                    Ok(r) => r,
                    Err(_) => continue,
                };
                if matches!(rec.state, JobState::Dispatched | JobState::Running) {
                    rec.state = JobState::Failed;
                    rec.finished_at_ms = Some(ts_ms);
                    rec.last_error = Some("interrupted by daemon restart".to_string());
                    updates.push((k.value(), serde_json::to_string(&rec)?));
                    recovered += 1;
                }
            }
            for (k, json) in updates {
                table.insert(k, json.as_str())?;
            }
        }
        wtx.commit()?;
        Ok(recovered)
    }

    pub fn list_jobs(&self, limit: usize) -> Result<Vec<JobRecord>> {
        let rtx = self.db.begin_read()?;
        let table = rtx.open_table(TABLE_JOBS)?;
        let mut items = Vec::new();
        for item in table.iter()? {
            let (_, v) = item?;
            if let Ok(rec) = serde_json::from_str::<JobRecord>(v.value()) {
                items.push(rec);
            }
        }
        items.sort_by(|a, b| {
            b.discovered_at_ms
                .cmp(&a.discovered_at_ms)
                .then_with(|| b.job_id.cmp(&a.job_id))
        });
        if limit > 0 && items.len() > limit {
            items.truncate(limit);
        }
        Ok(items)
    }

    pub fn job_counts(&self) -> Result<JobCounts> {
        let rtx = self.db.begin_read()?;
        let table = rtx.open_table(TABLE_JOBS)?;
        let mut counts = JobCounts::default();
        for item in table.iter()? {
            let (_, v) = item?;
            if let Ok(rec) = serde_json::from_str::<JobRecord>(v.value()) {
                counts.total += 1;
                match rec.state {
                    JobState::Running => counts.running += 1,
                    JobState::Dispatched => counts.dispatched += 1,
                    JobState::SlotOrBudgetFull => counts.waiting_slot += 1,
                    JobState::TransientRetry { .. } => counts.retrying += 1,
                    JobState::Completed => counts.completed += 1,
                    JobState::Failed => counts.failed += 1,
                    JobState::Queued => {}
                }
            }
        }
        Ok(counts)
    }

    // -----------------------------------------------------------------------
    // L2 Actions Cache Index & Metrics
    // -----------------------------------------------------------------------

    pub fn next_cache_id(&self) -> Result<u64> {
        let wtx = self.db.begin_write()?;
        let id = {
            let mut meta = wtx.open_table(TABLE_CACHE_META)?;
            let current = meta
                .get(META_NEXT_CACHE_ID)?
                .map(|g| g.value())
                .unwrap_or(1);
            meta.insert(META_NEXT_CACHE_ID, current.saturating_add(1))?;
            current
        };
        wtx.commit()?;
        Ok(id)
    }

    pub fn put_cache_entry(&self, entry: &CacheEntryRecord) -> Result<()> {
        let wtx = self.db.begin_write()?;
        {
            let mut table = wtx.open_table(TABLE_CACHE_ENTRIES)?;
            let json = serde_json::to_string(entry)?;
            table.insert(entry.entry_id.as_str(), json.as_str())?;
            let mut meta = wtx.open_table(TABLE_CACHE_META)?;
            let prev = meta.get(META_BYTES_STORED)?.map(|g| g.value()).unwrap_or(0);
            meta.insert(META_BYTES_STORED, prev.saturating_add(entry.size_bytes))?;
        }
        wtx.commit()?;
        Ok(())
    }

    pub fn remove_cache_entry(&self, entry_id: &str) -> Result<Option<CacheEntryRecord>> {
        let wtx = self.db.begin_write()?;
        let removed = {
            let mut table = wtx.open_table(TABLE_CACHE_ENTRIES)?;
            let out = table
                .remove(entry_id)?
                .and_then(|g| serde_json::from_str::<CacheEntryRecord>(g.value()).ok());
            out
        };
        wtx.commit()?;
        Ok(removed)
    }

    pub fn list_cache_entries(&self) -> Result<Vec<CacheEntryRecord>> {
        let rtx = self.db.begin_read()?;
        let table = rtx.open_table(TABLE_CACHE_ENTRIES)?;
        let mut out = Vec::new();
        for item in table.iter()? {
            let (_, v) = item?;
            if let Ok(rec) = serde_json::from_str::<CacheEntryRecord>(v.value()) {
                out.push(rec);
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
                self.inc_meta(META_CACHE_MISSES, 1)?;
            }
            return Ok(None);
        }
        let entries = self.list_cache_entries()?;
        let matching_ver: Vec<&CacheEntryRecord> = entries
            .iter()
            .filter(|e| version.is_empty() || e.version == version)
            .collect();

        // 1. Exact match on primary/listed keys in order.
        let mut matched: Option<&CacheEntryRecord> = None;
        for k in keys {
            if let Some(hit) = matching_ver
                .iter()
                .filter(|e| e.key == *k)
                .max_by_key(|e| e.created_at_ms)
            {
                matched = Some(*hit);
                break;
            }
        }
        // 2. Prefix match (restoreKeys semantics), newest created_at_ms wins.
        if matched.is_none() {
            for prefix in keys {
                if prefix.is_empty() {
                    continue;
                }
                if let Some(hit) = matching_ver
                    .iter()
                    .filter(|e| e.key.starts_with(prefix.as_str()))
                    .max_by_key(|e| e.created_at_ms)
                {
                    matched = Some(*hit);
                    break;
                }
            }
        }

        if let Some(hit) = matched {
            let mut updated = hit.clone();
            updated.last_access_ms = ts_ms;
            let wtx = self.db.begin_write()?;
            {
                let mut table = wtx.open_table(TABLE_CACHE_ENTRIES)?;
                let json = serde_json::to_string(&updated)?;
                table.insert(updated.entry_id.as_str(), json.as_str())?;
                if record_hit {
                    let mut meta = wtx.open_table(TABLE_CACHE_META)?;
                    let hits = meta.get(META_CACHE_HITS)?.map(|g| g.value()).unwrap_or(0);
                    meta.insert(META_CACHE_HITS, hits.saturating_add(1))?;
                }
            }
            wtx.commit()?;
            Ok(Some(updated))
        } else {
            if record_miss {
                self.inc_meta(META_CACHE_MISSES, 1)?;
            }
            Ok(None)
        }
    }

    pub fn record_cache_miss(&self) -> Result<()> {
        self.inc_meta(META_CACHE_MISSES, 1)
    }

    pub fn record_upstream_fetch(&self, bytes: u64) -> Result<()> {
        let wtx = self.db.begin_write()?;
        {
            let mut meta = wtx.open_table(TABLE_CACHE_META)?;
            let hits = meta.get(META_CACHE_HITS)?.map(|g| g.value()).unwrap_or(0);
            meta.insert(META_CACHE_HITS, hits.saturating_add(1))?;
            let uhits = meta
                .get(META_UPSTREAM_HITS)?
                .map(|g| g.value())
                .unwrap_or(0);
            meta.insert(META_UPSTREAM_HITS, uhits.saturating_add(1))?;
            let ubytes = meta
                .get(META_UPSTREAM_BYTES_FETCHED)?
                .map(|g| g.value())
                .unwrap_or(0);
            meta.insert(META_UPSTREAM_BYTES_FETCHED, ubytes.saturating_add(bytes))?;
        }
        wtx.commit()?;
        Ok(())
    }

    pub fn get_cache_entry_by_id_or_cache_id(&self, id: &str) -> Result<Option<CacheEntryRecord>> {
        let numeric = id.parse::<u64>().ok();
        let rtx = self.db.begin_read()?;
        let table = rtx.open_table(TABLE_CACHE_ENTRIES)?;
        if let Some(val) = table.get(id)? {
            return Ok(serde_json::from_str::<CacheEntryRecord>(val.value()).ok());
        }
        if let Some(target_cid) = numeric {
            for item in table.iter()? {
                let (_, v) = item?;
                if let Ok(rec) = serde_json::from_str::<CacheEntryRecord>(v.value()) {
                    if rec.cache_id == target_cid {
                        return Ok(Some(rec));
                    }
                }
            }
        }
        Ok(None)
    }

    pub fn record_cache_download(&self, entry_id: &str, bytes: u64, ts_ms: i64) -> Result<()> {
        let wtx = self.db.begin_write()?;
        {
            let mut table = wtx.open_table(TABLE_CACHE_ENTRIES)?;
            let existing = table
                .get(entry_id)?
                .and_then(|g| serde_json::from_str::<CacheEntryRecord>(g.value()).ok());
            if let Some(mut rec) = existing {
                rec.last_access_ms = ts_ms;
                let json = serde_json::to_string(&rec)?;
                table.insert(entry_id, json.as_str())?;
            }
            let mut meta = wtx.open_table(TABLE_CACHE_META)?;
            let prev = meta.get(META_BYTES_SERVED)?.map(|g| g.value()).unwrap_or(0);
            meta.insert(META_BYTES_SERVED, prev.saturating_add(bytes))?;
        }
        wtx.commit()?;
        Ok(())
    }

    fn inc_meta(&self, key: &str, delta: u64) -> Result<()> {
        let wtx = self.db.begin_write()?;
        {
            let mut meta = wtx.open_table(TABLE_CACHE_META)?;
            let prev = meta.get(key)?.map(|g| g.value()).unwrap_or(0);
            meta.insert(key, prev.saturating_add(delta))?;
        }
        wtx.commit()?;
        Ok(())
    }

    pub fn cache_metrics(&self) -> Result<CacheMetrics> {
        let entries = self.list_cache_entries()?;
        let total_bytes: u64 = entries.iter().map(|e| e.size_bytes).sum();
        let rtx = self.db.begin_read()?;
        let meta = rtx.open_table(TABLE_CACHE_META)?;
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
        Ok(CacheMetrics {
            entry_count: entries.len(),
            total_bytes,
            hits,
            misses,
            bytes_served,
            bytes_stored,
            upstream_hits,
            upstream_bytes_fetched,
        })
    }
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
}
