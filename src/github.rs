use crate::config::{GitHubConfig, ScopeMode};
use anyhow::{anyhow, bail, Context, Result};
use futures_util::stream::{FuturesUnordered, StreamExt};
use reqwest::header::{
    HeaderMap, HeaderValue, ACCEPT, AUTHORIZATION, ETAG, IF_NONE_MATCH, USER_AGENT,
};
use reqwest::{Client, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::process::Command;
use tokio::sync::Semaphore;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GitHubRateLimitInfo {
    pub limit: u64,
    pub remaining: u64,
    pub reset_epoch_secs: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueuedJob {
    pub id: u64,
    #[serde(default)]
    pub run_id: u64,
    pub repo: String,
    pub name: String,
    pub labels: Vec<String>,
    #[serde(default)]
    pub html_url: String,
}

pub async fn resolve_token(cfg: &GitHubConfig) -> Result<String> {
    if let Ok(t) = std::env::var("RUNNERKIT_TOKEN") {
        let t = t.trim().to_string();
        if !t.is_empty() {
            return Ok(t);
        }
    }
    if let Some(env_name) = &cfg.token_env {
        if let Ok(t) = std::env::var(env_name) {
            let t = t.trim().to_string();
            if !t.is_empty() {
                return Ok(t);
            }
        }
    }
    if let Some(path) = &cfg.token_file {
        if path.exists() {
            let t = tokio::fs::read_to_string(path)
                .await
                .with_context(|| format!("failed to read token file {}", path.display()))?;
            let t = t.trim().to_string();
            if !t.is_empty() {
                return Ok(t);
            }
        }
    }
    if cfg.gh_cli {
        if let Some(gh_token) = try_gh_auth_token().await {
            return Ok(gh_token);
        }
    }
    for fallback in ["GITHUB_TOKEN", "GH_TOKEN"] {
        if let Ok(t) = std::env::var(fallback) {
            let t = t.trim().to_string();
            if !t.is_empty() {
                return Ok(t);
            }
        }
    }
    bail!(
        "no GitHub token found: login with `gh auth login`, set RUNNERKIT_TOKEN / GITHUB_TOKEN, or configure github.token_file"
    )
}

async fn try_gh_auth_token() -> Option<String> {
    let candidates: &[&str] = if cfg!(target_os = "macos") {
        &["gh", "/opt/homebrew/bin/gh", "/usr/local/bin/gh"]
    } else if cfg!(windows) {
        &["gh", r"C:\Program Files\GitHub CLI\gh.exe"]
    } else {
        &["gh", "/usr/bin/gh", "/usr/local/bin/gh"]
    };
    for bin in candidates {
        let fut = Command::new(bin).args(["auth", "token"]).output();
        if let Ok(Ok(out)) = tokio::time::timeout(Duration::from_secs(5), fut).await {
            if out.status.success() {
                let token = String::from_utf8_lossy(&out.stdout).trim().to_string();
                if !token.is_empty() {
                    return Some(token);
                }
            }
        }
    }
    None
}

#[derive(Clone)]
pub struct GitHubClient {
    http: Client,
    cfg: GitHubConfig,
    api_base: String,
    token: Arc<RwLock<String>>,
    auth_header: Arc<RwLock<HeaderValue>>,
    etags: Arc<Mutex<HashMap<String, String>>>,
    rate_limited_until: Arc<Mutex<Option<Instant>>>,
    rate_limit_remaining: Arc<Mutex<Option<u64>>>,
}

impl GitHubClient {
    pub async fn new(cfg: GitHubConfig) -> Result<Self> {
        let token = resolve_token(&cfg).await?;
        Self::with_token(cfg, token)
    }

    pub fn with_token(cfg: GitHubConfig, token: String) -> Result<Self> {
        let mut default_headers = HeaderMap::new();
        default_headers.insert(
            ACCEPT,
            HeaderValue::from_static("application/vnd.github+json"),
        );
        default_headers.insert(
            "X-GitHub-Api-Version",
            HeaderValue::from_static("2022-11-28"),
        );
        default_headers.insert(USER_AGENT, HeaderValue::from_static("RunnerKit/0.2"));
        let auth_val = HeaderValue::from_str(&format!("Bearer {token}"))?;
        let http = Client::builder()
            .timeout(Duration::from_secs(25))
            .tcp_nodelay(true)
            .default_headers(default_headers)
            .build()?;
        let api_base = cfg.api_base().to_string();
        Ok(Self {
            http,
            cfg,
            api_base,
            token: Arc::new(RwLock::new(token)),
            auth_header: Arc::new(RwLock::new(auth_val)),
            etags: Arc::new(Mutex::new(HashMap::new())),
            rate_limited_until: Arc::new(Mutex::new(None)),
            rate_limit_remaining: Arc::new(Mutex::new(None)),
        })
    }

    pub async fn refresh_token(&self) -> Result<()> {
        let token = resolve_token(&self.cfg).await?;
        let auth_val = HeaderValue::from_str(&format!("Bearer {token}"))?;
        *self.token.write().unwrap_or_else(|e| e.into_inner()) = token;
        *self.auth_header.write().unwrap_or_else(|e| e.into_inner()) = auth_val;
        Ok(())
    }

    pub fn rate_limit_backoff_remaining(&self) -> Option<Duration> {
        let mut guard = self
            .rate_limited_until
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let until = (*guard)?;
        let now = Instant::now();
        if until > now {
            Some(until.duration_since(now))
        } else {
            *guard = None;
            None
        }
    }

    pub fn cached_rate_limit_remaining(&self) -> Option<u64> {
        *self
            .rate_limit_remaining
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    pub fn prune_etags(&self, active_repos: &[String]) {
        let active: HashSet<&str> = active_repos.iter().map(String::as_str).collect();
        self.etags
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|k, _| active.contains(k.as_str()));
    }

    pub fn etag_count(&self) -> usize {
        self.etags.lock().unwrap_or_else(|e| e.into_inner()).len()
    }

    fn record_rate_limit_headers(
        &self,
        status: StatusCode,
        headers: &HeaderMap,
        body_hint: &str,
    ) -> Option<Duration> {
        let remaining = headers
            .get("x-ratelimit-remaining")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.trim().parse::<u64>().ok());
        if let Some(rem) = remaining {
            *self
                .rate_limit_remaining
                .lock()
                .unwrap_or_else(|e| e.into_inner()) = Some(rem);
        }

        let retry_after_secs = headers
            .get("retry-after")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.trim().parse::<u64>().ok());

        let reset_wait_secs = headers
            .get("x-ratelimit-reset")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.trim().parse::<u64>().ok())
            .map(|reset_epoch| {
                let now_epoch = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map(|d| d.as_secs())
                    .unwrap_or(0);
                reset_epoch.saturating_sub(now_epoch).max(1)
            });

        let body_lower = body_hint.to_ascii_lowercase();
        let is_rate_limited = status == StatusCode::TOO_MANY_REQUESTS
            || (status == StatusCode::FORBIDDEN
                && (remaining == Some(0)
                    || retry_after_secs.is_some()
                    || body_lower.contains("rate limit")
                    || body_lower.contains("secondary rate")
                    || body_lower.contains("abuse detection")));

        if !is_rate_limited {
            return None;
        }

        let wait_secs = retry_after_secs
            .or(reset_wait_secs)
            .unwrap_or(60)
            .clamp(1, 3600);
        let backoff = Duration::from_secs(wait_secs);
        let new_until = Instant::now() + backoff;
        let mut guard = self
            .rate_limited_until
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        *guard = Some(match *guard {
            Some(prev) if prev > new_until => prev,
            _ => new_until,
        });
        Some(backoff)
    }

    pub async fn check_rate_limit(&self) -> Result<GitHubRateLimitInfo> {
        let url = format!("{}/rate_limit", self.api_base);
        let resp = self
            .http
            .get(&url)
            .headers(self.base_headers()?)
            .send()
            .await?;
        let status = resp.status();
        let headers = resp.headers().clone();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            self.record_rate_limit_headers(status, &headers, &body);
            bail!("GitHub /rate_limit failed (HTTP {status}): {body}");
        }
        #[derive(Deserialize)]
        struct RateLimitResp {
            resources: RateLimitResources,
        }
        #[derive(Deserialize)]
        struct RateLimitResources {
            core: RateLimitCore,
        }
        #[derive(Deserialize)]
        struct RateLimitCore {
            limit: u64,
            remaining: u64,
            reset: u64,
        }
        let body: RateLimitResp = resp.json().await?;
        *self
            .rate_limit_remaining
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(body.resources.core.remaining);
        Ok(GitHubRateLimitInfo {
            limit: body.resources.core.limit,
            remaining: body.resources.core.remaining,
            reset_epoch_secs: body.resources.core.reset,
        })
    }

    fn base_headers(&self) -> Result<HeaderMap> {
        let auth = self
            .auth_header
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let mut h = HeaderMap::with_capacity(2);
        h.insert(AUTHORIZATION, auth);
        Ok(h)
    }

    pub async fn discover_repos(&self) -> Result<Vec<String>> {
        let excluded: HashSet<String> = self
            .cfg
            .exclude_repos
            .iter()
            .map(|r| r.trim().to_ascii_lowercase())
            .collect();
        let mut seen = HashSet::new();
        let mut out = Vec::new();
        let mut add = |repo: String| {
            let trimmed = repo.trim().to_string();
            if trimmed.is_empty() {
                return;
            }
            let key = trimmed.to_ascii_lowercase();
            if !excluded.contains(&key) && seen.insert(key) {
                out.push(trimmed);
            }
        };

        for r in &self.cfg.repos {
            add(r.clone());
        }

        if let Some(wait) = self.rate_limit_backoff_remaining() {
            bail!(
                "GitHub API rate-limit backoff active ({}s remaining)",
                wait.as_secs().max(1)
            );
        }

        let target_limit = self.cfg.recent_repos.clamp(1, 1000);
        match self.cfg.scope {
            ScopeMode::Repos => {}
            ScopeMode::Org => {
                let org = self
                    .cfg
                    .org
                    .as_deref()
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| anyhow!("github.org is required when github.scope == org"))?;
                #[derive(Deserialize)]
                struct RepoItem {
                    full_name: String,
                    #[serde(default)]
                    archived: bool,
                }
                let mut page = 1usize;
                let mut discovered = 0usize;
                while discovered < target_limit && page <= 10 {
                    let per_page = (target_limit - discovered).min(100);
                    let url = format!(
                        "{}/orgs/{org}/repos?sort=pushed&direction=desc&per_page={per_page}&page={page}",
                        self.api_base
                    );
                    let resp = self
                        .http
                        .get(&url)
                        .headers(self.base_headers()?)
                        .send()
                        .await?;
                    let status = resp.status();
                    let headers = resp.headers().clone();
                    if !status.is_success() {
                        let body = resp.text().await.unwrap_or_default();
                        if let Some(backoff) =
                            self.record_rate_limit_headers(status, &headers, &body)
                        {
                            bail!(
                                "list org repos {org}: HTTP {status} rate-limited (retry after {}s)",
                                backoff.as_secs()
                            );
                        }
                        bail!("list org repos {org}: HTTP {status}: {body}");
                    }
                    self.record_rate_limit_headers(status, &headers, "");
                    let items: Vec<RepoItem> = resp.json().await?;
                    let count = items.len();
                    for item in items {
                        if !item.archived {
                            add(item.full_name);
                            discovered += 1;
                            if discovered >= target_limit {
                                break;
                            }
                        }
                    }
                    if count < per_page {
                        break;
                    }
                    page += 1;
                }
            }
            ScopeMode::All => {
                let affiliations = if self.cfg.include_orgs {
                    "[OWNER, ORGANIZATION_MEMBER]"
                } else {
                    "[OWNER]"
                };
                #[derive(Deserialize)]
                struct GqlResp {
                    data: Option<GqlData>,
                }
                #[derive(Deserialize)]
                struct GqlData {
                    viewer: GqlViewer,
                }
                #[derive(Deserialize)]
                struct GqlViewer {
                    repositories: GqlRepos,
                }
                #[derive(Deserialize)]
                struct GqlRepos {
                    nodes: Vec<GqlRepoNode>,
                    #[serde(rename = "pageInfo", default)]
                    page_info: Option<GqlPageInfo>,
                }
                #[derive(Deserialize)]
                struct GqlPageInfo {
                    #[serde(rename = "hasNextPage", default)]
                    has_next_page: bool,
                    #[serde(rename = "endCursor", default)]
                    end_cursor: Option<String>,
                }
                #[derive(Deserialize)]
                struct GqlRepoNode {
                    #[serde(rename = "nameWithOwner")]
                    name_with_owner: String,
                }

                let mut cursor: Option<String> = None;
                let mut discovered = 0usize;
                for _page in 0..10 {
                    if discovered >= target_limit {
                        break;
                    }
                    let page_size = (target_limit - discovered).min(100);
                    let query = format!(
                        "query($after: String) {{ viewer {{ repositories(first: {page_size}, after: $after, affiliations: {affiliations}, isArchived: false, orderBy: {{field: PUSHED_AT, direction: DESC}}) {{ pageInfo {{ hasNextPage endCursor }} nodes {{ nameWithOwner }} }} }} }}"
                    );
                    let resp = self
                        .http
                        .post(format!("{}/graphql", self.api_base))
                        .headers(self.base_headers()?)
                        .json(&json!({ "query": query, "variables": { "after": cursor } }))
                        .send()
                        .await?;
                    let status = resp.status();
                    let headers = resp.headers().clone();
                    if !status.is_success() {
                        let body = resp.text().await.unwrap_or_default();
                        if let Some(backoff) =
                            self.record_rate_limit_headers(status, &headers, &body)
                        {
                            bail!(
                                "GraphQL repo discovery rate-limited (HTTP {status}, retry after {}s)",
                                backoff.as_secs()
                            );
                        }
                        bail!("GraphQL repo discovery failed (HTTP {status}): {body}");
                    }
                    self.record_rate_limit_headers(status, &headers, "");
                    let body: GqlResp = resp.json().await?;
                    let Some(data) = body.data else {
                        break;
                    };
                    let repos_page = data.viewer.repositories;
                    let page_count = repos_page.nodes.len();
                    for node in repos_page.nodes {
                        add(node.name_with_owner);
                        discovered += 1;
                        if discovered >= target_limit {
                            break;
                        }
                    }
                    let next_cursor = repos_page
                        .page_info
                        .filter(|pi| pi.has_next_page)
                        .and_then(|pi| pi.end_cursor);
                    if next_cursor.is_none() || page_count == 0 {
                        break;
                    }
                    cursor = next_cursor;
                }
            }
        }
        self.prune_etags(&out);
        Ok(out)
    }

    /// Concurrently polls repositories with per-repo `ETag` (`If-None-Match`) caching.
    pub async fn poll_all_queued_jobs(
        &self,
        repos: &[String],
        concurrency: usize,
    ) -> Vec<(String, Result<Vec<QueuedJob>>)> {
        let sem = Arc::new(Semaphore::new(concurrency.max(1)));
        let mut futs = FuturesUnordered::new();

        for repo in repos {
            let client = self.clone();
            let repo_name = repo.clone();
            let sem = sem.clone();
            futs.push(async move {
                let _permit = sem.acquire_owned().await.ok();
                let res = client.list_queued_jobs_for_repo(&repo_name).await;
                (repo_name, res)
            });
        }

        let mut results = Vec::with_capacity(repos.len());
        while let Some(item) = futs.next().await {
            results.push(item);
        }
        results
    }

    pub async fn list_queued_jobs_for_repo(&self, repo: &str) -> Result<Vec<QueuedJob>> {
        if let Some(wait) = self.rate_limit_backoff_remaining() {
            bail!(
                "GitHub API rate-limit backoff active for {repo} ({}s remaining)",
                wait.as_secs().max(1)
            );
        }

        let runs_url = format!("{}/repos/{repo}/actions/runs?per_page=10", self.api_base);
        let mut headers = self.base_headers()?;
        if let Some(etag) = self
            .etags
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(repo)
            .cloned()
        {
            if let Ok(val) = HeaderValue::from_str(&etag) {
                headers.insert(IF_NONE_MATCH, val);
            }
        }

        let resp = self.http.get(&runs_url).headers(headers).send().await?;
        let status = resp.status();
        let resp_headers = resp.headers().clone();
        if status == StatusCode::NOT_MODIFIED {
            self.record_rate_limit_headers(status, &resp_headers, "");
            return Ok(Vec::new());
        }
        if status == StatusCode::NOT_FOUND {
            self.etags
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(repo);
            return Ok(Vec::new());
        }
        if status == StatusCode::FORBIDDEN || status == StatusCode::TOO_MANY_REQUESTS {
            let body = resp.text().await.unwrap_or_default();
            if let Some(backoff) = self.record_rate_limit_headers(status, &resp_headers, &body) {
                bail!(
                    "list runs for {repo}: HTTP {status} rate-limited (backoff {}s)",
                    backoff.as_secs()
                );
            }
            bail!("list runs for {repo}: HTTP {status} forbidden/permission denied: {body}");
        }
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            bail!("list runs for {repo}: HTTP {status}: {body}");
        }
        self.record_rate_limit_headers(status, &resp_headers, "");

        let new_etag = resp_headers
            .get(ETAG)
            .and_then(|v| v.to_str().ok())
            .map(ToOwned::to_owned);

        #[derive(Deserialize)]
        struct RunsResp {
            workflow_runs: Vec<RunItem>,
        }
        #[derive(Deserialize)]
        struct RunItem {
            id: u64,
            status: Option<String>,
        }

        let runs_body: RunsResp = resp.json().await?;
        let active_runs: Vec<u64> = runs_body
            .workflow_runs
            .into_iter()
            .filter(|r| {
                matches!(
                    r.status.as_deref(),
                    Some("queued") | Some("in_progress") | Some("waiting") | Some("requested")
                )
            })
            .take(5)
            .map(|r| r.id)
            .collect();

        if active_runs.is_empty() {
            if let Some(etag) = new_etag {
                self.etags
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .insert(repo.to_string(), etag);
            }
            return Ok(Vec::new());
        }

        // Skip ETag while a workflow run is active so newly queued matrix jobs are picked up promptly.
        self.etags
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(repo);

        #[derive(Deserialize)]
        struct JobsResp {
            jobs: Vec<JobItem>,
        }
        #[derive(Deserialize)]
        struct JobItem {
            id: u64,
            name: String,
            status: String,
            labels: Vec<String>,
            html_url: Option<String>,
        }

        let sem = Arc::new(Semaphore::new(4));
        let mut futs = FuturesUnordered::new();
        for run_id in active_runs {
            let client = self.clone();
            let repo_owned = repo.to_string();
            let sem = sem.clone();
            futs.push(async move {
                let _permit = sem.acquire_owned().await.ok();
                if client.rate_limit_backoff_remaining().is_some() {
                    return Ok(Vec::new());
                }
                let jobs_url = format!(
                    "{}/repos/{repo_owned}/actions/runs/{run_id}/jobs?filter=latest&per_page=100",
                    client.api_base
                );
                let Ok(resp) = client
                    .http
                    .get(&jobs_url)
                    .headers(client.base_headers()?)
                    .send()
                    .await
                else {
                    return Ok(Vec::new());
                };
                let j_status = resp.status();
                let j_headers = resp.headers().clone();
                if j_status == StatusCode::FORBIDDEN || j_status == StatusCode::TOO_MANY_REQUESTS {
                    let body = resp.text().await.unwrap_or_default();
                    if let Some(backoff) =
                        client.record_rate_limit_headers(j_status, &j_headers, &body)
                    {
                        bail!(
                            "list jobs for {repo_owned} run {run_id}: HTTP {j_status} rate-limited (backoff {}s)",
                            backoff.as_secs()
                        );
                    }
                    bail!(
                        "list jobs for {repo_owned} run {run_id}: HTTP {j_status} forbidden: {body}"
                    );
                }
                if !j_status.is_success() {
                    return Ok(Vec::new());
                }
                client.record_rate_limit_headers(j_status, &j_headers, "");
                let Ok(jobs_body) = resp.json::<JobsResp>().await else {
                    return Ok(Vec::new());
                };
                let mut run_queued = Vec::new();
                for job in jobs_body.jobs {
                    if job.status.eq_ignore_ascii_case("queued") {
                        run_queued.push(QueuedJob {
                            id: job.id,
                            run_id,
                            repo: repo_owned.clone(),
                            name: job.name,
                            labels: job.labels,
                            html_url: job.html_url.unwrap_or_default(),
                        });
                    }
                }
                Ok(run_queued)
            });
        }

        let mut queued = Vec::new();
        while let Some(res) = futs.next().await {
            let mut batch = res?;
            queued.append(&mut batch);
        }
        Ok(queued)
    }

    pub async fn generate_jit_config(
        &self,
        repo: &str,
        runner_name: &str,
        labels: &[String],
        work_folder: &str,
    ) -> Result<String> {
        let url = match (&self.cfg.scope, &self.cfg.org) {
            (ScopeMode::Org, Some(org)) if !org.is_empty() => {
                format!(
                    "{}/orgs/{org}/actions/runners/generate-jitconfig",
                    self.api_base
                )
            }
            _ => format!(
                "{}/repos/{repo}/actions/runners/generate-jitconfig",
                self.api_base
            ),
        };

        let payload = json!({
            "name": runner_name,
            "runner_group_id": self.cfg.runner_group_id.max(1),
            "labels": labels,
            "work_folder": work_folder,
        });

        let resp = self
            .http
            .post(&url)
            .headers(self.base_headers()?)
            .json(&payload)
            .send()
            .await?;

        let status = resp.status();
        let resp_headers = resp.headers().clone();
        if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            self.record_rate_limit_headers(status, &resp_headers, &text);
            bail!("generate-jitconfig failed for {repo} (HTTP {status}): {text}");
        }
        self.record_rate_limit_headers(status, &resp_headers, "");

        #[derive(Deserialize)]
        struct JitResp {
            encoded_jit_config: String,
        }
        let body: JitResp = resp.json().await?;
        if body.encoded_jit_config.is_empty() {
            bail!("generate-jitconfig returned empty config");
        }
        Ok(body.encoded_jit_config)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::extract::Query;
    use axum::http::HeaderValue;
    use axum::response::{IntoResponse, Response};
    use axum::routing::{get, post};
    use axum::{Json, Router};
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn handles_403_429_rate_limit_backoff_and_custom_runner_group_id() {
        let seen_group = Arc::new(Mutex::new(None::<u64>));
        let seen_group_c = seen_group.clone();

        let app = Router::new()
            .route(
                "/repos/org/forbidden/actions/runs",
                get(|| async {
                    (
                        StatusCode::FORBIDDEN,
                        "Resource not accessible by integration",
                    )
                }),
            )
            .route(
                "/repos/org/ratelimited/actions/runs",
                get(|| async {
                    let mut resp =
                        (StatusCode::TOO_MANY_REQUESTS, "secondary rate limit").into_response();
                    resp.headers_mut()
                        .insert("retry-after", HeaderValue::from_static("3"));
                    resp
                }),
            )
            .route(
                "/repos/org/missing/actions/runs",
                get(|| async { StatusCode::NOT_FOUND }),
            )
            .route(
                "/repos/org/ok/actions/runners/generate-jitconfig",
                post(move |Json(body): Json<serde_json::Value>| {
                    let sg = seen_group_c.clone();
                    async move {
                        *sg.lock().unwrap() = body["runner_group_id"].as_u64();
                        Json(json!({ "encoded_jit_config": "jit-custom-group" }))
                    }
                }),
            );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let cfg = GitHubConfig {
            scope: ScopeMode::Repos,
            api_base_url: Some(format!("http://{addr}")),
            runner_group_id: 42,
            ..Default::default()
        };
        let gh = GitHubClient::with_token(cfg, "tok".into()).unwrap();

        // 404 returns empty Ok.
        assert!(gh
            .list_queued_jobs_for_repo("org/missing")
            .await
            .unwrap()
            .is_empty());

        // Non-rate-limit 403 returns Err (never swallowed as empty Ok!).
        let err_403 = gh
            .list_queued_jobs_for_repo("org/forbidden")
            .await
            .unwrap_err();
        assert!(err_403.to_string().contains("403"), "err={err_403}");
        assert!(gh.rate_limit_backoff_remaining().is_none());

        // generate_jit_config passes configured runner_group_id=42.
        let jit = gh
            .generate_jit_config("org/ok", "rk-1", &["self-hosted".into()], "_work")
            .await
            .unwrap();
        assert_eq!(jit, "jit-custom-group");
        assert_eq!(*seen_group.lock().unwrap(), Some(42));

        // 429 sets rate-limit backoff and subsequent calls immediately fail fast.
        let err_429 = gh
            .list_queued_jobs_for_repo("org/ratelimited")
            .await
            .unwrap_err();
        assert!(
            err_429.to_string().contains("rate-limited"),
            "err={err_429}"
        );
        assert!(gh.rate_limit_backoff_remaining().is_some());
        let blocked = gh
            .list_queued_jobs_for_repo("org/missing")
            .await
            .unwrap_err();
        assert!(blocked.to_string().contains("backoff active"));
    }

    #[tokio::test]
    async fn discover_repos_paginates_org_and_graphql_and_prunes_etags() {
        let app = Router::new()
            .route(
                "/orgs/myorg/repos",
                get(|Query(q): Query<HashMap<String, String>>| async move {
                    let page = q.get("page").map(String::as_str).unwrap_or("1");
                    let items: Vec<serde_json::Value> = if page == "1" {
                        (1..=100)
                            .map(|i| json!({ "full_name": format!("myorg/repo-{i}"), "archived": false }))
                            .collect()
                    } else {
                        vec![
                            json!({ "full_name": "myorg/repo-101", "archived": false }),
                            json!({ "full_name": "myorg/repo-archived", "archived": true }),
                        ]
                    };
                    Json(items)
                }),
            )
            .route(
                "/graphql",
                post(|Json(body): Json<serde_json::Value>| async move {
                    let after = body["variables"]["after"].as_str();
                    let resp: Response = if after.is_none() {
                        Json(json!({
                            "data": {
                                "viewer": {
                                    "repositories": {
                                        "pageInfo": { "hasNextPage": true, "endCursor": "c1" },
                                        "nodes": [
                                            { "nameWithOwner": "user/r1" },
                                            { "nameWithOwner": "user/r2" }
                                        ]
                                    }
                                }
                            }
                        }))
                        .into_response()
                    } else {
                        Json(json!({
                            "data": {
                                "viewer": {
                                    "repositories": {
                                        "pageInfo": { "hasNextPage": false, "endCursor": null },
                                        "nodes": [
                                            { "nameWithOwner": "user/r3" }
                                        ]
                                    }
                                }
                            }
                        }))
                        .into_response()
                    };
                    resp
                }),
            );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        // Org multi-page discovery (> 100 repos) + ETag pruning.
        let org_cfg = GitHubConfig {
            scope: ScopeMode::Org,
            org: Some("myorg".into()),
            recent_repos: 150,
            api_base_url: Some(format!("http://{addr}")),
            ..Default::default()
        };
        let gh_org = GitHubClient::with_token(org_cfg, "tok".into()).unwrap();
        gh_org
            .etags
            .lock()
            .unwrap()
            .insert("myorg/deleted-repo".into(), "\"old\"".into());
        gh_org
            .etags
            .lock()
            .unwrap()
            .insert("myorg/repo-1".into(), "\"keep\"".into());
        let org_repos = gh_org.discover_repos().await.unwrap();
        assert_eq!(org_repos.len(), 101);
        assert!(org_repos.contains(&"myorg/repo-101".to_string()));
        assert_eq!(gh_org.etag_count(), 1);

        // GraphQL cursor pagination.
        let all_cfg = GitHubConfig {
            scope: ScopeMode::All,
            recent_repos: 10,
            api_base_url: Some(format!("http://{addr}")),
            ..Default::default()
        };
        let gh_all = GitHubClient::with_token(all_cfg, "tok".into()).unwrap();
        let all_repos = gh_all.discover_repos().await.unwrap();
        assert_eq!(all_repos, vec!["user/r1", "user/r2", "user/r3"]);
    }
}
