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
use std::time::Duration;
use tokio::process::Command;
use tokio::sync::Semaphore;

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
    etags: Arc<Mutex<HashMap<String, String>>>,
}

impl GitHubClient {
    pub async fn new(cfg: GitHubConfig) -> Result<Self> {
        let token = resolve_token(&cfg).await?;
        Self::with_token(cfg, token)
    }

    pub fn with_token(cfg: GitHubConfig, token: String) -> Result<Self> {
        let http = Client::builder().timeout(Duration::from_secs(25)).build()?;
        let api_base = cfg.api_base().to_string();
        Ok(Self {
            http,
            cfg,
            api_base,
            token: Arc::new(RwLock::new(token)),
            etags: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    pub async fn refresh_token(&self) -> Result<()> {
        let token = resolve_token(&self.cfg).await?;
        *self.token.write().unwrap() = token;
        Ok(())
    }

    fn base_headers(&self) -> Result<HeaderMap> {
        let token = self.token.read().unwrap().clone();
        let mut h = HeaderMap::new();
        h.insert(
            AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {token}"))?,
        );
        h.insert(
            ACCEPT,
            HeaderValue::from_static("application/vnd.github+json"),
        );
        h.insert(
            "X-GitHub-Api-Version",
            HeaderValue::from_static("2022-11-28"),
        );
        h.insert(USER_AGENT, HeaderValue::from_static("RunnerKit/0.2"));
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

        let limit = self.cfg.recent_repos.clamp(1, 100);
        match self.cfg.scope {
            ScopeMode::Repos => {}
            ScopeMode::Org => {
                let org = self
                    .cfg
                    .org
                    .as_deref()
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| anyhow!("github.org is required when github.scope == org"))?;
                let url = format!(
                    "{}/orgs/{org}/repos?sort=pushed&direction=desc&per_page={limit}",
                    self.api_base
                );
                let resp = self
                    .http
                    .get(&url)
                    .headers(self.base_headers()?)
                    .send()
                    .await?;
                if !resp.status().is_success() {
                    bail!("list org repos {org}: HTTP {}", resp.status());
                }
                #[derive(Deserialize)]
                struct RepoItem {
                    full_name: String,
                    #[serde(default)]
                    archived: bool,
                }
                let items: Vec<RepoItem> = resp.json().await?;
                for item in items {
                    if !item.archived {
                        add(item.full_name);
                    }
                }
            }
            ScopeMode::All => {
                let affiliations = if self.cfg.include_orgs {
                    "[OWNER, ORGANIZATION_MEMBER]"
                } else {
                    "[OWNER]"
                };
                let query = format!(
                    "query {{ viewer {{ repositories(first: {limit}, affiliations: {affiliations}, isArchived: false, orderBy: {{field: PUSHED_AT, direction: DESC}}) {{ nodes {{ nameWithOwner }} }} }} }}"
                );
                let resp = self
                    .http
                    .post(format!("{}/graphql", self.api_base))
                    .headers(self.base_headers()?)
                    .json(&json!({ "query": query }))
                    .send()
                    .await?;
                if !resp.status().is_success() {
                    let status = resp.status();
                    let body = resp.text().await.unwrap_or_default();
                    bail!("GraphQL repo discovery failed (HTTP {status}): {body}");
                }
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
                }
                #[derive(Deserialize)]
                struct GqlRepoNode {
                    #[serde(rename = "nameWithOwner")]
                    name_with_owner: String,
                }
                let body: GqlResp = resp.json().await?;
                if let Some(data) = body.data {
                    for node in data.viewer.repositories.nodes {
                        add(node.name_with_owner);
                    }
                }
            }
        }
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
        let runs_url = format!("{}/repos/{repo}/actions/runs?per_page=10", self.api_base);
        let mut headers = self.base_headers()?;
        if let Some(etag) = self.etags.lock().unwrap().get(repo).cloned() {
            if let Ok(val) = HeaderValue::from_str(&etag) {
                headers.insert(IF_NONE_MATCH, val);
            }
        }

        let resp = self.http.get(&runs_url).headers(headers).send().await?;
        let status = resp.status();
        if status == StatusCode::NOT_MODIFIED
            || status == StatusCode::NOT_FOUND
            || status == StatusCode::FORBIDDEN
        {
            return Ok(Vec::new());
        }
        if !status.is_success() {
            bail!("list runs for {repo}: HTTP {status}");
        }

        let new_etag = resp
            .headers()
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
                self.etags.lock().unwrap().insert(repo.to_string(), etag);
            }
            return Ok(Vec::new());
        }

        // Skip ETag while a workflow run is active so newly queued matrix jobs are picked up promptly.
        self.etags.lock().unwrap().remove(repo);

        let mut queued = Vec::new();
        for run_id in active_runs {
            let jobs_url = format!(
                "{}/repos/{repo}/actions/runs/{run_id}/jobs?filter=latest&per_page=100",
                self.api_base
            );
            let Ok(resp) = self
                .http
                .get(&jobs_url)
                .headers(self.base_headers()?)
                .send()
                .await
            else {
                continue;
            };
            if !resp.status().is_success() {
                continue;
            }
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
            let Ok(jobs_body) = resp.json::<JobsResp>().await else {
                continue;
            };
            for job in jobs_body.jobs {
                if job.status.eq_ignore_ascii_case("queued") {
                    queued.push(QueuedJob {
                        id: job.id,
                        run_id,
                        repo: repo.to_string(),
                        name: job.name,
                        labels: job.labels,
                        html_url: job.html_url.unwrap_or_default(),
                    });
                }
            }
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
                format!("{}/orgs/{org}/actions/runners/generate-jitconfig", self.api_base)
            }
            _ => format!("{}/repos/{repo}/actions/runners/generate-jitconfig", self.api_base),
        };

        let payload = json!({
            "name": runner_name,
            "runner_group_id": 1,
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

        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            bail!("generate-jitconfig failed for {repo} (HTTP {status}): {text}");
        }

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
