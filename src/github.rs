use crate::config::{AuthConfig, ScopeConfig, ScopeMode};
use anyhow::{anyhow, bail, Context, Result};
use reqwest::header::{
    HeaderMap, HeaderValue, ACCEPT, AUTHORIZATION, ETAG, IF_NONE_MATCH, USER_AGENT,
};
use reqwest::{Client, StatusCode};
use serde::Deserialize;
use serde_json::json;
use std::collections::{HashMap, HashSet};
use std::time::Duration;
use tokio::process::Command;

#[derive(Debug, Clone)]
pub struct QueuedJob {
    pub id: u64,
    #[allow(dead_code)]
    pub run_id: u64,
    pub repo: String,
    pub name: String,
    pub labels: Vec<String>,
    #[allow(dead_code)]
    pub html_url: String,
}

pub async fn resolve_token(auth: &AuthConfig) -> Result<String> {
    if let Ok(t) = std::env::var("RUNNERKIT_TOKEN") {
        let t = t.trim().to_string();
        if !t.is_empty() {
            return Ok(t);
        }
    }
    if let Some(env_name) = &auth.token_env {
        if let Ok(t) = std::env::var(env_name) {
            let t = t.trim().to_string();
            if !t.is_empty() {
                return Ok(t);
            }
        }
    }
    if let Some(path) = &auth.token_file {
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
    if auth.gh_cli {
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
    bail!("no GitHub token found: login with `gh auth login`, set RUNNERKIT_TOKEN / GITHUB_TOKEN, or set auth.token_file")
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

pub struct GitHubClient {
    http: Client,
    auth: AuthConfig,
    token: String,
    etags: HashMap<String, String>,
}

impl GitHubClient {
    pub async fn new(auth: AuthConfig) -> Result<Self> {
        let token = resolve_token(&auth).await?;
        let http = Client::builder().timeout(Duration::from_secs(25)).build()?;
        Ok(Self {
            http,
            auth,
            token,
            etags: HashMap::new(),
        })
    }

    pub async fn refresh_token(&mut self) -> Result<()> {
        self.token = resolve_token(&self.auth).await?;
        Ok(())
    }

    fn base_headers(&self) -> Result<HeaderMap> {
        let mut h = HeaderMap::new();
        h.insert(
            AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {}", self.token))?,
        );
        h.insert(
            ACCEPT,
            HeaderValue::from_static("application/vnd.github+json"),
        );
        h.insert(
            "X-GitHub-Api-Version",
            HeaderValue::from_static("2022-11-28"),
        );
        h.insert(USER_AGENT, HeaderValue::from_static("RunnerKit/0.1"));
        Ok(h)
    }

    pub async fn discover_repos(&self, scope: &ScopeConfig) -> Result<Vec<String>> {
        let excluded: HashSet<String> = scope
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

        for r in &scope.extra_repos {
            add(r.clone());
        }

        let limit = scope.recent_repos.clamp(1, 100);
        match scope.mode {
            ScopeMode::Repos => {}
            ScopeMode::Org => {
                let org = scope
                    .org
                    .as_deref()
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| anyhow!("scope.org is required when scope.mode == org"))?;
                let url = format!(
                    "https://api.github.com/orgs/{org}/repos?sort=pushed&direction=desc&per_page={limit}"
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
                let affiliations = if scope.include_orgs {
                    "[OWNER, ORGANIZATION_MEMBER]"
                } else {
                    "[OWNER]"
                };
                let query = format!(
                    "query {{ viewer {{ repositories(first: {limit}, affiliations: {affiliations}, isArchived: false, orderBy: {{field: PUSHED_AT, direction: DESC}}) {{ nodes {{ nameWithOwner }} }} }} }}"
                );
                let resp = self
                    .http
                    .post("https://api.github.com/graphql")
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

    pub async fn list_queued_jobs_for_repo(&mut self, repo: &str) -> Result<Vec<QueuedJob>> {
        let runs_url = format!("https://api.github.com/repos/{repo}/actions/runs?per_page=10");
        let mut headers = self.base_headers()?;
        if let Some(etag) = self.etags.get(repo) {
            if let Ok(val) = HeaderValue::from_str(etag) {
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
                self.etags.insert(repo.to_string(), etag);
            }
            return Ok(Vec::new());
        }

        // Skip ETag while a workflow run is active so newly queued matrix jobs are picked up promptly.
        self.etags.remove(repo);

        let mut queued = Vec::new();
        for run_id in active_runs {
            let jobs_url = format!(
                "https://api.github.com/repos/{repo}/actions/runs/{run_id}/jobs?filter=latest&per_page=100"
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
        scope: &ScopeConfig,
        repo: &str,
        runner_name: &str,
        labels: &[String],
        work_folder: &str,
    ) -> Result<String> {
        let url = match (&scope.mode, &scope.org) {
            (ScopeMode::Org, Some(org)) if !org.is_empty() => {
                format!("https://api.github.com/orgs/{org}/actions/runners/generate-jitconfig")
            }
            _ => format!("https://api.github.com/repos/{repo}/actions/runners/generate-jitconfig"),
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
