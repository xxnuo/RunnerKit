use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

pub const DEFAULT_RUNNER_VERSION: &str = "2.339.1";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum ScopeMode {
    #[default]
    All,
    Repos,
    Org,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScopeConfig {
    #[serde(default)]
    pub mode: ScopeMode,
    #[serde(default = "default_recent_repos")]
    pub recent_repos: usize,
    #[serde(default = "default_true")]
    pub include_orgs: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extra_repos: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub exclude_repos: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub org: Option<String>,
}

fn default_recent_repos() -> usize {
    25
}

fn default_true() -> bool {
    true
}

impl Default for ScopeConfig {
    fn default() -> Self {
        Self {
            mode: ScopeMode::All,
            recent_repos: default_recent_repos(),
            include_orgs: true,
            extra_repos: Vec::new(),
            exclude_repos: Vec::new(),
            org: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuthConfig {
    #[serde(default = "default_true")]
    pub gh_cli: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_env: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_file: Option<PathBuf>,
}

impl Default for AuthConfig {
    fn default() -> Self {
        Self {
            gh_cli: true,
            token_env: None,
            token_file: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DockerConfig {
    pub image: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub template: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub docker_host: Option<String>,
    #[serde(default)]
    pub orbstack: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extra_args: Vec<String>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub env: HashMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TartConfig {
    pub base_image: String,
    pub base_vm: String,
    #[serde(default = "default_tart_cred")]
    pub ssh_user: String,
    #[serde(default = "default_tart_cred")]
    pub ssh_password: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_mb: Option<u32>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub env: HashMap<String, String>,
}

fn default_tart_cred() -> String {
    "admin".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct LocalConfig {
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub env: HashMap<String, String>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum BackendType {
    Docker,
    Tart,
    Local,
}

impl std::fmt::Display for BackendType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Docker => write!(f, "docker"),
            Self::Tart => write!(f, "tart"),
            Self::Local => write!(f, "local"),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunnerConfig {
    pub name: String,
    pub labels: Vec<String>,
    #[serde(default = "default_concurrency")]
    pub concurrency: usize,
    #[serde(default = "default_poll_interval")]
    pub poll_interval_secs: u64,
    #[serde(default = "default_runner_version")]
    pub runner_version: String,
    #[serde(default)]
    pub scope: ScopeConfig,
    #[serde(default)]
    pub auth: AuthConfig,
    pub backend: BackendType,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub docker: Option<DockerConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tart: Option<TartConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local: Option<LocalConfig>,
}

fn default_concurrency() -> usize {
    1
}

fn default_poll_interval() -> u64 {
    10
}

fn default_runner_version() -> String {
    DEFAULT_RUNNER_VERSION.to_string()
}

#[derive(Debug, Clone)]
pub struct RunnerPaths {
    pub home: PathBuf,
    pub root: PathBuf,
    pub config_file: PathBuf,
    pub cache_root: PathBuf,
    pub work_root: PathBuf,
    pub build_dir: PathBuf,
    pub runner_bin_dir: PathBuf,
    pub log_file: PathBuf,
}

impl RunnerPaths {
    pub fn for_runner(home: &Path, name: &str) -> Self {
        let root = home.join("runners").join(name);
        Self {
            home: home.to_path_buf(),
            config_file: root.join("config.json"),
            cache_root: root.join("cache"),
            work_root: root.join("work"),
            build_dir: root.join("build"),
            runner_bin_dir: root.join("runner-bin"),
            log_file: root.join("runnerkit.log"),
            root,
        }
    }

    pub fn slot_cache_dir(&self, slot: usize) -> PathBuf {
        self.cache_root.join(format!("slot-{slot}"))
    }
}

pub fn default_home_dir() -> Result<PathBuf> {
    if let Ok(env_home) = std::env::var("RUNNERKIT_HOME") {
        let trimmed = env_home.trim();
        if !trimmed.is_empty() {
            return Ok(PathBuf::from(trimmed));
        }
    }
    if cfg!(windows) {
        return Ok(PathBuf::from(r"C:\RunnerKit"));
    }
    let home = dirs::home_dir().context("cannot determine home directory")?;
    Ok(home.join(".runnerkit"))
}

pub fn validate_name(name: &str) -> Result<()> {
    if name.is_empty() || name.len() > 48 {
        bail!("runner name must be 1..48 characters");
    }
    if !name
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
    {
        bail!("runner name {name:?} may only contain ASCII letters, digits, '-' and '_'");
    }
    Ok(())
}

impl RunnerConfig {
    pub fn apply_defaults(&mut self) {
        if self.concurrency == 0 {
            self.concurrency = 1;
        }
        if self.poll_interval_secs == 0 {
            self.poll_interval_secs = 10;
        }
        if self.runner_version.is_empty() {
            self.runner_version = DEFAULT_RUNNER_VERSION.to_string();
        }
        if self.scope.recent_repos == 0 {
            self.scope.recent_repos = 25;
        }
        if let Some(tart) = self.tart.as_mut() {
            if tart.ssh_user.is_empty() {
                tart.ssh_user = "admin".to_string();
            }
            if tart.ssh_password.is_empty() {
                tart.ssh_password = "admin".to_string();
            }
        }
        if self.backend == BackendType::Local && self.local.is_none() {
            self.local = Some(LocalConfig::default());
        }
    }

    pub fn validate(&self) -> Result<()> {
        validate_name(&self.name)?;
        if self.concurrency < 1 {
            bail!("concurrency must be >= 1");
        }
        match self.backend {
            BackendType::Docker => {
                if self
                    .docker
                    .as_ref()
                    .map(|d| d.image.is_empty())
                    .unwrap_or(true)
                {
                    bail!("docker.image is required for docker backend");
                }
            }
            BackendType::Tart => {
                if self
                    .tart
                    .as_ref()
                    .map(|t| t.base_vm.is_empty())
                    .unwrap_or(true)
                {
                    bail!("tart.base_vm is required for tart backend");
                }
            }
            BackendType::Local => {}
        }
        Ok(())
    }

    pub fn normalized_labels(&self) -> Vec<String> {
        let mut has_self_hosted = false;
        let mut seen = HashSet::new();
        let mut out = Vec::with_capacity(self.labels.len() + 1);
        for raw in &self.labels {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                continue;
            }
            let lower = trimmed.to_ascii_lowercase();
            if lower == "self-hosted" {
                has_self_hosted = true;
            }
            if seen.insert(lower) {
                out.push(trimmed.to_string());
            }
        }
        if !has_self_hosted {
            out.insert(0, "self-hosted".to_string());
        }
        out
    }

    pub fn load(path: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("failed to read config {}", path.display()))?;
        let mut cfg: Self = serde_json::from_str(&text)
            .with_context(|| format!("failed to parse config {}", path.display()))?;
        cfg.apply_defaults();
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn save(&mut self, path: &Path) -> Result<()> {
        self.apply_defaults();
        self.validate()?;
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let mut data = serde_json::to_string_pretty(self)?;
        data.push('\n');
        std::fs::write(path, data)
            .with_context(|| format!("failed to write config {}", path.display()))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
        }
        Ok(())
    }
}

pub fn list_configured_runners(home: &Path) -> Result<Vec<String>> {
    let dir = home.join("runners");
    if !dir.exists() {
        return Ok(Vec::new());
    }
    let mut names = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() && entry.path().join("config.json").exists() {
            if let Some(name) = entry.file_name().to_str() {
                names.push(name.to_string());
            }
        }
    }
    names.sort();
    Ok(names)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_json_config() {
        let cfg = RunnerConfig {
            name: "linux-x64".to_string(),
            labels: vec!["linux".to_string(), "x64".to_string(), "Linux".to_string()],
            concurrency: 2,
            poll_interval_secs: 10,
            runner_version: DEFAULT_RUNNER_VERSION.to_string(),
            scope: ScopeConfig::default(),
            auth: AuthConfig::default(),
            backend: BackendType::Docker,
            docker: Some(DockerConfig {
                image: "runnerkit:linux-x64".to_string(),
                template: Some("linux-x64".to_string()),
                docker_host: None,
                orbstack: false,
                extra_args: vec![],
                env: HashMap::new(),
            }),
            tart: None,
            local: None,
        };
        let encoded = serde_json::to_string_pretty(&cfg).unwrap();
        let mut decoded: RunnerConfig = serde_json::from_str(&encoded).unwrap();
        decoded.apply_defaults();
        assert_eq!(decoded.name, "linux-x64");
        assert_eq!(
            decoded.normalized_labels(),
            vec!["self-hosted", "linux", "x64"]
        );
        cfg.validate().unwrap();
    }

    #[test]
    fn validate_name_rules() {
        assert!(validate_name("linux-x64_1").is_ok());
        assert!(validate_name("").is_err());
        assert!(validate_name("bad/name").is_err());
        assert!(validate_name("bad name").is_err());
    }
}
