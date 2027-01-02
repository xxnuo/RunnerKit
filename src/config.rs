use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

pub const DEFAULT_CACHE_LISTEN_ADDR: &str = "0.0.0.0:17880";
pub const DEFAULT_CACHE_ADVERTISE_HOST: &str = "host.oskit.internal";
pub const DEFAULT_CONTROL_TCP_ADDR: &str = "127.0.0.1:17881";
pub const DEFAULT_DASHBOARD_LISTEN_ADDR: &str = "127.0.0.1:9080";
pub const DEFAULT_FLEET_TOKEN_ENV: &str = "RUNNERKIT_FLEET_TOKEN";
pub const DEFAULT_FLEET_HEARTBEAT_INTERVAL_SECS: u64 = 3;
pub const DEFAULT_FLEET_NODE_TTL_SECS: u64 = 15;
pub const DEFAULT_GITHUB_API_BASE: &str = "https://api.github.com";

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum FleetRole {
    #[default]
    Standalone,
    Hub,
    Worker,
}

impl FleetRole {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Standalone => "standalone",
            Self::Hub => "hub",
            Self::Worker => "worker",
        }
    }
}

impl std::fmt::Display for FleetRole {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DashboardConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_dashboard_listen_addr")]
    pub listen_addr: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth_token_env: Option<String>,
    /// When true (and `auth_token_env` is configured), read-only API endpoints
    /// (`/api/v1/overview`, `/api/v1/nodes`, `/api/v1/jobs`, logs, SSE) also require authentication.
    #[serde(default)]
    pub auth_read: bool,
}

fn default_dashboard_listen_addr() -> String {
    DEFAULT_DASHBOARD_LISTEN_ADDR.to_string()
}

impl Default for DashboardConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            listen_addr: default_dashboard_listen_addr(),
            auth_token_env: None,
            auth_read: false,
        }
    }
}

impl DashboardConfig {
    pub fn resolved_admin_token(&self) -> (bool, Option<String>) {
        let Some(env_name) = self
            .auth_token_env
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            return (false, None);
        };
        let token = std::env::var(env_name)
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        (true, token)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FleetConfig {
    #[serde(default)]
    pub role: FleetRole,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hub_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub advertise_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_env: Option<String>,
    #[serde(default = "default_fleet_heartbeat_interval_secs")]
    pub heartbeat_interval_secs: u64,
    #[serde(default = "default_fleet_node_ttl_secs")]
    pub node_ttl_secs: u64,
}

fn default_fleet_heartbeat_interval_secs() -> u64 {
    DEFAULT_FLEET_HEARTBEAT_INTERVAL_SECS
}

fn default_fleet_node_ttl_secs() -> u64 {
    DEFAULT_FLEET_NODE_TTL_SECS
}

impl Default for FleetConfig {
    fn default() -> Self {
        Self {
            role: FleetRole::Standalone,
            hub_url: None,
            advertise_url: None,
            token_env: None,
            heartbeat_interval_secs: default_fleet_heartbeat_interval_secs(),
            node_ttl_secs: default_fleet_node_ttl_secs(),
        }
    }
}

impl FleetConfig {
    pub fn token_env_name(&self) -> &str {
        self.token_env
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(DEFAULT_FLEET_TOKEN_ENV)
    }

    pub fn resolve_token(&self) -> Option<String> {
        let env_name = self.token_env_name();
        std::env::var(env_name)
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum ScopeMode {
    #[default]
    All,
    Org,
    Repos,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum PoolPlatform {
    #[default]
    Linux,
    Windows,
    Macos,
    Android,
    #[serde(alias = "ohos")]
    OpenHarmony,
    Ios,
}

impl PoolPlatform {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Linux => "linux",
            Self::Windows => "windows",
            Self::Macos => "macos",
            Self::Android => "android",
            Self::OpenHarmony => "openharmony",
            Self::Ios => "ios",
        }
    }

    pub fn cache_mount_target(self) -> &'static str {
        match self {
            Self::Linux | Self::Macos | Self::Android | Self::OpenHarmony | Self::Ios => "/cache",
            Self::Windows => r"C:\cache",
        }
    }

    pub fn default_fs(self) -> &'static str {
        match self {
            Self::Linux | Self::Android | Self::OpenHarmony => "ext4",
            Self::Windows => "ntfs",
            Self::Macos | Self::Ios => "apfs",
        }
    }

    pub fn infer(image: &str, labels: &[String]) -> Self {
        let lower_img = image.to_ascii_lowercase();
        let has_label = |needle: &str| labels.iter().any(|l| l.trim().eq_ignore_ascii_case(needle));
        let has_img_token = |needle: &str| {
            lower_img
                .split(['/', ':', '-', '_', '.'])
                .any(|tok| tok == needle)
        };
        if has_label("android") || lower_img.contains("android") {
            Self::Android
        } else if has_label("openharmony")
            || has_label("ohos")
            || lower_img.contains("openharmony")
            || has_img_token("ohos")
        {
            Self::OpenHarmony
        } else if has_label("ios")
            || has_label("ios-simulator")
            || has_label("iphoneos")
            || has_img_token("ios")
            || lower_img.contains("iphonesimulator")
            || lower_img.contains("iphoneos")
        {
            Self::Ios
        } else if has_label("windows")
            || lower_img.contains("windows")
            || lower_img.contains("win-")
        {
            Self::Windows
        } else if has_label("macos")
            || has_label("darwin")
            || lower_img.contains("macos")
            || lower_img.contains("darwin")
            || lower_img.contains("sequoia")
        {
            Self::Macos
        } else {
            Self::Linux
        }
    }

    pub fn oci_platform(self, labels: &[String], image: &str) -> String {
        let os = match self {
            Self::Linux => "linux",
            Self::Windows => "windows",
            Self::Macos => "darwin",
            Self::Android => "android",
            Self::OpenHarmony => "openharmony",
            Self::Ios => "ios",
        };
        let lower_img = image.to_ascii_lowercase();
        let has_label = |targets: &[&str]| {
            labels.iter().any(|l| {
                let s = l.trim().to_ascii_lowercase();
                targets.iter().any(|t| s == *t)
            })
        };
        let is_arm = has_label(&["arm64", "aarch64"])
            || lower_img.contains("arm64")
            || lower_img.contains("aarch64");
        let is_amd = has_label(&["amd64", "x86_64", "x64"])
            || lower_img.contains("amd64")
            || lower_img.contains("x86_64")
            || lower_img.contains("-x64")
            || lower_img.contains("_x64");

        let arch = match self {
            Self::Ios => {
                let is_sim = has_label(&["simulator", "ios-simulator", "iphonesimulator", "sim"])
                    || lower_img.contains("simulator")
                    || lower_img.contains("simctl");
                let is_device_arm = is_arm || has_label(&["device", "iphoneos"]);
                if is_sim {
                    "simulator".to_string()
                } else if is_device_arm {
                    "arm64".to_string()
                } else {
                    "simulator".to_string()
                }
            }
            Self::OpenHarmony => {
                if is_amd {
                    "amd64".to_string()
                } else {
                    "arm64".to_string()
                }
            }
            _ => {
                if is_arm {
                    "arm64".to_string()
                } else if is_amd {
                    "amd64".to_string()
                } else {
                    crate::fleet::host_arch_name()
                }
            }
        };
        format!("{os}/{arch}")
    }
}

impl std::str::FromStr for PoolPlatform {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "linux" => Ok(Self::Linux),
            "windows" | "win" | "win32" | "win64" => Ok(Self::Windows),
            "macos" | "darwin" | "osx" => Ok(Self::Macos),
            "android" => Ok(Self::Android),
            "openharmony" | "ohos" => Ok(Self::OpenHarmony),
            "ios" => Ok(Self::Ios),
            other => bail!(
                "unsupported pool platform {other:?} (expected linux|windows|macos|android|openharmony|ios)"
            ),
        }
    }
}

impl std::fmt::Display for PoolPlatform {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeConfig {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub oskit_endpoint: Option<String>,
    #[serde(default = "default_max_vcpus")]
    pub max_vcpus: u32,
    #[serde(default = "default_max_memory_mib")]
    pub max_memory_mib: u64,
    #[serde(default = "default_reserve_memory_mib")]
    pub reserve_memory_mib: u64,
    #[serde(default = "default_cache_max_gb")]
    pub local_actions_cache_max_gb: u64,
    #[serde(default = "default_cache_listen_addr")]
    pub cache_listen_addr: String,
    #[serde(default = "default_cache_advertise_host")]
    pub cache_advertise_host: String,
    /// Optional env var holding a shared HMAC secret for L2 actions/cache JWT/SAS authentication.
    /// When omitted, the daemon generates a fresh per-process random secret automatically.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_auth_token_env: Option<String>,
    /// When true (default), local L2 actions/cache misses transparently pull-through from Hub and same-platform peers.
    #[serde(default = "default_true")]
    pub cache_pull_through: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub control_addr: Option<String>,
    /// Optional interval in seconds for periodic OSKit sparse storage reclamation (`0` = disabled).
    #[serde(default)]
    pub storage_reclaim_interval_secs: u64,
}

impl NodeConfig {
    pub fn resolve_cache_auth_secret(&self) -> Option<String> {
        let env_name = self
            .cache_auth_token_env
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())?;
        std::env::var(env_name)
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
    }
}

fn default_max_vcpus() -> u32 {
    std::thread::available_parallelism()
        .map(|n| n.get() as u32)
        .unwrap_or(4)
}

fn default_max_memory_mib() -> u64 {
    8192
}

fn default_reserve_memory_mib() -> u64 {
    2048
}

fn default_cache_max_gb() -> u64 {
    80
}

fn default_cache_listen_addr() -> String {
    DEFAULT_CACHE_LISTEN_ADDR.to_string()
}

fn default_cache_advertise_host() -> String {
    DEFAULT_CACHE_ADVERTISE_HOST.to_string()
}

impl Default for NodeConfig {
    fn default() -> Self {
        Self {
            name: default_node_name(),
            oskit_endpoint: None,
            max_vcpus: default_max_vcpus(),
            max_memory_mib: default_max_memory_mib(),
            reserve_memory_mib: default_reserve_memory_mib(),
            local_actions_cache_max_gb: default_cache_max_gb(),
            cache_listen_addr: default_cache_listen_addr(),
            cache_advertise_host: default_cache_advertise_host(),
            cache_auth_token_env: None,
            cache_pull_through: true,
            control_addr: None,
            storage_reclaim_interval_secs: 0,
        }
    }
}

fn default_node_name() -> String {
    std::env::var("HOSTNAME")
        .or_else(|_| std::env::var("COMPUTERNAME"))
        .ok()
        .map(|s| sanitize_name(&s))
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "runnerkit-node-01".to_string())
}

fn sanitize_name(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' {
            out.push(ch);
        } else if ch == '.' || ch == ' ' {
            out.push('-');
        }
    }
    out.chars().take(48).collect()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GitHubConfig {
    #[serde(default)]
    pub scope: ScopeMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub org: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub repos: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub exclude_repos: Vec<String>,
    #[serde(default = "default_recent_repos")]
    pub recent_repos: usize,
    #[serde(default = "default_true")]
    pub include_orgs: bool,
    #[serde(default = "default_poll_interval_secs")]
    pub poll_interval_secs: u64,
    #[serde(default = "default_poll_concurrency")]
    pub poll_concurrency: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_env: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_file: Option<PathBuf>,
    #[serde(default = "default_true")]
    pub gh_cli: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_base_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub webhook_listen_addr: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub webhook_secret_env: Option<String>,
    #[serde(default = "default_runner_group_id")]
    pub runner_group_id: u64,
}

fn default_runner_group_id() -> u64 {
    1
}

fn default_recent_repos() -> usize {
    25
}

fn default_true() -> bool {
    true
}

fn default_poll_interval_secs() -> u64 {
    5
}

fn default_poll_concurrency() -> usize {
    8
}

impl Default for GitHubConfig {
    fn default() -> Self {
        Self {
            scope: ScopeMode::All,
            org: None,
            repos: Vec::new(),
            exclude_repos: Vec::new(),
            recent_repos: default_recent_repos(),
            include_orgs: true,
            poll_interval_secs: default_poll_interval_secs(),
            poll_concurrency: default_poll_concurrency(),
            token_env: None,
            token_file: None,
            gh_cli: true,
            api_base_url: None,
            webhook_listen_addr: None,
            webhook_secret_env: Some("RUNNERKIT_WEBHOOK_SECRET".to_string()),
            runner_group_id: default_runner_group_id(),
        }
    }
}

impl GitHubConfig {
    pub fn api_base(&self) -> &str {
        self.api_base_url
            .as_deref()
            .map(|s| s.trim_end_matches('/'))
            .filter(|s| !s.is_empty())
            .unwrap_or(DEFAULT_GITHUB_API_BASE)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PoolConfig {
    pub name: String,
    #[serde(default)]
    pub platform: Option<PoolPlatform>,
    pub image: String,
    pub labels: Vec<String>,
    #[serde(default = "default_pool_cpus")]
    pub cpus: u32,
    #[serde(default = "default_pool_memory_mib")]
    pub memory_mib: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disk_gb: Option<u64>,
    #[serde(default = "default_pool_concurrency")]
    pub max_concurrency: usize,
    pub toolchain_volume: String,
    #[serde(default = "default_toolchain_size_gb")]
    pub toolchain_size_gb: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runner_cmd: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub env: HashMap<String, String>,
    #[serde(default = "default_true")]
    pub auto_warmup: bool,
    /// Number of pre-warmed paused OSKit standby VMs to maintain for this pool (`0` = disabled).
    #[serde(default)]
    pub standby_count: u32,
    /// Enable Linux KSM memory deduplication (`io.oskit.mem_merge=true`) for VMs in this pool.
    #[serde(default)]
    pub mem_merge: bool,
}

fn default_pool_cpus() -> u32 {
    2
}

fn default_pool_memory_mib() -> u64 {
    4096
}

fn default_pool_concurrency() -> usize {
    1
}

fn default_toolchain_size_gb() -> u64 {
    64
}

impl PoolConfig {
    pub fn resolved_platform(&self) -> PoolPlatform {
        self.platform
            .unwrap_or_else(|| PoolPlatform::infer(&self.image, &self.labels))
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

    pub fn oci_platform(&self) -> String {
        self.resolved_platform()
            .oci_platform(&self.labels, &self.image)
    }

    pub fn validate(&self) -> Result<()> {
        validate_name(&self.name, "pool name")?;
        if self.image.trim().is_empty() {
            bail!("pool {:?}: image must not be empty", self.name);
        }
        if self.toolchain_volume.trim().is_empty() {
            bail!("pool {:?}: toolchain_volume must not be empty", self.name);
        }
        if self.cpus == 0 {
            bail!("pool {:?}: cpus must be >= 1", self.name);
        }
        if self.memory_mib < 64 {
            bail!("pool {:?}: memory_mib must be >= 64", self.name);
        }
        if self.max_concurrency == 0 {
            bail!("pool {:?}: max_concurrency must be >= 1", self.name);
        }
        if self.toolchain_size_gb == 0 {
            bail!("pool {:?}: toolchain_size_gb must be >= 1", self.name);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunnerKitConfig {
    pub node: NodeConfig,
    #[serde(default)]
    pub github: GitHubConfig,
    #[serde(default)]
    pub dashboard: DashboardConfig,
    #[serde(default)]
    pub fleet: FleetConfig,
    #[serde(default)]
    pub pools: Vec<PoolConfig>,
}

impl RunnerKitConfig {
    pub fn apply_defaults(&mut self) {
        if self.node.max_vcpus == 0 {
            self.node.max_vcpus = default_max_vcpus();
        }
        if self.node.max_memory_mib == 0 {
            self.node.max_memory_mib = default_max_memory_mib();
        }
        if self.node.cache_listen_addr.trim().is_empty() {
            self.node.cache_listen_addr = default_cache_listen_addr();
        }
        if self.node.cache_advertise_host.trim().is_empty() {
            self.node.cache_advertise_host = default_cache_advertise_host();
        }
        if self.github.recent_repos == 0 {
            self.github.recent_repos = default_recent_repos();
        }
        if self.github.poll_interval_secs == 0 {
            self.github.poll_interval_secs = default_poll_interval_secs();
        }
        if self.github.poll_concurrency == 0 {
            self.github.poll_concurrency = default_poll_concurrency();
        }
        if self.github.runner_group_id == 0 {
            self.github.runner_group_id = default_runner_group_id();
        }
        if self.dashboard.listen_addr.trim().is_empty() {
            self.dashboard.listen_addr = default_dashboard_listen_addr();
        }
        if self.fleet.heartbeat_interval_secs == 0 {
            self.fleet.heartbeat_interval_secs = default_fleet_heartbeat_interval_secs();
        }
        if self.fleet.node_ttl_secs == 0 {
            self.fleet.node_ttl_secs = default_fleet_node_ttl_secs();
        }
        for pool in &mut self.pools {
            if pool.platform.is_none() {
                pool.platform = Some(PoolPlatform::infer(&pool.image, &pool.labels));
            }
            if pool.toolchain_size_gb == 0 {
                pool.toolchain_size_gb = default_toolchain_size_gb();
            }
        }
    }

    pub fn validate(&self) -> Result<()> {
        validate_name(&self.node.name, "node.name")?;
        if self.node.max_vcpus == 0 {
            bail!("node.max_vcpus must be >= 1");
        }
        if self.node.max_memory_mib < 64 {
            bail!("node.max_memory_mib must be >= 64");
        }
        if self.node.reserve_memory_mib >= self.node.max_memory_mib {
            bail!(
                "node.reserve_memory_mib ({}) must be less than node.max_memory_mib ({})",
                self.node.reserve_memory_mib,
                self.node.max_memory_mib
            );
        }
        if self.node.local_actions_cache_max_gb == 0 {
            bail!("node.local_actions_cache_max_gb must be >= 1");
        }
        if self.github.runner_group_id == 0 {
            bail!("github.runner_group_id must be >= 1");
        }
        if self.github.scope == ScopeMode::Org
            && self
                .github
                .org
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .is_none()
        {
            bail!("github.org is required when github.scope == \"org\"");
        }
        if self.fleet.role == FleetRole::Worker {
            let hub = self
                .fleet
                .hub_url
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty());
            if hub.is_none() {
                bail!("fleet.hub_url is required when fleet.role == \"worker\"");
            }
        }
        if let Some(hub_url) = self
            .fleet
            .hub_url
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            if !hub_url.starts_with("http://") && !hub_url.starts_with("https://") {
                bail!("fleet.hub_url must start with http:// or https://");
            }
        }
        if let Some(adv_url) = self
            .fleet
            .advertise_url
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            if let Err(reason) = crate::fleet::validate_advertise_url(adv_url) {
                bail!("invalid fleet.advertise_url: {reason}");
            }
        }
        if self.fleet.heartbeat_interval_secs == 0 {
            bail!("fleet.heartbeat_interval_secs must be >= 1");
        }
        if self.fleet.node_ttl_secs == 0 {
            bail!("fleet.node_ttl_secs must be >= 1");
        }
        let mut seen_pools = HashSet::new();
        for pool in &self.pools {
            pool.validate()?;
            if pool.cpus > self.node.max_vcpus {
                bail!(
                    "pool {:?}: cpus ({}) exceeds node.max_vcpus ({})",
                    pool.name,
                    pool.cpus,
                    self.node.max_vcpus
                );
            }
            if pool.memory_mib > self.node.max_memory_mib {
                bail!(
                    "pool {:?}: memory_mib ({}) exceeds node.max_memory_mib ({})",
                    pool.name,
                    pool.memory_mib,
                    self.node.max_memory_mib
                );
            }
            if !seen_pools.insert(pool.name.to_ascii_lowercase()) {
                bail!("duplicate pool name {:?}", pool.name);
            }
        }
        Ok(())
    }

    pub fn load(path: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("failed to read config {}", path.display()))?;
        let mut cfg: Self = toml::from_str(&text)
            .with_context(|| format!("failed to parse TOML config {}", path.display()))?;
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
        let mut text =
            toml::to_string_pretty(self).context("failed to serialize RunnerKit config to TOML")?;
        if !text.ends_with('\n') {
            text.push('\n');
        }
        std::fs::write(path, text)
            .with_context(|| format!("failed to write config {}", path.display()))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
        }
        Ok(())
    }

    pub fn default_template() -> Self {
        let node = NodeConfig::default();
        let default_cpus = node.max_vcpus.clamp(1, 4);
        Self {
            node,
            github: GitHubConfig::default(),
            dashboard: DashboardConfig::default(),
            fleet: FleetConfig::default(),
            pools: vec![PoolConfig {
                name: "linux-x64-fast".to_string(),
                platform: Some(PoolPlatform::Linux),
                image: "127.0.0.1:5000/oskit/rk-linux-amd64:latest".to_string(),
                labels: vec!["self-hosted".into(), "linux".into(), "x64".into()],
                cpus: default_cpus,
                memory_mib: 6144,
                disk_gb: None,
                max_concurrency: 2,
                toolchain_volume: "rk-toolchain-linux-amd64".to_string(),
                toolchain_size_gb: 64,
                runner_cmd: None,
                env: HashMap::new(),
                auto_warmup: true,
                standby_count: 0,
                mem_merge: false,
            }],
        }
    }

    pub fn add_pool(&mut self, pool: PoolConfig) -> Result<()> {
        pool.validate()?;
        if self
            .pools
            .iter()
            .any(|p| p.name.eq_ignore_ascii_case(&pool.name))
        {
            bail!("pool {:?} already exists", pool.name);
        }
        self.pools.push(pool);
        Ok(())
    }

    pub fn remove_pool(&mut self, name: &str) -> Result<bool> {
        let before = self.pools.len();
        self.pools.retain(|p| !p.name.eq_ignore_ascii_case(name));
        Ok(self.pools.len() != before)
    }

    pub fn control_endpoint_str(&self, paths: &RuntimePaths) -> String {
        if let Some(addr) = &self.node.control_addr {
            let trimmed = addr.trim();
            if !trimmed.is_empty() {
                if trimmed.starts_with("unix://")
                    || trimmed.starts_with("npipe://")
                    || trimmed.starts_with("tcp://")
                    || trimmed.starts_with("http://")
                {
                    return trimmed.to_string();
                }
                if trimmed.starts_with(r"\\.\pipe\")
                    || trimmed.starts_with("//./pipe/")
                    || trimmed.contains(r"\pipe\")
                {
                    let clean = trimmed.replace('\\', "/");
                    let stripped = clean.trim_start_matches('/');
                    return format!("npipe:////{stripped}");
                }
                if cfg!(windows) || trimmed.contains(':') {
                    return format!("http://{trimmed}");
                }
                return format!("unix://{trimmed}");
            }
        }
        #[cfg(unix)]
        {
            format!("unix://{}", paths.control_sock.display())
        }
        #[cfg(windows)]
        {
            let _ = paths;
            format!("http://{DEFAULT_CONTROL_TCP_ADDR}")
        }
    }
}

#[derive(Debug, Clone)]
pub struct RuntimePaths {
    pub home: PathBuf,
    pub config_file: PathBuf,
    pub state_db: PathBuf,
    pub actions_cache_dir: PathBuf,
    pub job_logs_dir: PathBuf,
    pub run_dir: PathBuf,
    pub control_sock: PathBuf,
    pub daemon_log: PathBuf,
}

impl RuntimePaths {
    pub fn from_home(home: &Path, config_override: Option<&Path>) -> Self {
        let logs_dir = home.join("logs");
        let run_dir = home.join("run");
        Self {
            home: home.to_path_buf(),
            config_file: config_override
                .map(Path::to_path_buf)
                .unwrap_or_else(|| home.join("config.toml")),
            state_db: home.join("state.db"),
            actions_cache_dir: home.join("actions-cache"),
            job_logs_dir: logs_dir.join("jobs"),
            control_sock: run_dir.join("control.sock"),
            daemon_log: logs_dir.join("runnerkitd.log"),
            run_dir,
        }
    }

    pub fn ensure_dirs(&self) -> Result<()> {
        std::fs::create_dir_all(&self.home)?;
        std::fs::create_dir_all(&self.actions_cache_dir)?;
        std::fs::create_dir_all(&self.job_logs_dir)?;
        std::fs::create_dir_all(&self.run_dir)?;
        Ok(())
    }

    pub fn job_log_path(&self, job_id: u64) -> PathBuf {
        self.job_logs_dir.join(format!("{job_id}.log"))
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

pub fn validate_name(name: &str, field: &str) -> Result<()> {
    if name.is_empty() || name.len() > 64 {
        bail!("{field} must be 1..64 characters");
    }
    if !name
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
    {
        bail!("{field} {name:?} may only contain ASCII letters, digits, '-' and '_'");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn toml_config_roundtrip() {
        let raw = r#"
[node]
name = "office-idle-workstation-01"
max_vcpus = 16
max_memory_mib = 26624
reserve_memory_mib = 4096
local_actions_cache_max_gb = 80
cache_listen_addr = "0.0.0.0:17880"

[github]
scope = "all"
poll_interval_secs = 5
poll_concurrency = 8
webhook_secret_env = "RUNNERKIT_WEBHOOK_SECRET"

[[pools]]
name = "linux-x64-fast"
image = "127.0.0.1:5000/oskit/rk-linux-amd64:latest"
labels = ["self-hosted", "linux", "x64", "Linux"]
cpus = 4
memory_mib = 6144
max_concurrency = 4
toolchain_volume = "rk-toolchain-linux-amd64"

[[pools]]
name = "windows-x64-msvc"
image = "127.0.0.1:5000/oskit/rk-windows-amd64:latest"
labels = ["self-hosted", "windows", "x64"]
cpus = 4
memory_mib = 8192
max_concurrency = 2
toolchain_volume = "rk-toolchain-win-amd64"
"#;
        let mut cfg: RunnerKitConfig = toml::from_str(raw).unwrap();
        cfg.apply_defaults();
        cfg.validate().unwrap();
        assert_eq!(cfg.pools.len(), 2);
        assert_eq!(cfg.pools[0].resolved_platform(), PoolPlatform::Linux);
        assert_eq!(
            cfg.pools[0].normalized_labels(),
            vec!["self-hosted", "linux", "x64"]
        );
        assert_eq!(cfg.pools[0].oci_platform(), "linux/amd64");
        assert_eq!(
            PoolPlatform::Linux.oci_platform(&["self-hosted".into(), "arm64".into()], "oskit/base"),
            "linux/arm64"
        );
        assert_eq!(
            PoolPlatform::Linux.oci_platform(&["self-hosted".into()], "oskit/base"),
            format!("linux/{}", crate::fleet::host_arch_name())
        );
        assert_eq!(cfg.pools[1].resolved_platform(), PoolPlatform::Windows);
        assert_eq!(
            cfg.pools[1].resolved_platform().cache_mount_target(),
            r"C:\cache"
        );
        assert_eq!(cfg.pools[1].toolchain_size_gb, 64);
    }

    #[test]
    fn duplicate_pool_rejected() {
        let mut cfg = RunnerKitConfig::default_template();
        let dup = cfg.pools[0].clone();
        assert!(cfg.add_pool(dup).is_err());
    }

    #[test]
    fn phase2_dashboard_and_fleet_defaults_and_validation() {
        let raw = r#"
[node]
name = "hub-01"

[dashboard]
enabled = true
listen_addr = "0.0.0.0:9080"
auth_token_env = "RK_DASH_TOKEN"

[fleet]
role = "hub"
heartbeat_interval_secs = 2
node_ttl_secs = 10
"#;
        let mut cfg: RunnerKitConfig = toml::from_str(raw).unwrap();
        cfg.apply_defaults();
        cfg.validate().unwrap();
        assert!(cfg.dashboard.enabled);
        assert_eq!(cfg.dashboard.listen_addr, "0.0.0.0:9080");
        assert_eq!(cfg.fleet.role, FleetRole::Hub);
        assert_eq!(cfg.fleet.token_env_name(), DEFAULT_FLEET_TOKEN_ENV);

        let worker_missing_hub = r#"
[node]
name = "worker-01"

[fleet]
role = "worker"
"#;
        let mut bad_cfg: RunnerKitConfig = toml::from_str(worker_missing_hub).unwrap();
        bad_cfg.apply_defaults();
        assert!(bad_cfg.validate().is_err());
    }

    #[test]
    fn control_endpoint_str_preserves_windows_named_pipe_uris() {
        let paths = RuntimePaths::from_home(Path::new("/tmp/rk-test"), None);
        let mut cfg = RunnerKitConfig::default_template();
        cfg.node.control_addr = Some("npipe:////./pipe/runnerkit".to_string());
        assert_eq!(
            cfg.control_endpoint_str(&paths),
            "npipe:////./pipe/runnerkit"
        );

        cfg.node.control_addr = Some(r"\\.\pipe\runnerkit".to_string());
        assert_eq!(
            cfg.control_endpoint_str(&paths),
            "npipe:////./pipe/runnerkit"
        );
    }

    #[test]
    fn validates_budget_bounds_and_ssrf_advertise_url() {
        let mut cfg = RunnerKitConfig::default_template();
        cfg.node.max_vcpus = 4;
        cfg.node.max_memory_mib = 4096;
        cfg.node.reserve_memory_mib = 4096;
        cfg.pools[0].cpus = 2;
        cfg.pools[0].memory_mib = 2048;
        assert!(cfg.validate().is_err(), "reserve >= max_memory must fail");

        cfg.node.reserve_memory_mib = 512;
        cfg.pools[0].cpus = 8;
        assert!(cfg.validate().is_err(), "pool cpus > max_vcpus must fail");

        cfg.pools[0].cpus = 2;
        cfg.pools[0].memory_mib = 8192;
        assert!(
            cfg.validate().is_err(),
            "pool memory_mib > max_memory_mib must fail"
        );

        cfg.pools[0].memory_mib = 2048;
        cfg.fleet.advertise_url = Some("http://169.254.169.254/latest".into());
        assert!(cfg.validate().is_err(), "IMDS advertise_url must fail");

        cfg.fleet.advertise_url = Some("http://127.0.0.1:9080".into());
        cfg.validate().unwrap();
    }

    #[test]
    fn mobile_platforms_parse_infer_oci_and_validate() {
        assert_eq!(
            "android".parse::<PoolPlatform>().unwrap(),
            PoolPlatform::Android
        );
        assert_eq!(
            "openharmony".parse::<PoolPlatform>().unwrap(),
            PoolPlatform::OpenHarmony
        );
        assert_eq!(
            "ohos".parse::<PoolPlatform>().unwrap(),
            PoolPlatform::OpenHarmony
        );
        assert_eq!("ios".parse::<PoolPlatform>().unwrap(), PoolPlatform::Ios);
        assert!("solaris".parse::<PoolPlatform>().is_err());

        assert_eq!(PoolPlatform::Android.cache_mount_target(), "/cache");
        assert_eq!(PoolPlatform::OpenHarmony.cache_mount_target(), "/cache");
        assert_eq!(PoolPlatform::Ios.cache_mount_target(), "/cache");
        assert_eq!(PoolPlatform::Android.default_fs(), "ext4");
        assert_eq!(PoolPlatform::OpenHarmony.default_fs(), "ext4");
        assert_eq!(PoolPlatform::Ios.default_fs(), "apfs");

        // Inference should detect mobile platforms without false positives on "axios"/"bios".
        assert_eq!(
            PoolPlatform::infer("oskit/android:15-amd64", &["self-hosted".into()]),
            PoolPlatform::Android
        );
        assert_eq!(
            PoolPlatform::infer("oskit/ohos:5.0-arm64", &["self-hosted".into()]),
            PoolPlatform::OpenHarmony
        );
        assert_eq!(
            PoolPlatform::infer("oskit/ios-simulator:18", &["self-hosted".into()]),
            PoolPlatform::Ios
        );
        assert_eq!(
            PoolPlatform::infer("oskit/axios-linux:latest", &["self-hosted".into()]),
            PoolPlatform::Linux
        );

        // OCI platform derivation across all mobile targets.
        assert_eq!(
            PoolPlatform::Android
                .oci_platform(&["android".into(), "amd64".into()], "oskit/android"),
            "android/amd64"
        );
        assert_eq!(
            PoolPlatform::Android
                .oci_platform(&["android".into(), "arm64".into()], "oskit/android"),
            "android/arm64"
        );
        assert_eq!(
            PoolPlatform::OpenHarmony.oci_platform(&["openharmony".into()], "oskit/ohos:5.0"),
            "openharmony/arm64"
        );
        assert_eq!(
            PoolPlatform::OpenHarmony
                .oci_platform(&["ohos".into(), "x64".into()], "oskit/ohos:5.0"),
            "openharmony/amd64"
        );
        assert_eq!(
            PoolPlatform::Ios.oci_platform(&["ios".into(), "simulator".into()], "oskit/ios:18"),
            "ios/simulator"
        );
        assert_eq!(
            PoolPlatform::Ios.oci_platform(&["ios".into(), "arm64".into()], "oskit/ios:18"),
            "ios/arm64"
        );

        // TOML parsing with alias "ohos" and explicit mobile platforms.
        let raw = r#"
[node]
name = "mobile-builder-01"
max_vcpus = 16
max_memory_mib = 32768
reserve_memory_mib = 2048

[[pools]]
name = "android-x64"
platform = "android"
image = "127.0.0.1:5000/oskit/android:15-amd64"
labels = ["self-hosted", "android", "amd64"]
cpus = 4
memory_mib = 4096
toolchain_volume = "rk-toolchain-android"

[[pools]]
name = "ohos-arm64"
platform = "ohos"
image = "127.0.0.1:5000/oskit/openharmony:5.0-arm64"
labels = ["self-hosted", "openharmony", "arm64"]
cpus = 4
memory_mib = 4096
toolchain_volume = "rk-toolchain-ohos"

[[pools]]
name = "ios-sim"
platform = "ios"
image = "127.0.0.1:5000/oskit/ios-simulator:18"
labels = ["self-hosted", "ios", "simulator"]
cpus = 4
memory_mib = 4096
toolchain_volume = "rk-toolchain-ios"
"#;
        let mut cfg: RunnerKitConfig = toml::from_str(raw).unwrap();
        cfg.apply_defaults();
        cfg.validate().unwrap();
        assert_eq!(cfg.pools[0].resolved_platform(), PoolPlatform::Android);
        assert_eq!(cfg.pools[0].oci_platform(), "android/amd64");
        assert_eq!(cfg.pools[1].resolved_platform(), PoolPlatform::OpenHarmony);
        assert_eq!(cfg.pools[1].oci_platform(), "openharmony/arm64");
        assert_eq!(cfg.pools[2].resolved_platform(), PoolPlatform::Ios);
        assert_eq!(cfg.pools[2].oci_platform(), "ios/simulator");
        // Defaults remain backward-compatible when omitted in legacy configs.
        assert_eq!(cfg.node.storage_reclaim_interval_secs, 0);
        assert_eq!(cfg.pools[0].standby_count, 0);
        assert!(!cfg.pools[0].mem_merge);
    }

    #[test]
    fn parses_oskit_standby_mem_merge_and_storage_reclaim_options() {
        let raw = r#"
[node]
name = "perf-node-01"
max_vcpus = 16
max_memory_mib = 32768
reserve_memory_mib = 2048
storage_reclaim_interval_secs = 600

[[pools]]
name = "linux-standby"
platform = "linux"
image = "127.0.0.1:5000/oskit/rk-linux-amd64:latest"
labels = ["self-hosted", "linux", "x64"]
cpus = 4
memory_mib = 4096
toolchain_volume = "rk-toolchain-linux"
standby_count = 3
mem_merge = true
"#;
        let mut cfg: RunnerKitConfig = toml::from_str(raw).unwrap();
        cfg.apply_defaults();
        cfg.validate().unwrap();
        assert_eq!(cfg.node.storage_reclaim_interval_secs, 600);
        assert_eq!(cfg.pools[0].standby_count, 3);
        assert!(cfg.pools[0].mem_merge);
    }
}
