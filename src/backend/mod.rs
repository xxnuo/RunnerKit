pub mod docker;
pub mod local;
pub mod tart;

use crate::config::{BackendType, RunnerConfig, RunnerPaths};
use crate::github::QueuedJob;
use anyhow::Result;
use std::path::Path;

#[derive(Clone)]
pub enum RunnerBackend {
    Docker(docker::DockerBackend),
    Tart(tart::TartBackend),
    Local(local::LocalBackend),
}

impl RunnerBackend {
    pub fn new(cfg: RunnerConfig, paths: RunnerPaths) -> Result<Self> {
        match cfg.backend {
            BackendType::Docker => Ok(Self::Docker(docker::DockerBackend::new(cfg, paths))),
            BackendType::Tart => Ok(Self::Tart(tart::TartBackend::new(cfg, paths))),
            BackendType::Local => Ok(Self::Local(local::LocalBackend::new(cfg, paths))),
        }
    }

    pub async fn prepare(&self) -> Result<()> {
        match self {
            Self::Docker(b) => b.prepare().await,
            Self::Tart(b) => b.prepare().await,
            Self::Local(b) => b.prepare().await,
        }
    }

    pub async fn run_job(&self, slot: usize, job: &QueuedJob, jit_config: &str) -> Result<()> {
        match self {
            Self::Docker(b) => b.run_job(slot, job, jit_config).await,
            Self::Tart(b) => b.run_job(slot, job, jit_config).await,
            Self::Local(b) => b.run_job(slot, job, jit_config).await,
        }
    }

    pub async fn cleanup(&self, purge_cache: bool) -> Result<()> {
        match self {
            Self::Docker(b) => b.cleanup(purge_cache).await,
            Self::Tart(b) => b.cleanup(purge_cache).await,
            Self::Local(b) => b.cleanup(purge_cache).await,
        }
    }
}

pub fn resolve_bin_in_path(name: &str, path_val: &str) -> String {
    for dir in std::env::split_paths(path_val) {
        if dir.as_os_str().is_empty() {
            continue;
        }
        let cand = dir.join(name);
        if cand.is_file() {
            return cand.to_string_lossy().to_string();
        }
    }
    name.to_string()
}

pub async fn download_tar_gz_runner(
    os_name: &str,
    arch: &str,
    version: &str,
    dest_dir: &Path,
) -> Result<()> {
    let url = format!(
        "https://github.com/actions/runner/releases/download/v{version}/actions-runner-{os_name}-{arch}-{version}.tar.gz"
    );
    tracing::info!("downloading {url} ...");
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(300))
        .build()?;
    let resp = client.get(&url).send().await?.error_for_status()?;
    let bytes = resp.bytes().await?;

    let tmp_path = std::env::temp_dir().join(format!(
        "runnerkit-{os_name}-{arch}-{version}-{}.tar.gz",
        std::process::id()
    ));
    tokio::fs::write(&tmp_path, &bytes).await?;
    tokio::fs::create_dir_all(dest_dir).await?;

    let status = tokio::process::Command::new("tar")
        .arg("-xzf")
        .arg(&tmp_path)
        .arg("-C")
        .arg(dest_dir)
        .status()
        .await?;
    let _ = tokio::fs::remove_file(&tmp_path).await;
    if !status.success() {
        anyhow::bail!("tar extraction failed with status {status}");
    }
    Ok(())
}
