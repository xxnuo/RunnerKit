use crate::backend::download_tar_gz_runner;
use crate::config::{RunnerConfig, RunnerPaths};
use crate::github::QueuedJob;
use anyhow::{bail, Result};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use tokio::process::Command;

#[derive(Clone)]
pub struct LocalBackend {
    cfg: RunnerConfig,
    paths: RunnerPaths,
}

struct DirCleanupGuard(PathBuf);
impl Drop for DirCleanupGuard {
    fn drop(&mut self) {
        if let Err(err) = std::fs::remove_dir_all(&self.0) {
            tracing::warn!("failed to remove job dir {}: {err}", self.0.display());
        }
    }
}

impl LocalBackend {
    pub fn new(cfg: RunnerConfig, paths: RunnerPaths) -> Self {
        Self { cfg, paths }
    }

    pub async fn prepare(&self) -> Result<()> {
        for slot in 0..self.cfg.concurrency {
            ensure_cache_subdirs(&self.paths.slot_cache_dir(slot)).await?;
        }
        tokio::fs::create_dir_all(&self.paths.work_root).await?;

        let entry = if cfg!(windows) { "run.cmd" } else { "run.sh" };
        if self.paths.runner_bin_dir.join(entry).exists() {
            return Ok(());
        }

        let arch = if cfg!(target_arch = "aarch64") {
            "arm64"
        } else {
            "x64"
        };
        if cfg!(windows) {
            download_zip_runner(
                "win",
                arch,
                &self.cfg.runner_version,
                &self.paths.runner_bin_dir,
            )
            .await
        } else if cfg!(target_os = "macos") {
            download_tar_gz_runner(
                "osx",
                arch,
                &self.cfg.runner_version,
                &self.paths.runner_bin_dir,
            )
            .await
        } else {
            download_tar_gz_runner(
                "linux",
                arch,
                &self.cfg.runner_version,
                &self.paths.runner_bin_dir,
            )
            .await
        }
    }

    pub async fn run_job(&self, slot: usize, job: &QueuedJob, jit_config: &str) -> Result<()> {
        let cache_dir = self.paths.slot_cache_dir(slot);
        ensure_cache_subdirs(&cache_dir).await?;

        let job_dir = self
            .paths
            .work_root
            .join(format!("s{slot}-j{}", job.id));
        let runner_dir = job_dir.join("runner");
        let temp_dir = job_dir.join("_tmp");
        let _ = tokio::fs::remove_dir_all(&job_dir).await;
        tokio::fs::create_dir_all(&temp_dir).await?;
        let _guard = DirCleanupGuard(job_dir.clone());

        copy_runner_dir(&self.paths.runner_bin_dir, &runner_dir).await?;

        let mut env: HashMap<String, String> = std::env::vars().collect();
        env.insert(
            "RUNNER_TOOL_CACHE".to_string(),
            cache_dir.join("toolcache").to_string_lossy().to_string(),
        );
        env.insert(
            "CARGO_HOME".to_string(),
            cache_dir.join("cargo").to_string_lossy().to_string(),
        );
        env.insert(
            "RUSTUP_HOME".to_string(),
            cache_dir.join("rustup").to_string_lossy().to_string(),
        );
        env.insert(
            "PUB_CACHE".to_string(),
            cache_dir.join("pub-cache").to_string_lossy().to_string(),
        );
        env.insert(
            "GRADLE_USER_HOME".to_string(),
            cache_dir.join("gradle").to_string_lossy().to_string(),
        );
        env.insert(
            "GOMODCACHE".to_string(),
            cache_dir.join("go-mod").to_string_lossy().to_string(),
        );
        env.insert(
            "GOCACHE".to_string(),
            cache_dir.join("go-build").to_string_lossy().to_string(),
        );
        let temp_str = temp_dir.to_string_lossy().to_string();
        env.insert("RUNNER_TEMP".to_string(), temp_str.clone());
        env.insert("TEMP".to_string(), temp_str.clone());
        env.insert("TMP".to_string(), temp_str);

        let cargo_bin = cache_dir.join("cargo").join("bin");
        let existing_path = env.get("PATH").cloned().unwrap_or_default();
        if cfg!(windows) {
            let extra = [
                cargo_bin.to_string_lossy().to_string(),
                r"C:\Program Files\Git\cmd".to_string(),
                r"C:\Program Files\Git\usr\bin".to_string(),
                r"C:\Program Files\LLVM\bin".to_string(),
                r"C:\Program Files\NASM".to_string(),
                r"C:\Program Files (x86)\Inno Setup 6".to_string(),
                r"C:\Program Files\CMake\bin".to_string(),
                r"C:\ProgramData\chocolatey\bin".to_string(),
            ];
            env.insert("PATH".to_string(), format!("{};{existing_path}", extra.join(";")));
            env.insert(
                "LIBCLANG_PATH".to_string(),
                r"C:\Program Files\LLVM\bin".to_string(),
            );
        } else {
            env.insert(
                "PATH".to_string(),
                format!("{}:{existing_path}", cargo_bin.display()),
            );
        }

        if let Some(lc) = &self.cfg.local {
            for (k, v) in &lc.env {
                env.insert(k.clone(), v.clone());
            }
        }

        let mut cmd = if cfg!(windows) {
            let mut c = Command::new("cmd.exe");
            c.arg("/C")
                .arg(runner_dir.join("run.cmd"))
                .args(["--jitconfig", jit_config]);
            c
        } else {
            let mut c = Command::new(runner_dir.join("run.sh"));
            c.args(["--jitconfig", jit_config]);
            c
        };

        let status = cmd
            .current_dir(&runner_dir)
            .env_clear()
            .envs(&env)
            .status()
            .await?;
        if !status.success() {
            bail!("local runner exited with {status}");
        }
        Ok(())
    }

    pub async fn cleanup(&self, _purge_cache: bool) -> Result<()> {
        if self.paths.work_root.exists() {
            tokio::fs::remove_dir_all(&self.paths.work_root).await?;
        }
        Ok(())
    }
}

async fn ensure_cache_subdirs(cache_dir: &Path) -> Result<()> {
    for sub in [
        "toolcache",
        "cargo",
        "rustup",
        "pub-cache",
        "gradle",
        "go-mod",
        "go-build",
    ] {
        tokio::fs::create_dir_all(cache_dir.join(sub)).await?;
    }
    Ok(())
}

async fn copy_runner_dir(src: &Path, dst: &Path) -> Result<()> {
    if cfg!(windows) {
        tokio::fs::create_dir_all(dst).await?;
        let status = Command::new("robocopy")
            .arg(src)
            .arg(dst)
            .args(["/E", "/NFL", "/NDL", "/NJH", "/NJS", "/NC", "/NS", "/MT:8"])
            .status()
            .await?;
        let code = status.code().unwrap_or(16);
        if code >= 8 {
            bail!("robocopy failed with exit code {code}");
        }
        Ok(())
    } else {
        let status = Command::new("cp")
            .arg("-a")
            .arg(src)
            .arg(dst)
            .status()
            .await?;
        if !status.success() {
            bail!("cp -a failed with {status}");
        }
        Ok(())
    }
}

async fn download_zip_runner(
    os_name: &str,
    arch: &str,
    version: &str,
    dest_dir: &Path,
) -> Result<()> {
    let url = format!(
        "https://github.com/actions/runner/releases/download/v{version}/actions-runner-{os_name}-{arch}-{version}.zip"
    );
    tracing::info!("downloading {url} ...");
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(300))
        .build()?;
    let resp = client.get(&url).send().await?.error_for_status()?;
    let bytes = resp.bytes().await?;
    let dest = dest_dir.to_path_buf();

    tokio::task::spawn_blocking(move || -> Result<()> {
        let cursor = std::io::Cursor::new(bytes);
        let mut archive = zip::ZipArchive::new(cursor)?;
        std::fs::create_dir_all(&dest)?;
        for i in 0..archive.len() {
            let mut file = archive.by_index(i)?;
            let Some(rel) = file.enclosed_name() else {
                continue;
            };
            let out_path = dest.join(rel);
            if file.is_dir() {
                std::fs::create_dir_all(&out_path)?;
            } else {
                if let Some(parent) = out_path.parent() {
                    std::fs::create_dir_all(parent)?;
                }
                let mut out = std::fs::File::create(&out_path)?;
                std::io::copy(&mut file, &mut out)?;
            }
        }
        Ok(())
    })
    .await??;
    Ok(())
}
