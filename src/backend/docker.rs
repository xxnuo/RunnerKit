use crate::backend::resolve_bin_in_path;
use crate::config::{RunnerConfig, RunnerPaths};
use crate::github::QueuedJob;
use anyhow::{bail, Context, Result};
use std::collections::HashMap;
use std::process::Stdio;
use std::time::Duration;
use tokio::process::Command;

const LINUX_X64_DOCKERFILE: &str = include_str!("../../docker/linux-x64.Dockerfile");
const LINUX_ARM64_DOCKERFILE: &str = include_str!("../../docker/linux-arm64.Dockerfile");
const ENTRYPOINT_SH: &str = include_str!("../../docker/entrypoint.sh");

#[derive(Clone)]
pub struct DockerBackend {
    cfg: RunnerConfig,
    paths: RunnerPaths,
}

impl DockerBackend {
    pub fn new(cfg: RunnerConfig, paths: RunnerPaths) -> Self {
        Self { cfg, paths }
    }

    fn docker_env(&self) -> Result<(HashMap<String, String>, String)> {
        let mut env: HashMap<String, String> = std::env::vars().collect();
        let dc = self.cfg.docker.as_ref().context("missing docker config")?;
        let user_home = dirs::home_dir().unwrap_or_default();
        let mut path_val = env.get("PATH").cloned().unwrap_or_default();

        if cfg!(target_os = "macos") {
            let orb_bin = user_home.join(".orbstack").join("bin");
            path_val = format!(
                "{}:/opt/homebrew/bin:/usr/local/bin:{path_val}",
                orb_bin.display()
            );
        }

        let mut use_orb = dc.orbstack;
        if !use_orb && cfg!(target_os = "macos") {
            if user_home
                .join(".orbstack")
                .join("run")
                .join("docker.sock")
                .exists()
            {
                use_orb = true;
            }
        }

        if use_orb {
            let anon_dir = self.paths.home.join("docker-anon");
            let bin_dir = anon_dir.join("bin");
            std::fs::create_dir_all(&bin_dir)?;
            let helper_path = bin_dir.join("docker-credential-none");
            let helper = "#!/bin/sh\ncase \"$1\" in\n  get) echo '{\"Username\":\"\",\"Secret\":\"\"}' ;;\n  list) echo '{}' ;;\nesac\nexit 0\n";
            let _ = std::fs::write(&helper_path, helper);
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let _ = std::fs::set_permissions(
                    &helper_path,
                    std::fs::Permissions::from_mode(0o755),
                );
            }
            let _ = std::fs::write(
                anon_dir.join("config.json"),
                "{\"auths\":{},\"credsStore\":\"none\"}\n",
            );
            path_val = format!("{}:{path_val}", bin_dir.display());
            env.insert(
                "DOCKER_CONFIG".to_string(),
                anon_dir.to_string_lossy().to_string(),
            );
            if dc.docker_host.is_none() {
                let sock = user_home.join(".orbstack").join("run").join("docker.sock");
                env.insert("DOCKER_HOST".to_string(), format!("unix://{}", sock.display()));
            }
        }

        if let Some(host) = &dc.docker_host {
            env.insert("DOCKER_HOST".to_string(), host.clone());
        }
        env.insert("PATH".to_string(), path_val.clone());
        Ok((env, path_val))
    }

    async fn ensure_daemon(&self, env: &HashMap<String, String>, path_val: &str) -> Result<String> {
        let dc = self.cfg.docker.as_ref().context("missing docker config")?;
        if dc.orbstack || cfg!(target_os = "macos") {
            let orb_bin = resolve_bin_in_path("orb", path_val);
            let _ = Command::new(&orb_bin)
                .arg("start")
                .env_clear()
                .envs(env)
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .await;
        }
        let docker_bin = resolve_bin_in_path("docker", path_val);
        for _ in 0..30 {
            let ok = Command::new(&docker_bin)
                .arg("info")
                .env_clear()
                .envs(env)
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .await
                .map(|s| s.success())
                .unwrap_or(false);
            if ok {
                return Ok(docker_bin);
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
        bail!("docker daemon is not reachable (tried {docker_bin})")
    }

    pub async fn prepare(&self) -> Result<()> {
        let (env, path_val) = self.docker_env()?;
        let docker_bin = self.ensure_daemon(&env, &path_val).await?;
        for slot in 0..self.cfg.concurrency {
            tokio::fs::create_dir_all(self.paths.slot_cache_dir(slot)).await?;
        }

        let dc = self.cfg.docker.as_ref().context("missing docker config")?;
        let Some(tpl) = dc.template.as_deref().map(str::trim).filter(|s| !s.is_empty()) else {
            return Ok(());
        };

        let dockerfile = match tpl {
            "linux-x64" => LINUX_X64_DOCKERFILE,
            "linux-arm64" => LINUX_ARM64_DOCKERFILE,
            other => bail!("unknown docker template {other:?} (supported: linux-x64, linux-arm64)"),
        };

        tokio::fs::create_dir_all(&self.paths.build_dir).await?;
        tokio::fs::write(self.paths.build_dir.join("Dockerfile"), dockerfile).await?;
        let ep_path = self.paths.build_dir.join("entrypoint.sh");
        tokio::fs::write(&ep_path, ENTRYPOINT_SH).await?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&ep_path, std::fs::Permissions::from_mode(0o755));
        }

        tracing::info!(
            "[docker:{}] building image {} (template={}, runner={})...",
            self.cfg.name,
            dc.image,
            tpl,
            self.cfg.runner_version
        );
        let status = Command::new(&docker_bin)
            .args([
                "build",
                "--build-arg",
                &format!("RUNNER_VERSION={}", self.cfg.runner_version),
                "-t",
                &dc.image,
            ])
            .arg(&self.paths.build_dir)
            .env_clear()
            .envs(&env)
            .status()
            .await?;
        if !status.success() {
            bail!("docker build failed with status {status}");
        }
        Ok(())
    }

    pub async fn run_job(&self, slot: usize, job: &QueuedJob, jit_config: &str) -> Result<()> {
        let (env, path_val) = self.docker_env()?;
        let docker_bin = self.ensure_daemon(&env, &path_val).await?;
        let dc = self.cfg.docker.as_ref().context("missing docker config")?;

        let cache_dir = self.paths.slot_cache_dir(slot);
        tokio::fs::create_dir_all(&cache_dir).await?;

        let cname = format!("runnerkit-{}-s{}-j{}", self.cfg.name, slot, job.id);
        let _ = Command::new(&docker_bin)
            .args(["rm", "-f", &cname])
            .env_clear()
            .envs(&env)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .await;

        let mut cmd = Command::new(&docker_bin);
        cmd.args([
            "run",
            "--rm",
            "--init",
            "--name",
            &cname,
            "-v",
            &format!("{}:/cache", cache_dir.display()),
            "-e",
            &format!("RUNNER_JIT_CONFIG={jit_config}"),
        ]);
        for (k, v) in &dc.env {
            cmd.args(["-e", &format!("{k}={v}")]);
        }
        cmd.args(&dc.extra_args);
        cmd.arg(&dc.image);
        cmd.env_clear().envs(&env);

        let status = cmd.status().await?;
        if !status.success() {
            bail!("docker runner container exited with {status}");
        }
        Ok(())
    }

    pub async fn cleanup(&self, purge_cache: bool) -> Result<()> {
        let (env, path_val) = self.docker_env()?;
        let docker_bin = resolve_bin_in_path("docker", &path_val);
        let prefix = format!("runnerkit-{}-", self.cfg.name);
        if let Ok(out) = Command::new(&docker_bin)
            .args(["ps", "-aq", "--filter", &format!("name={prefix}")])
            .env_clear()
            .envs(&env)
            .output()
            .await
        {
            for id in String::from_utf8_lossy(&out.stdout).split_whitespace() {
                let _ = Command::new(&docker_bin)
                    .args(["rm", "-f", id])
                    .env_clear()
                    .envs(&env)
                    .status()
                    .await;
            }
        }
        if purge_cache {
            if let Some(dc) = &self.cfg.docker {
                if dc.template.as_deref().map(|s| !s.is_empty()).unwrap_or(false) {
                    let _ = Command::new(&docker_bin)
                        .args(["rmi", "-f", &dc.image])
                        .env_clear()
                        .envs(&env)
                        .status()
                        .await;
                }
            }
        }
        Ok(())
    }
}
