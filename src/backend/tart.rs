use crate::backend::download_tar_gz_runner;
use crate::config::{RunnerConfig, RunnerPaths};
use crate::github::QueuedJob;
use anyhow::{bail, Context, Result};
use std::path::PathBuf;
use std::process::Stdio;
use std::time::Duration;
use tokio::io::AsyncWriteExt;
use tokio::process::Command;

#[derive(Clone)]
pub struct TartBackend {
    cfg: RunnerConfig,
    paths: RunnerPaths,
}

fn tart_bin() -> Result<String> {
    for cand in ["/opt/homebrew/bin/tart", "/usr/local/bin/tart", "tart"] {
        if cand == "tart" {
            return Ok("tart".to_string());
        }
        if std::path::Path::new(cand).is_file() {
            return Ok(cand.to_string());
        }
    }
    bail!("tart CLI not found; install via `brew install cirruslabs/cli/tart`")
}

struct EphemeralVmGuard {
    tart: String,
    vm_name: String,
    name: String,
}

impl Drop for EphemeralVmGuard {
    fn drop(&mut self) {
        tracing::info!("[tart:{}] destroying ephemeral VM {}", self.name, self.vm_name);
        let _ = std::process::Command::new(&self.tart)
            .args(["stop", &self.vm_name])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
        let _ = std::process::Command::new(&self.tart)
            .args(["delete", &self.vm_name])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
}

struct AskpassGuard {
    path: PathBuf,
}

impl Drop for AskpassGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

fn create_askpass(password: &str) -> Result<AskpassGuard> {
    let path = std::env::temp_dir().join(format!(
        "rk-askpass-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
    ));
    let escaped = password.replace('\'', "'\\''");
    let script = format!("#!/bin/sh\nprintf '%s\\n' '{escaped}'\n");
    std::fs::write(&path, script)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700))?;
    }
    Ok(AskpassGuard { path })
}

impl TartBackend {
    pub fn new(cfg: RunnerConfig, paths: RunnerPaths) -> Self {
        Self { cfg, paths }
    }

    pub async fn prepare(&self) -> Result<()> {
        let tart = tart_bin()?;
        let tc = self.cfg.tart.as_ref().context("missing tart config")?;
        for slot in 0..self.cfg.concurrency {
            tokio::fs::create_dir_all(self.paths.slot_cache_dir(slot)).await?;
        }

        let out = Command::new(&tart).args(["list", "-q"]).output().await?;
        if !out.status.success() {
            bail!("tart list failed");
        }
        let exists = String::from_utf8_lossy(&out.stdout)
            .lines()
            .any(|l| l.trim() == tc.base_vm);

        if !exists {
            if tc.base_image.is_empty() {
                bail!("tart base_vm {:?} does not exist and tart.base_image is empty", tc.base_vm);
            }
            tracing::info!(
                "[tart:{}] cloning base image {} -> {} (this may take a few minutes)...",
                self.cfg.name,
                tc.base_image,
                tc.base_vm
            );
            let status = Command::new(&tart)
                .args(["clone", &tc.base_image, &tc.base_vm])
                .status()
                .await?;
            if !status.success() {
                bail!("tart clone failed with {status}");
            }
        }

        if !self.paths.runner_bin_dir.join("run.sh").exists() {
            download_tar_gz_runner(
                "osx",
                "arm64",
                &self.cfg.runner_version,
                &self.paths.runner_bin_dir,
            )
            .await?;
        }
        Ok(())
    }

    pub async fn run_job(&self, slot: usize, job: &QueuedJob, jit_config: &str) -> Result<()> {
        let tart = tart_bin()?;
        let tc = self.cfg.tart.as_ref().context("missing tart config")?;
        let cache_dir = self.paths.slot_cache_dir(slot);
        tokio::fs::create_dir_all(&cache_dir).await?;

        let vm_name = format!("rk-{}-s{}-j{}", self.cfg.name, slot, job.id);
        let _ = Command::new(&tart)
            .args(["delete", &vm_name])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .await;

        tracing::info!("[tart:{}] cloning {} -> {}", self.cfg.name, tc.base_vm, vm_name);
        let clone_status = Command::new(&tart)
            .args(["clone", &tc.base_vm, &vm_name])
            .status()
            .await?;
        if !clone_status.success() {
            bail!("tart clone {vm_name} failed");
        }

        let _vm_guard = EphemeralVmGuard {
            tart: tart.clone(),
            vm_name: vm_name.clone(),
            name: self.cfg.name.clone(),
        };

        if tc.cpu.is_some() || tc.memory_mb.is_some() {
            let mut set_cmd = Command::new(&tart);
            set_cmd.args(["set", &vm_name]);
            if let Some(cpu) = tc.cpu {
                set_cmd.args(["--cpu", &cpu.to_string()]);
            }
            if let Some(mem) = tc.memory_mb {
                set_cmd.args(["--memory", &mem.to_string()]);
            }
            let st = set_cmd.status().await?;
            if !st.success() {
                bail!("tart set {vm_name} failed");
            }
        }

        let mut vm_child = Command::new(&tart)
            .args([
                "run",
                "--no-graphics",
                &format!("--dir=cache:{}", cache_dir.display()),
                &format!("--dir=rkbin:{}:ro", self.paths.runner_bin_dir.display()),
                &vm_name,
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()?;

        let ip_out = Command::new(&tart)
            .args(["ip", "--wait", "90", &vm_name])
            .output()
            .await?;
        if !ip_out.status.success() {
            let _ = vm_child.kill().await;
            bail!("tart ip {vm_name} failed");
        }
        let ip = String::from_utf8_lossy(&ip_out.stdout).trim().to_string();
        tracing::info!("[tart:{}] VM {} booted at {}, waiting for SSH...", self.cfg.name, vm_name, ip);

        let askpass = create_askpass(&tc.ssh_password)?;
        let ssh_target = format!("{}@{ip}", tc.ssh_user);
        let ssh_opts = [
            "-o",
            "StrictHostKeyChecking=no",
            "-o",
            "UserKnownHostsFile=/dev/null",
            "-o",
            "ConnectTimeout=5",
            "-o",
            "LogLevel=ERROR",
        ];

        let mut ready = false;
        for _ in 0..45 {
            let ok = Command::new("ssh")
                .args(ssh_opts)
                .arg(&ssh_target)
                .arg("true")
                .env("SSH_ASKPASS", &askpass.path)
                .env("SSH_ASKPASS_REQUIRE", "force")
                .env("DISPLAY", "none")
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .await
                .map(|s| s.success())
                .unwrap_or(false);
            if ok {
                ready = true;
                break;
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
        if !ready {
            let _ = vm_child.kill().await;
            bail!("SSH did not become ready on VM {vm_name} ({ip})");
        }

        let mut extra_exports = String::new();
        for (k, v) in &tc.env {
            let esc = v.replace('\'', "'\\''");
            extra_exports.push_str(&format!("export {k}='{esc}'\n"));
        }

        let remote_script = format!(
            r#"set -euo pipefail
IFS= read -r JIT
CACHE="/Volumes/My Shared Files/cache"
RKBIN="/Volumes/My Shared Files/rkbin"
mkdir -p "$CACHE/toolcache" "$CACHE/cargo" "$CACHE/rustup" "$CACHE/pub-cache" "$CACHE/go-mod" "$CACHE/go-build" "$CACHE/homebrew"

export PATH="$CACHE/cargo/bin:/opt/homebrew/bin:/usr/local/bin:$PATH"
export RUNNER_TOOL_CACHE="$CACHE/toolcache"
export CARGO_HOME="$CACHE/cargo"
export RUSTUP_HOME="$CACHE/rustup"
export PUB_CACHE="$CACHE/pub-cache"
export GOMODCACHE="$CACHE/go-mod"
export GOCACHE="$CACHE/go-build"
export HOMEBREW_CACHE="$CACHE/homebrew"
{extra_exports}
if [ ! -x "$CACHE/cargo/bin/rustup" ]; then
  curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --no-modify-path --default-toolchain stable --component rustfmt,clippy
fi

rm -rf /tmp/actions-runner
cp -R "$RKBIN" /tmp/actions-runner
cd /tmp/actions-runner
exec ./run.sh --jitconfig "$JIT"
"#
        );

        let mut ssh_child = Command::new("ssh")
            .args(ssh_opts)
            .arg(&ssh_target)
            .args(["bash", "-s"])
            .env("SSH_ASKPASS", &askpass.path)
            .env("SSH_ASKPASS_REQUIRE", "force")
            .env("DISPLAY", "none")
            .stdin(Stdio::piped())
            .spawn()?;

        if let Some(mut stdin) = ssh_child.stdin.take() {
            stdin.write_all(jit_config.as_bytes()).await?;
            stdin.write_all(b"\n").await?;
            stdin.write_all(remote_script.as_bytes()).await?;
            stdin.shutdown().await?;
        }

        let status = ssh_child.wait().await?;
        let _ = vm_child.kill().await;
        if !status.success() {
            bail!("tart job exited with {status}");
        }
        Ok(())
    }

    pub async fn cleanup(&self, _purge_cache: bool) -> Result<()> {
        let Ok(tart) = tart_bin() else {
            return Ok(());
        };
        let Ok(out) = Command::new(&tart).args(["list", "-q"]).output().await else {
            return Ok(());
        };
        let prefix = format!("rk-{}-", self.cfg.name);
        for line in String::from_utf8_lossy(&out.stdout).lines() {
            let vm = line.trim();
            if vm.starts_with(&prefix) {
                let _ = Command::new(&tart).args(["stop", vm]).status().await;
                let _ = Command::new(&tart).args(["delete", vm]).status().await;
            }
        }
        Ok(())
    }
}
