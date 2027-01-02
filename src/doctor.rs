use crate::config::{RunnerKitConfig, RuntimePaths};
use crate::github::GitHubClient;
use oskit_client::{Endpoint, OskitClient};
use serde::{Deserialize, Serialize};
use std::path::Path;
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CheckStatus {
    Ok,
    Warn,
    Fail,
}

impl CheckStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Warn => "warn",
            Self::Fail => "fail",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DoctorCheck {
    pub name: String,
    pub status: CheckStatus,
    pub detail: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DoctorReport {
    pub ok: bool,
    pub home: String,
    pub config_file: String,
    pub checks: Vec<DoctorCheck>,
}

pub async fn run_doctor(paths: &RuntimePaths) -> DoctorReport {
    let mut checks = Vec::with_capacity(4);

    // 1. Configuration validity
    let cfg_opt = if !paths.config_file.exists() {
        checks.push(DoctorCheck {
            name: "config".to_string(),
            status: CheckStatus::Fail,
            detail: format!(
                "config file not found at {} (run `runnerkit init`)",
                paths.config_file.display()
            ),
        });
        None
    } else {
        match RunnerKitConfig::load(&paths.config_file) {
            Ok(cfg) => {
                checks.push(DoctorCheck {
                    name: "config".to_string(),
                    status: CheckStatus::Ok,
                    detail: format!(
                        "valid (node={}, role={}, pools={}, vcpus={}, mem={}MiB, reserve={}MiB)",
                        cfg.node.name,
                        cfg.fleet.role,
                        cfg.pools.len(),
                        cfg.node.max_vcpus,
                        cfg.node.max_memory_mib,
                        cfg.node.reserve_memory_mib
                    ),
                });
                Some(cfg)
            }
            Err(err) => {
                checks.push(DoctorCheck {
                    name: "config".to_string(),
                    status: CheckStatus::Fail,
                    detail: format!("invalid config: {err}"),
                });
                None
            }
        }
    };

    // 2. Data directory writability & free disk space
    checks.push(check_data_dir_disk(paths));

    // 3. OSKit Engine connectivity
    let oskit_endpoint = cfg_opt
        .as_ref()
        .and_then(|c| c.node.oskit_endpoint.as_deref());
    checks.push(check_oskit(oskit_endpoint).await);

    // 4. GitHub token & rate-limit quota
    if let Some(cfg) = &cfg_opt {
        checks.push(check_github(cfg).await);
    } else {
        checks.push(DoctorCheck {
            name: "github".to_string(),
            status: CheckStatus::Warn,
            detail: "skipped (config could not be loaded)".to_string(),
        });
    }

    let ok = checks.iter().all(|c| c.status != CheckStatus::Fail);
    DoctorReport {
        ok,
        home: paths.home.display().to_string(),
        config_file: paths.config_file.display().to_string(),
        checks,
    }
}

fn check_data_dir_disk(paths: &RuntimePaths) -> DoctorCheck {
    if let Err(err) = paths.ensure_dirs() {
        return DoctorCheck {
            name: "disk".to_string(),
            status: CheckStatus::Fail,
            detail: format!("cannot prepare data dir {}: {err}", paths.home.display()),
        };
    }

    let probe_file = paths
        .run_dir
        .join(format!(".doctor-probe-{}", std::process::id()));
    if let Err(err) = std::fs::write(&probe_file, b"ok") {
        return DoctorCheck {
            name: "disk".to_string(),
            status: CheckStatus::Fail,
            detail: format!("data dir {} is not writable: {err}", paths.home.display()),
        };
    }
    let _ = std::fs::remove_file(&probe_file);

    match probe_available_disk_bytes(&paths.actions_cache_dir) {
        Some(avail_bytes) => {
            let avail_gib = avail_bytes as f64 / (1024.0 * 1024.0 * 1024.0);
            let status = if avail_bytes < 512 * 1024 * 1024 {
                CheckStatus::Fail
            } else if avail_bytes < 4 * 1024 * 1024 * 1024 {
                CheckStatus::Warn
            } else {
                CheckStatus::Ok
            };
            DoctorCheck {
                name: "disk".to_string(),
                status,
                detail: format!(
                    "writable ({}, {:.2} GiB available)",
                    paths.actions_cache_dir.display(),
                    avail_gib
                ),
            }
        }
        None => DoctorCheck {
            name: "disk".to_string(),
            status: CheckStatus::Ok,
            detail: format!(
                "writable ({}; free space unavailable)",
                paths.actions_cache_dir.display()
            ),
        },
    }
}

fn probe_available_disk_bytes(path: &Path) -> Option<u64> {
    #[cfg(unix)]
    {
        let out = std::process::Command::new("df")
            .args(["-Pk"])
            .arg(path)
            .output()
            .ok()?;
        if !out.status.success() {
            return None;
        }
        let text = String::from_utf8_lossy(&out.stdout);
        let data_line = text.lines().nth(1)?;
        // POSIX `df -Pk`: Filesystem 1024-blocks Used Available Capacity Mounted-on
        let avail_kib: u64 = data_line.split_whitespace().nth(3)?.parse().ok()?;
        Some(avail_kib.saturating_mul(1024))
    }
    #[cfg(windows)]
    {
        let drive = path.to_string_lossy().chars().next()?;
        let ps = format!("(Get-PSDrive -Name '{drive}').Free");
        let out = std::process::Command::new("powershell")
            .args(["-NoProfile", "-Command", &ps])
            .output()
            .ok()?;
        if !out.status.success() {
            return None;
        }
        String::from_utf8_lossy(&out.stdout)
            .trim()
            .parse::<u64>()
            .ok()
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = path;
        None
    }
}

async fn check_oskit(oskit_endpoint: Option<&str>) -> DoctorCheck {
    let ep = match oskit_endpoint.map(str::trim).filter(|s| !s.is_empty()) {
        Some(raw) => Endpoint::parse(raw),
        None => Endpoint::from_env(),
    };
    let endpoint = match ep {
        Ok(e) => e,
        Err(err) => {
            return DoctorCheck {
                name: "oskit".to_string(),
                status: CheckStatus::Fail,
                detail: format!("invalid OSKit endpoint: {err}"),
            };
        }
    };
    let ep_desc = format!("{endpoint:?}");
    let client = OskitClient::new(endpoint);
    match tokio::time::timeout(Duration::from_secs(5), client.ping()).await {
        Ok(Ok(pong)) => DoctorCheck {
            name: "oskit".to_string(),
            status: CheckStatus::Ok,
            detail: format!("reachable ({ep_desc}, ping={})", pong.trim()),
        },
        Ok(Err(err)) => DoctorCheck {
            name: "oskit".to_string(),
            status: CheckStatus::Fail,
            detail: format!("ping failed ({ep_desc}): {err}"),
        },
        Err(_) => DoctorCheck {
            name: "oskit".to_string(),
            status: CheckStatus::Fail,
            detail: format!("ping timed out after 5s ({ep_desc})"),
        },
    }
}

async fn check_github(cfg: &RunnerKitConfig) -> DoctorCheck {
    let client = match GitHubClient::new(cfg.github.clone()).await {
        Ok(c) => c,
        Err(err) => {
            return DoctorCheck {
                name: "github".to_string(),
                status: CheckStatus::Fail,
                detail: format!("token resolution failed: {err}"),
            };
        }
    };
    match tokio::time::timeout(Duration::from_secs(5), client.check_rate_limit()).await {
        Ok(Ok(rl)) => {
            let status = if rl.remaining == 0 {
                CheckStatus::Fail
            } else if rl.remaining < 200 {
                CheckStatus::Warn
            } else {
                CheckStatus::Ok
            };
            DoctorCheck {
                name: "github".to_string(),
                status,
                detail: format!(
                    "authenticated (core quota {}/{}, reset={})",
                    rl.remaining, rl.limit, rl.reset_epoch_secs
                ),
            }
        }
        Ok(Err(err)) => DoctorCheck {
            name: "github".to_string(),
            status: CheckStatus::Fail,
            detail: format!("API check failed: {err}"),
        },
        Err(_) => DoctorCheck {
            name: "github".to_string(),
            status: CheckStatus::Fail,
            detail: "GitHub API check timed out after 5s".to_string(),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{GitHubConfig, NodeConfig, ScopeMode};
    use axum::routing::get;
    use axum::{Json, Router};
    use serde_json::json;
    use std::path::PathBuf;
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn doctor_reports_ok_against_mock_oskit_and_github() {
        let tmp = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join(".tmp")
            .join(format!("doctor-test-{}", uuid::Uuid::new_v4()));
        let paths = RuntimePaths::from_home(&tmp, None);
        paths.ensure_dirs().unwrap();

        let oskit_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let oskit_addr = oskit_listener.local_addr().unwrap();
        let oskit_app = Router::new().route("/_ping", get(|| async { "OK" }));
        tokio::spawn(async move {
            let _ = axum::serve(oskit_listener, oskit_app).await;
        });

        let gh_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let gh_addr = gh_listener.local_addr().unwrap();
        let gh_app = Router::new().route(
            "/rate_limit",
            get(|| async {
                Json(json!({
                    "resources": {
                        "core": { "limit": 5000, "remaining": 4820, "reset": 1900000000 }
                    }
                }))
            }),
        );
        tokio::spawn(async move {
            let _ = axum::serve(gh_listener, gh_app).await;
        });

        let tok_file = tmp.join("gh.token");
        std::fs::write(&tok_file, "test-pat-123\n").unwrap();

        let mut cfg = RunnerKitConfig {
            node: NodeConfig {
                name: "doc-node".into(),
                oskit_endpoint: Some(format!("http://{oskit_addr}")),
                max_vcpus: 4,
                max_memory_mib: 4096,
                reserve_memory_mib: 512,
                local_actions_cache_max_gb: 10,
                cache_listen_addr: "127.0.0.1:0".into(),
                cache_advertise_host: "127.0.0.1".into(),
                cache_auth_token_env: None,
                cache_pull_through: true,
                control_addr: None,
                storage_reclaim_interval_secs: 0,
            },
            github: GitHubConfig {
                scope: ScopeMode::Repos,
                org: None,
                repos: vec!["org/repo".into()],
                exclude_repos: vec![],
                recent_repos: 10,
                include_orgs: false,
                poll_interval_secs: 5,
                poll_concurrency: 4,
                token_env: None,
                token_file: Some(tok_file),
                gh_cli: false,
                api_base_url: Some(format!("http://{gh_addr}")),
                webhook_listen_addr: None,
                webhook_secret_env: None,
                runner_group_id: 1,
            },
            dashboard: Default::default(),
            fleet: Default::default(),
            pools: vec![],
        };
        cfg.save(&paths.config_file).unwrap();

        let report = run_doctor(&paths).await;
        assert!(report.ok, "doctor report failed: {report:?}");
        assert_eq!(report.checks.len(), 4);
        assert!(report
            .checks
            .iter()
            .any(|c| c.name == "oskit" && c.status == CheckStatus::Ok));
        assert!(report
            .checks
            .iter()
            .any(|c| c.name == "github" && c.detail.contains("4820/5000")));

        let _ = std::fs::remove_dir_all(&tmp);
    }
}
