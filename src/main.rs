mod backend;
mod config;
mod github;
mod matcher;
mod scheduler;
mod service;

use crate::backend::RunnerBackend;
use crate::config::{
    default_home_dir, list_configured_runners, AuthConfig, BackendType, DockerConfig, LocalConfig,
    RunnerConfig, RunnerPaths, ScopeConfig, ScopeMode, TartConfig, DEFAULT_RUNNER_VERSION,
};
use anyhow::{bail, Result};
use clap::{Parser, Subcommand, ValueEnum};
use std::collections::HashMap;
use std::path::PathBuf;

#[derive(Parser)]
#[command(
    name = "runnerkit",
    version,
    about = "Cross-OS ephemeral GitHub Actions self-hosted runner toolkit with persistent caching"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Clone, Copy, ValueEnum)]
enum BackendArg {
    Docker,
    Tart,
    Local,
}

#[derive(Clone, Copy, ValueEnum)]
enum ScopeArg {
    All,
    Repos,
    Org,
}

#[derive(Subcommand)]
enum Commands {
    /// Configure a runner, prepare its backend, and install its daemon service
    Setup {
        #[arg(long)]
        home: Option<PathBuf>,
        #[arg(long)]
        name: String,
        #[arg(long, value_enum)]
        backend: BackendArg,
        #[arg(long, default_value = "")]
        labels: String,
        #[arg(long, default_value_t = 1)]
        concurrency: usize,
        #[arg(long, default_value_t = 10)]
        poll: u64,
        #[arg(long, default_value = DEFAULT_RUNNER_VERSION)]
        runner_version: String,

        #[arg(long, value_enum, default_value_t = ScopeArg::All)]
        scope: ScopeArg,
        #[arg(long, default_value_t = 25)]
        recent_repos: usize,
        #[arg(long, default_value_t = true)]
        include_orgs: bool,
        #[arg(long, default_value = "")]
        repos: String,
        #[arg(long, default_value = "")]
        exclude_repos: String,
        #[arg(long)]
        org: Option<String>,

        #[arg(long)]
        token_file: Option<PathBuf>,
        #[arg(long)]
        token_env: Option<String>,
        #[arg(long, default_value_t = true)]
        gh_cli: bool,

        /// Docker image tag (defaults to runnerkit:<template>)
        #[arg(long)]
        image: Option<String>,
        /// Built-in Dockerfile template: linux-x64 | linux-arm64
        #[arg(long)]
        template: Option<String>,
        #[arg(long)]
        docker_host: Option<String>,
        /// Use OrbStack on macOS with headless credential handling
        #[arg(long, default_value_t = false)]
        orbstack: bool,

        #[arg(long, default_value = "ghcr.io/cirruslabs/macos-sequoia-xcode:26.3")]
        tart_base_image: String,
        #[arg(long, default_value = "runnerkit-macos-base")]
        tart_base_vm: String,
        #[arg(long, default_value = "admin")]
        tart_user: String,
        #[arg(long, default_value = "admin")]
        tart_pass: String,
        #[arg(long)]
        tart_cpu: Option<u32>,
        #[arg(long)]
        tart_memory: Option<u32>,

        #[arg(long, default_value_t = false)]
        no_prepare: bool,
        #[arg(long, default_value_t = false)]
        no_service: bool,
    },
    /// Run the dispatcher loop in the foreground
    Run {
        #[arg(long)]
        home: Option<PathBuf>,
        #[arg(long)]
        name: String,
        #[arg(long, default_value_t = false)]
        once: bool,
        #[arg(long, default_value_t = false)]
        dry_run: bool,
    },
    /// Start an installed runner daemon service
    Start {
        #[arg(long)]
        name: String,
    },
    /// Stop an installed runner daemon service
    Stop {
        #[arg(long)]
        name: String,
    },
    /// Show configured runners and daemon status
    Status {
        #[arg(long)]
        home: Option<PathBuf>,
        #[arg(long)]
        name: Option<String>,
    },
    /// Show recent daemon log lines
    Logs {
        #[arg(long)]
        home: Option<PathBuf>,
        #[arg(long)]
        name: String,
        #[arg(long, default_value_t = 50)]
        lines: usize,
    },
    /// Stop daemon, remove service registration, and clean runner files
    Uninstall {
        #[arg(long)]
        home: Option<PathBuf>,
        #[arg(long)]
        name: Option<String>,
        #[arg(long, default_value_t = false)]
        all: bool,
        #[arg(long, default_value_t = false)]
        purge_cache: bool,
    },
}

fn split_csv(s: &str) -> Vec<String> {
    s.split(',')
        .map(str::trim)
        .filter(|p| !p.is_empty())
        .map(ToOwned::to_owned)
        .collect()
}

fn resolve_home(home: Option<PathBuf>) -> Result<PathBuf> {
    match home {
        Some(p) => Ok(p),
        None => default_home_dir(),
    }
}

fn default_labels_for(be: BackendArg, template: Option<&str>) -> Vec<String> {
    match be {
        BackendArg::Docker => {
            if template == Some("linux-arm64") || cfg!(target_arch = "aarch64") {
                vec!["self-hosted".into(), "linux".into(), "arm64".into()]
            } else {
                vec!["self-hosted".into(), "linux".into(), "x64".into()]
            }
        }
        BackendArg::Tart => vec!["self-hosted".into(), "macOS".into(), "ARM64".into()],
        BackendArg::Local => {
            let os = if cfg!(target_os = "macos") {
                "macOS"
            } else if cfg!(windows) {
                "windows"
            } else {
                "linux"
            };
            let arch = if cfg!(target_arch = "aarch64") {
                "arm64"
            } else {
                "x64"
            };
            vec!["self-hosted".into(), os.into(), arch.into()]
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .with_target(false)
        .init();

    let cli = Cli::parse();
    match cli.command {
        Commands::Setup {
            home,
            name,
            backend,
            labels,
            concurrency,
            poll,
            runner_version,
            scope,
            recent_repos,
            include_orgs,
            repos,
            exclude_repos,
            org,
            token_file,
            token_env,
            gh_cli,
            image,
            template,
            docker_host,
            orbstack,
            tart_base_image,
            tart_base_vm,
            tart_user,
            tart_pass,
            tart_cpu,
            tart_memory,
            no_prepare,
            no_service,
        } => {
            let home = resolve_home(home)?;
            let mut lbls = split_csv(&labels);
            if lbls.is_empty() {
                lbls = default_labels_for(backend, template.as_deref());
            }

            let scope_mode = match scope {
                ScopeArg::All => ScopeMode::All,
                ScopeArg::Repos => ScopeMode::Repos,
                ScopeArg::Org => ScopeMode::Org,
            };

            let (be_type, docker_cfg, tart_cfg, local_cfg) = match backend {
                BackendArg::Docker => {
                    let img = image.unwrap_or_else(|| match &template {
                        Some(t) if !t.is_empty() => format!("runnerkit:{t}"),
                        _ => format!("runnerkit:{name}"),
                    });
                    (
                        BackendType::Docker,
                        Some(DockerConfig {
                            image: img,
                            template,
                            docker_host,
                            orbstack,
                            extra_args: Vec::new(),
                            env: HashMap::new(),
                        }),
                        None,
                        None,
                    )
                }
                BackendArg::Tart => (
                    BackendType::Tart,
                    None,
                    Some(TartConfig {
                        base_image: tart_base_image,
                        base_vm: tart_base_vm,
                        ssh_user: tart_user,
                        ssh_password: tart_pass,
                        cpu: tart_cpu,
                        memory_mb: tart_memory,
                        env: HashMap::new(),
                    }),
                    None,
                ),
                BackendArg::Local => (BackendType::Local, None, None, Some(LocalConfig::default())),
            };

            let mut cfg = RunnerConfig {
                name: name.clone(),
                labels: lbls,
                concurrency,
                poll_interval_secs: poll,
                runner_version,
                scope: ScopeConfig {
                    mode: scope_mode,
                    recent_repos,
                    include_orgs,
                    extra_repos: split_csv(&repos),
                    exclude_repos: split_csv(&exclude_repos),
                    org,
                },
                auth: AuthConfig {
                    gh_cli,
                    token_env,
                    token_file,
                },
                backend: be_type,
                docker: docker_cfg,
                tart: tart_cfg,
                local: local_cfg,
            };

            let paths = RunnerPaths::for_runner(&home, &cfg.name);
            cfg.save(&paths.config_file)?;
            println!("Saved config: {}", paths.config_file.display());

            let be = RunnerBackend::new(cfg.clone(), paths)?;
            if !no_prepare {
                be.prepare().await?;
            }
            if !no_service {
                let exe = std::env::current_exe()?.canonicalize().unwrap_or(std::env::current_exe()?);
                service::install(&exe, &home, &cfg.name)?;
                println!(
                    "Installed and started daemon service for {:?} (status: {})",
                    cfg.name,
                    service::status(&cfg.name)
                );
            }
        }
        Commands::Run {
            home,
            name,
            once,
            dry_run,
        } => {
            let home = resolve_home(home)?;
            let paths = RunnerPaths::for_runner(&home, &name);
            let cfg = RunnerConfig::load(&paths.config_file)?;
            let be = RunnerBackend::new(cfg.clone(), paths)?;
            scheduler::run(cfg, be, scheduler::RunOptions { once, dry_run }).await?;
        }
        Commands::Start { name } => {
            service::start(&name)?;
            println!("Started {name} ({})", service::status(&name));
        }
        Commands::Stop { name } => {
            service::stop(&name)?;
            println!("Stopped {name} ({})", service::status(&name));
        }
        Commands::Status { home, name } => {
            let home = resolve_home(home)?;
            let names = match name {
                Some(n) => vec![n],
                None => list_configured_runners(&home)?,
            };
            if names.is_empty() {
                println!("No runners configured in {}", home.display());
                return Ok(());
            }
            println!(
                "{:<18} {:<8} {:<13} {:<5} {}",
                "NAME", "BACKEND", "SERVICE", "SLOTS", "LABELS"
            );
            for n in names {
                let paths = RunnerPaths::for_runner(&home, &n);
                match RunnerConfig::load(&paths.config_file) {
                    Ok(cfg) => println!(
                        "{:<18} {:<8} {:<13} {:<5} {}",
                        cfg.name,
                        cfg.backend,
                        service::status(&cfg.name),
                        cfg.concurrency,
                        cfg.normalized_labels().join(",")
                    ),
                    Err(err) => println!("{n:<18} ERROR: {err}"),
                }
            }
        }
        Commands::Logs { home, name, lines } => {
            let home = resolve_home(home)?;
            let paths = RunnerPaths::for_runner(&home, &name);
            let content = std::fs::read_to_string(&paths.log_file)?;
            let all: Vec<&str> = content.lines().collect();
            let start = all.len().saturating_sub(lines);
            for line in &all[start..] {
                println!("{line}");
            }
        }
        Commands::Uninstall {
            home,
            name,
            all,
            purge_cache,
        } => {
            let home = resolve_home(home)?;
            let names = if all {
                list_configured_runners(&home)?
            } else if let Some(n) = name {
                vec![n]
            } else {
                bail!("specify --name <runner> or --all");
            };

            for n in names {
                let paths = RunnerPaths::for_runner(&home, &n);
                let _ = service::uninstall(&home, &n);
                if let Ok(cfg) = RunnerConfig::load(&paths.config_file) {
                    if let Ok(be) = RunnerBackend::new(cfg, paths.clone()) {
                        let _ = be.cleanup(purge_cache).await;
                    }
                }
                if purge_cache {
                    let _ = std::fs::remove_dir_all(&paths.root);
                } else {
                    for sub in [
                        &paths.config_file,
                        &paths.work_root,
                        &paths.build_dir,
                        &paths.runner_bin_dir,
                        &paths.log_file,
                        &paths.root.join("start-daemon.cmd"),
                    ] {
                        let _ = std::fs::remove_dir_all(sub);
                        let _ = std::fs::remove_file(sub);
                    }
                }
                println!("Uninstalled {n} (purge-cache={purge_cache})");
            }
            if all && purge_cache {
                let _ = std::fs::remove_dir_all(&home);
                println!("Removed RunnerKit home: {}", home.display());
            }
        }
    }
    Ok(())
}
