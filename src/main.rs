use anyhow::{bail, Result};
use clap::{Parser, Subcommand, ValueEnum};
use runnerkit::cache_server::CacheServerState;
use runnerkit::config::{
    default_home_dir, PoolConfig, PoolPlatform, RunnerKitConfig, RuntimePaths,
};
use runnerkit::control::ControlClient;
use runnerkit::scheduler::{self, RunOptions};
use runnerkit::service;
use runnerkit::statedb::{JobState, StateDb};
use std::collections::HashMap;
use std::io::Write;
use std::path::{Path, PathBuf};

#[derive(Parser)]
#[command(
    name = "runnerkit",
    version,
    about = "RunnerKit v2 — OSKit-powered multi-pool ephemeral GitHub Actions daemon with dual-layer caching"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Clone, Copy, ValueEnum)]
enum PlatformArg {
    Linux,
    Windows,
    Macos,
}

impl From<PlatformArg> for PoolPlatform {
    fn from(v: PlatformArg) -> Self {
        match v {
            PlatformArg::Linux => Self::Linux,
            PlatformArg::Windows => Self::Windows,
            PlatformArg::Macos => Self::Macos,
        }
    }
}

#[derive(Subcommand)]
enum Commands {
    /// Generate a default ~/.runnerkit/config.toml template
    Init {
        #[arg(long)]
        home: Option<PathBuf>,
        #[arg(long)]
        config: Option<PathBuf>,
        #[arg(long, default_value_t = false)]
        force: bool,
    },
    /// Manage runner pools in config.toml
    Pool {
        #[command(subcommand)]
        action: PoolCommands,
    },
    /// Run the unified RunnerKit v2 daemon
    Daemon {
        #[arg(long)]
        home: Option<PathBuf>,
        #[arg(long)]
        config: Option<PathBuf>,
        #[arg(long, default_value_t = false)]
        once: bool,
        #[arg(long, default_value_t = false)]
        dry_run: bool,
    },
    /// Show node resource budget, pool slot usage, job counts, and cache hit rate
    Status {
        #[arg(long)]
        home: Option<PathBuf>,
        #[arg(long)]
        config: Option<PathBuf>,
        #[arg(long, default_value_t = false)]
        json: bool,
    },
    /// Show recent and active jobs with VM boot and total duration metrics
    Jobs {
        #[arg(long)]
        home: Option<PathBuf>,
        #[arg(long)]
        config: Option<PathBuf>,
        #[arg(long, default_value_t = 50)]
        limit: usize,
        #[arg(long, default_value_t = false)]
        json: bool,
    },
    /// Read completed job logs or stream live output (-f)
    Logs {
        #[arg(long)]
        home: Option<PathBuf>,
        #[arg(long)]
        config: Option<PathBuf>,
        #[arg(long)]
        job: u64,
        #[arg(short = 'f', long, default_value_t = false)]
        follow: bool,
    },
    /// Inspect and prune the L2 local actions/cache store
    Cache {
        #[command(subcommand)]
        action: CacheCommands,
    },
    /// Manage the OS service (systemd / launchd / Windows Scheduled Task) for runnerkit daemon
    Service {
        #[command(subcommand)]
        action: ServiceCommands,
    },
}

#[derive(Subcommand)]
enum PoolCommands {
    /// Add a runner pool to config.toml
    Add {
        #[arg(long)]
        home: Option<PathBuf>,
        #[arg(long)]
        config: Option<PathBuf>,
        #[arg(long)]
        name: String,
        #[arg(long, value_enum)]
        platform: Option<PlatformArg>,
        #[arg(long)]
        image: String,
        #[arg(long, default_value = "")]
        labels: String,
        #[arg(long, default_value_t = 2)]
        cpus: u32,
        #[arg(long, default_value_t = 4096)]
        memory_mib: u64,
        #[arg(long)]
        disk_gb: Option<u64>,
        #[arg(long, default_value_t = 1)]
        max_concurrency: usize,
        #[arg(long)]
        toolchain_volume: Option<String>,
        #[arg(long, default_value_t = 64)]
        toolchain_size_gb: u64,
        #[arg(long, default_value_t = false)]
        no_auto_warmup: bool,
    },
    /// List configured runner pools
    List {
        #[arg(long)]
        home: Option<PathBuf>,
        #[arg(long)]
        config: Option<PathBuf>,
        #[arg(long, default_value_t = false)]
        json: bool,
    },
    /// Remove a runner pool from config.toml
    Remove {
        #[arg(long)]
        home: Option<PathBuf>,
        #[arg(long)]
        config: Option<PathBuf>,
        #[arg(long)]
        name: String,
    },
}

#[derive(Subcommand)]
enum CacheCommands {
    /// Show L2 actions/cache usage and hit/miss statistics
    Status {
        #[arg(long)]
        home: Option<PathBuf>,
        #[arg(long)]
        config: Option<PathBuf>,
        #[arg(long, default_value_t = false)]
        json: bool,
    },
    /// Prune L2 actions/cache entries via LRU eviction
    Prune {
        #[arg(long)]
        home: Option<PathBuf>,
        #[arg(long)]
        config: Option<PathBuf>,
        #[arg(long)]
        max_gb: Option<u64>,
    },
}

#[derive(Subcommand)]
enum ServiceCommands {
    Install {
        #[arg(long)]
        home: Option<PathBuf>,
        #[arg(long)]
        config: Option<PathBuf>,
    },
    Start,
    Stop,
    Uninstall {
        #[arg(long)]
        home: Option<PathBuf>,
        #[arg(long)]
        config: Option<PathBuf>,
    },
    Status,
}

fn split_csv(s: &str) -> Vec<String> {
    s.split(',')
        .map(str::trim)
        .filter(|p| !p.is_empty())
        .map(ToOwned::to_owned)
        .collect()
}

fn resolve_paths(home: Option<PathBuf>, config: Option<PathBuf>) -> Result<RuntimePaths> {
    let home = match home {
        Some(h) => h,
        None => default_home_dir()?,
    };
    Ok(RuntimePaths::from_home(&home, config.as_deref()))
}

fn control_client_for(paths: &RuntimePaths) -> Result<ControlClient> {
    let cfg = RunnerKitConfig::load(&paths.config_file)?;
    ControlClient::from_endpoint_str(&cfg.control_endpoint_str(paths))
}

fn format_job_state(state: &JobState) -> String {
    match state {
        JobState::Queued => "queued".to_string(),
        JobState::SlotOrBudgetFull => "waiting_slot".to_string(),
        JobState::TransientRetry { attempts, .. } => format!("retry({attempts})"),
        JobState::Dispatched => "dispatched".to_string(),
        JobState::Running => "running".to_string(),
        JobState::Completed => "completed".to_string(),
        JobState::Failed => "failed".to_string(),
    }
}

fn human_bytes(bytes: u64) -> String {
    const GIB: f64 = 1024.0 * 1024.0 * 1024.0;
    const MIB: f64 = 1024.0 * 1024.0;
    const KIB: f64 = 1024.0;
    let b = bytes as f64;
    if b >= GIB {
        format!("{:.2} GiB", b / GIB)
    } else if b >= MIB {
        format!("{:.2} MiB", b / MIB)
    } else if b >= KIB {
        format!("{:.2} KiB", b / KIB)
    } else {
        format!("{bytes} B")
    }
}

fn load_or_default(path: &Path) -> Result<RunnerKitConfig> {
    if path.exists() {
        RunnerKitConfig::load(path)
    } else {
        Ok(RunnerKitConfig::default_template())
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
        Commands::Init {
            home,
            config,
            force,
        } => {
            let paths = resolve_paths(home, config)?;
            paths.ensure_dirs()?;
            if paths.config_file.exists() && !force {
                bail!(
                    "config already exists at {} (use --force to overwrite)",
                    paths.config_file.display()
                );
            }
            let mut cfg = RunnerKitConfig::default_template();
            cfg.save(&paths.config_file)?;
            println!("Initialized config: {}", paths.config_file.display());
        }
        Commands::Pool { action } => match action {
            PoolCommands::Add {
                home,
                config,
                name,
                platform,
                image,
                labels,
                cpus,
                memory_mib,
                disk_gb,
                max_concurrency,
                toolchain_volume,
                toolchain_size_gb,
                no_auto_warmup,
            } => {
                let paths = resolve_paths(home, config)?;
                let mut cfg = load_or_default(&paths.config_file)?;
                let mut lbls = split_csv(&labels);
                if lbls.is_empty() {
                    lbls = vec!["self-hosted".to_string()];
                }
                let resolved_platform =
                    platform.map(Into::into).unwrap_or_else(|| PoolPlatform::infer(&image, &lbls));
                let vol = toolchain_volume
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or_else(|| format!("rk-toolchain-{name}"));
                let pool = PoolConfig {
                    name: name.clone(),
                    platform: Some(resolved_platform),
                    image,
                    labels: lbls,
                    cpus,
                    memory_mib,
                    disk_gb,
                    max_concurrency,
                    toolchain_volume: vol,
                    toolchain_size_gb,
                    runner_cmd: None,
                    env: HashMap::new(),
                    auto_warmup: !no_auto_warmup,
                };
                cfg.add_pool(pool)?;
                cfg.save(&paths.config_file)?;
                println!("Added pool {name:?} to {}", paths.config_file.display());
            }
            PoolCommands::List { home, config, json } => {
                let paths = resolve_paths(home, config)?;
                let cfg = RunnerKitConfig::load(&paths.config_file)?;
                if json {
                    println!("{}", serde_json::to_string_pretty(&cfg.pools)?);
                } else {
                    println!(
                        "{:<20} {:<8} {:<5} {:<9} {:<6} {:<26} {}",
                        "NAME", "OS", "CPUS", "MEM(MiB)", "MAX", "VOLUME", "IMAGE"
                    );
                    for p in &cfg.pools {
                        println!(
                            "{:<20} {:<8} {:<5} {:<9} {:<6} {:<26} {}",
                            p.name,
                            p.resolved_platform(),
                            p.cpus,
                            p.memory_mib,
                            p.max_concurrency,
                            p.toolchain_volume,
                            p.image
                        );
                    }
                }
            }
            PoolCommands::Remove { home, config, name } => {
                let paths = resolve_paths(home, config)?;
                let mut cfg = RunnerKitConfig::load(&paths.config_file)?;
                if !cfg.remove_pool(&name)? {
                    bail!("pool {name:?} not found");
                }
                cfg.save(&paths.config_file)?;
                println!("Removed pool {name:?} from {}", paths.config_file.display());
            }
        },
        Commands::Daemon {
            home,
            config,
            once,
            dry_run,
        } => {
            let paths = resolve_paths(home, config)?;
            let cfg = RunnerKitConfig::load(&paths.config_file)?;
            scheduler::run_daemon(cfg, paths, RunOptions { once, dry_run }).await?;
        }
        Commands::Status { home, config, json } => {
            let paths = resolve_paths(home, config)?;
            let client = control_client_for(&paths)?;
            let st = client.status().await?;
            if json {
                println!("{}", serde_json::to_string_pretty(&st)?);
            } else {
                println!(
                    "Node: {} (uptime {}s, service={})",
                    st.node_name,
                    st.uptime_secs,
                    service::status()
                );
                println!(
                    "Budget: vCPU {}/{} | RAM {}/{} MiB (host avail {} MiB, reserve {} MiB)",
                    st.budget.allocated_vcpus,
                    st.budget.max_vcpus,
                    st.budget.allocated_memory_mib,
                    st.budget.max_memory_mib,
                    st.budget.host.available_memory_mib,
                    st.budget.reserve_memory_mib
                );
                println!(
                    "Jobs: total={} running={} dispatched={} waiting_slot={} retrying={} completed={} failed={}",
                    st.jobs.total,
                    st.jobs.running,
                    st.jobs.dispatched,
                    st.jobs.waiting_slot,
                    st.jobs.retrying,
                    st.jobs.completed,
                    st.jobs.failed
                );
                println!(
                    "L2 Cache: {} / {} GiB ({} entries, hits={}, misses={}, hit_rate={:.1}%)",
                    human_bytes(st.cache.total_bytes),
                    st.cache.max_gb,
                    st.cache.entry_count,
                    st.cache.hits,
                    st.cache.misses,
                    st.cache.hit_rate * 100.0
                );
                println!(
                    "{:<20} {:<8} {:<9} {:<9} {:<26} {}",
                    "POOL", "OS", "SLOTS", "SPEC", "VOLUME", "LABELS"
                );
                for p in &st.pools {
                    println!(
                        "{:<20} {:<8} {:<9} {:<9} {:<26} {}",
                        p.name,
                        p.platform,
                        format!("{}/{}", p.active_slots, p.max_concurrency),
                        format!("{}c/{}M", p.cpus, p.memory_mib),
                        p.toolchain_volume,
                        p.labels.join(",")
                    );
                }
            }
        }
        Commands::Jobs {
            home,
            config,
            limit,
            json,
        } => {
            let paths = resolve_paths(home, config)?;
            let client = control_client_for(&paths)?;
            let jobs = client.jobs(limit).await?;
            if json {
                println!("{}", serde_json::to_string_pretty(&jobs)?);
            } else {
                println!(
                    "{:<12} {:<16} {:<12} {:<8} {:<10} {:<10} {}",
                    "JOB_ID", "POOL", "STATE", "EXIT", "BOOT(ms)", "DUR(ms)", "REPO"
                );
                for j in &jobs {
                    let exit = j
                        .exit_code
                        .map(|e| e.to_string())
                        .unwrap_or_else(|| "-".to_string());
                    let boot = j
                        .vm_boot_ms
                        .map(|v| v.to_string())
                        .unwrap_or_else(|| "-".to_string());
                    let dur = j
                        .duration_ms
                        .map(|v| v.to_string())
                        .unwrap_or_else(|| "-".to_string());
                    println!(
                        "{:<12} {:<16} {:<12} {:<8} {:<10} {:<10} {}",
                        j.job_id,
                        j.pool,
                        format_job_state(&j.state),
                        exit,
                        boot,
                        dur,
                        j.repo
                    );
                }
            }
        }
        Commands::Logs {
            home,
            config,
            job,
            follow,
        } => {
            let paths = resolve_paths(home, config)?;
            let mut stdout = std::io::stdout();
            match control_client_for(&paths) {
                Ok(client) => {
                    if let Err(err) = client
                        .stream_logs(job, follow, |chunk| {
                            stdout.write_all(chunk)?;
                            stdout.flush()?;
                            Ok(())
                        })
                        .await
                    {
                        if follow {
                            return Err(err);
                        }
                        // Fall back to static log file when daemon is offline.
                        let log_file = paths.job_log_path(job);
                        let data = std::fs::read(&log_file)?;
                        stdout.write_all(&data)?;
                        stdout.flush()?;
                    }
                }
                Err(_) if !follow => {
                    let log_file = paths.job_log_path(job);
                    let data = std::fs::read(&log_file)?;
                    stdout.write_all(&data)?;
                    stdout.flush()?;
                }
                Err(err) => return Err(err),
            }
        }
        Commands::Cache { action } => match action {
            CacheCommands::Status { home, config, json } => {
                let paths = resolve_paths(home, config)?;
                let st = match control_client_for(&paths) {
                    Ok(client) => match client.cache_status().await {
                        Ok(s) => s,
                        Err(_) => offline_cache_status(&paths)?,
                    },
                    Err(_) => offline_cache_status(&paths)?,
                };
                if json {
                    println!("{}", serde_json::to_string_pretty(&st)?);
                } else {
                    println!("Root: {}", st.root_dir);
                    println!(
                        "Usage: {} / {} GiB ({} entries)",
                        human_bytes(st.total_bytes),
                        st.max_gb,
                        st.entry_count
                    );
                    println!(
                        "Hits: {} | Misses: {} | Hit Rate: {:.1}% | Served: {} | Stored: {}",
                        st.hits,
                        st.misses,
                        st.hit_rate * 100.0,
                        human_bytes(st.bytes_served),
                        human_bytes(st.bytes_stored)
                    );
                }
            }
            CacheCommands::Prune {
                home,
                config,
                max_gb,
            } => {
                let paths = resolve_paths(home, config)?;
                let res = match control_client_for(&paths) {
                    Ok(client) => match client.cache_prune(max_gb).await {
                        Ok(r) => r,
                        Err(_) => offline_cache_prune(&paths, max_gb).await?,
                    },
                    Err(_) => offline_cache_prune(&paths, max_gb).await?,
                };
                println!(
                    "Pruned {} entries, freed {}, remaining {} ({} entries)",
                    res.evicted_entries,
                    human_bytes(res.freed_bytes),
                    human_bytes(res.remaining_bytes),
                    res.remaining_entries
                );
            }
        },
        Commands::Service { action } => match action {
            ServiceCommands::Install { home, config } => {
                let paths = resolve_paths(home, config)?;
                let exe = std::env::current_exe()?
                    .canonicalize()
                    .unwrap_or(std::env::current_exe()?);
                service::install(&exe, &paths)?;
                println!(
                    "Installed and started runnerkit daemon service (status: {})",
                    service::status()
                );
            }
            ServiceCommands::Start => {
                service::start()?;
                println!("Started runnerkit daemon ({})", service::status());
            }
            ServiceCommands::Stop => {
                service::stop()?;
                println!("Stopped runnerkit daemon ({})", service::status());
            }
            ServiceCommands::Uninstall { home, config } => {
                let paths = resolve_paths(home, config)?;
                service::uninstall(&paths)?;
                println!("Uninstalled runnerkit daemon service");
            }
            ServiceCommands::Status => {
                println!("{}", service::status());
            }
        },
    }
    Ok(())
}

fn offline_cache_status(paths: &RuntimePaths) -> Result<runnerkit::cache_server::CacheStatus> {
    let cfg = RunnerKitConfig::load(&paths.config_file)?;
    let db = StateDb::open(&paths.state_db)?;
    let state = CacheServerState::new(
        db,
        paths.actions_cache_dir.clone(),
        cfg.node.local_actions_cache_max_gb,
        format!(
            "http://{}:17880",
            cfg.node.cache_advertise_host
        ),
    )?;
    state.status()
}

async fn offline_cache_prune(
    paths: &RuntimePaths,
    max_gb: Option<u64>,
) -> Result<runnerkit::cache_server::CachePruneResult> {
    let cfg = RunnerKitConfig::load(&paths.config_file)?;
    let db = StateDb::open(&paths.state_db)?;
    let state = CacheServerState::new(
        db,
        paths.actions_cache_dir.clone(),
        cfg.node.local_actions_cache_max_gb,
        format!("http://{}:17880", cfg.node.cache_advertise_host),
    )?;
    let target_gb = max_gb.unwrap_or(cfg.node.local_actions_cache_max_gb);
    state
        .prune_to_bytes(target_gb.saturating_mul(1024 * 1024 * 1024))
        .await
}
