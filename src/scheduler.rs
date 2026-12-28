use crate::backend::RunnerBackend;
use crate::config::RunnerConfig;
use crate::github::{GitHubClient, QueuedJob};
use crate::matcher::{job_matches_runner, DedupeTracker};
use anyhow::Result;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tokio::task::JoinSet;

#[derive(Debug, Clone, Copy, Default)]
pub struct RunOptions {
    pub once: bool,
    pub dry_run: bool,
}

pub async fn run(cfg: RunnerConfig, backend: RunnerBackend, opts: RunOptions) -> Result<()> {
    let mut gh = GitHubClient::new(cfg.auth.clone()).await?;
    let labels = cfg.normalized_labels();
    let dedupe = Arc::new(Mutex::new(DedupeTracker::new(Duration::from_secs(300))));

    let (slot_tx, mut slot_rx) = mpsc::channel::<usize>(cfg.concurrency);
    for slot in 0..cfg.concurrency {
        slot_tx.send(slot).await?;
    }

    let mut repos: Vec<String> = Vec::new();
    let mut last_discover: Option<Instant> = None;
    let mut last_token_refresh = Instant::now();
    let mut tasks = JoinSet::new();

    let poll_interval = Duration::from_secs(cfg.poll_interval_secs);
    tracing::info!(
        "[runnerkit:{}] started (backend={}, concurrency={}, poll={}s, labels={:?})",
        cfg.name,
        cfg.backend,
        cfg.concurrency,
        cfg.poll_interval_secs,
        labels
    );

    let shutdown = shutdown_signal();
    tokio::pin!(shutdown);

    loop {
        while tasks.try_join_next().is_some() {}

        if last_token_refresh.elapsed() > Duration::from_secs(1800) {
            if let Err(err) = gh.refresh_token().await {
                tracing::warn!("[runnerkit:{}] token refresh warning: {err}", cfg.name);
            } else {
                last_token_refresh = Instant::now();
            }
        }

        let need_discover = repos.is_empty()
            || last_discover
                .map(|t| t.elapsed() >= Duration::from_secs(60))
                .unwrap_or(true);
        if need_discover {
            match gh.discover_repos(&cfg.scope).await {
                Ok(found) => {
                    repos = found;
                    last_discover = Some(Instant::now());
                    tracing::info!(
                        "[runnerkit:{}] watching {} repositories",
                        cfg.name,
                        repos.len()
                    );
                }
                Err(err) => {
                    tracing::warn!("[runnerkit:{}] repo discovery failed: {err}", cfg.name);
                }
            }
        }

        let mut dispatched_any = false;
        'repo_loop: for repo in &repos {
            if slot_rx.is_empty() {
                break;
            }
            let jobs = match gh.list_queued_jobs_for_repo(repo).await {
                Ok(j) => j,
                Err(err) => {
                    tracing::warn!("[runnerkit:{}] poll {repo} error: {err}", cfg.name);
                    continue;
                }
            };

            for job in jobs {
                if !job_matches_runner(&job.labels, &labels) {
                    continue;
                }
                let claimed = dedupe.lock().unwrap().try_claim(job.id);
                if !claimed {
                    continue;
                }

                if opts.dry_run {
                    tracing::info!(
                        "[runnerkit:{}] [dry-run] matched job #{} ({}) in {} labels={:?}",
                        cfg.name,
                        job.id,
                        job.name,
                        job.repo,
                        job.labels
                    );
                    dedupe.lock().unwrap().finish(job.id);
                    dispatched_any = true;
                    continue;
                }

                let Ok(slot) = slot_rx.try_recv() else {
                    dedupe.lock().unwrap().finish(job.id);
                    break 'repo_loop;
                };

                let runner_name = format!("rk-{}-s{}-{}", cfg.name, slot, job.id % 100_000);
                let jit = match gh
                    .generate_jit_config(&cfg.scope, &job.repo, &runner_name, &labels, "_work")
                    .await
                {
                    Ok(j) => j,
                    Err(err) => {
                        tracing::error!(
                            "[runnerkit:{}] generate-jitconfig failed for {}#{}: {err}",
                            cfg.name,
                            job.repo,
                            job.id
                        );
                        let _ = slot_tx.send(slot).await;
                        dedupe.lock().unwrap().finish(job.id);
                        continue;
                    }
                };

                dispatched_any = true;
                tracing::info!(
                    "[runnerkit:{}] dispatching slot {} -> {} job #{} ({})",
                    cfg.name,
                    slot,
                    job.repo,
                    job.id,
                    job.name
                );

                let be = backend.clone();
                let name = cfg.name.clone();
                let slot_tx_clone = slot_tx.clone();
                let dedupe_clone = dedupe.clone();
                tasks.spawn(async move {
                    run_slot_job(name, be, slot, job, jit, slot_tx_clone, dedupe_clone).await;
                });

                if opts.once {
                    break 'repo_loop;
                }
            }
        }

        if opts.once {
            let _ = dispatched_any;
            break;
        }

        tokio::select! {
            _ = &mut shutdown => {
                break;
            }
            _ = tokio::time::sleep(poll_interval) => {}
        }
    }

    tracing::info!(
        "[runnerkit:{}] shutting down, waiting for active jobs...",
        cfg.name
    );
    while tasks.join_next().await.is_some() {}
    tracing::info!("[runnerkit:{}] stopped", cfg.name);
    Ok(())
}

async fn run_slot_job(
    name: String,
    be: RunnerBackend,
    slot: usize,
    job: QueuedJob,
    jit: String,
    slot_tx: mpsc::Sender<usize>,
    dedupe: Arc<Mutex<DedupeTracker>>,
) {
    let start = Instant::now();
    match be.run_job(slot, &job, &jit).await {
        Ok(()) => tracing::info!(
            "[runnerkit:{name}] slot {slot} job #{} ({}) completed cleanly in {}s",
            job.id,
            job.repo,
            start.elapsed().as_secs()
        ),
        Err(err) => tracing::error!(
            "[runnerkit:{name}] slot {slot} job #{} ({}) ended with error after {}s: {err}",
            job.id,
            job.repo,
            start.elapsed().as_secs()
        ),
    }
    let _ = slot_tx.send(slot).await;
    dedupe.lock().unwrap().finish(job.id);
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut sigterm = signal(SignalKind::terminate()).ok();
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = async {
                if let Some(s) = sigterm.as_mut() {
                    s.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}
