use crate::config::PoolConfig;
use std::collections::HashSet;

/// Pre-computed lowercase label set for repeated zero-allocation matching.
#[derive(Debug, Clone)]
pub struct CompiledRunnerLabels {
    labels: Vec<String>,
    set: Option<HashSet<String>>,
}

impl CompiledRunnerLabels {
    pub fn from_labels(runner_labels: &[String]) -> Self {
        let mut labels = Vec::with_capacity(runner_labels.len());
        for raw in runner_labels {
            let trimmed = raw.trim();
            if !trimmed.is_empty() {
                labels.push(trimmed.to_ascii_lowercase());
            }
        }
        let set = if labels.len() > 16 {
            Some(labels.iter().cloned().collect())
        } else {
            None
        };
        Self { labels, set }
    }

    pub fn matches(&self, job_labels: &[String]) -> bool {
        if job_labels.is_empty() {
            return false;
        }
        if !job_labels
            .iter()
            .any(|l| l.trim().eq_ignore_ascii_case("self-hosted"))
        {
            return false;
        }
        if let Some(set) = &self.set {
            job_labels
                .iter()
                .all(|req| set.contains(&req.trim().to_ascii_lowercase()))
        } else {
            job_labels.iter().all(|req| {
                let r = req.trim();
                self.labels.iter().any(|p| p.eq_ignore_ascii_case(r))
            })
        }
    }
}

/// Matches GitHub Actions self-hosted runner label semantics:
/// - `job_labels` must be non-empty and explicitly request `self-hosted`
///   so GitHub-hosted jobs (e.g. `ubuntu-latest`) are never hijacked.
/// - Every requested label must be provided by the runner (case-insensitive).
pub fn job_matches_runner(job_labels: &[String], runner_labels: &[String]) -> bool {
    if job_labels.is_empty() {
        return false;
    }
    if !job_labels
        .iter()
        .any(|l| l.trim().eq_ignore_ascii_case("self-hosted"))
    {
        return false;
    }
    if runner_labels.len() <= 16 {
        return job_labels.iter().all(|req| {
            let r = req.trim();
            runner_labels
                .iter()
                .any(|prov| prov.trim().eq_ignore_ascii_case(r))
        });
    }
    let provided: HashSet<String> = runner_labels
        .iter()
        .map(|l| l.trim().to_ascii_lowercase())
        .collect();
    job_labels
        .iter()
        .all(|req| provided.contains(&req.trim().to_ascii_lowercase()))
}

fn job_matches_pool_zero_alloc(job_labels: &[String], pool: &PoolConfig) -> bool {
    // PoolConfig::normalized_labels() always includes "self-hosted" plus every non-empty trimmed label.
    if pool.labels.len() <= 16 {
        job_labels.iter().all(|req| {
            let r = req.trim();
            r.eq_ignore_ascii_case("self-hosted")
                || pool.labels.iter().any(|p| p.trim().eq_ignore_ascii_case(r))
        })
    } else {
        job_matches_runner(job_labels, &pool.normalized_labels())
    }
}

/// Returns all pools whose labels satisfy `job_labels` without heap allocations on the hot path.
pub fn matching_pools<'a>(job_labels: &[String], pools: &'a [PoolConfig]) -> Vec<&'a PoolConfig> {
    if job_labels.is_empty()
        || !job_labels
            .iter()
            .any(|l| l.trim().eq_ignore_ascii_case("self-hosted"))
    {
        return Vec::new();
    }
    pools
        .iter()
        .filter(|pool| job_matches_pool_zero_alloc(job_labels, pool))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_self_hosted_subset_case_insensitive() {
        let runner = vec![
            "self-hosted".into(),
            "Linux".into(),
            "X64".into(),
            "oskit".into(),
        ];
        assert!(job_matches_runner(
            &["self-hosted".into(), "linux".into(), "x64".into()],
            &runner
        ));
        assert!(job_matches_runner(&["self-hosted".into()], &runner));
        assert!(!job_matches_runner(&["ubuntu-latest".into()], &runner));
        assert!(!job_matches_runner(
            &["self-hosted".into(), "linux".into(), "arm64".into()],
            &runner
        ));
        assert!(!job_matches_runner(&[], &runner));
    }
}
