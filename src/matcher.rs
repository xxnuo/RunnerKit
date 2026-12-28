use crate::config::PoolConfig;
use std::collections::HashSet;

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
    let provided: HashSet<String> = runner_labels
        .iter()
        .map(|l| l.trim().to_ascii_lowercase())
        .collect();
    job_labels
        .iter()
        .all(|req| provided.contains(&req.trim().to_ascii_lowercase()))
}

/// Returns indices of all pools whose labels satisfy `job_labels`.
pub fn matching_pools<'a>(job_labels: &[String], pools: &'a [PoolConfig]) -> Vec<&'a PoolConfig> {
    pools
        .iter()
        .filter(|pool| job_matches_runner(job_labels, &pool.normalized_labels()))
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
