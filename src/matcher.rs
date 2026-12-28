use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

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

#[derive(Debug)]
pub struct DedupeTracker {
    active: HashSet<u64>,
    recent: HashMap<u64, Instant>,
    cooldown: Duration,
}

impl DedupeTracker {
    pub fn new(cooldown: Duration) -> Self {
        Self {
            active: HashSet::new(),
            recent: HashMap::new(),
            cooldown,
        }
    }

    pub fn try_claim(&mut self, job_id: u64) -> bool {
        let now = Instant::now();
        self.recent
            .retain(|_, ts| now.saturating_duration_since(*ts) < self.cooldown);
        if self.active.contains(&job_id) || self.recent.contains_key(&job_id) {
            return false;
        }
        self.active.insert(job_id);
        true
    }

    pub fn finish(&mut self, job_id: u64) {
        self.active.remove(&job_id);
        self.recent.insert(job_id, Instant::now());
    }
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
            "docker".into(),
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

    #[test]
    fn dedupe_prevents_double_claim() {
        let mut tracker = DedupeTracker::new(Duration::from_secs(60));
        assert!(tracker.try_claim(100));
        assert!(!tracker.try_claim(100));
        tracker.finish(100);
        assert!(!tracker.try_claim(100));
        assert!(tracker.try_claim(101));
    }
}
