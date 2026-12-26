use std::time::Duration;

/// Whether an autocommit WAL checkpoint should be forced or threshold-based.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckpointMode {
    /// Checkpoint only when the commit-count or elapsed-time threshold is met.
    Auto,
    /// Checkpoint immediately regardless of thresholds.
    Force,
}

pub fn should_checkpoint_autocommit(
    mode: CheckpointMode,
    commits_since_checkpoint: u64,
    checkpoint_every_commits: u64,
    elapsed_since_checkpoint: Duration,
    checkpoint_interval: Duration,
) -> bool {
    if mode == CheckpointMode::Force {
        return true;
    }
    let interval_hit =
        !checkpoint_interval.is_zero() && elapsed_since_checkpoint >= checkpoint_interval;
    let commit_count_hit =
        checkpoint_every_commits > 0 && commits_since_checkpoint >= checkpoint_every_commits;
    interval_hit || commit_count_hit
}

#[cfg(test)]
mod tests {
    use super::{CheckpointMode, should_checkpoint_autocommit};
    use std::time::Duration;

    #[test]
    fn force_checkpoint_always_wins() {
        assert!(should_checkpoint_autocommit(
            CheckpointMode::Force,
            0,
            0,
            Duration::from_secs(0),
            Duration::from_secs(0)
        ));
    }

    #[test]
    fn commit_threshold_triggers_checkpoint() {
        assert!(should_checkpoint_autocommit(
            CheckpointMode::Auto,
            5,
            5,
            Duration::from_millis(1),
            Duration::from_secs(60)
        ));
        assert!(!should_checkpoint_autocommit(
            CheckpointMode::Auto,
            4,
            5,
            Duration::from_millis(1),
            Duration::from_secs(60)
        ));
    }

    #[test]
    fn interval_threshold_triggers_checkpoint() {
        assert!(should_checkpoint_autocommit(
            CheckpointMode::Auto,
            1,
            100,
            Duration::from_secs(10),
            Duration::from_secs(5)
        ));
        assert!(!should_checkpoint_autocommit(
            CheckpointMode::Auto,
            1,
            100,
            Duration::from_secs(4),
            Duration::from_secs(5)
        ));
    }
}
