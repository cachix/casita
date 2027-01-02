//! Bind an immutable backoff to an attempt limit for independent operations.

use super::interval::ExponentialRetryBackoff;
use super::scheduler::RetryScheduler;
use std::num::NonZeroU32;

#[cfg(test)]
use super::interval::RetryInterval;
#[cfg(test)]
use std::time::Duration;

/// Immutable timing and attempt limit shared by independent operations.
#[derive(Clone, Copy)]
pub(crate) struct RetryPolicy {
    attempts: NonZeroU32,
    backoff: ExponentialRetryBackoff,
}

impl RetryPolicy {
    pub(super) const fn new(backoff: ExponentialRetryBackoff, attempts: NonZeroU32) -> Self {
        Self { attempts, backoff }
    }

    /// Create an independent scheduler for one operation, including its initial attempt.
    pub(crate) fn start(self) -> RetryScheduler {
        RetryScheduler::new(self.attempts, self.backoff.intervals())
    }
}

#[cfg(test)]
impl RetryPolicy {
    pub(crate) const fn attempt_limit(self) -> usize {
        self.attempts.get() as usize
    }

    fn expected_delays(self) -> impl Iterator<Item = Duration> {
        self.backoff.expected_delays().take(self.retry_count())
    }

    pub(crate) fn expected_total_delay(self) -> Duration {
        self.expected_delays()
            .fold(Duration::ZERO, Duration::saturating_add)
    }

    pub(crate) fn expected_waits(self) -> Vec<RetryInterval> {
        self.expected_delays().map(RetryInterval::new).collect()
    }

    pub(crate) const fn retry_count(self) -> usize {
        self.attempt_limit() - 1
    }
}
