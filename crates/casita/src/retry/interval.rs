//! Fixed waits and exponential retry timing, independent of attempt limits.

use super::policy::RetryPolicy;
#[cfg(test)]
use std::iter;
use std::num::NonZeroU32;
use std::time::Duration;
use tokio::time::sleep;

/// A delay sequence independent of the number of attempts. Each sequence
/// doubles the delay between retries, capping every wait including the first.
#[derive(Clone, Copy)]
pub(crate) struct ExponentialRetryBackoff {
    initial: Duration,
    maximum: Duration,
}

impl ExponentialRetryBackoff {
    /// Set a positive ceiling on every wait. Replacing the ceiling preserves
    /// the requested initial delay.
    #[must_use]
    pub(crate) const fn capped_at(self, maximum: Duration) -> Self {
        assert!(!maximum.is_zero());
        Self { maximum, ..self }
    }

    /// Include the initial operation in the limit.
    pub(crate) const fn for_attempts(self, attempts: NonZeroU32) -> RetryPolicy {
        RetryPolicy::new(self, attempts)
    }

    pub(super) fn intervals(self) -> ExponentialRetryIntervals {
        ExponentialRetryIntervals {
            delay: self.initial.min(self.maximum),
            maximum: self.maximum,
        }
    }

    /// Start with a positive delay. Without an explicit cap, doubling
    /// saturates at the largest representable duration.
    pub(crate) const fn starting_at(initial: Duration) -> Self {
        assert!(!initial.is_zero());
        Self {
            initial,
            maximum: Duration::MAX,
        }
    }
}

#[cfg(test)]
impl ExponentialRetryBackoff {
    // Model the uncapped sequence independently, applying the ceiling to each term.
    pub(super) fn expected_delays(self) -> impl Iterator<Item = Duration> {
        iter::successors(Some(self.initial), |delay| {
            Some(delay.saturating_add(*delay))
        })
        .map(move |delay| delay.min(self.maximum))
    }
}

/// Infinite sequence of capped waits. The scheduler owns the attempt limit.
pub(super) struct ExponentialRetryIntervals {
    delay: Duration,
    maximum: Duration,
}

impl Iterator for ExponentialRetryIntervals {
    type Item = RetryInterval;

    fn next(&mut self) -> Option<Self::Item> {
        let interval = RetryInterval(self.delay);
        self.delay = self.delay.saturating_mul(2).min(self.maximum);
        Some(interval)
    }
}

/// A delay before the next attempt. A fixed schedule reuses one interval,
/// while a bounded schedule issues an interval for each reservation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct RetryInterval(Duration);

impl RetryInterval {
    #[cfg(test)]
    pub(crate) const fn duration(self) -> Duration {
        self.0
    }

    pub(crate) const fn new(interval: Duration) -> Self {
        assert!(!interval.is_zero());
        Self(interval)
    }

    pub(crate) async fn wait(self) {
        #[cfg(test)]
        self.record();
        sleep(self.0).await;
    }
}
