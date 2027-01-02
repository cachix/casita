//! Timing shared by metadata operations. Each caller decides which conflicts
//! allow replay and which state must be refreshed before another attempt.

use crate::retry::{ExponentialRetryBackoff, RetryInterval, RetryPolicy};
use std::num::NonZeroU32;
use std::time::Duration;

/// Back off at the same rate even when an operation has a tighter attempt limit.
pub(super) const CONTENTION_BACKOFF: ExponentialRetryBackoff =
    ExponentialRetryBackoff::starting_at(Duration::from_millis(1))
        .capped_at(Duration::from_millis(64));

/// Bound the cost of repeatedly losing a race to another writer.
pub(crate) const CONTENTION_RETRY_POLICY: RetryPolicy =
    CONTENTION_BACKOFF.for_attempts(NonZeroU32::new(32).unwrap());

/// A collector may hold a claim for the duration of a sweep. Callers that
/// choose to wait for it keep checking until the claim clears.
pub(crate) const REGISTRATION_RETRY_INTERVAL: RetryInterval =
    RetryInterval::new(Duration::from_millis(25));
