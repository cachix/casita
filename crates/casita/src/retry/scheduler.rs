//! Issue one operation's attempts in order. Reserving an attempt consumes
//! its place even if preparation fails or the caller cancels its wait.

use super::interval::{ExponentialRetryIntervals, RetryInterval};
use std::marker::PhantomData;
use std::num::NonZeroU32;

pub(crate) struct RetryScheduler {
    next: Option<RetryAttemptNumber>,
    limit: RetryAttemptNumber,
    intervals: ExponentialRetryIntervals,
}

impl RetryScheduler {
    pub(super) fn new(limit: NonZeroU32, intervals: ExponentialRetryIntervals) -> Self {
        Self {
            next: Some(RetryAttemptNumber::FIRST),
            limit: RetryAttemptNumber(limit),
            intervals,
        }
    }

    /// Begin the initial attempt immediately and wait before each retry.
    pub(crate) async fn next(&mut self) -> Option<RetryAttempt> {
        Some(self.reserve()?.begin().await)
    }

    /// Reserve before expensive preparation that should precede the wait.
    /// Only one reservation can be outstanding on this scheduler.
    pub(crate) fn reserve(&mut self) -> Option<ScheduledRetryAttempt<'_>> {
        let number = self.next?;
        self.next = number.successor(self.limit);
        let wait = if number == RetryAttemptNumber::FIRST {
            None
        } else {
            self.intervals.next()
        };
        Some(ScheduledRetryAttempt {
            number,
            wait,
            scheduler: PhantomData,
        })
    }
}

/// A single-use reservation. Dropping it skips the attempt.
#[must_use = "begin the reserved attempt before submitting work"]
pub(crate) struct ScheduledRetryAttempt<'a> {
    number: RetryAttemptNumber,
    wait: Option<RetryInterval>,
    scheduler: PhantomData<&'a mut RetryScheduler>,
}

impl ScheduledRetryAttempt<'_> {
    pub(crate) async fn begin(self) -> RetryAttempt {
        if let Some(interval) = self.wait {
            interval.wait().await;
        }
        RetryAttempt {
            number: self.number,
        }
    }
}

/// An attempt whose scheduled wait has completed.
pub(crate) struct RetryAttempt {
    number: RetryAttemptNumber,
}

impl RetryAttempt {
    pub(crate) fn number(&self) -> RetryAttemptNumber {
        self.number
    }
}

/// One-based position within a retry policy, including the initial attempt.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct RetryAttemptNumber(NonZeroU32);

impl RetryAttemptNumber {
    const FIRST: Self = Self(NonZeroU32::MIN);

    pub(crate) fn get(self) -> u32 {
        self.0.get()
    }

    fn successor(self, limit: Self) -> Option<Self> {
        self.0
            .checked_add(1)
            .filter(|&next| next <= limit.0)
            .map(Self)
    }
}
