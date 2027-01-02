//! Observe requested retry delays independently of other timers on the same clock.

use super::RetryInterval;
use std::cell::RefCell;

tokio::task_local! {
    static INTERVALS: RefCell<Vec<RetryInterval>>;
}

impl RetryInterval {
    pub(super) fn record(self) {
        let _ = INTERVALS.try_with(|intervals| intervals.borrow_mut().push(self));
    }
}

/// The output of a completed operation and the waits it started.
pub(crate) struct RetryIntervalRecording<T> {
    intervals: Vec<RetryInterval>,
    output: T,
}

impl<T> RetryIntervalRecording<T> {
    /// Record waits started while polling this future, including cancelled waits.
    /// Nested recordings isolate their waits. Spawned tasks do not inherit the
    /// recording and must call `capture` themselves to observe their waits.
    pub(crate) async fn capture(operation: impl Future<Output = T>) -> Self {
        INTERVALS
            .scope(RefCell::default(), async {
                let output = operation.await;
                let intervals = INTERVALS.with(RefCell::take);
                Self { intervals, output }
            })
            .await
    }

    pub(crate) fn intervals(&self) -> &[RetryInterval] {
        &self.intervals
    }

    pub(crate) fn into_output(self) -> T {
        self.output
    }
}
