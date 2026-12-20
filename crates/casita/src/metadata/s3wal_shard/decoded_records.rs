//! Measure decoded link arrays still owned by a lookup or its consumer.

use std::cell::RefCell;
use std::sync::Weak;

use crate::object::{ObjectKey, ObjectRecord};

tokio::task_local! {
    pub(in crate::metadata) static LOOKUP_BUDGET_BYTES: u64;
}
tokio::task_local! {
    static TRACKER: RefCell<DecodedRecordTracker>;
}

#[derive(Default)]
pub(in crate::metadata) struct DecodedRecordTracker {
    live: Vec<Weak<[ObjectKey]>>,
    links: usize,
    peak: usize,
    peak_links: usize,
}

impl DecodedRecordTracker {
    pub(in crate::metadata) async fn measure<F: Future>(
        &mut self,
        bytes: u64,
        operation: F,
    ) -> F::Output {
        let measured = TRACKER.scope(RefCell::default(), async {
            let result = operation.await;
            *self = TRACKER.with(RefCell::take);
            result
        });
        LOOKUP_BUDGET_BYTES.scope(bytes, measured).await
    }

    pub(in crate::metadata) fn peak(&self) -> usize {
        self.peak
    }

    pub(in crate::metadata) fn peak_links(&self) -> usize {
        self.peak_links
    }

    // All results from a block stay live until its caller receives them.
    pub(super) fn start_block() {
        let _ = TRACKER.try_with(|tracker| {
            let mut tracker = tracker.borrow_mut();
            tracker.live.retain(|links| links.strong_count() != 0);
            tracker.links = tracker.live.iter().map(|links| links.as_ptr().len()).sum();
        });
    }

    pub(super) fn track(record: &ObjectRecord) {
        if record.links().is_empty() {
            return;
        }
        let _ = TRACKER.try_with(|tracker| {
            let mut tracker = tracker.borrow_mut();
            tracker.live.push(record.weak_links());
            tracker.links += record.links().len();
            tracker.peak = tracker.peak.max(tracker.live.len());
            tracker.peak_links = tracker.peak_links.max(tracker.links);
        });
    }
}
