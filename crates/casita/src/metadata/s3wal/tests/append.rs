use super::*;
use crate::retry::testing::RetryIntervalRecording;
use object_store::memory::InMemory;
use s3wal::{AppendContention, AppendOutcome};
use std::sync::atomic::AtomicUsize;

#[derive(Clone, Copy)]
enum LastAppend {
    Acknowledged,
    LostAcknowledgement,
    Displaced,
    Superseded,
}

/// Move the log before each conditional submission. A checkpoint of the
/// original state forces replanning without invalidating the logical edit.
pub(in crate::metadata::s3wal) struct AppendRace {
    last: LastAppend,
    checkpoint: Vec<u8>,
    successor: Vec<u8>,
    attempts: AtomicUsize,
    plans: AtomicUsize,
}

impl AppendRace {
    pub(in crate::metadata::s3wal) async fn before_append(&self, writer: &S3WalWriter) {
        let attempt = self.attempts.fetch_add(1, Ordering::Relaxed) + 1;
        assert!(attempt <= APPEND_RETRY_POLICY.attempt_limit());
        let record = if attempt == APPEND_RETRY_POLICY.attempt_limit() {
            match self.last {
                LastAppend::Acknowledged | LastAppend::LostAcknowledgement => return,
                LastAppend::Superseded => &self.successor,
                LastAppend::Displaced => &self.checkpoint,
            }
        } else {
            &self.checkpoint
        };
        writer.append(record.clone()).await.unwrap();
    }

    pub(in crate::metadata::s3wal) fn observe(&self, outcome: AppendOutcome) -> AppendOutcome {
        if self.attempts.load(Ordering::Relaxed) == APPEND_RETRY_POLICY.attempt_limit()
            && matches!(self.last, LastAppend::LostAcknowledgement)
        {
            assert!(matches!(outcome, AppendOutcome::Committed(_)));
            return AppendOutcome::Contended(AppendContention::Indeterminate);
        }
        outcome
    }

    pub(in crate::metadata::s3wal) fn record_plan(&self) {
        self.plans.fetch_add(1, Ordering::Relaxed);
    }
}

async fn check_last_append(last: LastAppend) {
    let mut store = S3WalMetadataStore::open(Arc::new(InMemory::new()), "casita/state", "writer")
        .await
        .unwrap();
    let loaded = store.load_state_at_manifest().await.unwrap();
    let mut state = loaded.state.as_ref().unwrap().clone();
    let expected = state.revision;
    let checkpoint = encode_state(&state).unwrap();
    state.revision = fresh_revision(Some(expected)).unwrap();
    state.generation += 1;
    let race = Arc::new(AppendRace {
        last,
        checkpoint,
        successor: encode_state(&state).unwrap(),
        attempts: AtomicUsize::new(0),
        plans: AtomicUsize::new(0),
    });
    store.append_race = Some(race.clone());
    store.reset_read_stats();
    let append = store.commit_loaded(expected, MetadataMutation::new(), None, loaded);
    let recording = RetryIntervalRecording::capture(append).await;
    assert_eq!(recording.intervals(), APPEND_RETRY_POLICY.expected_waits());
    let result = recording.into_output();
    assert_eq!(
        race.attempts.load(Ordering::Relaxed),
        APPEND_RETRY_POLICY.attempt_limit(),
        "{result:?}"
    );
    assert_eq!(
        race.plans.load(Ordering::Relaxed),
        APPEND_RETRY_POLICY.attempt_limit()
    );
    // Every contended append must reload the manifest, including the last.
    let reconciliations = match last {
        LastAppend::Acknowledged => APPEND_RETRY_POLICY.retry_count(),
        _ => APPEND_RETRY_POLICY.attempt_limit(),
    };
    assert_eq!(
        store.read_stats().manifest_load_requests,
        reconciliations as u64
    );
    let durable = store.load_state_at_manifest().await.unwrap().state.unwrap();
    match last {
        LastAppend::Acknowledged | LastAppend::LostAcknowledgement => {
            let committed = result.unwrap();
            assert_ne!(committed.revision, expected);
            assert_eq!(durable.revision, committed.revision);
            assert_eq!(durable.generation, state.generation);
        }
        LastAppend::Displaced => {
            assert!(matches!(result, Err(MetadataError::Transient(_))));
            assert_eq!(durable.revision, expected);
        }
        LastAppend::Superseded => {
            assert!(
                matches!(result, Err(MetadataError::StaleRevision { actual, .. }) if actual == state.revision)
            );
            assert_eq!(durable.revision, state.revision);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn final_append_can_commit() {
    check_last_append(LastAppend::Acknowledged).await;
}

#[tokio::test(start_paused = true)]
async fn final_append_recovers_a_lost_acknowledgement() {
    check_last_append(LastAppend::LostAcknowledgement).await;
}

#[tokio::test(start_paused = true)]
async fn final_append_exhausts_contention_without_another_plan_or_wait() {
    check_last_append(LastAppend::Displaced).await;
}

#[tokio::test(start_paused = true)]
async fn final_append_reports_a_competing_revision() {
    check_last_append(LastAppend::Superseded).await;
}
