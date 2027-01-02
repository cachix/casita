use super::*;
use crate::flush_repository_leases;
use object_store::memory::InMemory;
use std::sync::Mutex;
use tokio::time::Instant;

/// Submit stale comparisons through the real commit path. Leave the cleanup
/// after a failed acquisition free to fence its token at the current revision.
#[derive(Default)]
pub(super) struct HoldContention {
    changes: Mutex<Vec<RootChange>>,
}

impl HoldContention {
    pub(super) fn expected_revision(
        &self,
        current: RepositoryRevision,
        mutation: &MetadataMutation,
    ) -> RepositoryRevision {
        let mut changes = self.changes.lock().unwrap();
        let mut roots = mutation.root_changes();
        changes.push(roots.next().unwrap().clone());
        assert!(roots.next().is_none());
        if changes.len() <= CONTENTION_RETRY_POLICY.attempt_limit() {
            fresh_revision(Some(current)).unwrap()
        } else {
            current
        }
    }
}

async fn contended_coordination() -> Arc<Coordination> {
    let parent = S3WalMetadataStore::open(Arc::new(InMemory::new()), "casita/state", "owner")
        .await
        .unwrap();
    let mut coordination = Coordination::open(&parent).await.unwrap();
    Arc::get_mut(&mut coordination).unwrap().contention = Some(HoldContention::default());
    coordination
}

#[tokio::test(start_paused = true)]
async fn exhausted_acquisition_fences_the_same_token_after_the_last_attempt() {
    let coordination = contended_coordination().await;
    let start = Instant::now();
    let result = coordination.acquire().await;
    assert!(matches!(result, Err(MetadataError::Transient(_))));
    assert_eq!(
        start.elapsed(),
        CONTENTION_RETRY_POLICY.expected_total_delay()
    );
    flush_repository_leases().await.unwrap();
    assert!(coordination.holds().await.unwrap().is_empty());

    let changes = coordination
        .contention
        .as_ref()
        .unwrap()
        .changes
        .lock()
        .unwrap();
    let (cleanup, attempts) = changes.split_last().unwrap();
    assert!(matches!(cleanup, RootChange::Remove { .. }));
    assert_eq!(attempts.len(), CONTENTION_RETRY_POLICY.attempt_limit());
    for change in attempts {
        assert!(matches!(change, RootChange::Set { name, .. } if name == cleanup.name()));
    }
}

#[tokio::test(start_paused = true)]
async fn exhausted_release_fences_even_an_absent_token_on_every_attempt() {
    let coordination = contended_coordination().await;
    let token = RootName::try_from(format!("exclusive/{}/w61", "0".repeat(64))).unwrap();
    let start = Instant::now();
    let result = coordination.release(&token).await;
    assert!(matches!(result, Err(MetadataError::Transient(_))));
    assert_eq!(
        start.elapsed(),
        CONTENTION_RETRY_POLICY.expected_total_delay()
    );
    let changes = coordination
        .contention
        .as_ref()
        .unwrap()
        .changes
        .lock()
        .unwrap();
    assert_eq!(changes.len(), CONTENTION_RETRY_POLICY.attempt_limit());
    for change in changes.iter() {
        assert!(matches!(change, RootChange::Remove { name } if name == &token));
    }
}
