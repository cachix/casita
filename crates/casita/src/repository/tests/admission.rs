use super::*;
use crate::flush_repository_leases;
use crate::metadata::contention::CONTENTION_RETRY_POLICY;
use crate::metadata::{
    DataPinLease, PinResource, PinScope, PinStore, PinToken, RepositoryLease, flush_pin_releases,
    read_snapshot,
};
use crate::retry::testing::RetryIntervalRecording;
use crate::{MemoryBlobStore, MemoryMetadataStore, RepositoryRevision, RootRecord};
use futures::stream::BoxStream;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

mod ledger;
use ledger::{RecordingLedger, Registration};

enum ReadScope {
    Metadata,
    Retained,
}

enum OldShard {
    Available,
    Claimed,
}

enum ShardReplacement {
    Never,
    After(usize),
    EverySnapshot,
}

struct RewritingMetadata {
    inner: MemoryMetadataStore,
    ledger: Arc<RecordingLedger>,
    snapshots: AtomicUsize,
    replacement: ShardReplacement,
}

impl RewritingMetadata {
    async fn claim_old_shard(&self) -> PinToken {
        let revision = self.ledger.inventory().await.unwrap().revision;
        let paths = BTreeSet::from([PinResource::MetadataObject("old-shard".into())]);
        self.ledger
            .claim_deletions(revision, paths)
            .await
            .unwrap()
            .unwrap()
    }

    async fn new(replacement: ShardReplacement) -> Self {
        let inner = MemoryMetadataStore::new().unwrap();
        let ledger = RecordingLedger::new(inner.pin_store().await.unwrap());
        Self {
            inner,
            ledger: Arc::new(ledger),
            snapshots: AtomicUsize::new(0),
            replacement,
        }
    }
}

struct RewrittenSnapshot {
    inner: Arc<dyn MetadataSnapshot>,
    path: String,
}

#[async_trait]
impl MetadataSnapshot for RewrittenSnapshot {
    fn generation(&self) -> Result<u64, MetadataError> {
        self.inner.generation()
    }

    async fn object(&self, key: &ObjectKey) -> Result<Option<ObjectRecord>, MetadataError> {
        self.inner.object(key).await
    }

    fn objects(&self) -> BoxStream<'static, Result<ObjectRecord, MetadataError>> {
        self.inner.objects()
    }

    fn objects_created_through(
        &self,
        generation: u64,
    ) -> BoxStream<'static, Result<ObjectRecord, MetadataError>> {
        self.inner.objects_created_through(generation)
    }

    fn retention_resources(&self) -> BTreeSet<PinResource> {
        BTreeSet::from([PinResource::MetadataObject(self.path.clone())])
    }

    fn revision(&self) -> RepositoryRevision {
        self.inner.revision()
    }

    async fn root(&self, name: &RootName) -> Result<Option<ObjectKey>, MetadataError> {
        self.inner.root(name).await
    }

    fn roots(&self) -> BoxStream<'static, Result<RootRecord, MetadataError>> {
        self.inner.roots()
    }
}

#[async_trait]
impl MetadataStore for RewritingMetadata {
    async fn commit(
        &self,
        expected: &RepositoryRevision,
        mutation: MetadataMutation,
    ) -> Result<CommitResult, MetadataError> {
        self.inner.commit(expected, mutation).await
    }

    fn coordinates_payload_catalog(&self) -> bool {
        self.inner.coordinates_payload_catalog()
    }

    async fn pin_store(&self) -> Result<Arc<dyn PinStore>, MetadataError> {
        Ok(self.ledger.clone())
    }

    async fn snapshot(&self) -> Result<Arc<dyn MetadataSnapshot>, MetadataError> {
        let call = self.snapshots.fetch_add(1, Ordering::SeqCst);
        Ok(Arc::new(RewrittenSnapshot {
            inner: self.inner.snapshot().await?,
            path: match self.replacement {
                ShardReplacement::After(limit) if call >= limit => "rewritten-shard".into(),
                ShardReplacement::EverySnapshot => format!("shard-{call}"),
                ShardReplacement::Never | ShardReplacement::After(_) => "old-shard".into(),
            },
        }))
    }

    async fn try_collection_lease(&self) -> Result<Option<RepositoryLease>, MetadataError> {
        self.inner.try_collection_lease().await
    }
}

enum ActiveView<'a> {
    Metadata {
        snapshot: Arc<dyn MetadataSnapshot>,
        _pin: Option<DataPinLease>,
    },
    Retained(RetentionHold<'a, MemoryBlobStore, RewritingMetadata>),
}

#[tokio::test]
async fn snapshot_admission_retries_when_metadata_files_change_at_the_same_revision() {
    for scope in [ReadScope::Retained, ReadScope::Metadata] {
        for old in [OldShard::Available, OldShard::Claimed] {
            let state = RewritingMetadata::new(ShardReplacement::After(1)).await;
            let repository = Repository::new(MemoryBlobStore::new(), state);
            let ledger = repository.metadata().pin_store().await.unwrap();
            let claim = if matches!(old, OldShard::Claimed) {
                Some(repository.metadata().claim_old_shard().await)
            } else {
                None
            };
            let view = tokio::time::timeout(std::time::Duration::from_secs(2), async {
                if matches!(scope, ReadScope::Metadata) {
                    let (snapshot, pin) = read_snapshot(repository.metadata()).await.unwrap();
                    ActiveView::Metadata {
                        snapshot,
                        _pin: pin,
                    }
                } else {
                    ActiveView::Retained(repository.retention_hold().await.unwrap())
                }
            })
            .await
            .expect("admission must reload an obsolete claimed candidate");
            let resources = match &view {
                ActiveView::Metadata { snapshot, .. } => snapshot.retention_resources(),
                ActiveView::Retained(hold) => hold.snapshot().retention_resources(),
            };
            assert_eq!(
                repository.metadata().snapshots.load(Ordering::SeqCst),
                if claim.is_some() { 3 } else { 4 }
            );
            flush_pin_releases().await;
            let inventory = repository
                .metadata()
                .pin_store()
                .await
                .unwrap()
                .inventory()
                .await
                .unwrap();
            assert_eq!(inventory.pins.len(), 1);
            if matches!(scope, ReadScope::Metadata) {
                assert_eq!(
                    inventory.pins.values().next().unwrap().scope,
                    PinScope::Metadata
                );
            }
            assert_eq!(inventory.pins.values().next().unwrap().resources, resources);
            assert!(resources.contains(&PinResource::MetadataObject("rewritten-shard".into())));
            drop(view);
            flush_pin_releases().await;
            assert!(ledger.inventory().await.unwrap().pins.is_empty());
            if let Some(claim) = claim {
                assert!(inventory.deletions.contains_key(&claim));
                ledger.finish_deletions(&claim).await.unwrap();
            }
        }
    }
}

async fn assert_admission_exhausted(state: &RewritingMetadata) {
    let admission = RetryIntervalRecording::capture(read_snapshot(state));
    let recording = tokio::time::timeout(Duration::from_secs(5), admission)
        .await
        .expect("metadata admission must stop retrying");
    assert_eq!(
        recording.intervals(),
        CONTENTION_RETRY_POLICY.expected_waits()
    );
    assert!(matches!(
        recording.into_output(),
        Err(MetadataError::Transient(_))
    ));
    let registrations = state.ledger.take_registrations();
    assert_eq!(
        registrations,
        [Registration::Register; CONTENTION_RETRY_POLICY.attempt_limit()]
    );
    flush_repository_leases().await.unwrap();
    assert!(state.ledger.inventory().await.unwrap().pins.is_empty());
}

#[tokio::test(start_paused = true)]
async fn metadata_view_exhausts_admission_while_the_shard_is_claimed() {
    let state = RewritingMetadata::new(ShardReplacement::Never).await;
    let claim = state.claim_old_shard().await;
    assert_admission_exhausted(&state).await;
    assert_eq!(
        state.snapshots.load(Ordering::SeqCst),
        CONTENTION_RETRY_POLICY.attempt_limit()
    );
    assert_eq!(state.ledger.release_count(), 0);
    state.ledger.finish_deletions(&claim).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn metadata_view_releases_every_unconfirmed_pin_when_shards_keep_changing() {
    let state = RewritingMetadata::new(ShardReplacement::EverySnapshot).await;
    assert_admission_exhausted(&state).await;
    // Each registration succeeds, then confirmation sees a new path at the same revision.
    assert_eq!(
        state.snapshots.load(Ordering::SeqCst),
        2 * CONTENTION_RETRY_POLICY.attempt_limit()
    );
    assert_eq!(
        state.ledger.release_count(),
        CONTENTION_RETRY_POLICY.attempt_limit()
    );
}
