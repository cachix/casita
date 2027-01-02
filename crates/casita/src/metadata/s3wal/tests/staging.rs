use super::*;

// Measure admission alone. Setup, inspection and release use the same ledger.
#[tokio::test]
#[ignore = "benchmark run s3wal-staging"]
async fn benchmark_staging_admission() {
    use crate::metadata::{PinResource, PinScope};
    let _lock = rustfs_test_lock().lock().await;
    let rustfs = Rustfs::start();
    let bucket = rustfs_bucket(&rustfs).await;
    let http = Arc::new(rustfs_http::Probe::default());
    let repo = rustfs_repository(http.client(&bucket), "staging", "writer").await;
    let state = repo.metadata();
    let pins = state.pin_store().await.unwrap();

    for prior in 0..=MAX_TAIL_DELTAS + 1 {
        if prior == 1 {
            repo.import(crate::import::BlobImport::new(
                &b"payload"[..],
                "root".parse().unwrap(),
            ))
            .await
            .unwrap();
        } else if prior > 1 {
            let revision = state.snapshot().await.unwrap().revision();
            state
                .commit(&revision, MetadataMutation::new())
                .await
                .unwrap();
        }
        if !matches!(prior, 0 | 1 | MAX_TAIL_DELTAS) && prior != MAX_TAIL_DELTAS + 1 {
            continue;
        }
        crate::flush_repository_leases().await.unwrap();
        http.take_pin_counts();
        let session = repo.mutation_session().await.unwrap();
        let (gets, puts) = http.take_pin_counts();

        let view = state.opened_snapshot();
        let shards = view.retention_resources();
        assert_eq!(!shards.is_empty(), prior > MAX_TAIL_DELTAS);
        let inventory = pins.inventory().await.unwrap();
        assert_eq!(inventory.pins.len(), 1);
        let pin = inventory.pins.values().next().unwrap();
        assert_eq!(pin.scope, PinScope::Staging);
        assert!(pin.resources.contains(&PinResource::Catalog(
            view.payload_catalog().unwrap().to_vec()
        )));
        assert!(shards.is_subset(&pin.resources));
        drop(session);
        crate::flush_repository_leases().await.unwrap();
        assert!(pins.inventory().await.unwrap().pins.is_empty());
        println!(
            "staging_{prior}_gets {gets} staging_{prior}_puts {puts} staging_{prior}_shards {}",
            shards.len()
        );
    }
}

// Advance the log between selecting a candidate and registering its pin.
// A separate handle keeps the reader's cache and witness independent.
struct AdmissionRace {
    reader: S3WalMetadataStore,
    writer: S3WalMetadataStore,
    changes: u64,
}

#[async_trait]
impl MetadataStore for AdmissionRace {
    async fn pin_store(&self) -> Result<Arc<dyn crate::metadata::PinStore>, MetadataError> {
        self.reader.pin_store().await
    }

    async fn try_collection_lease(
        &self,
    ) -> Result<Option<crate::metadata::RepositoryLease>, MetadataError> {
        self.reader.try_collection_lease().await
    }

    fn coordinates_payload_catalog(&self) -> bool {
        true
    }

    async fn snapshot(&self) -> Result<Arc<dyn MetadataSnapshot>, MetadataError> {
        let snapshot = self.reader.snapshot().await?;
        let read = self.reader.read_stats().manifest_refresh_requests;
        if read <= self.changes {
            // The memory payload store treats the catalog as opaque.
            let mut mutation = MetadataMutation::new();
            mutation.set_payload_catalog(read.to_le_bytes().to_vec());
            self.writer.commit(&snapshot.revision(), mutation).await?;
        }
        Ok(snapshot)
    }

    async fn commit(
        &self,
        expected: &RepositoryRevision,
        mutation: MetadataMutation,
    ) -> Result<CommitResult, MetadataError> {
        self.reader.commit(expected, mutation).await
    }
}

#[tokio::test]
async fn staging_reselects_a_catalog_under_deletion() {
    use crate::metadata::{PinResource, PinScope};
    // Refuse the initial registration, then in a separate run refuse an
    // extension of an already admitted pin. Keep the claim active throughout.
    for changes in [1, 2] {
        let objects = Arc::new(object_store::memory::InMemory::new());
        let open = |name| S3WalMetadataStore::open(objects.clone(), "admission/state", name);
        let state = AdmissionRace {
            writer: open("writer").await.unwrap(),
            reader: open("reader").await.unwrap(),
            changes,
        };
        let repo = crate::repository::Repository::new(crate::MemoryBlobStore::new(), state);
        let state = repo.metadata();
        let ledger = state.pin_store().await.unwrap();
        let obsolete = if changes == 1 {
            state
                .reader
                .opened_snapshot()
                .payload_catalog()
                .unwrap()
                .to_vec()
        } else {
            1_u64.to_le_bytes().to_vec()
        };
        let claimed = PinResource::Catalog(obsolete);
        let revision = ledger.inventory().await.unwrap().revision;
        let claim = ledger
            .claim_deletions(revision, BTreeSet::from([claimed.clone()]))
            .await
            .unwrap()
            .unwrap();
        state.reader.reset_read_stats();
        let session = tokio::time::timeout(Duration::from_secs(5), repo.mutation_session())
            .await
            .expect("staging waited on an obsolete catalog")
            .unwrap();
        assert_eq!(
            state.reader.read_stats().manifest_refresh_requests,
            changes + 2
        );
        let inventory = ledger.inventory().await.unwrap();
        assert_eq!(inventory.pins.len(), 1);
        let pin = inventory.pins.values().next().unwrap();
        assert_eq!(pin.scope, PinScope::Staging);
        assert!(
            pin.resources
                .contains(&PinResource::Catalog(changes.to_le_bytes().to_vec()))
        );
        assert!(!pin.resources.contains(&claimed));
        ledger.finish_deletions(&claim).await.unwrap();
        drop(session);
        crate::flush_repository_leases().await.unwrap();
        assert!(ledger.inventory().await.unwrap().pins.is_empty());
    }
}
