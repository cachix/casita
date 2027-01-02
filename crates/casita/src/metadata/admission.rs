//! A snapshot can depend on immutable files outside the metadata transaction.
//! Register those paths, then check the head again before exposing the view.

use super::contention::CONTENTION_RETRY_POLICY;
use super::*;

/// A confirmed snapshot and the lease covering its external dependencies.
/// Metadata-only reads without external files need no admission.
pub(crate) struct AdmittedSnapshot {
    snapshot: Arc<dyn MetadataSnapshot>,
    pin: DataPinLease,
}

impl AdmittedSnapshot {
    /// Pin registration and metadata commits use separate stores. The revision
    /// alone is insufficient because compaction can replace the shard map.
    pub(crate) async fn confirm(
        store: &(impl MetadataStore + ?Sized),
        revision: RepositoryRevision,
        resources: &BTreeSet<PinResource>,
        pin: DataPinLease,
    ) -> Result<Option<Self>, MetadataError> {
        let snapshot = store.snapshot().await?;
        if snapshot.revision() != revision || &snapshot.retention_resources() != resources {
            return Ok(None);
        }
        Ok(Some(Self { snapshot, pin }))
    }

    pub(crate) fn view(&self) -> &dyn MetadataSnapshot {
        self.snapshot.as_ref()
    }

    pub(crate) fn into_parts(self) -> (Arc<dyn MetadataSnapshot>, DataPinLease) {
        (self.snapshot, self.pin)
    }

    /// Close the read transaction before attempting a write. The publication
    /// task keeps the lease alive until storage work settles, even on cancellation.
    pub(crate) fn into_commit(
        self,
        mutation: &mut MetadataMutation,
    ) -> (RepositoryRevision, DataPinLease) {
        let revision = self.snapshot.revision();
        #[cfg(feature = "s3")]
        {
            mutation.snapshot_pin = Some(self.pin.snapshot_pin(revision));
        }
        #[cfg(not(feature = "s3"))]
        let _ = mutation;
        (revision, self.pin)
    }
}

/// Admit a stable metadata view without retaining its logical objects or payloads.
pub(crate) async fn read_snapshot(
    store: &(impl MetadataStore + ?Sized),
) -> Result<(Arc<dyn MetadataSnapshot>, Option<DataPinLease>), MetadataError> {
    let mut retries = CONTENTION_RETRY_POLICY.start();
    while retries.next().await.is_some() {
        // A denied claim may already have deleted the previous candidate.
        // Reload instead of waiting to register its obsolete shard paths.
        let (revision, resources) = {
            let candidate = store.snapshot().await?;
            let revision = candidate.revision();
            let resources = candidate.retention_resources();
            if resources.is_empty() {
                return Ok((candidate, None));
            }
            (revision, resources)
        };
        if let Some(pin) = DataPinLease::try_acquire(
            store.pin_store().await?,
            DataPin {
                scope: PinScope::Metadata,
                catalog: None,
                resources: resources.clone(),
            },
        )
        .await?
            && let Some(admitted) =
                AdmittedSnapshot::confirm(store, revision, &resources, pin).await?
        {
            return Ok((admitted.snapshot, Some(admitted.pin)));
        }
    }
    Err(MetadataError::Transient(
        "metadata snapshot remained contended".to_owned(),
    ))
}
