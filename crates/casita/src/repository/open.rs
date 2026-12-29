//! Built-in repository profiles and local mutation scheduling.

use super::*;
#[cfg(feature = "s3")]
use crate::metadata::S3WalMetadataStore;

impl Repository<crate::MemoryBlobStore, crate::MemoryMetadataStore> {
    /// Create an ephemeral full repository.
    pub fn memory() -> Result<Self, RepositoryError> {
        Ok(Self::new(
            crate::MemoryBlobStore::new(),
            crate::MemoryMetadataStore::new()?,
        ))
    }
}

impl Repository<crate::ChunkedBlobStore, crate::TursoMetadataStore> {
    /// Open the standard persistent local profile under `root`.
    /// Relative roots are resolved once when opening the repository.
    ///
    /// Payloads live below `<root>/blobs`, revisioned logical state lives in
    /// `<root>/casita.sqlite`, and lock files under `root` coordinate
    /// mutation, stable reads, and collection across processes. Repeated pack
    /// reads use the default bounded compressed-chunk cache.
    pub async fn local(root: impl AsRef<Path>) -> Result<Self, RepositoryError> {
        Self::local_with_pack_options(root, crate::PackOptions::local()).await
    }

    /// Open the local profile with explicit immutable-pack cache tuning.
    ///
    /// The cache is process-local and bounded. Set `options.cache_capacity` to
    /// zero to disable payload caching.
    #[tracing::instrument(
        name = "repository.open",
        skip_all,
        fields(
            profile = "local",
            pack_target_bytes = options.target_size,
            pack_cache_bytes = options.cache_capacity,

        )
    )]
    pub async fn local_with_pack_options(
        root: impl AsRef<Path>,
        options: crate::PackOptions,
    ) -> Result<Self, RepositoryError> {
        // Capture one root before profile setup can yield to another task.
        let fs_coordination = Arc::new(FsCoordination::new(root));
        let root = fs_coordination.root.path()?;
        let payload_root = root.join("blobs");
        std::fs::create_dir_all(&payload_root)?;
        let profile = RepositoryProfile::local_at(fs_coordination.clone()).await?;
        // Initialization and supported format migrations may write. Keep them
        // in the same cross-process domain as every other state mutation.
        // Already-migrated repositories open without a migration write, so
        // collection can still be the operation that recovers disk space.
        let initialization_lease = fs_coordination.exclusive().await?;
        let db = tokio::task::spawn_blocking({
            let path = root.join("casita.sqlite");
            move || crate::sqlite::TursoDb::open(path)
        })
        .await
        .map_err(|error| RepositoryError::Payload(error.into()))??;
        let state = crate::TursoMetadataStore::from_db(db).await?;
        let snapshot = state.snapshot().await?;
        let catalog = snapshot.payload_catalog().map(ToOwned::to_owned);
        if catalog.is_none() && snapshot.objects().next().await.is_some() {
            return Err(MetadataError::Corruption(
                "local repository state does not contain a payload catalog".to_owned(),
            )
            .into());
        }
        let revision = snapshot.revision();
        drop(snapshot);
        let catalog = catalog.unwrap_or(crate::ChunkedBlobStore::empty_state_catalog()?);
        // The SQLite revision is authoritative, including after an interrupted
        // publication. Never fall back to a standalone pointer or inventory.
        let payloads = crate::ChunkedBlobStore::local_packed_with_catalog(
            payload_root,
            options,
            Some(&catalog),
        )
        .await?;
        // Schema 6 fences old publication SQL before this migration begins.
        // The exclusive repository lease prevents GC from racing the upload.
        // Reopening after interruption retries from the still-authoritative
        // inline witness, or reads the already durable external root.
        // Keep the lease with the cancellation-safe task: the SQLite write may
        // outlive an aborted open, and GC must not delete its candidate root.
        let (payloads, state) =
            crate::metadata::run_lease_task("catalog migration", |send| async move {
                let _lease = initialization_lease;
                let result = async {
                    let external = payloads.externalize_state_catalog(&catalog).await?;
                    if external != catalog {
                        #[cfg(test)]
                        crate::blob::crash_tests::checkpoint("before-catalog-migration");
                        let mut mutation = MetadataMutation::new();
                        mutation.set_payload_catalog(external.clone());
                        state.commit(&revision, mutation).await?;
                        #[cfg(test)]
                        crate::blob::crash_tests::checkpoint("after-catalog-migration");
                        payloads
                            .publication()
                            .synchronize_state_catalog(Some(&external))
                            .await?;
                    }
                    Ok::<_, RepositoryError>((payloads, state))
                }
                .await;
                let _ = send.send(result);
                Ok(())
            })
            .await??;
        // Only the standard local profile keeps an ingest cache: it is the
        // profile that imports from a filesystem whose stat data means
        // anything.
        let profile = profile.with_ingest_cache(&state);
        let repository = Self::new(payloads, state).with_profile(profile);
        // Reuse the online catalog collector when opening finds abandoned
        // metadata. An existing owner or recovery claim leaves cleanup for a
        // later collection without preventing the repository from opening.
        match repository.try_reclaim_metadata().await {
            Ok(_) | Err(RepositoryError::Busy(_)) => {}
            Err(error) => return Err(error),
        }
        tracing::info!(profile = "local", "repository opened");
        Ok(repository)
    }
}

#[cfg(feature = "s3")]
impl Repository<crate::ChunkedBlobStore, crate::metadata::S3WalMetadataStore> {
    /// Open a repository whose payloads and revisioned state are authoritative
    /// in one S3 bucket.
    ///
    /// Every runner uses the same `bucket` and repository `prefix`, but gives
    /// itself a distinct diagnostic `writer` name. AWS credentials and region
    /// come from the standard `AWS_*` environment variables. Payloads and
    /// metadata share one client. Use a fresh prefix when upgrading from wal3.
    /// Durable online pins protect scoped data while physical
    /// collection proceeds across runners. Drop
    /// sessions and call [`crate::flush_repository_leases`] before runtime
    /// shutdown. All runners must support this admission protocol.
    pub async fn s3(
        bucket: impl AsRef<str>,
        prefix: impl AsRef<str>,
        writer: impl Into<String>,
    ) -> Result<Self, RepositoryError> {
        Self::s3_with_pack_options(bucket, prefix, writer, crate::PackOptions::default()).await
    }

    /// Open the S3/s3wal profile with explicit immutable-pack tuning.
    ///
    /// This is intended for measured deployment tuning. Set
    /// `options.cache_capacity` to zero to disable payload caching.
    #[tracing::instrument(
        name = "repository.open",
        skip_all,
        fields(
            profile = "s3",
            pack_target_bytes = options.target_size,
            pack_cache_bytes = options.cache_capacity,

        )
    )]
    pub async fn s3_with_pack_options(
        bucket: impl AsRef<str>,
        prefix: impl AsRef<str>,
        writer: impl Into<String>,
        options: crate::PackOptions,
    ) -> Result<Self, RepositoryError> {
        let state = Self::open_s3_state(bucket, prefix, writer).await?;
        Self::from_s3wal(state, options).await
    }

    /// Open the standard S3 profile from a configured s3wal handle at
    /// `<prefix>/state`. The sibling `payloads` catalog loads under a confirmed
    /// snapshot pin using the same object store.
    pub async fn from_s3wal(
        state: S3WalMetadataStore,
        options: crate::PackOptions,
    ) -> Result<Self, RepositoryError> {
        let admitted = pin_metadata_snapshot_kind(&state, true, false, None).await?;
        Self::open_s3_catalog(state, options, admitted.view()).await
    }

    /// Reopen and resume an abandoned S3 collection, including a prune fence
    /// that prevents ordinary repository admission.
    ///
    /// Establish that all requests covered by the abandoned collector's claims
    /// have stopped, then recover its operational s3wal token separately. Supply
    /// the exact collector token from the state pin ledger. This method owns
    /// collector admission before opening payload discovery and retains that
    /// ownership through recovery; it never admits an unprotected data reader.
    pub async fn recover_s3_collection(
        bucket: impl AsRef<str>,
        prefix: impl AsRef<str>,
        writer: impl Into<String>,
        abandoned: &crate::metadata::PinToken,
    ) -> Result<CollectionOutcome, RepositoryError> {
        let state = Self::open_s3_state(bucket, prefix, writer).await?;
        let remote = state.try_collection_lease().await?.ok_or_else(|| {
            RepositoryError::Busy("another collector owns S3 repository admission".into())
        })?;
        if state
            .pin_store()
            .await?
            .inventory()
            .await?
            .collector
            .as_ref()
            != Some(abandoned)
        {
            return Err(RepositoryError::Busy(
                "abandoned collector token no longer matches the pin ledger".into(),
            ));
        }
        // Collector ownership excludes reclamation. A normal snapshot pin
        // would block on the old fence and retain the records we need to prune.
        let snapshot = state.snapshot().await?;
        let repository =
            Self::open_s3_catalog(state, crate::PackOptions::default(), snapshot.as_ref()).await?;
        drop(snapshot);
        let guard = repository.coordination.clone().lock_owned().await;
        let plan = repository
            .collection_plan_with_recovery(guard, None, false, Some(abandoned), Some(remote))
            .await?;
        repository.execute_collection(plan, true).await
    }

    async fn open_s3_state(
        bucket: impl AsRef<str>,
        prefix: impl AsRef<str>,
        writer: impl Into<String>,
    ) -> Result<S3WalMetadataStore, RepositoryError> {
        let objects =
            S3WalMetadataStore::s3_storage(bucket.as_ref()).map_err(crate::error::Error::from)?;
        let prefix = prefix.as_ref().trim_matches('/');
        let state_prefix = if prefix.is_empty() {
            "state".to_owned()
        } else {
            format!("{prefix}/state")
        };
        Ok(S3WalMetadataStore::open(objects, state_prefix, writer).await?)
    }

    async fn open_s3_catalog(
        state: S3WalMetadataStore,
        options: crate::PackOptions,
        snapshot: &dyn MetadataSnapshot,
    ) -> Result<Self, RepositoryError> {
        let (objects, state_prefix) = state.location();
        let payload_prefix = match state_prefix {
            "state" => "payloads".to_owned(),
            path => {
                let prefix = path.strip_suffix("/state").ok_or_else(|| {
                    RepositoryError::InvalidInput(
                        "S3 repository state prefix must end in /state".into(),
                    )
                })?;
                format!("{prefix}/payloads")
            }
        };
        let catalog = snapshot.payload_catalog().ok_or_else(|| {
            MetadataError::Corruption(
                "s3wal repository state does not contain a payload catalog".to_owned(),
            )
        })?;
        let payloads = crate::ChunkedBlobStore::packed_with_catalog(
            objects,
            crate::object_store::path::Path::from(payload_prefix),
            crate::blob::DEFAULT_AVG_CHUNK_SIZE,
            options,
            catalog,
        )
        .await?;
        tracing::info!(profile = "s3", "repository opened");
        Ok(Self::new(payloads, state))
    }
}

#[async_trait]
pub(super) trait MutationStart: Send + Sync {
    async fn before_cache_write(&self) -> Result<(), RepositoryError> {
        Ok(())
    }

    /// Run local maintenance and report whether it refreshed payload discovery.
    async fn before_mutation(&self, spill_limits: SpillLimits) -> Result<bool, RepositoryError>;

    fn collection_completed(&self) {}
}

/// The standard local profile's bounded metadata maintenance and
/// pressure-driven collector.
///
/// The cloned repository's profile intentionally carries no mutation start
/// hook, so entering collection here cannot recurse back into this policy.
pub(super) struct LocalMutationStart<PS, SS> {
    pub(super) repository: Repository<PS, SS>,
    pub(super) root: PathBuf,
    pub(super) reclaim_countdown: std::sync::atomic::AtomicUsize,
    pub(super) attempt: tokio::sync::Mutex<()>,
}

const PRESSURE_COLLECTION_STAMP: &str = ".casita-pressure-collection";
const CACHE_TRIM_STAMP: &str = ".casita-cache-trim";
const PRESSURE_COLLECTION_COOLDOWN: Duration = Duration::from_secs(60);

impl<PS, SS> LocalMutationStart<PS, SS> {
    pub(super) fn new(repository: Repository<PS, SS>, root: PathBuf) -> Self {
        Self {
            repository,
            root,
            reclaim_countdown: std::sync::atomic::AtomicUsize::new(0),
            attempt: tokio::sync::Mutex::new(()),
        }
    }

    pub(super) fn collection_is_recent(&self) -> bool {
        self.recent(PRESSURE_COLLECTION_STAMP)
    }

    fn recent(&self, stamp: &str) -> bool {
        let Ok(modified) =
            std::fs::metadata(self.root.join(stamp)).and_then(|metadata| metadata.modified())
        else {
            return false;
        };
        modified
            .elapsed()
            .map_or(true, |elapsed| elapsed < PRESSURE_COLLECTION_COOLDOWN)
    }

    pub(super) fn record_collection(&self) {
        // This is an advisory latency guard, not repository state. A failed
        // timestamp write merely allows a later process to try collection
        // again; it cannot make committed content unreachable.
        let _ = std::fs::write(
            self.root.join(PRESSURE_COLLECTION_STAMP),
            b"pressure-triggered collection completed\n",
        );
    }

    async fn trim_records(&self) -> Result<(), RepositoryError>
    where
        SS: MetadataStore,
    {
        if self.repository.metadata().supports_record_retention() {
            let removed = self
                .repository
                .trim_cache(crate::metadata::cache::MAX_TRIM)
                .await?;
            tracing::debug!(removed, "trimmed inline cache under disk pressure");
            let _ = std::fs::write(self.root.join(CACHE_TRIM_STAMP), b"cache trim completed\n");
        }
        Ok(())
    }

    async fn trim_cache_if_needed(&self, usage: crate::DiskUsage) -> Result<(), RepositoryError>
    where
        SS: MetadataStore,
    {
        if usage.used_percent_at_least(crate::collection::DEFAULT_DISK_PRESSURE_USED_PERCENT)
            && !self.recent(CACHE_TRIM_STAMP)
        {
            self.trim_records().await?;
        }
        Ok(())
    }
}

#[async_trait]
impl<PS, SS> MutationStart for LocalMutationStart<PS, SS>
where
    PS: BlobGc + 'static,
    SS: MetadataStore + 'static,
{
    // Inline-only traffic must not open a payload mutation session or
    // evict build roots. Throttle these scans separately from graph GC.
    async fn before_cache_write(&self) -> Result<(), RepositoryError> {
        if self.recent(CACHE_TRIM_STAMP) {
            return Ok(());
        }
        let _attempt = self.attempt.lock().await;
        let usage = crate::collection::probe_disk_usage(&self.root).await?;
        self.trim_cache_if_needed(usage).await
    }

    #[tracing::instrument(name = "repository.mutation.prepare", level = "debug", skip_all)]
    async fn before_mutation(&self, spill_limits: SpillLimits) -> Result<bool, RepositoryError> {
        use std::sync::atomic::Ordering;

        // Historical catalog pins can keep the persistent reclaim marker set
        // after a successful sweep. Share a bounded deferral across clones to
        // avoid paying for the same sweep on every mutation. A busy or failed
        // attempt does not start the deferral; reopen and vacuum bypass it.
        let reclaim_due = self
            .reclaim_countdown
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_sub(1))
            .is_err();
        let mut discovery_refreshed = if reclaim_due {
            match self.repository.try_reclaim_metadata().await {
                Ok(refreshed) => {
                    if refreshed {
                        self.reclaim_countdown
                            .store(METADATA_RECLAIM_INTERVAL - 1, Ordering::Release);
                    }
                    refreshed
                }
                Err(RepositoryError::Busy(_)) => false,
                Err(error) => return Err(error),
            }
        } else {
            false
        };

        if self.collection_is_recent() {
            return Ok(discovery_refreshed);
        }

        let _attempt = self.attempt.lock().await;
        if self.collection_is_recent() {
            return Ok(discovery_refreshed);
        }

        let repository = self.repository.clone().with_spill_limits(spill_limits);
        match crate::DiskPressurePolicy::default()
            .probe_and_collect(&repository, &self.root)
            .await
        {
            Ok(crate::DiskPressureOutcome::BelowThreshold { .. }) => {}
            Ok(crate::DiskPressureOutcome::Collected { .. }) => {
                if !self.recent(CACHE_TRIM_STAMP) {
                    self.trim_records().await?;
                }
                let released = repository.evict_roots_under_pressure(&self.root).await?;
                tracing::info!(released, "disk-pressure root eviction completed");
                self.record_collection();
                discovery_refreshed = true;
            }
            Err(RepositoryError::Busy(_)) => {}
            Err(error) => return Err(error),
        }
        Ok(discovery_refreshed)
    }

    fn collection_completed(&self) {
        self.record_collection();
    }
}

#[cfg(test)]
#[tokio::test]
async fn inline_cache_pressure_preserves_roots_and_observes_cooldown() {
    use crate::{DiskUsage, MetadataChange, MetadataKey, RootRetention};

    let dir = tempfile::tempdir().unwrap();
    let repo = Repository::memory().unwrap();
    let root: RootName = "build/result".parse().unwrap();
    let session = repo.mutation_session().await.unwrap();
    let blob = session.stage_blob(b"built").await.unwrap();
    let target = blob.record().key().clone();
    let mut batch = RootBatch::new();
    batch.set_with_retention(root.clone(), target.clone(), RootRetention::Evictable);
    session.publish_root_batch(vec![blob], batch).await.unwrap();
    drop(session);

    let start = LocalMutationStart::new(repo.clone(), dir.path().to_owned());
    let key = MetadataKey::new("example.eval.v1".parse().unwrap(), "slot");
    let write = || {
        vec![MetadataChange::Set {
            key: key.clone(),
            value: "cached".into(),
        }]
    };
    let read = || repo.metadata().get_records(std::slice::from_ref(&key));
    repo.commit_cache(vec![], write()).await.unwrap();
    start
        .trim_cache_if_needed(DiskUsage::new(100, 21).unwrap())
        .await
        .unwrap();
    assert_eq!(read().await.unwrap(), [Some("cached".into())]);
    let pressure = DiskUsage::new(100, 20).unwrap();
    start.trim_cache_if_needed(pressure).await.unwrap();
    assert_eq!(read().await.unwrap(), [None]);
    repo.commit_cache(vec![], write()).await.unwrap();
    start.trim_cache_if_needed(pressure).await.unwrap();
    assert_eq!(read().await.unwrap(), [Some("cached".into())]);
    assert!(!start.collection_is_recent());
    assert_eq!(
        repo.metadata()
            .snapshot()
            .await
            .unwrap()
            .root(&root)
            .await
            .unwrap(),
        Some(target)
    );
}

#[cfg(all(test, feature = "s3"))]
#[tokio::test]
async fn configured_s3wal_opens_only_its_sibling_payload_catalog() {
    use crate::object_store::{ObjectStore, memory::InMemory, path::Path};

    for (state_prefix, packs) in [
        ("state", "payloads/packs"),
        (
            "nested/repository/state",
            "nested/repository/payloads/packs",
        ),
    ] {
        let objects = Arc::new(InMemory::new());
        let state = S3WalMetadataStore::open(objects.clone(), state_prefix, "writer")
            .await
            .unwrap();
        let repo = Repository::from_s3wal(state, crate::PackOptions::default())
            .await
            .unwrap();
        crate::flush_repository_leases().await.unwrap();
        let pins = repo
            .metadata()
            .pin_store()
            .await
            .unwrap()
            .inventory()
            .await
            .unwrap();
        assert!(pins.pins.is_empty());
        assert!(pins.revision > 0);
        repo.import(crate::import::BlobImport::new(
            &b"payload"[..],
            "root".parse().unwrap(),
        ))
        .await
        .unwrap();
        crate::flush_repository_leases().await.unwrap();
        assert!(
            objects
                .list(Some(&Path::from(packs)))
                .try_next()
                .await
                .unwrap()
                .is_some()
        );
    }

    let state = S3WalMetadataStore::open(Arc::new(InMemory::new()), "unrelated", "writer")
        .await
        .unwrap();
    assert!(matches!(
        Repository::from_s3wal(state, crate::PackOptions::default()).await,
        Err(RepositoryError::InvalidInput(_))
    ));
    crate::flush_repository_leases().await.unwrap();
}
