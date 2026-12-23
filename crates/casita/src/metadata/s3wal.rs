//! Object-store-authoritative [`MetadataStore`] backed by s3wal.
//!
//! State is an immutable full checkpoint followed by a bounded cumulative
//! delta tail. Each new tail record repeats the small exact deltas since its
//! checkpoint, so reopening needs at most two fragment GETs: the tail and its
//! checkpoint. s3wal's conditional manifest publication serializes competing
//! writers. Collection and every ninth mutation install a fresh checkpoint.

use std::borrow::Cow;
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use futures::TryStreamExt;
use futures::stream::BoxStream;

use super::closure::{ClosureVisit, ClosureWalk, ClosureWitness, WitnessedClosureRecord};
#[cfg(test)]
use super::s3wal_shard::MAX_STATE_MAP_BYTES;
#[cfg(test)]
use super::s3wal_shard::decoded_records::{DecodedRecordTracker, LOOKUP_BUDGET_BYTES};
use super::s3wal_shard::{
    CheckedClosureWitness, DEFAULT_OBJECT_SHARD_TARGET_BYTES, DEFAULT_ROOT_SHARD_TARGET_BYTES,
    DEFAULT_SHARD_CACHE_BYTES, LookupBatch, ObjectShardRef, ObjectShardStorage, Projection,
    StateShardMap, StoredObject, decode_state_shard_map, encode_object_shard, encode_root_shard,
    encode_state_shard_map,
};
use super::{
    CommitResult, MetadataError, MetadataMutation, MetadataSnapshot, MetadataStore, RETAINED_PAGE,
    RetainedObjects, RootChange, fresh_revision,
};
use crate::object::{ObjectKey, ObjectRecord, RepositoryRevision, RootName, RootRecord};

#[cfg(test)]
#[path = "s3wal/experiments.rs"]
mod experiments;

#[cfg(test)]
#[path = "s3wal/commit_benchmarks.rs"]
mod commit_benchmarks;

mod coordination;
pub use coordination::S3WalRepositoryHold;

// These tags identify Casita records inside the log. The outer manifest
// and fragment formats are versioned independently by s3wal.
const STATE_MAGIC_V4: &[u8] = b"casita.wal3.state.v4\0";
const STATE_MAGIC_V3: &[u8] = b"casita.wal3.state.v3\0";
const DELTA_MAGIC_V1: &[u8] = b"casita.wal3.delta.v1\0";
const MAX_PAYLOAD_CATALOG_BYTES: usize = 8 * 1024 * 1024;
const MAX_COMMIT_CONTENTION_ATTEMPTS: usize = 12;
const MAX_TAIL_DELTAS: usize = 8;
// Bound temporary lookup work, not the caller's result vector. This matches
// block capacity, but a batch can span many blocks and shards.
const OBJECT_LOOKUP_BATCH: usize = super::s3wal_shard::OBJECT_BLOCK_ENTRIES;
const OBJECT_LOOKUP_WINDOW: usize = 8 * OBJECT_LOOKUP_BATCH;
const MAX_DELTA_RECORD_BYTES: usize = 1024 * 1024;

type S3WalWriter = s3wal::S3LogWriter;
type S3WalReader = s3wal::LogReader<
    (s3wal::FragmentSeqNo, s3wal::LogPosition),
    s3wal::S3FragmentPuller,
    s3wal::ManifestReader,
>;

/// Cumulative s3wal object-store work performed by one shared state-store handle.
///
/// Read counts include failed attempts. Successful append counts describe the
/// fragment and manifest PUTs that make one s3wal record durable. Nanosecond
/// fields measure elapsed wall time around the named operation and may overlap
/// when callers execute concurrently.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct S3WalReadStats {
    /// Initial stable-manifest GET performed while opening s3wal's writer.
    pub writer_open_requests: u64,
    /// Time spent opening s3wal's writer and its initial stable manifest.
    pub writer_open_nanos: u64,
    /// Strong manifest GET attempts made after the writer was opened.
    pub manifest_load_requests: u64,
    /// Time spent in those strong manifest GET attempts.
    pub manifest_load_nanos: u64,
    /// Conditional manifest witness checks for cached checkpoints.
    pub manifest_refresh_requests: u64,
    /// Time spent verifying cached manifest witnesses.
    pub manifest_refresh_nanos: u64,
    /// Full s3wal fragment GET attempts.
    pub fragment_get_requests: u64,
    /// Bytes returned by successful fragment GETs.
    pub fragment_get_bytes: u64,
    /// Records decoded from successful fragment GETs.
    pub fragment_records: u64,
    /// Uncompressed record-body bytes decoded from successful fragment GETs.
    pub fragment_record_bytes: u64,
    /// Time spent fetching fragment bytes.
    pub fragment_get_nanos: u64,
    /// Time spent verifying and decoding binary fragments.
    pub fragment_parse_nanos: u64,
    /// Time spent decoding Casita state records.
    pub state_decode_nanos: u64,
    /// Immutable fragment PUTs completed by successful state appends.
    pub fragment_put_requests: u64,
    /// Conditional manifest PUTs completed by successful state appends.
    pub manifest_put_requests: u64,
    /// Snapshots served after an unchanged manifest ETag.
    pub checkpoint_cache_hits: u64,
    /// Snapshots that required or attempted a fresh checkpoint load.
    pub checkpoint_cache_misses: u64,
    /// Encoded bytes in the latest checkpoint installed in this handle.
    pub checkpoint_bytes: u64,
    /// Object records in the latest checkpoint installed in this handle.
    pub checkpoint_objects: u64,
    /// Named roots in the latest checkpoint installed in this handle.
    pub checkpoint_roots: u64,
    /// Validated-closure keys in the latest checkpoint installed in this handle.
    pub checkpoint_validated: u64,
    /// Exact deltas represented by the latest cumulative tail record.
    pub tail_deltas: u64,
    /// Cold immutable logical-state shard GETs (objects and roots).
    pub logical_shard_get_requests: u64,
    /// Bytes returned by cold immutable logical-state shard GETs.
    pub logical_shard_get_bytes: u64,
    /// Content-addressed logical-state shard PUT attempts.
    pub logical_shard_put_requests: u64,
    /// Logical-state shard reads served from the bounded local cache.
    pub logical_shard_cache_hits: u64,
    /// Object shard reads satisfied by a concurrent download.
    #[cfg(test)]
    pub(crate) logical_shard_coalesced_reads: u64,
    /// Strong GET attempts for the checkpoint/GC publication barrier.
    pub logical_shard_barrier_get_requests: u64,
    /// Conditional PUT attempts for the checkpoint/GC publication barrier.
    pub logical_shard_barrier_put_requests: u64,
    /// LIST requests used by logical-state orphan collection.
    pub logical_shard_inventory_list_requests: u64,
    /// Batched DELETE requests used by logical-state orphan collection.
    pub logical_shard_delete_requests: u64,
}

#[derive(Default)]
struct S3WalReadMetrics {
    writer_open_requests: AtomicU64,
    writer_open_nanos: AtomicU64,
    manifest_load_requests: AtomicU64,
    manifest_load_nanos: AtomicU64,
    manifest_refresh_requests: AtomicU64,
    manifest_refresh_nanos: AtomicU64,
    fragment_get_requests: AtomicU64,
    fragment_get_bytes: AtomicU64,
    fragment_records: AtomicU64,
    fragment_record_bytes: AtomicU64,
    fragment_get_nanos: AtomicU64,
    fragment_parse_nanos: AtomicU64,
    state_decode_nanos: AtomicU64,
    fragment_put_requests: AtomicU64,
    manifest_put_requests: AtomicU64,
    checkpoint_cache_hits: AtomicU64,
    checkpoint_cache_misses: AtomicU64,
    checkpoint_bytes: AtomicU64,
    checkpoint_objects: AtomicU64,
    checkpoint_roots: AtomicU64,
    checkpoint_validated: AtomicU64,
    tail_deltas: AtomicU64,
}

impl S3WalReadMetrics {
    fn snapshot(&self) -> S3WalReadStats {
        S3WalReadStats {
            writer_open_requests: self.writer_open_requests.load(Ordering::Relaxed),
            writer_open_nanos: self.writer_open_nanos.load(Ordering::Relaxed),
            manifest_load_requests: self.manifest_load_requests.load(Ordering::Relaxed),
            manifest_load_nanos: self.manifest_load_nanos.load(Ordering::Relaxed),
            manifest_refresh_requests: self.manifest_refresh_requests.load(Ordering::Relaxed),
            manifest_refresh_nanos: self.manifest_refresh_nanos.load(Ordering::Relaxed),
            fragment_get_requests: self.fragment_get_requests.load(Ordering::Relaxed),
            fragment_get_bytes: self.fragment_get_bytes.load(Ordering::Relaxed),
            fragment_records: self.fragment_records.load(Ordering::Relaxed),
            fragment_record_bytes: self.fragment_record_bytes.load(Ordering::Relaxed),
            fragment_get_nanos: self.fragment_get_nanos.load(Ordering::Relaxed),
            fragment_parse_nanos: self.fragment_parse_nanos.load(Ordering::Relaxed),
            state_decode_nanos: self.state_decode_nanos.load(Ordering::Relaxed),
            fragment_put_requests: self.fragment_put_requests.load(Ordering::Relaxed),
            manifest_put_requests: self.manifest_put_requests.load(Ordering::Relaxed),
            checkpoint_cache_hits: self.checkpoint_cache_hits.load(Ordering::Relaxed),
            checkpoint_cache_misses: self.checkpoint_cache_misses.load(Ordering::Relaxed),
            checkpoint_bytes: self.checkpoint_bytes.load(Ordering::Relaxed),
            checkpoint_objects: self.checkpoint_objects.load(Ordering::Relaxed),
            checkpoint_roots: self.checkpoint_roots.load(Ordering::Relaxed),
            checkpoint_validated: self.checkpoint_validated.load(Ordering::Relaxed),
            tail_deltas: self.tail_deltas.load(Ordering::Relaxed),
            logical_shard_get_requests: 0,
            logical_shard_get_bytes: 0,
            logical_shard_put_requests: 0,
            logical_shard_cache_hits: 0,
            #[cfg(test)]
            logical_shard_coalesced_reads: 0,
            logical_shard_barrier_get_requests: 0,
            logical_shard_barrier_put_requests: 0,
            logical_shard_inventory_list_requests: 0,
            logical_shard_delete_requests: 0,
        }
    }

    fn reset(&self) {
        self.writer_open_requests.store(0, Ordering::Relaxed);
        self.writer_open_nanos.store(0, Ordering::Relaxed);
        self.manifest_load_requests.store(0, Ordering::Relaxed);
        self.manifest_load_nanos.store(0, Ordering::Relaxed);
        self.manifest_refresh_requests.store(0, Ordering::Relaxed);
        self.manifest_refresh_nanos.store(0, Ordering::Relaxed);
        self.fragment_get_requests.store(0, Ordering::Relaxed);
        self.fragment_get_bytes.store(0, Ordering::Relaxed);
        self.fragment_records.store(0, Ordering::Relaxed);
        self.fragment_record_bytes.store(0, Ordering::Relaxed);
        self.fragment_get_nanos.store(0, Ordering::Relaxed);
        self.fragment_parse_nanos.store(0, Ordering::Relaxed);
        self.state_decode_nanos.store(0, Ordering::Relaxed);
        self.fragment_put_requests.store(0, Ordering::Relaxed);
        self.manifest_put_requests.store(0, Ordering::Relaxed);
        self.checkpoint_cache_hits.store(0, Ordering::Relaxed);
        self.checkpoint_cache_misses.store(0, Ordering::Relaxed);
    }
}

/// Revisioned Casita state published through an s3wal object-store log.
///
/// All runners of one repository must use the same s3wal prefix.  `storage`
/// can be S3 or another store with equivalent consistency guarantees. Its
/// conditional writes are s3wal's cross-process serialization point.
#[derive(Clone)]
pub struct S3WalMetadataStore {
    storage: Arc<dyn object_store::ObjectStore>,
    prefix: String,
    writer_name: String,
    writer: Arc<S3WalWriter>,
    // s3wal batches append requests with the same required fragment start. A
    // MetadataStore commit is a compare-and-swap, so clones must submit at most
    // one such append at a time.
    commit_lock: Arc<tokio::sync::Mutex<()>>,
    // The complete state record is immutable once its manifest is published.
    // Keep the decoded checkpoint beside that manifest's witness so snapshots
    // can refresh freshness with one HEAD instead of downloading
    // and decoding the same fragment again.
    checkpoint: Arc<std::sync::Mutex<Option<CachedCheckpoint>>>,
    // Collapse concurrent cache misses into one manifest/fragment reload.
    snapshot_refresh_lock: Arc<tokio::sync::Mutex<()>>,
    read_metrics: Arc<S3WalReadMetrics>,
    // Stable across clones. Independently opened stores, even at the same
    // prefix, must admit their own snapshot before reusing a lease.
    object_shards: ObjectShardStorage,
    coordination: Arc<tokio::sync::OnceCell<Arc<coordination::Coordination>>>,
    is_coordination: bool,
    #[cfg(test)]
    checkpoint_pause: Option<Arc<CheckpointPause>>,
}

#[cfg(test)]
#[derive(Default)]
struct CheckpointPause {
    reached: tokio::sync::Notify,
    resume: tokio::sync::Notify,
}

/// How a checkpoint's object records are laid out in shards and blocks.
#[cfg(test)]
pub(crate) struct CheckpointObjectLayout {
    pub(crate) base_objects: u64,
    pub(crate) overlay_objects: usize,
    pub(crate) tail_deltas: usize,
    pub(crate) shards: usize,
    pub(crate) blocks: usize,
}

impl S3WalMetadataStore {
    /// Open an S3 state log using [object_store]'s AWS environment settings.
    /// Use [Self::open] for a custom endpoint or credential provider.
    #[tracing::instrument(name = "state.s3wal.open", skip_all, fields(storage = "s3"))]
    pub async fn open_s3(
        bucket: impl Into<String>,
        prefix: impl Into<String>,
        writer: impl Into<String>,
    ) -> Result<Self, MetadataError> {
        let storage = object_store::aws::AmazonS3Builder::from_env()
            .with_bucket_name(bucket.into())
            .with_checksum_algorithm(object_store::aws::Checksum::SHA256)
            .build()
            .map_err(|error| MetadataError::Backend(format!("s3wal S3 configuration: {error}")))?;
        Self::open(Arc::new(storage), prefix, writer).await
    }

    /// Open (or atomically initialize) the state log below `prefix`.
    ///
    /// The store must support conditional create and ETag updates, with
    /// read-after-write consistency. Use a fresh prefix for a new repository.
    ///
    /// Object stores may receive concurrent requests. Each checkpoint lookup
    /// overlaps up to four object shard reads within 16 MiB of declared sizes,
    /// allowing a larger shard to run alone. Concurrent callers have separate
    /// budgets. Wrap the shared store in [`object_store::limit::LimitStore`]
    /// to enforce a store-wide request limit.
    ///
    /// `writer` is diagnostic metadata written by s3wal, normally a stable
    /// runner name or instance ID.  It is not an ownership lease: multiple
    /// runners may open this store, and a racing commit becomes a normal
    /// [`MetadataError::StaleRevision`].
    #[tracing::instrument(name = "state.s3wal.open", skip_all, fields(storage = "configured"))]
    pub async fn open(
        storage: Arc<dyn object_store::ObjectStore>,
        prefix: impl Into<String>,
        writer: impl Into<String>,
    ) -> Result<Self, MetadataError> {
        let write = s3wal::LogWriterOptions::default();
        let prefix = prefix.into();
        let writer_name = writer.into();
        let (fragments, manifests) = s3wal::create_s3_factories(
            write.clone(),
            Default::default(),
            Arc::new(s3wal::Storage::new(storage.clone())),
            prefix.clone(),
            writer_name.clone(),
            Arc::new(()),
            Arc::new(()),
        );
        let read_metrics = Arc::new(S3WalReadMetrics::default());
        let writer_started = Instant::now();
        let writer =
            s3wal::LogWriter::open_or_initialize(write, &writer_name, fragments, manifests, None)
                .await
                .map_err(s3wal_error)?;
        read_metrics
            .writer_open_requests
            .store(1, Ordering::Relaxed);
        read_metrics
            .writer_open_nanos
            .store(elapsed_nanos(writer_started), Ordering::Relaxed);
        // Opening the writer has already loaded a stable manifest. Reuse it
        // instead of immediately issuing a second manifest GET.
        let manifest_and_witness = writer.manifest_and_witness().await.map_err(s3wal_error)?;
        let object_shards = ObjectShardStorage::new(
            storage.clone(),
            object_store::path::Path::parse(&prefix).map_err(|error| {
                MetadataError::Backend(format!("invalid s3wal prefix: {error}"))
            })?,
            DEFAULT_SHARD_CACHE_BYTES,
        );
        let store = Self {
            coordination: Arc::new(tokio::sync::OnceCell::new()),
            is_coordination: false,
            object_shards,
            storage,
            prefix,
            writer_name,
            writer: Arc::new(writer),
            commit_lock: Arc::new(tokio::sync::Mutex::new(())),
            checkpoint: Arc::new(std::sync::Mutex::new(None)),
            snapshot_refresh_lock: Arc::new(tokio::sync::Mutex::new(())),
            read_metrics,
            #[cfg(test)]
            checkpoint_pause: None,
        };
        let loaded = store.ensure_initialized(manifest_and_witness).await?;
        store.cache_loaded(loaded)?;
        Ok(store)
    }

    /// Return a point-in-time snapshot of cumulative s3wal read-path metrics.
    pub fn read_stats(&self) -> S3WalReadStats {
        let mut stats = self.read_metrics.snapshot();
        let shards = self.object_shards.stats();
        stats.logical_shard_get_requests = shards.get_requests;
        stats.logical_shard_get_bytes = shards.get_bytes;
        stats.logical_shard_put_requests = shards.put_requests;
        stats.logical_shard_cache_hits = shards.cache_hits;
        #[cfg(test)]
        {
            stats.logical_shard_coalesced_reads = shards.coalesced_reads;
        }
        stats.logical_shard_barrier_get_requests = shards.barrier_get_requests;
        stats.logical_shard_barrier_put_requests = shards.barrier_put_requests;
        stats.logical_shard_inventory_list_requests = shards.inventory_list_requests;
        stats.logical_shard_delete_requests = shards.delete_requests;
        stats
    }

    /// Reset cumulative s3wal read-path metrics for isolated phase measurements.
    ///
    /// Resetting is atomic per counter but not a transaction across counters;
    /// benchmark callers should avoid concurrent operations while resetting.
    /// The latest-checkpoint size and cardinality gauges are preserved.
    pub fn reset_read_stats(&self) {
        self.read_metrics.reset();
        self.object_shards.reset_stats();
    }

    /// Return the checkpoint already validated while opening this handle,
    /// without issuing another manifest freshness request.
    ///
    /// Repository construction uses this snapshot to seed payload discovery;
    /// ordinary reads should use [`MetadataStore::snapshot`] so they refresh
    /// against concurrent writers.
    #[doc(hidden)]
    pub fn opened_snapshot(&self) -> Arc<dyn MetadataSnapshot> {
        let state = self
            .checkpoint
            .lock()
            .unwrap()
            .as_ref()
            .expect("a successfully opened s3wal store has a checkpoint")
            .state
            .clone();
        Arc::new(S3WalSnapshot {
            state,
            shards: self.object_shards.clone(),
        })
    }

    #[cfg(test)]
    pub(crate) const TAIL_DELTA_LIMIT: usize = MAX_TAIL_DELTAS;

    /// The object shards and blocks of the checkpoint cached by this handle.
    #[cfg(test)]
    pub(crate) fn checkpoint_object_layout(&self) -> CheckpointObjectLayout {
        let checkpoint = self.checkpoint.lock().unwrap();
        let checkpoint = checkpoint
            .as_ref()
            .expect("a successfully opened s3wal store has a checkpoint");
        let objects = &checkpoint.state.base_objects;
        CheckpointObjectLayout {
            base_objects: objects.object_count,
            overlay_objects: checkpoint.state.objects.len(),
            tail_deltas: checkpoint.tail_deltas.len(),
            shards: objects.objects.len(),
            blocks: objects.object_blocks(),
        }
    }

    /// Flip a closure witness bit of the first block of every cached
    /// checkpoint object shard, leaving the stored shards intact.
    #[cfg(test)]
    pub(crate) fn damage_cached_witnesses(&self) {
        let checkpoint = self.checkpoint.lock().unwrap();
        let checkpoint = checkpoint
            .as_ref()
            .expect("a successfully opened s3wal store has a checkpoint");
        for shard in &checkpoint.state.base_objects.objects {
            self.object_shards.damage_cached_validation(shard);
        }
    }

    async fn reader(&self) -> Result<S3WalReader, MetadataError> {
        s3wal::LogReader::open_classic(
            s3wal::LogReaderOptions::default(),
            Arc::new(s3wal::Storage::new(self.storage.clone())),
            self.prefix.clone(),
        )
        .await
        .map_err(s3wal_error)
    }

    /// Advance s3wal's intrinsic cursor to the latest full checkpoint and
    /// garbage-collect older state-log fragments.
    ///
    /// `reader_grace_period` must exceed the longest time a reader can retain
    /// a previously loaded manifest before fetching its fragments.  s3wal's
    /// phase 2 first removes garbage from the live manifest; this method waits
    /// for that interval before phase 3 physically deletes the old objects.
    /// This waits for exclusive repository admission across runners. A failed
    /// or cancelled collection retains its durable hold for offline recovery.
    /// Drain [`crate::flush_repository_leases`] before runtime shutdown.
    #[tracing::instrument(
        name = "state.s3wal.collect",
        skip_all,
        fields(reader_grace_ms = reader_grace_period.as_millis())
    )]
    pub async fn collect_wal(
        &self,
        reader_grace_period: std::time::Duration,
    ) -> Result<(), MetadataError> {
        self.run_wal_collection(reader_grace_period, false).await
    }

    async fn collect_wal_inner(
        &self,
        reader_grace_period: Duration,
        repository_hold: super::RepositoryLease,
    ) -> Result<(), MetadataError> {
        let mut scoped = self.clone();
        scoped.object_shards = self.object_shards.for_write_operation();
        scoped
            .collect_wal_scoped(reader_grace_period, repository_hold)
            .await
    }

    /// Retry the exact set of abandoned metadata-shard deletion claims.
    ///
    /// The old owner and all requests covered by these claims MUST have stopped.
    /// Recover its separate operational collector token first. This operation
    /// refuses payload claims, referenced shards, and paths outside this log.
    /// It retains each claim until its retry settles and runs through caller
    /// cancellation. Reinspect after an error: earlier claims may have finished.
    pub async fn recover_wal_deletions(
        &self,
        claims: BTreeSet<super::PinToken>,
    ) -> Result<(), MetadataError> {
        if claims.is_empty() {
            return Ok(());
        }
        let hold = self.try_collection_lease().await?.ok_or_else(|| {
            MetadataError::Transient("another collector owns repository admission".into())
        })?;
        self.recover_wal_deletions_owned(claims, hold).await
    }

    async fn recover_wal_deletions_owned(
        &self,
        claims: BTreeSet<super::PinToken>,
        mut hold: super::RepositoryLease,
    ) -> Result<(), MetadataError> {
        let store = self.clone();
        super::run_lease_task("metadata recovery", |send| async move {
            let _guard = store.commit_lock.lock().await;
            let result = async {
                let barrier = store.object_shards.acquire_gc_barrier().await?;
                let outcome = async {
                    let pins = store.pin_store().await?;
                    let live = store.live_shard_paths(&store.reader().await?).await?;
                    let paths = store.object_shards.deletion_recovery_paths(
                        &pins.inventory().await?,
                        &claims,
                        &live,
                    )?;
                    hold.retain_on_drop();
                    store
                        .object_shards
                        .recover_deletion_paths(paths, pins)
                        .await?;
                    hold.release_on_drop();
                    Ok(())
                }
                .await;
                let _ = store.object_shards.release_barrier(&barrier).await;
                outcome
            }
            .await;
            drop(send.send(result));
            Ok(())
        })
        .await?
    }

    async fn collect_wal_scoped(
        &self,
        reader_grace_period: Duration,
        mut repository_hold: super::RepositoryLease,
    ) -> Result<(), MetadataError> {
        let _commit_guard = self.commit_lock.lock().await;
        let lease = self.object_shards.acquire_gc_barrier().await?;
        repository_hold.retain_on_drop();
        let outcome = async {
            let loaded = self.load_state_at_manifest().await?;
            if loaded.state.is_none() {
                return Ok(());
            }
            let loaded = self.publish_gc_fence(loaded, &lease).await?;
            let candidates = self.object_shards.list_paths().await?;
            let checkpoint_position = loaded.base_position()?;
            let reader = self.reader().await?;
            boxed_wal_future(reader.update_intrinsic_cursor(
                checkpoint_position,
                s3wal::now_micros(),
                &self.writer_name,
                false,
            ))
            .await
            .map_err(s3wal_error)?;
            let options = s3wal::GarbageCollectionOptions::default();
            boxed_wal_future(
                self.writer
                    .garbage_collect_phase1_compute_garbage(&options, Some(checkpoint_position)),
            )
            .await
            .map_err(s3wal_error)?;
            boxed_wal_future(self.writer.garbage_collect_phase2_update_manifest(&options))
                .await
                .map_err(s3wal_error)?;
            tokio::time::sleep(reader_grace_period).await;
            boxed_wal_future(self.writer.garbage_collect_phase3_delete_garbage(&options))
                .await
                .map_err(s3wal_error)?;

            let live = self.live_shard_paths(&reader).await?;
            if !self.object_shards.owns_barrier(&lease).await? {
                return Err(MetadataError::Transient(
                    "logical shard GC was fenced before orphan deletion".to_owned(),
                ));
            }
            let orphaned = candidates
                .into_iter()
                .filter(|path| !live.contains(path))
                .collect::<Vec<_>>();
            tracing::info!(
                orphaned_shards = orphaned.len(),
                "s3wal garbage collection planned orphan deletion"
            );
            self.object_shards
                .delete_paths_pinned(&orphaned, self.pin_store().await?)
                .await
        }
        .await;
        let _ = self.object_shards.release_barrier(&lease).await;
        if outcome.is_ok() {
            repository_hold.release_on_drop();
        }
        outcome
    }

    async fn publish_gc_fence(
        &self,
        mut loaded: LoadedState,
        lease: &super::s3wal_shard::ShardBarrierLease,
    ) -> Result<LoadedState, MetadataError> {
        for _ in 0..MAX_COMMIT_CONTENTION_ATTEMPTS {
            if !self.object_shards.owns_barrier(lease).await? {
                return Err(MetadataError::Transient(
                    "logical shard GC was fenced by another maintenance runner".to_owned(),
                ));
            }
            let state = loaded.state.as_ref().ok_or_else(|| {
                MetadataError::Corruption("initialized s3wal log has no state record".to_owned())
            })?;
            let compacted = compact_state_objects(&self.object_shards, state).await?;
            let record = encode_state(&compacted)?;
            match self
                .writer
                .append_with_options_outcome(
                    record,
                    Some(
                        s3wal::AppendOptions::default()
                            .with_required_fragment_start(loaded.next_write_position),
                    ),
                )
                .await
            {
                Ok(s3wal::AppendOutcome::Committed(_)) => {
                    self.record_successful_append();
                    return self.load_state_at_manifest().await;
                }
                Ok(s3wal::AppendOutcome::Contended(_)) => {
                    loaded = self.load_state_at_manifest().await?;
                    if loaded.tail_deltas.is_empty()
                        && loaded.base_position()? == loaded.latest_position()?
                    {
                        if !self.object_shards.owns_barrier(lease).await? {
                            return Err(MetadataError::Transient(
                                "logical shard GC was fenced by another maintenance runner"
                                    .to_owned(),
                            ));
                        }
                        return Ok(loaded);
                    }
                }
                Err(error) => return Err(s3wal_error(error)),
            }
        }
        Err(MetadataError::Transient(format!(
            "logical shard GC fence remained contended after {MAX_COMMIT_CONTENTION_ATTEMPTS} attempts"
        )))
    }

    async fn live_shard_paths(
        &self,
        reader: &S3WalReader,
    ) -> Result<BTreeSet<String>, MetadataError> {
        let manifest = reader
            .manifest()
            .await
            .map_err(s3wal_error)?
            .ok_or_else(|| {
                MetadataError::Corruption("s3wal manifest disappeared during GC".to_owned())
            })?;
        let mut short_read = false;
        let fragments = reader
            .scan_with_cache(
                &manifest,
                manifest.oldest_timestamp(),
                s3wal::Limits::UNLIMITED,
                &mut short_read,
            )
            .await
            .map_err(s3wal_error)?;
        if short_read {
            return Err(MetadataError::Corruption(
                "s3wal live-reference scan was unexpectedly truncated".to_owned(),
            ));
        }

        let mut live = BTreeSet::new();
        for fragment in fragments {
            for (_, record) in self.read_fragment_entries(reader, &fragment).await? {
                if record.starts_with(STATE_MAGIC_V3) || record.starts_with(STATE_MAGIC_V4) {
                    let state = decode_state(&record)?;
                    live.extend(
                        self.object_shards
                            .referenced_paths(state.base_objects.as_ref()),
                    );
                } else if record.starts_with(DELTA_MAGIC_V1) {
                    decode_delta_record(&record)?;
                } else {
                    return Err(MetadataError::Corruption(
                        "unknown s3wal record format during live-reference scan".to_owned(),
                    ));
                }
            }
        }
        Ok(live)
    }

    async fn ensure_initialized(
        &self,
        manifest_and_witness: s3wal::ManifestAndWitness,
    ) -> Result<LoadedState, MetadataError> {
        let mut loaded = match self
            .load_state_from_manifest(manifest_and_witness.clone())
            .await
        {
            Ok(loaded) => loaded,
            Err(error) => {
                if !matches!(
                    self.manifest_is_current(&self.reader().await?, &manifest_and_witness)
                        .await,
                    Ok(false)
                ) {
                    return Err(error);
                }
                self.load_state_at_manifest().await?
            }
        };
        for _ in 0..4 {
            if loaded.state.is_some() {
                return Ok(loaded);
            }
            let initial = StateData::empty()?;
            let encoded = encode_state(&initial)?;
            let checkpoint_bytes = encoded.len() as u64;
            let append = self
                .writer
                .append_with_options_outcome(
                    encoded,
                    Some(
                        s3wal::AppendOptions::default()
                            .with_required_fragment_start(loaded.next_write_position),
                    ),
                )
                .await;
            match append {
                Ok(s3wal::AppendOutcome::Committed(_)) => {
                    self.record_successful_append();
                    let manifest_and_witness = self
                        .writer
                        .manifest_and_witness()
                        .await
                        .map_err(s3wal_error)?;
                    manifest_and_witness.manifest.scrub().map_err(|error| {
                        MetadataError::Corruption(format!(
                            "invalid s3wal manifest after initialization: {error}"
                        ))
                    })?;
                    return Ok(LoadedState {
                        state: Some(initial),
                        next_write_position: manifest_and_witness.manifest.next_write_timestamp(),
                        manifest_and_witness,
                        checkpoint_bytes,
                        base_position: Some(loaded.next_write_position),
                        tail_deltas: Vec::new(),
                    });
                }
                Ok(s3wal::AppendOutcome::Contended(
                    s3wal::AppendContention::Retryable | s3wal::AppendContention::Indeterminate,
                )) => {
                    loaded = self.load_state_at_manifest().await?;
                }
                Ok(s3wal::AppendOutcome::Contended(s3wal::AppendContention::Durable)) => {
                    loaded = self.load_state_at_manifest().await?;
                    if loaded.state.is_none() {
                        return Err(s3wal_error(s3wal::Error::LogContentionDurable));
                    }
                }
                Err(error) => return Err(s3wal_error(error)),
            }
        }
        let loaded = self.load_state_at_manifest().await?;
        if loaded.state.is_some() {
            Ok(loaded)
        } else {
            Err(MetadataError::Transient(
                "s3wal initialization remained contended".to_owned(),
            ))
        }
    }

    /// Load the complete state checkpoint at the tail of one stable manifest.
    ///
    /// Returning the manifest's next write position beside that checkpoint is
    /// essential: a later append must condition on the exact manifest from
    /// which its expected state was derived, rather than observing a newer
    /// tail in a separate read.
    #[tracing::instrument(name = "state.s3wal.load", level = "debug", skip_all)]
    async fn load_state_at_manifest(&self) -> Result<LoadedState, MetadataError> {
        let reader = self.reader().await?;
        for _ in 0..MAX_COMMIT_CONTENTION_ATTEMPTS {
            self.read_metrics
                .manifest_load_requests
                .fetch_add(1, Ordering::Relaxed);
            let started = Instant::now();
            let result = reader.manifest_and_witness().await;
            self.read_metrics
                .manifest_load_nanos
                .fetch_add(elapsed_nanos(started), Ordering::Relaxed);
            let manifest = result
                .map_err(s3wal_error)?
                .ok_or_else(|| MetadataError::Backend("s3wal log is uninitialized".into()))?;
            match self.load_state_from_manifest(manifest.clone()).await {
                Ok(state) => return Ok(state),
                Err(error) => {
                    // GC removes fragments only after changing the manifest.
                    // Retry an invalidated view; preserve failures of the
                    // current view so real corruption is never hidden.
                    if !matches!(
                        self.manifest_is_current(&reader, &manifest).await,
                        Ok(false)
                    ) {
                        return Err(error);
                    }
                }
            }
        }
        Err(MetadataError::Transient(
            "metadata manifest kept changing during load".into(),
        ))
    }

    async fn manifest_is_current(
        &self,
        reader: &S3WalReader,
        manifest: &s3wal::ManifestAndWitness,
    ) -> Result<bool, MetadataError> {
        reader.verify(manifest).await.map_err(s3wal_error)
    }

    async fn pin_state_shards(
        &self,
        state: &StateData,
    ) -> Result<Option<super::DataPinLease>, MetadataError> {
        let resources = self
            .object_shards
            .referenced_paths(state.base_objects.as_ref())
            .into_iter()
            .map(super::PinResource::MetadataObject)
            .collect::<BTreeSet<_>>();
        if resources.is_empty() {
            return Ok(None);
        }
        super::DataPinLease::try_acquire(
            self.object_shards.pins.clone(),
            super::DataPin {
                scope: super::PinScope::Metadata,
                catalog: None,
                resources,
            },
        )
        .await?
        .ok_or_else(|| MetadataError::Transient("metadata shard is claimed for deletion".into()))
        .map(Some)
    }

    async fn load_state_from_manifest(
        &self,
        manifest_and_witness: s3wal::ManifestAndWitness,
    ) -> Result<LoadedState, MetadataError> {
        let manifest = &manifest_and_witness.manifest;
        manifest.scrub().map_err(|error| {
            MetadataError::Corruption(format!("invalid s3wal manifest: {error}"))
        })?;
        let next_write_position = manifest.next_write_timestamp();
        if manifest.fragments.is_empty()
            && manifest.snapshots.is_empty()
            && manifest.initial_offset.is_none()
            && manifest.initial_seq_no.is_none()
        {
            return Ok(LoadedState {
                state: None,
                next_write_position,
                manifest_and_witness,
                checkpoint_bytes: 0,
                base_position: None,
                tail_deltas: Vec::new(),
            });
        }
        let Some(latest_offset) = next_write_position.offset().checked_sub(1) else {
            return Err(MetadataError::Corruption(
                "s3wal manifest has an invalid next write position".to_owned(),
            ));
        };
        let latest_position = s3wal::LogPosition::from_offset(latest_offset);
        let reader = self.reader().await?;
        let tail = self
            .read_record_at(&reader, manifest, latest_position)
            .await?;
        let started = Instant::now();
        let (state, checkpoint_bytes, base_position, tail_deltas) = if tail
            .starts_with(STATE_MAGIC_V3)
            || tail.starts_with(STATE_MAGIC_V4)
        {
            (
                decode_state(&tail)?,
                tail.len() as u64,
                latest_position,
                Vec::new(),
            )
        } else if tail.starts_with(DELTA_MAGIC_V1) {
            let (base_position, deltas) = decode_delta_record(&tail)?;
            if base_position >= latest_position {
                return Err(MetadataError::Corruption(
                    "s3wal delta tail does not reference an older checkpoint".to_owned(),
                ));
            }
            let checkpoint = self
                .read_record_at(&reader, manifest, base_position)
                .await?;
            if !(checkpoint.starts_with(STATE_MAGIC_V3) || checkpoint.starts_with(STATE_MAGIC_V4)) {
                return Err(MetadataError::Corruption(
                    "s3wal delta base is not a full checkpoint".to_owned(),
                ));
            }
            let checkpoint_bytes = checkpoint.len() as u64;
            let mut state = decode_state(&checkpoint)?;
            let _read_pin = self.pin_state_shards(&state).await?;
            if _read_pin.is_some()
                && !self
                    .manifest_is_current(&reader, &manifest_and_witness)
                    .await?
            {
                return Err(MetadataError::Transient(
                    "checkpoint changed during shard admission".into(),
                ));
            }
            for delta in &deltas {
                apply_delta(&self.object_shards, &mut state, delta).await?;
            }
            (state, checkpoint_bytes, base_position, deltas)
        } else {
            return Err(MetadataError::Corruption(
                "unknown s3wal tail record format".to_owned(),
            ));
        };
        self.read_metrics
            .state_decode_nanos
            .fetch_add(elapsed_nanos(started), Ordering::Relaxed);
        Ok(LoadedState {
            state: Some(state),
            next_write_position,
            manifest_and_witness,
            checkpoint_bytes,
            base_position: Some(base_position),
            tail_deltas,
        })
    }

    async fn read_record_at(
        &self,
        reader: &S3WalReader,
        manifest: &s3wal::Manifest,
        position: s3wal::LogPosition,
    ) -> Result<Vec<u8>, MetadataError> {
        let mut short_read = false;
        let fragments = reader
            .scan_with_cache(
                manifest,
                position,
                s3wal::Limits {
                    max_records: Some(1),
                    ..s3wal::Limits::UNLIMITED
                },
                &mut short_read,
            )
            .await
            .map_err(s3wal_error)?;
        if short_read {
            return Err(MetadataError::Corruption(
                "s3wal exact-record scan was unexpectedly truncated".to_owned(),
            ));
        }
        let mut result = None;
        for fragment in fragments {
            if let Some((_, bytes)) = self
                .read_fragment_entries(reader, &fragment)
                .await?
                .into_iter()
                .find(|(entry_position, _)| *entry_position == position)
            {
                if result.is_some() {
                    return Err(MetadataError::Corruption(
                        "s3wal record position appears in multiple fragments".to_owned(),
                    ));
                }
                result = Some(bytes);
            }
        }
        result.ok_or_else(|| {
            MetadataError::Corruption(format!(
                "s3wal manifest has no record at position {}",
                position.offset()
            ))
        })
    }

    #[tracing::instrument(name = "state.s3wal.read_fragment", level = "debug", skip_all)]
    async fn read_fragment_entries(
        &self,
        reader: &S3WalReader,
        fragment: &s3wal::Fragment,
    ) -> Result<Vec<(s3wal::LogPosition, Vec<u8>)>, MetadataError> {
        self.read_metrics
            .fragment_get_requests
            .fetch_add(1, Ordering::Relaxed);
        let started = Instant::now();
        let fragment_result = reader.read_bytes(fragment).await;
        self.read_metrics
            .fragment_get_nanos
            .fetch_add(elapsed_nanos(started), Ordering::Relaxed);
        let fragment_bytes = fragment_result.map_err(s3wal_error)?;
        self.read_metrics
            .fragment_get_bytes
            .fetch_add(fragment_bytes.len() as u64, Ordering::Relaxed);

        let started = Instant::now();
        let parse_result = reader
            .parse_records(fragment_bytes.as_slice(), fragment.start)
            .await;
        self.read_metrics
            .fragment_parse_nanos
            .fetch_add(elapsed_nanos(started), Ordering::Relaxed);
        let (setsum, entries, num_bytes, _) = parse_result.map_err(s3wal_error)?;
        self.read_metrics
            .fragment_records
            .fetch_add(entries.len() as u64, Ordering::Relaxed);
        let record_bytes = entries.iter().fold(0u64, |total, (_, body)| {
            total.saturating_add(body.len() as u64)
        });
        self.read_metrics
            .fragment_record_bytes
            .fetch_add(record_bytes, Ordering::Relaxed);
        if setsum != fragment.setsum {
            return Err(MetadataError::Corruption(format!(
                "s3wal fragment {} has a mismatched setsum",
                fragment.path
            )));
        }
        if num_bytes != fragment.num_bytes {
            return Err(MetadataError::Corruption(format!(
                "s3wal fragment {} has a mismatched byte length",
                fragment.path
            )));
        }
        if entries.is_empty() || fragment.limit != fragment.start + entries.len() {
            return Err(MetadataError::Corruption(format!(
                "s3wal fragment {} has invalid record bounds",
                fragment.path
            )));
        }
        if entries
            .iter()
            .enumerate()
            .any(|(index, (position, _))| *position != fragment.start + index)
        {
            return Err(MetadataError::Corruption(format!(
                "s3wal fragment {} has non-contiguous record positions",
                fragment.path
            )));
        }
        Ok(entries)
    }

    fn cache_loaded(&self, loaded: LoadedState) -> Result<Arc<StateData>, MetadataError> {
        let base_position = loaded.base_position()?;
        let tail_delta_count = loaded.tail_deltas.len() as u64;
        let state = Arc::new(loaded.state.ok_or_else(|| {
            MetadataError::Corruption("initialized s3wal log has no state record".to_owned())
        })?);
        *self.checkpoint.lock().unwrap() = Some(CachedCheckpoint {
            manifest_and_witness: loaded.manifest_and_witness,
            state: state.clone(),
            base_position,
            tail_deltas: loaded.tail_deltas,
        });
        self.read_metrics
            .checkpoint_bytes
            .store(loaded.checkpoint_bytes, Ordering::Relaxed);
        self.read_metrics.checkpoint_objects.store(
            state
                .base_objects
                .object_count
                .saturating_add(state.objects.len() as u64),
            Ordering::Relaxed,
        );
        self.read_metrics
            .checkpoint_roots
            .store(state.root_count, Ordering::Relaxed);
        self.read_metrics.checkpoint_validated.store(
            state
                .base_objects
                .validated_count
                .saturating_add(state.validated.len() as u64),
            Ordering::Relaxed,
        );
        self.read_metrics
            .tail_deltas
            .store(tail_delta_count, Ordering::Relaxed);
        Ok(state)
    }

    fn record_successful_append(&self) {
        // The single-region S3 s3wal profile publishes one immutable binary
        // fragment, then advances MANIFEST with one conditional PUT.
        self.read_metrics
            .fragment_put_requests
            .fetch_add(1, Ordering::Relaxed);
        self.read_metrics
            .manifest_put_requests
            .fetch_add(1, Ordering::Relaxed);
    }
}

fn boxed_wal_future<'a, T>(
    future: impl Future<Output = T> + Send + 'a,
) -> Pin<Box<dyn Future<Output = T> + Send + 'a>> {
    Box::pin(future)
}

fn elapsed_nanos(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

struct LoadedState {
    state: Option<StateData>,
    next_write_position: s3wal::LogPosition,
    manifest_and_witness: s3wal::ManifestAndWitness,
    checkpoint_bytes: u64,
    base_position: Option<s3wal::LogPosition>,
    tail_deltas: Vec<StateDelta>,
}

#[derive(Clone)]
struct CachedCheckpoint {
    manifest_and_witness: s3wal::ManifestAndWitness,
    state: Arc<StateData>,
    base_position: s3wal::LogPosition,
    tail_deltas: Vec<StateDelta>,
}

impl LoadedState {
    fn latest_position(&self) -> Result<s3wal::LogPosition, MetadataError> {
        self.next_write_position
            .offset()
            .checked_sub(1)
            .map(s3wal::LogPosition::from_offset)
            .ok_or_else(|| {
                MetadataError::Corruption("s3wal has an invalid next write position".to_owned())
            })
    }

    fn base_position(&self) -> Result<s3wal::LogPosition, MetadataError> {
        self.base_position.ok_or_else(|| {
            MetadataError::Corruption("initialized s3wal log has no checkpoint position".to_owned())
        })
    }

    /// Whether `other` ends at the same append position and checkpoint.
    /// Appends advance the log position even when the revision stays equal,
    /// as with a WAL collection's checkpoint. The owned tail may have moved
    /// into a planned append, so compare its immutable log positions instead.
    fn describes_same_log(&self, other: &Self) -> bool {
        self.next_write_position == other.next_write_position
            && self.base_position == other.base_position
    }
}

/// The logical operation stays the same when contention moves its append.
/// A collection keeps its prepared replacement state in the append plan.
enum CommitIntent {
    Delta(StateDelta),
    Collection,
}

impl CommitIntent {
    fn delta(&self) -> Option<&StateDelta> {
        match self {
            Self::Delta(delta) => Some(delta),
            Self::Collection => None,
        }
    }
}

/// A record to append after one loaded log view, and what to cache once it
/// lands there.
struct PlannedAppend {
    required_position: s3wal::LogPosition,
    record: Vec<u8>,
    /// The state after the append; a checkpoint record encodes exactly this.
    state: StateData,
    /// The view's tail plus this commit's delta, if it has one.
    tail_deltas: Vec<StateDelta>,
    /// The checkpoint a delta record builds on; `None` for a checkpoint
    /// record, which becomes the base where it lands.
    delta_base: Option<s3wal::LogPosition>,
    checkpoint_bytes: u64,
}

#[derive(Clone)]
struct StateData {
    revision: RepositoryRevision,
    generation: u64,
    birth_generations: BTreeMap<ObjectKey, u64>,
    base_objects: Arc<StateShardMap>,
    // At most the bounded cumulative WAL tail. Full checkpoints fold this
    // overlay into immutable object shards before publication.
    objects: BTreeMap<ObjectKey, ObjectRecord>,
    // Exact changes since the base checkpoint; `None` is a root tombstone.
    roots: BTreeMap<RootName, Option<ObjectKey>>,
    root_count: u64,
    // Validation additions since the base checkpoint. This can include keys
    // already in `base_objects` as well as newly inserted overlay objects.
    validated: BTreeSet<ObjectKey>,
    payload_catalog: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct StateDelta {
    expected: RepositoryRevision,
    revision: RepositoryRevision,
    objects: Vec<ObjectRecord>,
    roots: Vec<RootChange>,
    validated: Vec<ObjectKey>,
    payload_catalog: Option<Vec<u8>>,
}

impl StateDelta {
    /// Start the durable delta of `mutation`. [`apply_mutation`] adds only the
    /// objects and witnesses it changes: replay starts from the same state, so
    /// republished records and witnesses would re-encode in every later tail
    /// record without changing anything.
    fn for_mutation(expected: RepositoryRevision, mutation: &MetadataMutation) -> Self {
        Self {
            expected,
            // Filled from apply_mutation's generated commit result.
            revision: expected,
            objects: Vec::new(),
            roots: mutation.roots.values().cloned().collect(),
            validated: Vec::new(),
            payload_catalog: mutation.payload_catalog.clone(),
        }
    }
}

#[derive(Clone, Copy)]
enum RecordMatch {
    Equal,
    Conflict,
}

impl RecordMatch {
    fn compare(existing: &ObjectRecord, proposed: &ObjectRecord) -> Self {
        if existing == proposed {
            Self::Equal
        } else {
            Self::Conflict
        }
    }
}

enum ObjectInsertion<'a> {
    Inserted(&'a ObjectRecord),
    Unchanged,
}

impl StateData {
    fn empty() -> Result<Self, MetadataError> {
        Ok(Self {
            revision: fresh_revision(None)?,
            generation: 0,
            birth_generations: BTreeMap::new(),
            base_objects: Arc::new(StateShardMap::default()),
            objects: BTreeMap::new(),
            roots: BTreeMap::new(),
            root_count: 0,
            validated: BTreeSet::new(),
            payload_catalog: crate::ChunkedBlobStore::empty_state_catalog().map_err(|error| {
                MetadataError::Backend(format!("initialize empty payload catalog: {error}"))
            })?,
        })
    }

    /// A prefetched hit is immutable. On a miss, an earlier insertion in
    /// the same batch may already have filled the overlay entry.
    fn insert_object(
        &mut self,
        record: Cow<'_, ObjectRecord>,
        prefetched: Option<RecordMatch>,
        generation: u64,
    ) -> Result<ObjectInsertion<'_>, ObjectKey> {
        let previous = match prefetched {
            Some(previous) => previous,
            None => match self.objects.entry(record.key().clone()) {
                Entry::Occupied(entry) => RecordMatch::compare(entry.get(), &record),
                Entry::Vacant(entry) => {
                    self.birth_generations
                        .insert(entry.key().clone(), generation);
                    return Ok(ObjectInsertion::Inserted(entry.insert(record.into_owned())));
                }
            },
        };
        match previous {
            RecordMatch::Equal => Ok(ObjectInsertion::Unchanged),
            RecordMatch::Conflict => Err(record.key().clone()),
        }
    }

    fn object_birth_generation(&self, key: &ObjectKey) -> Result<u64, MetadataError> {
        self.birth_generations
            .get(key)
            .copied()
            .ok_or_else(|| MetadataError::Corruption(format!("missing birth generation for {key}")))
    }

    /// A record of the in-memory overlay as it would be stored.
    fn overlay_object(&self, record: &ObjectRecord) -> Result<StoredObject, MetadataError> {
        Ok(StoredObject {
            record: record.clone(),
            witness: self.witness(record.key()),
            birth_generation: self.object_birth_generation(record.key())?,
        })
    }

    fn witness(&self, key: &ObjectKey) -> ClosureWitness {
        if self.validated.contains(key) {
            ClosureWitness::Recorded
        } else {
            ClosureWitness::Absent
        }
    }
}

#[derive(Clone)]
struct S3WalSnapshot {
    state: Arc<StateData>,
    shards: ObjectShardStorage,
}

#[async_trait]
impl MetadataSnapshot for S3WalSnapshot {
    fn revision(&self) -> RepositoryRevision {
        self.state.revision
    }

    fn generation(&self) -> Result<u64, MetadataError> {
        Ok(self.state.generation)
    }

    fn objects_created_through(
        &self,
        generation: u64,
    ) -> BoxStream<'static, Result<ObjectRecord, MetadataError>> {
        let state = self.state.clone();
        let shards = self.shards.clone();
        Box::pin(async_stream::try_stream! {
            for record in state.objects.values() {
                if state.object_birth_generation(record.key())? <= generation {
                    yield record.clone();
                }
            }
            for reference in &state.base_objects.objects {
                for stored in shards.read(reference).await? {
                    if stored.birth_generation > state.generation {
                        Err(MetadataError::Corruption(format!(
                            "object {} was born after its metadata snapshot", stored.record.key()
                        )))?;
                    }
                    if stored.birth_generation <= generation
                        && !state.objects.contains_key(stored.record.key())
                    {
                        yield stored.record;
                    }
                }
            }
        })
    }

    fn payload_catalog(&self) -> Option<&[u8]> {
        Some(self.state.payload_catalog.as_slice())
    }

    fn retention_resources(&self) -> BTreeSet<super::PinResource> {
        self.shards
            .referenced_paths(self.state.base_objects.as_ref())
            .into_iter()
            .map(super::PinResource::MetadataObject)
            .collect()
    }

    async fn object(&self, key: &ObjectKey) -> Result<Option<ObjectRecord>, MetadataError> {
        if let Some(record) = self.state.objects.get(key) {
            return Ok(Some(record.clone()));
        }
        self.shards.lookup(&self.state.base_objects, key).await
    }

    async fn object_batch(
        &self,
        keys: &[ObjectKey],
    ) -> Result<Vec<Option<ObjectRecord>>, MetadataError> {
        lookup_state_objects_in_key_order(&self.shards, &self.state, keys).await
    }

    async fn validated_closures(&self, keys: &[ObjectKey]) -> Result<Vec<bool>, MetadataError> {
        let mut validated = vec![false; keys.len()];
        for (chunk, results) in keys
            .chunks(OBJECT_LOOKUP_WINDOW)
            .zip(validated.chunks_mut(OBJECT_LOOKUP_WINDOW))
        {
            let mut pending = Vec::new();
            for (slot, key) in chunk.iter().enumerate() {
                if self.state.witness(key).is_recorded() {
                    results[slot] = true;
                } else if !self.state.objects.contains_key(key) {
                    pending.push(PendingLookup { slot, key });
                }
            }
            let found = if pending.len() <= OBJECT_LOOKUP_BATCH {
                lookup_pending::<ClosureWitness>(&self.shards, &self.state.base_objects, &pending)
                    .await
            } else {
                let keys = pending.iter().map(|lookup| lookup.key).collect::<Vec<_>>();
                lookup_scattered(
                    &self.shards,
                    &self.state,
                    &keys,
                    MissingKeyPolicy::Continue,
                    |_, stored: ClosureWitness| stored,
                )
                .await
            }
            .into_entries()?;
            for (lookup, stored) in pending.iter().zip(found) {
                results[lookup.slot] = stored.is_some_and(ClosureWitness::is_recorded);
            }
        }
        Ok(validated)
    }

    async fn root(&self, name: &RootName) -> Result<Option<ObjectKey>, MetadataError> {
        if let Some(target) = self.state.roots.get(name) {
            return Ok(target.clone());
        }
        self.shards
            .lookup_root(self.state.base_objects.as_ref(), name)
            .await
    }

    fn objects(&self) -> BoxStream<'static, Result<ObjectRecord, MetadataError>> {
        let state = self.state.clone();
        let shards = self.shards.clone();
        Box::pin(async_stream::try_stream! {
            let mut overlay = state.objects.values().peekable();
            for reference in &state.base_objects.objects {
                for StoredObject { record, .. } in shards.read(reference).await? {
                    while overlay.peek().is_some_and(|candidate| candidate.key() < record.key()) {
                        yield overlay.next().expect("peeked overlay record").clone();
                    }
                    if overlay.peek().is_some_and(|candidate| candidate.key() == record.key()) {
                        yield overlay.next().expect("peeked overlay record").clone();
                    } else {
                        yield record;
                    }
                }
            }
            for record in overlay {
                yield record.clone();
            }
        })
    }

    fn roots(&self) -> BoxStream<'static, Result<RootRecord, MetadataError>> {
        let state = self.state.clone();
        let shards = self.shards.clone();
        Box::pin(async_stream::try_stream! {
            let mut overlay = state.roots.iter().peekable();
            for reference in &state.base_objects.roots {
                for root in shards.read_roots(reference).await? {
                    while overlay.peek().is_some_and(|(name, _)| *name < root.name()) {
                        let (name, target) = overlay.next().expect("peeked root overlay");
                        if let Some(target) = target {
                            yield RootRecord::new(name.clone(), target.clone());
                        }
                    }
                    if overlay.peek().is_some_and(|(name, _)| *name == root.name()) {
                        let (name, target) = overlay.next().expect("peeked root overlay");
                        if let Some(target) = target {
                            yield RootRecord::new(name.clone(), target.clone());
                        }
                    } else {
                        yield root;
                    }
                }
            }
            for (name, target) in overlay {
                if let Some(target) = target {
                    yield RootRecord::new(name.clone(), target.clone());
                }
            }
        })
    }

    async fn witnessed_object_batch(
        &self,
        keys: &[ObjectKey],
    ) -> Result<Vec<Option<WitnessedClosureRecord>>, MetadataError> {
        lookup_state_objects_in_key_order(&self.shards, &self.state, keys).await
    }
}

#[async_trait]
impl MetadataStore for S3WalMetadataStore {
    async fn pin_store(&self) -> Result<Arc<dyn super::PinStore>, MetadataError> {
        Ok(self.object_shards.pins.clone())
    }
    async fn try_collection_lease(&self) -> Result<Option<super::RepositoryLease>, MetadataError> {
        if self.is_coordination {
            return Ok(Some(super::RepositoryLease::default()));
        }
        self.repository_coordination().await?.acquire().await
    }

    fn coordinates_payload_catalog(&self) -> bool {
        true
    }

    #[tracing::instrument(
        name = "state.snapshot",
        level = "debug",
        skip_all,
        fields(backend = "s3wal")
    )]
    async fn snapshot(&self) -> Result<Arc<dyn MetadataSnapshot>, MetadataError> {
        let _refresh_guard = self.snapshot_refresh_lock.lock().await;
        let cached = self.checkpoint.lock().unwrap().clone();
        if let Some(cached) = cached {
            let reader = self.reader().await?;
            // Verify the cached witness without loading the manifest body.
            // A changed witness requires a subsequent strong manifest load.
            self.read_metrics
                .manifest_refresh_requests
                .fetch_add(1, Ordering::Relaxed);
            let started = Instant::now();
            let verified = reader.verify(&cached.manifest_and_witness).await;
            self.read_metrics
                .manifest_refresh_nanos
                .fetch_add(elapsed_nanos(started), Ordering::Relaxed);
            match verified {
                Ok(true) => {
                    self.read_metrics
                        .checkpoint_cache_hits
                        .fetch_add(1, Ordering::Relaxed);
                    tracing::debug!(revision = %cached.state.revision, cache = "hit", "s3wal snapshot opened");
                    return Ok(Arc::new(S3WalSnapshot {
                        state: cached.state,
                        shards: self.object_shards.clone(),
                    }));
                }
                Ok(false) => {
                    self.read_metrics
                        .checkpoint_cache_misses
                        .fetch_add(1, Ordering::Relaxed);
                    let state = self.cache_loaded(self.load_state_at_manifest().await?)?;
                    tracing::debug!(revision = %state.revision, cache = "refresh", "s3wal snapshot opened");
                    return Ok(Arc::new(S3WalSnapshot {
                        state,
                        shards: self.object_shards.clone(),
                    }));
                }
                Err(_) => {}
            }
        }
        self.read_metrics
            .checkpoint_cache_misses
            .fetch_add(1, Ordering::Relaxed);
        let state = self.cache_loaded(self.load_state_at_manifest().await?)?;
        Ok(Arc::new(S3WalSnapshot {
            state,
            shards: self.object_shards.clone(),
        }))
    }

    #[tracing::instrument(
        name = "state.commit",
        skip_all,
        fields(
            backend = "s3wal",
            expected_revision = %expected,
            objects = mutation.objects.len(),
            root_changes = mutation.roots.len(),
            collection = mutation.retained_objects.is_some()
        )
    )]
    async fn commit(
        &self,
        expected: &RepositoryRevision,
        mutation: MetadataMutation,
    ) -> Result<CommitResult, MetadataError> {
        if mutation.has_metadata() {
            return Err(MetadataError::UnsupportedMetadata);
        }
        let guard = self.commit_lock.clone().lock_owned().await;
        let mut store = self.clone();
        store.object_shards = self.object_shards.for_write_operation();
        let expected = *expected;
        // Retain the commit mutex in the task even if its caller is cancelled.
        // Repository hold cleanup waits for this task before releasing admission.
        super::run_lease_task("s3wal commit", |send| async move {
            let _guard = guard;
            let result = store.commit_unlocked(&expected, mutation).await;
            drop(send.send(result));
            Ok(())
        })
        .await?
    }
}

impl S3WalMetadataStore {
    async fn commit_unlocked(
        &self,
        expected: &RepositoryRevision,
        mutation: MetadataMutation,
    ) -> Result<CommitResult, MetadataError> {
        let retained = mutation.retained_objects.clone();
        let cached = self
            .checkpoint
            .lock()
            .unwrap()
            .clone()
            .filter(|cached| cached.state.revision == *expected);
        let loaded = match cached {
            Some(cached) => LoadedState {
                state: Some(cached.state.as_ref().clone()),
                next_write_position: cached.manifest_and_witness.manifest.next_write_timestamp(),
                manifest_and_witness: cached.manifest_and_witness,
                checkpoint_bytes: self.read_metrics.checkpoint_bytes.load(Ordering::Relaxed),
                base_position: Some(cached.base_position),
                tail_deltas: cached.tail_deltas,
            },
            None => self.load_state_at_manifest().await?,
        };
        self.commit_loaded(*expected, mutation, retained, loaded)
            .await
    }

    #[tracing::instrument(
        name = "state.s3wal.commit_loaded",
        skip_all,
        fields(expected_revision = %expected, collection = retained.is_some())
    )]
    async fn commit_loaded(
        &self,
        expected: RepositoryRevision,
        mutation: MetadataMutation,
        retained: Option<Arc<dyn RetainedObjects>>,
        loaded: LoadedState,
    ) -> Result<CommitResult, MetadataError> {
        let (mut view, read_pin) = self.admit_loaded(expected, loaded).await?;
        // Every view a record is built on keeps its shards pinned until the
        // commit settles, because a checkpoint record may reference them.
        let mut read_pins = Vec::from_iter(read_pin);
        let current = view.state.take().ok_or_else(|| {
            MetadataError::Corruption("initialized s3wal log has no state record".to_owned())
        })?;
        let collection = retained.is_some();
        // Collection materializes replacement shards while applying its exact
        // retained set, so fence orphan GC before the first such upload.
        let mut checkpoint_lease = if collection {
            Some(self.object_shards.acquire_checkpoint_barrier().await?)
        } else {
            None
        };
        let outcome = async {
            let mut delta = (!collection).then(|| StateDelta::for_mutation(expected, &mutation));
            let (next, result) = apply_mutation(
                &self.object_shards,
                current,
                mutation,
                retained,
                delta.as_mut(),
            )
            .await?;
            if let Some(delta) = &mut delta {
                delta.revision = result.revision;
            }
            let intent = match delta {
                Some(delta) => CommitIntent::Delta(delta),
                None => CommitIntent::Collection,
            };
            let mut plan = self
                .plan_append(&mut view, next, &intent, &mut checkpoint_lease)
                .await?;
            #[cfg(test)]
            if plan.delta_base.is_none()
                && let Some(pause) = &self.checkpoint_pause
            {
                pause.reached.notify_one();
                pause.resume.notified().await;
            }
            for attempt in 0..MAX_COMMIT_CONTENTION_ATTEMPTS {
                match self
                    .writer
                    .append_with_options_outcome(
                        plan.record.clone(),
                        Some(
                            s3wal::AppendOptions::default()
                                .with_required_fragment_start(plan.required_position),
                        ),
                    )
                    .await
                {
                    Ok(s3wal::AppendOutcome::Committed(_)) => {
                        tracing::debug!(attempt = attempt + 1, "s3wal append committed");
                        self.record_successful_append();
                        let manifest_and_witness = self
                            .writer
                            .manifest_and_witness()
                            .await
                            .map_err(s3wal_error)?;
                        manifest_and_witness.manifest.scrub().map_err(|error| {
                            MetadataError::Corruption(format!(
                                "invalid s3wal manifest after commit: {error}"
                            ))
                        })?;
                        // The record landed at the position required by its
                        // plan, which is also the base of a new checkpoint.
                        let (base_position, tail_deltas) = match plan.delta_base {
                            Some(base_position) => (base_position, plan.tail_deltas),
                            None => (plan.required_position, Vec::new()),
                        };
                        self.cache_loaded(LoadedState {
                            state: Some(plan.state),
                            next_write_position: manifest_and_witness
                                .manifest
                                .next_write_timestamp(),
                            manifest_and_witness,
                            checkpoint_bytes: plan.checkpoint_bytes,
                            base_position: Some(base_position),
                            tail_deltas,
                        })?;
                        return Ok(result);
                    }
                    Ok(s3wal::AppendOutcome::Contended(contention)) => {
                        match contention {
                            s3wal::AppendContention::Indeterminate => tracing::warn!(
                                attempt = attempt + 1,
                                ?contention,
                                "reconciling s3wal append contention"
                            ),
                            _ => tracing::debug!(
                                attempt = attempt + 1,
                                ?contention,
                                "reconciling s3wal append contention"
                            ),
                        }
                        let Some(reloaded) = reconcile_contention(
                            self,
                            expected,
                            result.revision,
                            checkpoint_lease.as_ref(),
                            contention,
                            plan.required_position,
                            &plan.record,
                        )
                        .await?
                        else {
                            return Ok(result);
                        };
                        if !view.describes_same_log(&reloaded) {
                            // An append kept the revision but moved the log,
                            // typically a WAL collection's checkpoint. The
                            // record and the view it would cache belong to
                            // the old log: a delta names a checkpoint that
                            // collection deletes, and a checkpoint would be
                            // cached at a position it no longer lands at.
                            let (admitted, read_pin) =
                                self.admit_loaded(expected, reloaded).await?;
                            read_pins.extend(read_pin);
                            view = admitted;
                            let next = match &intent {
                                // Replay the delta exactly as loading this
                                // log will, so the cache matches a reload.
                                CommitIntent::Delta(delta) => {
                                    let mut state = view.state.take().ok_or_else(|| {
                                        MetadataError::Corruption(
                                            "initialized s3wal log has no state record".to_owned(),
                                        )
                                    })?;
                                    apply_delta(&self.object_shards, &mut state, delta).await?;
                                    state
                                }
                                // A collection's checkpoint is its whole state
                                // and names no earlier record.
                                CommitIntent::Collection => plan.state,
                            };
                            plan = self
                                .plan_append(&mut view, next, &intent, &mut checkpoint_lease)
                                .await?;
                        }
                        let delay_ms = 1_u64 << attempt.min(6);
                        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                    }
                    Err(error) => return Err(s3wal_error(error)),
                }
            }
            Err(MetadataError::Transient(format!(
                "s3wal commit remained contended after {MAX_COMMIT_CONTENTION_ATTEMPTS} attempts"
            )))
        }
        .await;
        if let Some(lease) = &checkpoint_lease {
            // A durable commit must not be reported as failed merely because
            // releasing its maintenance barrier failed. The next GC can
            // forcibly fence and clear an abandoned lease.
            let _ = self.object_shards.release_barrier(lease).await;
        }
        outcome
    }

    /// Pin the shards `loaded` references and confirm its manifest is still
    /// current, reloading until both hold. A cached or reloaded view is only a
    /// hint until then: collection deletes the shards of a superseded
    /// checkpoint. A view referencing no shards has nothing to protect and is
    /// admitted as is; an append built on it still requires the exact position
    /// the view ends at, and is rebuilt if the log moved.
    async fn admit_loaded(
        &self,
        expected: RepositoryRevision,
        mut loaded: LoadedState,
    ) -> Result<(LoadedState, Option<super::DataPinLease>), MetadataError> {
        for _ in 0..MAX_COMMIT_CONTENTION_ATTEMPTS {
            let state = loaded.state.as_ref().ok_or_else(|| {
                MetadataError::Corruption("initialized s3wal log has no state record".into())
            })?;
            if state.revision != expected {
                return Err(MetadataError::StaleRevision {
                    expected,
                    actual: state.revision,
                });
            }
            let pin = match self.pin_state_shards(state).await {
                Ok(pin) => pin,
                Err(error) => {
                    if matches!(
                        self.manifest_is_current(
                            &self.reader().await?,
                            &loaded.manifest_and_witness
                        )
                        .await,
                        Ok(false)
                    ) {
                        loaded = self.load_state_at_manifest().await?;
                        continue;
                    }
                    return Err(error);
                }
            };
            if pin.is_none()
                || self
                    .manifest_is_current(&self.reader().await?, &loaded.manifest_and_witness)
                    .await?
            {
                return Ok((loaded, pin));
            }
            drop(pin);
            loaded = self.load_state_at_manifest().await?;
        }
        Err(MetadataError::Transient(
            "metadata changed during commit shard admission".into(),
        ))
    }

    /// Build the physical append for this intent against the admitted view.
    /// A collection always starts a new checkpoint without the prior tail.
    async fn plan_append(
        &self,
        view: &mut LoadedState,
        next: StateData,
        intent: &CommitIntent,
        checkpoint_lease: &mut Option<super::s3wal_shard::ShardBarrierLease>,
    ) -> Result<PlannedAppend, MetadataError> {
        // Collection is an exact replacement and must not retain or republish
        // pre-collection additions from the old cumulative tail.
        let base_position = view.base_position()?;
        let tail_deltas = take_commit_tail(&mut view.tail_deltas, intent.delta().cloned());
        if let Some(delta_record) = encode_commit_delta(base_position, &tail_deltas) {
            return Ok(PlannedAppend {
                required_position: view.next_write_position,
                record: delta_record,
                state: next,
                tail_deltas,
                delta_base: Some(base_position),
                checkpoint_bytes: view.checkpoint_bytes,
            });
        }
        if checkpoint_lease.is_none() {
            *checkpoint_lease = Some(self.object_shards.acquire_checkpoint_barrier().await?);
        }
        let state = compact_state_objects(&self.object_shards, &next).await?;
        let record = encode_state(&state)?;
        Ok(PlannedAppend {
            required_position: view.next_write_position,
            checkpoint_bytes: record.len() as u64,
            record,
            state,
            tail_deltas,
            delta_base: None,
        })
    }
}

/// Reload after any contended append. `None` confirms this commit landed;
/// `Some` is the unchanged logical revision on which a retry may be planned.
/// A conflicting revision or lost checkpoint barrier prevents retry.
async fn reconcile_contention(
    store: &S3WalMetadataStore,
    expected: RepositoryRevision,
    committed: RepositoryRevision,
    checkpoint_lease: Option<&super::s3wal_shard::ShardBarrierLease>,
    contention: s3wal::AppendContention,
    position: s3wal::LogPosition,
    record: &[u8],
) -> Result<Option<LoadedState>, MetadataError> {
    use s3wal::AppendContention::{Durable, Indeterminate, Retryable};

    // A transient error while resolving a possible publication must not
    // turn into permission to resubmit the mutation.
    let uncertain = |error: MetadataError| match error {
        MetadataError::Corruption(_) => error,
        _ if contention == Retryable => error,
        _ => MetadataError::Backend(format!("could not verify s3wal commit: {error}")),
    };
    let loaded = store.load_state_at_manifest().await.map_err(uncertain)?;
    let actual = loaded
        .state
        .as_ref()
        .ok_or_else(|| {
            MetadataError::Corruption("s3wal contention left no state record".to_owned())
        })?
        .revision;
    // Another writer may already have extended this commit. The required
    // start fixes its only possible slot. Both record formats encode the
    // fresh revision, so an identical mutation by a rival is distinguishable.
    let published = if actual == committed {
        true
    } else if contention == Retryable {
        false
    } else {
        let manifest = &loaded.manifest_and_witness.manifest;
        if position < manifest.oldest_timestamp() || position >= loaded.next_write_position {
            return Err(MetadataError::Backend(
                "s3wal commit position is unavailable for reconciliation".into(),
            ));
        }
        let reader = store.reader().await.map_err(uncertain)?;
        let observed = store
            .read_record_at(&reader, manifest, position)
            .await
            .map_err(uncertain)?;
        match contention {
            Durable if observed != record => {
                return Err(MetadataError::Backend(
                    "durable s3wal commit disagrees with the retained record".into(),
                ));
            }
            Indeterminate if observed != record && actual == expected => {
                return Err(MetadataError::Backend(
                    "s3wal could not confirm the commit after a maintenance fence".into(),
                ));
            }
            _ => observed == record,
        }
    };
    if published {
        store.cache_loaded(loaded)?;
        store.record_successful_append();
        return Ok(None);
    }
    if actual != expected {
        return Err(MetadataError::StaleRevision { expected, actual });
    }
    if let Some(lease) = checkpoint_lease
        && !store.object_shards.owns_barrier(lease).await?
    {
        return Err(MetadataError::Transient(
            "logical checkpoint publication was fenced by maintenance".to_owned(),
        ));
    }
    Ok(Some(loaded))
}

fn next_generation(generation: u64) -> Result<u64, MetadataError> {
    generation
        .checked_add(1)
        .ok_or_else(|| MetadataError::Backend("metadata generation exhausted".into()))
}

async fn apply_delta(
    shards: &ObjectShardStorage,
    state: &mut StateData,
    delta: &StateDelta,
) -> Result<(), MetadataError> {
    if state.revision != delta.expected || delta.revision == delta.expected {
        return Err(MetadataError::Corruption(
            "s3wal delta revision chain is invalid".to_owned(),
        ));
    }
    let generation = next_generation(state.generation)?;
    for records in delta.objects.chunks(OBJECT_LOOKUP_BATCH) {
        let found = lookup_insertions(shards, state, records.iter()).await;
        for (record, prefetched) in records.iter().zip(found.into_results()) {
            state
                .insert_object(Cow::Borrowed(record), prefetched?, generation)
                .map_err(|key| {
                    MetadataError::Corruption(format!("s3wal delta changes immutable object {key}"))
                })?;
        }
    }
    let mut roots = apply_root_changes(shards, state, delta.roots.iter().cloned()).await?;

    // Existing witnesses are visible to the walk through the state lookup.
    let mut newly_validated = BTreeSet::new();
    for keys in delta.validated.chunks(OBJECT_LOOKUP_BATCH) {
        let witnesses = lookup_checked_closure_witnesses(shards, state, keys)
            .await
            .into_results();
        for (key, witness) in keys.iter().zip(witnesses) {
            let Some(CheckedClosureWitness { witness }) = witness? else {
                return Err(MetadataError::Corruption(format!(
                    "s3wal delta validates missing object {key}"
                )));
            };
            if witness == ClosureWitness::Absent {
                newly_validated.insert(key.clone());
            }
        }
    }
    // The checked witness lookup already established presence and structure.
    roots
        .newly_named
        .retain(|key| !newly_validated.contains(key));
    validate_root_closures_sharded(shards, state, &roots.newly_named, &newly_validated)
        .await
        .map_err(|error| {
            MetadataError::Corruption(format!("invalid s3wal delta closure: {error}"))
        })?;
    state.validated.extend(newly_validated);
    if let Some(payload_catalog) = &delta.payload_catalog {
        if payload_catalog.is_empty() || payload_catalog.len() > MAX_PAYLOAD_CATALOG_BYTES {
            return Err(MetadataError::Corruption(
                "s3wal delta has an invalid payload catalog".to_owned(),
            ));
        }
        state.payload_catalog.clone_from(payload_catalog);
    }
    state.revision = delta.revision;
    state.generation = generation;
    Ok(())
}

async fn apply_mutation(
    shards: &ObjectShardStorage,
    mut state: StateData,
    mutation: MetadataMutation,
    retained: Option<Arc<dyn RetainedObjects>>,
    mut delta: Option<&mut StateDelta>,
) -> Result<(StateData, CommitResult), MetadataError> {
    mutation.reject_mixed_collection()?;
    state.generation = next_generation(state.generation)?;
    let mut result = CommitResult {
        revision: fresh_revision(Some(state.revision))?,
        objects_inserted: 0,
        objects_removed: 0,
        roots_changed: 0,
    };
    if let Some(retained) = retained {
        result.objects_removed =
            collect_retained_objects(shards, &mut state, retained.as_ref()).await?;
    } else {
        result.objects_inserted =
            insert_mutation_objects(shards, &mut state, mutation.objects, delta.as_deref_mut())
                .await?;
        let roots = apply_root_changes(shards, &mut state, mutation.roots.into_values()).await?;
        result.roots_changed = roots.changed;

        record_closure_witnesses(
            shards,
            &mut state,
            roots.newly_named,
            mutation.validated_closures.into_iter().collect(),
            delta,
        )
        .await?;
    }
    if let Some(payload_catalog) = mutation.payload_catalog {
        if payload_catalog.is_empty() {
            return Err(MetadataError::Corruption(
                "payload catalog must not be empty".to_owned(),
            ));
        }
        if payload_catalog.len() > MAX_PAYLOAD_CATALOG_BYTES {
            return Err(MetadataError::Corruption(format!(
                "payload catalog has {} bytes, limit is {MAX_PAYLOAD_CATALOG_BYTES}",
                payload_catalog.len()
            )));
        }
        state.payload_catalog = payload_catalog;
    }
    state.revision = result.revision;
    Ok((state, result))
}

#[derive(Default)]
struct AppliedRootChanges {
    changed: usize,
    newly_named: Vec<ObjectKey>,
}

async fn apply_root_changes(
    shards: &ObjectShardStorage,
    state: &mut StateData,
    changes: impl Iterator<Item = RootChange>,
) -> Result<AppliedRootChanges, MetadataError> {
    let mut applied = AppliedRootChanges::default();
    for change in changes {
        let previous = lookup_state_root(shards, state, change.name()).await?;
        match change {
            RootChange::Set { name, target } => {
                if previous.as_ref() != Some(&target) {
                    applied.changed += 1;
                    if previous.is_none() {
                        state.root_count = state.root_count.saturating_add(1);
                    }
                    state.roots.insert(name, Some(target.clone()));
                }
                applied.newly_named.push(target);
            }
            RootChange::Remove { name } => {
                if previous.is_some() {
                    applied.changed += 1;
                    state.root_count = state.root_count.saturating_sub(1);
                    state.roots.insert(name, None);
                }
            }
        }
    }
    Ok(applied)
}

async fn collect_dense_retained_shards(
    shards: &ObjectShardStorage,
    state: &StateData,
    retained: &dyn RetainedObjects,
) -> Result<StateShardMap, MetadataError> {
    debug_assert!(state.objects.is_empty());
    debug_assert!(state.validated.is_empty());
    let mut map = StateShardMap {
        roots: state.base_objects.roots.clone(),
        root_count: state.base_objects.root_count,
        ..StateShardMap::default()
    };
    let mut pager = RetainedPager::new(retained);
    let mut next_retained = pager.next().await?;
    for reference in &state.base_objects.objects {
        let entries = shards.read(reference).await?;
        let base_entries = entries.len();
        let mut kept = Vec::with_capacity(base_entries);
        for stored in entries {
            if next_retained
                .as_ref()
                .is_some_and(|key| key < stored.record.key())
            {
                return Err(MetadataError::InvalidRetainedSet(format!(
                    "unknown retained key {}",
                    next_retained.as_ref().expect("checked retained key")
                )));
            }
            if next_retained.as_ref() == Some(stored.record.key()) {
                validate_retained_links(retained, &stored.record).await?;
                kept.push(stored);
                next_retained = pager.next().await?;
            }
        }
        if kept.len() == base_entries {
            append_object_shard_reference(&mut map, reference.clone());
        } else if !kept.is_empty() {
            let shard = encode_object_shard(&kept).map_err(|error| {
                MetadataError::Corruption(format!("encode retained logical object shard: {error}"))
            })?;
            shards.put(&shard).await?;
            append_object_shard_reference(&mut map, shard.reference);
        }
    }
    if let Some(key) = next_retained {
        return Err(MetadataError::InvalidRetainedSet(format!(
            "unknown retained key {key}"
        )));
    }
    pager.validate_count()?;
    Ok(map)
}

async fn collect_retained_objects(
    shards: &ObjectShardStorage,
    state: &mut StateData,
    retained: &dyn RetainedObjects,
) -> Result<usize, MetadataError> {
    let previous = state
        .base_objects
        .object_count
        .saturating_add(state.objects.len() as u64);
    let retained_count = retained.len() as u64;
    let dense = state.base_objects.object_count > 0 && retained_count >= previous.div_ceil(2);
    if dense {
        *state = compact_state_objects(shards, state).await?;
    }

    let mut roots = S3WalSnapshot {
        state: Arc::new(state.clone()),
        shards: shards.clone(),
    }
    .roots();
    while let Some(root) = roots.try_next().await? {
        if !retained.contains(root.target()).await? {
            return Err(MetadataError::InvalidRetainedSet(format!(
                "root target {} is not retained",
                root.target()
            )));
        }
    }
    let map = if dense {
        collect_dense_retained_shards(shards, state, retained).await?
    } else {
        collect_sparse_retained_shards(shards, state, retained).await?
    };
    state.base_objects = Arc::new(map);
    state.objects.clear();
    state.birth_generations.clear();
    state.validated.clear();
    Ok(usize::try_from(previous.saturating_sub(retained_count)).unwrap_or(usize::MAX))
}

async fn collect_sparse_retained_shards(
    shards: &ObjectShardStorage,
    state: &StateData,
    retained: &dyn RetainedObjects,
) -> Result<StateShardMap, MetadataError> {
    let mut map = StateShardMap::default();
    let mut pending = Vec::new();
    let mut pending_bytes = 0_u64;
    let mut pager = RetainedPager::new(retained);
    loop {
        let page = pager.next_page().await?;
        if page.is_empty() {
            break;
        }
        let mut remaining = page.as_slice();
        while !remaining.is_empty() {
            let keys = ObjectLookupBudget::COLLECTION
                .group(state, remaining.iter())
                .collect::<Vec<_>>();
            remaining = &remaining[keys.len()..];
            let found = lookup_required::<StoredObject>(shards, state, &keys)
                .await
                .into_results();
            for (key, stored) in keys.into_iter().zip(found) {
                let stored = stored?.ok_or_else(|| {
                    MetadataError::InvalidRetainedSet(format!("unknown retained key {key}"))
                })?;
                validate_retained_links(retained, &stored.record).await?;
                push_object_shard_entry(shards, &mut map, &mut pending, &mut pending_bytes, stored)
                    .await?;
            }
        }
    }
    pager.validate_count()?;
    flush_object_shard(shards, &mut map, &mut pending).await?;
    map.roots.clone_from(&state.base_objects.roots);
    map.root_count = state.base_objects.root_count;
    Ok(map)
}

async fn insert_mutation_objects(
    shards: &ObjectShardStorage,
    state: &mut StateData,
    objects: Vec<crate::VerifiedObject>,
    mut delta: Option<&mut StateDelta>,
) -> Result<usize, MetadataError> {
    let mut inserted = 0;
    let mut objects = objects.into_iter();
    while objects.len() != 0 {
        let records = objects
            .as_slice()
            .iter()
            .take(OBJECT_LOOKUP_BATCH)
            .map(crate::VerifiedObject::record);
        let found = lookup_insertions(shards, state, records).await;
        for (verified, prefetched) in objects
            .by_ref()
            .take(OBJECT_LOOKUP_BATCH)
            .zip(found.into_results())
        {
            let record = Cow::Owned(verified.into_record());
            if let ObjectInsertion::Inserted(record) = state
                .insert_object(record, prefetched?, state.generation)
                .map_err(MetadataError::ImmutableConflict)?
            {
                if let Some(delta) = delta.as_deref_mut() {
                    delta.objects.push(record.clone());
                }
                inserted += 1;
            }
        }
    }
    if let Some(delta) = delta {
        delta
            .objects
            .sort_by(|left, right| left.key().cmp(right.key()));
    }
    Ok(inserted)
}

async fn lookup_checked_closure_witnesses(
    shards: &ObjectShardStorage,
    state: &StateData,
    keys: &[ObjectKey],
) -> LookupBatch<CheckedClosureWitness> {
    let refs = keys.iter().collect::<Vec<_>>();
    lookup_required::<CheckedClosureWitness>(shards, state, &refs).await
}

async fn record_closure_witnesses(
    shards: &ObjectShardStorage,
    state: &mut StateData,
    mut named: Vec<ObjectKey>,
    mut newly_validated: BTreeSet<ObjectKey>,
    mut delta: Option<&mut StateDelta>,
) -> Result<(), MetadataError> {
    // When every root carries a new proof, checking the selected records
    // also settles the walk. Check distinct roots in FIFO order before any
    // other witnesses so the same missing or corrupt root wins.
    if named.iter().all(|key| newly_validated.contains(key)) {
        named.retain(|key| newly_validated.remove(key));
    } else {
        validate_root_closures_sharded(shards, state, &named, &newly_validated).await?;
        named.clear();
    }
    let mut witnesses = named.into_iter().chain(newly_validated).peekable();
    while witnesses.peek().is_some() {
        let keys = witnesses
            .by_ref()
            .take(OBJECT_LOOKUP_BATCH)
            .collect::<Vec<_>>();
        let found = lookup_checked_closure_witnesses(shards, state, &keys)
            .await
            .into_results();
        for (key, witness) in keys.into_iter().zip(found) {
            let Some(CheckedClosureWitness { witness }) = witness? else {
                return Err(MetadataError::MissingObject {
                    missing: key,
                    from: None,
                });
            };
            if witness == ClosureWitness::Absent {
                if let Some(delta) = delta.as_deref_mut() {
                    delta.validated.push(key.clone());
                }
                state.validated.insert(key);
            }
        }
    }
    if let Some(delta) = delta {
        delta.validated.sort_unstable();
    }
    Ok(())
}

struct RetainedPager<'a> {
    source: &'a dyn RetainedObjects,
    page: std::vec::IntoIter<ObjectKey>,
    after: Option<ObjectKey>,
    yielded: usize,
}

impl<'a> RetainedPager<'a> {
    fn new(source: &'a dyn RetainedObjects) -> Self {
        Self {
            source,
            page: Default::default(),
            after: None,
            yielded: 0,
        }
    }

    async fn next(&mut self) -> Result<Option<ObjectKey>, MetadataError> {
        if let Some(key) = self.page.next() {
            return Ok(Some(key));
        }
        self.page = self.next_page().await?.into_iter();
        Ok(self.page.next())
    }

    async fn next_page(&mut self) -> Result<Vec<ObjectKey>, MetadataError> {
        let page = self.source.page(self.after.clone(), RETAINED_PAGE).await?;
        validate_retained_page(self.after.as_ref(), &page)?;
        if let Some(last) = page.last() {
            self.after = Some(last.clone());
        }
        self.yielded = self.yielded.saturating_add(page.len());
        Ok(page)
    }

    fn validate_count(&self) -> Result<(), MetadataError> {
        if self.yielded != self.source.len() {
            return Err(MetadataError::InvalidRetainedSet(format!(
                "retained source declared {} keys but yielded {}",
                self.source.len(),
                self.yielded
            )));
        }
        Ok(())
    }
}

async fn validate_retained_links(
    retained: &dyn RetainedObjects,
    record: &ObjectRecord,
) -> Result<(), MetadataError> {
    for link in record.links() {
        if !retained.contains(link).await? {
            return Err(MetadataError::InvalidRetainedSet(format!(
                "retained object {} links to omitted {link}",
                record.key()
            )));
        }
    }
    Ok(())
}

fn validate_retained_page(
    after: Option<&ObjectKey>,
    page: &[ObjectKey],
) -> Result<(), MetadataError> {
    if page.len() > RETAINED_PAGE
        || page.windows(2).any(|pair| pair[0] >= pair[1])
        || after.is_some_and(|previous| page.first().is_some_and(|first| first <= previous))
    {
        return Err(MetadataError::InvalidRetainedSet(
            "retained source did not return a canonical ordered page".to_owned(),
        ));
    }
    Ok(())
}

#[cfg(test)]
async fn lookup_state_object(
    shards: &ObjectShardStorage,
    state: &StateData,
    key: &ObjectKey,
) -> Result<Option<StoredObject>, MetadataError> {
    if let Some(record) = state.objects.get(key) {
        return state.overlay_object(record).map(Some);
    }
    let found = shards
        .lookup::<StoredObject>(state.base_objects.as_ref(), key)
        .await?;
    Ok(found.map(|stored| stored.with_witness(state.witness(key))))
}

/// Bound internal full-record lookups by the distinct checkpoint shards
/// they touch. A single shard can exceed the budget on its own.
#[derive(Clone, Copy)]
struct ObjectLookupBudget {
    max_keys: usize,
    max_shard_bytes: u64,
}

impl ObjectLookupBudget {
    const STANDARD: Self = Self {
        max_keys: OBJECT_LOOKUP_BATCH,
        max_shard_bytes: 2 * DEFAULT_OBJECT_SHARD_TARGET_BYTES,
    };
    const COLLECTION: Self = Self {
        max_keys: RETAINED_PAGE,
        ..Self::STANDARD
    };

    fn group<'a>(
        self,
        state: &StateData,
        keys: impl Iterator<Item = &'a ObjectKey>,
    ) -> impl Iterator<Item = &'a ObjectKey> {
        let max_shard_bytes = self.max_shard_bytes;
        #[cfg(test)]
        let max_shard_bytes = LOOKUP_BUDGET_BYTES
            .try_with(|&bytes| bytes)
            .unwrap_or(max_shard_bytes);
        let mut remaining = max_shard_bytes;
        let mut current: Option<&ObjectShardRef> = None;
        let mut previous = BTreeSet::new();
        keys.take(self.max_keys).take_while(move |&key| {
            // Stay allocation-free for a run of keys in one shard.
            if state.base_objects.objects.len() <= 1
                || current.is_some_and(|shard| &shard.first <= key && key <= &shard.last)
            {
                return true;
            }
            let Some(shard) = state.base_objects.object_shard(key) else {
                return true;
            };
            if previous.contains(&shard.first) || state.objects.contains_key(key) {
                return true;
            }
            if let Some(last) = current.replace(shard) {
                if shard.encoded_bytes > remaining {
                    return false;
                }
                previous.insert(&last.first);
            }
            remaining = remaining.saturating_sub(shard.encoded_bytes);
            true
        })
    }
}

/// Whether the caller requires every key in a scattered lookup.
#[derive(Clone, Copy, PartialEq, Eq)]
enum MissingKeyPolicy {
    Continue,
    Stop,
}

/// A key absent from the in-memory state, to be resolved from the
/// checkpoint's object shards into slot `slot` of a batch result.
struct PendingLookup<'a> {
    /// The key's position in the caller's input, and so in the result.
    slot: usize,
    key: &'a ObjectKey,
}

/// Reduce each record to a comparison before releasing its group. Apply
/// insertions in input order so duplicates see earlier inserts in the overlay.
async fn lookup_insertions<'a>(
    shards: &ObjectShardStorage,
    state: &StateData,
    records: impl Iterator<Item = &'a ObjectRecord> + Clone,
) -> LookupBatch<RecordMatch> {
    let keys = records.clone().map(ObjectRecord::key).collect::<Vec<_>>();
    if ObjectLookupBudget::STANDARD
        .group(state, keys.iter().copied())
        .count()
        == keys.len()
    {
        let batch = lookup_state_objects::<ObjectRecord>(shards, state, &keys).await;
        return LookupBatch {
            entries: batch
                .entries
                .into_iter()
                .zip(records)
                .map(|(entry, record)| {
                    entry.map(|existing| RecordMatch::compare(&existing, record))
                })
                .collect(),
            error: batch.error,
        };
    }
    let records = records.collect::<Vec<_>>();
    lookup_scattered(
        shards,
        state,
        &keys,
        MissingKeyPolicy::Continue,
        |slot, existing: ObjectRecord| RecordMatch::compare(&existing, records[slot]),
    )
    .await
}

/// Look up `pending` in the checkpoint's object shards, returning one result
/// per lookup, in order.
async fn lookup_pending<P: Projection>(
    shards: &ObjectShardStorage,
    map: &StateShardMap,
    pending: &[PendingLookup<'_>],
) -> LookupBatch<P> {
    let keys = pending.iter().map(|lookup| lookup.key).collect::<Vec<_>>();
    shards.lookup_batch(map, &keys).await
}

/// Callers reject the first missing key. Stop routing at the first known
/// miss, even if earlier keys still need to be checked against a shard.
async fn lookup_required<P: StateProjection>(
    shards: &ObjectShardStorage,
    state: &StateData,
    keys: &[&ObjectKey],
) -> LookupBatch<P> {
    let count = required_prefix(state, keys);
    let mut batch = lookup_state_objects::<P>(shards, state, &keys[..count]).await;
    if count < keys.len() && batch.error.is_none() {
        batch.entries.push(None);
    }
    batch
}

/// Group an oversized window by shard, then process each group in input
/// order. Only projected results survive across groups. A failure
/// shortens the remaining work to the original input prefix.
async fn lookup_scattered<P: StateProjection, T: Clone>(
    shards: &ObjectShardStorage,
    state: &StateData,
    keys: &[&ObjectKey],
    missing: MissingKeyPolicy,
    mut project: impl FnMut(usize, P) -> T,
) -> LookupBatch<T> {
    let mut slots = (0..keys.len()).collect::<Vec<_>>();
    if !keys.is_sorted() {
        slots.sort_unstable_by_key(|&slot| keys[slot]);
        // A scattered window often ends on the same shard the next one
        // would otherwise fetch last. Prefer that end only if the low
        // end is cold. Reversing two warm ends can split an aligned batch.
        if state.base_objects.objects.len() > 1
            && let Some(&last) = slots.last()
            && let Some(shard) = state.base_objects.object_shard(keys[last])
            && shards.is_cached(shard)
            && !state
                .base_objects
                .object_shard(keys[slots[0]])
                .is_some_and(|first| shards.is_cached(first))
        {
            slots.reverse();
        }
    }
    let mut remaining = slots.as_mut_slice();
    let mut result = LookupBatch::complete(vec![None; keys.len()]);
    while !remaining.is_empty() {
        let count = ObjectLookupBudget::STANDARD
            .group(state, remaining.iter().map(|&slot| keys[slot]))
            .count();
        let (group, rest) = remaining.split_at_mut(count);
        remaining = rest;
        group.sort_unstable();
        let group = &group[..group.partition_point(|&slot| slot < result.entries.len())];
        if group.is_empty() {
            continue;
        }
        let requested = group.iter().map(|&slot| keys[slot]).collect::<Vec<_>>();
        let found = lookup_state_objects::<P>(shards, state, &requested).await;
        for (&slot, entry) in group.iter().zip(found.into_results()) {
            match entry {
                Ok(Some(entry)) => {
                    result.entries[slot] = Some(project(slot, entry));
                    continue;
                }
                Ok(None) if missing == MissingKeyPolicy::Continue => continue,
                Ok(None) => result.missing_at(slot),
                Err(error) => result.fail_at(slot, error),
            }
            // Slots within this group are ordered. Other groups can
            // still contain earlier FIFO inputs.
            if slot == 0 {
                return result;
            }
            break;
        }
    }
    result
}

/// Select the same fields from overlay records as from checkpoint blocks.
/// A later witness can also apply to a record still in the checkpoint.
trait StateProjection: Projection {
    fn from_overlay(state: &StateData, record: &ObjectRecord) -> Result<Self, MetadataError>;
    fn merge_overlay(self, state: &StateData, key: &ObjectKey) -> Self;
}

impl StateProjection for ObjectRecord {
    fn from_overlay(_: &StateData, record: &ObjectRecord) -> Result<Self, MetadataError> {
        Ok(record.clone())
    }

    fn merge_overlay(self, _: &StateData, _: &ObjectKey) -> Self {
        self
    }
}

impl StateProjection for ClosureWitness {
    fn from_overlay(state: &StateData, record: &ObjectRecord) -> Result<Self, MetadataError> {
        Ok(state.witness(record.key()))
    }

    fn merge_overlay(self, state: &StateData, key: &ObjectKey) -> Self {
        self.merge(state.witness(key))
    }
}

impl StateProjection for CheckedClosureWitness {
    fn from_overlay(state: &StateData, record: &ObjectRecord) -> Result<Self, MetadataError> {
        Ok(Self {
            witness: state.witness(record.key()),
        })
    }

    fn merge_overlay(self, state: &StateData, key: &ObjectKey) -> Self {
        Self {
            witness: self.witness.merge(state.witness(key)),
        }
    }
}

impl StateProjection for WitnessedClosureRecord {
    fn from_overlay(state: &StateData, record: &ObjectRecord) -> Result<Self, MetadataError> {
        Ok(Self::new(record.clone(), state.witness(record.key())))
    }

    fn merge_overlay(self, state: &StateData, key: &ObjectKey) -> Self {
        let witness = self.witness().merge(state.witness(key));
        Self::new(self.into_record(), witness)
    }
}

impl StateProjection for StoredObject {
    fn from_overlay(state: &StateData, record: &ObjectRecord) -> Result<Self, MetadataError> {
        state.overlay_object(record)
    }

    fn merge_overlay(self, state: &StateData, key: &ObjectKey) -> Self {
        self.with_witness(state.witness(key))
    }
}

/// Return one result per key in input order, with the overlay taking precedence.
async fn lookup_state_objects<P: StateProjection>(
    shards: &ObjectShardStorage,
    state: &StateData,
    keys: &[&ObjectKey],
) -> LookupBatch<P> {
    if state.objects.is_empty() {
        let mut found = shards.lookup_batch::<P>(&state.base_objects, keys).await;
        if !state.validated.is_empty() {
            for (key, entry) in keys.iter().zip(&mut found.entries) {
                *entry = entry.take().map(|stored| stored.merge_overlay(state, key));
            }
        }
        return found;
    }
    let mut found = LookupBatch::complete(vec![None; keys.len()]);
    let mut pending = Vec::new();
    for (slot, key) in keys.iter().copied().enumerate() {
        match state.objects.get(key) {
            Some(record) => match P::from_overlay(state, record) {
                Ok(entry) => found.entries[slot] = Some(entry),
                Err(error) => {
                    found.fail_at(slot, error);
                    break;
                }
            },
            None => pending.push(PendingLookup { slot, key }),
        }
    }
    let stored = lookup_pending::<P>(shards, &state.base_objects, &pending).await;
    for (lookup, entry) in pending.iter().zip(stored.into_results()) {
        match entry {
            Ok(Some(stored)) => {
                found.entries[lookup.slot] = Some(stored.merge_overlay(state, lookup.key));
            }
            Ok(None) => {}
            Err(error) => {
                found.fail_at(lookup.slot, error);
            }
        }
    }
    found
}

/// Return one result per key in input order, looking keys up in bounded
/// batches of consecutive keys.
///
/// Every batch reads and verifies each block its keys fall in. Keys in caller
/// order scatter across a shard, so each batch of a wide request would verify
/// nearly every block again; in key order, a batch covers only the blocks of
/// its own key range.
async fn lookup_state_objects_in_key_order<P: StateProjection>(
    shards: &ObjectShardStorage,
    state: &StateData,
    keys: &[ObjectKey],
) -> Result<Vec<Option<P>>, MetadataError> {
    if keys.len() <= OBJECT_LOOKUP_BATCH {
        let keys = keys.iter().collect::<Vec<_>>();
        return lookup_state_objects(shards, state, &keys)
            .await
            .into_entries();
    }
    // Bound sorting scratch independently of the caller's result vector.
    // Group reads by key, but still select failures in original input order.
    let mut found = Vec::with_capacity(keys.len());
    for window in keys.chunks(OBJECT_LOOKUP_WINDOW) {
        let keys = window.iter().collect::<Vec<_>>();
        let batch = lookup_scattered(
            shards,
            state,
            &keys,
            MissingKeyPolicy::Continue,
            |_, stored: P| stored,
        )
        .await;
        found.extend(batch.into_entries()?);
    }
    Ok(found)
}

async fn lookup_state_root(
    shards: &ObjectShardStorage,
    state: &StateData,
    name: &RootName,
) -> Result<Option<ObjectKey>, MetadataError> {
    if let Some(target) = state.roots.get(name) {
        return Ok(target.clone());
    }
    shards.lookup_root(state.base_objects.as_ref(), name).await
}

fn required_prefix(state: &StateData, keys: &[&ObjectKey]) -> usize {
    keys.iter()
        .position(|key| {
            state.base_objects.object_shard(key).is_none() && !state.objects.contains_key(*key)
        })
        .unwrap_or(keys.len())
}

async fn validate_root_closures_sharded(
    shards: &ObjectShardStorage,
    state: &StateData,
    named: &[ObjectKey],
    newly_validated: &BTreeSet<ObjectKey>,
) -> Result<(), MetadataError> {
    let mut walk = ClosureWalk::new(named, newly_validated);
    loop {
        let keys = walk.queued().take(OBJECT_LOOKUP_BATCH).collect::<Vec<_>>();
        if keys.is_empty() {
            break;
        }
        let count = ObjectLookupBudget::STANDARD
            .group(state, keys.iter().copied())
            .count();
        if count == keys.len() || keys.is_sorted() {
            for found in lookup_required::<WitnessedClosureRecord>(shards, state, &keys[..count])
                .await
                .into_results()
            {
                walk.visit(found?.as_ref().map(WitnessedClosureRecord::visit))?;
            }
            continue;
        }

        // A child shared by many shards needs only its earliest FIFO parent.
        // BTreeMap iteration restores the canonical link order of each parent.
        let mut parents = BTreeMap::new();
        let known = required_prefix(state, &keys);
        let missing = known < keys.len();
        let found = lookup_scattered(
            shards,
            state,
            &keys[..known],
            MissingKeyPolicy::Stop,
            |slot, stored: WitnessedClosureRecord| {
                walk.stage_children(&mut parents, slot, stored.visit());
                stored.witness()
            },
        )
        .await;
        let mut children = vec![Vec::new(); known];
        for (link, parent) in parents {
            children[parent].push(link);
        }
        for (links, entry) in children.iter().zip(found.into_results()) {
            walk.visit(entry?.map(|witness| ClosureVisit { links, witness }))?;
        }
        if missing {
            walk.visit(None)?;
        }
    }
    Ok(())
}

async fn compact_state_objects(
    shards: &ObjectShardStorage,
    state: &StateData,
) -> Result<StateData, MetadataError> {
    let mut map = StateShardMap::default();
    compact_object_shards(shards, state, &mut map).await?;
    compact_root_shards(shards, state, &mut map).await?;
    let mut compacted = state.clone();
    compacted.base_objects = Arc::new(map);
    compacted.objects.clear();
    compacted.birth_generations.clear();
    compacted.validated.clear();
    compacted.roots.clear();
    Ok(compacted)
}

async fn compact_object_shards(
    shards: &ObjectShardStorage,
    state: &StateData,
    map: &mut StateShardMap,
) -> Result<(), MetadataError> {
    if state.objects.is_empty() && state.validated.is_empty() {
        map.objects.clone_from(&state.base_objects.objects);
        map.object_count = state.base_objects.object_count;
        map.validated_count = state.base_objects.validated_count;
        return Ok(());
    }

    let mut pending = Vec::new();
    let mut pending_bytes = 0_u64;
    let mut overlay = state.objects.values().peekable();
    for reference in &state.base_objects.objects {
        while overlay
            .peek()
            .is_some_and(|candidate| candidate.key() < &reference.first)
        {
            let record = overlay.next().expect("peeked object overlay");
            push_object_shard_entry(
                shards,
                map,
                &mut pending,
                &mut pending_bytes,
                state.overlay_object(record)?,
            )
            .await?;
        }
        flush_object_shard(shards, map, &mut pending).await?;
        pending_bytes = 0;

        let has_object_change = overlay
            .peek()
            .is_some_and(|candidate| candidate.key() <= &reference.last);
        let has_validation_change = state
            .validated
            .range(reference.first.clone()..=reference.last.clone())
            .next()
            .is_some();
        if !has_object_change && !has_validation_change {
            append_object_shard_reference(map, reference.clone());
            continue;
        }

        for stored in shards.read(reference).await? {
            while overlay
                .peek()
                .is_some_and(|candidate| candidate.key() < stored.record.key())
            {
                let record = overlay.next().expect("peeked object overlay");
                push_object_shard_entry(
                    shards,
                    map,
                    &mut pending,
                    &mut pending_bytes,
                    state.overlay_object(record)?,
                )
                .await?;
            }
            // An overlay record for a stored key keeps the stored birth
            // generation, and either side's witness validates it.
            let witness = state.witness(stored.record.key());
            let entry = if overlay
                .peek()
                .is_some_and(|candidate| candidate.key() == stored.record.key())
            {
                let record = overlay.next().expect("peeked object overlay").clone();
                StoredObject { record, ..stored }.with_witness(witness)
            } else {
                stored.with_witness(witness)
            };
            push_object_shard_entry(shards, map, &mut pending, &mut pending_bytes, entry).await?;
        }
        while overlay
            .peek()
            .is_some_and(|candidate| candidate.key() <= &reference.last)
        {
            let record = overlay.next().expect("peeked object overlay");
            push_object_shard_entry(
                shards,
                map,
                &mut pending,
                &mut pending_bytes,
                state.overlay_object(record)?,
            )
            .await?;
        }
        flush_object_shard(shards, map, &mut pending).await?;
        pending_bytes = 0;
    }
    for record in overlay {
        push_object_shard_entry(
            shards,
            map,
            &mut pending,
            &mut pending_bytes,
            state.overlay_object(record)?,
        )
        .await?;
    }
    flush_object_shard(shards, map, &mut pending).await
}

async fn compact_root_shards(
    shards: &ObjectShardStorage,
    state: &StateData,
    map: &mut StateShardMap,
) -> Result<(), MetadataError> {
    if state.roots.is_empty() {
        map.roots.clone_from(&state.base_objects.roots);
        map.root_count = state.base_objects.root_count;
        return Ok(());
    }

    let mut pending = Vec::new();
    let mut pending_bytes = 0_u64;
    let mut overlay = state.roots.iter().peekable();
    for reference in &state.base_objects.roots {
        while overlay
            .peek()
            .is_some_and(|(name, _)| *name < &reference.first)
        {
            let (name, target) = overlay.next().expect("peeked root overlay");
            if let Some(target) = target {
                push_root_shard_entry(
                    shards,
                    map,
                    &mut pending,
                    &mut pending_bytes,
                    RootRecord::new(name.clone(), target.clone()),
                )
                .await?;
            }
        }
        flush_root_shard(shards, map, &mut pending).await?;
        pending_bytes = 0;

        let affected = overlay
            .peek()
            .is_some_and(|(name, _)| *name <= &reference.last);
        if !affected {
            append_root_shard_reference(map, reference.clone());
            continue;
        }

        for root in shards.read_roots(reference).await? {
            while overlay.peek().is_some_and(|(name, _)| *name < root.name()) {
                let (name, target) = overlay.next().expect("peeked root overlay");
                if let Some(target) = target {
                    push_root_shard_entry(
                        shards,
                        map,
                        &mut pending,
                        &mut pending_bytes,
                        RootRecord::new(name.clone(), target.clone()),
                    )
                    .await?;
                }
            }
            if overlay.peek().is_some_and(|(name, _)| *name == root.name()) {
                let (name, target) = overlay.next().expect("peeked root overlay");
                if let Some(target) = target {
                    push_root_shard_entry(
                        shards,
                        map,
                        &mut pending,
                        &mut pending_bytes,
                        RootRecord::new(name.clone(), target.clone()),
                    )
                    .await?;
                }
            } else {
                push_root_shard_entry(shards, map, &mut pending, &mut pending_bytes, root).await?;
            }
        }
        while overlay
            .peek()
            .is_some_and(|(name, _)| *name <= &reference.last)
        {
            let (name, target) = overlay.next().expect("peeked root overlay");
            if let Some(target) = target {
                push_root_shard_entry(
                    shards,
                    map,
                    &mut pending,
                    &mut pending_bytes,
                    RootRecord::new(name.clone(), target.clone()),
                )
                .await?;
            }
        }
        flush_root_shard(shards, map, &mut pending).await?;
        pending_bytes = 0;
    }
    for (name, target) in overlay {
        if let Some(target) = target {
            push_root_shard_entry(
                shards,
                map,
                &mut pending,
                &mut pending_bytes,
                RootRecord::new(name.clone(), target.clone()),
            )
            .await?;
        }
    }
    flush_root_shard(shards, map, &mut pending).await
}

async fn push_object_shard_entry(
    shards: &ObjectShardStorage,
    map: &mut StateShardMap,
    pending: &mut Vec<StoredObject>,
    pending_bytes: &mut u64,
    entry: StoredObject,
) -> Result<(), MetadataError> {
    let encoded_bytes = entry.record.encode().len() as u64 + 17;
    if !pending.is_empty()
        && pending_bytes.saturating_add(encoded_bytes) > DEFAULT_OBJECT_SHARD_TARGET_BYTES
    {
        flush_object_shard(shards, map, pending).await?;
        *pending_bytes = 0;
    }
    *pending_bytes = pending_bytes.saturating_add(encoded_bytes);
    pending.push(entry);
    Ok(())
}

fn append_object_shard_reference(
    map: &mut StateShardMap,
    reference: super::s3wal_shard::ObjectShardRef,
) {
    map.object_count = map.object_count.saturating_add(reference.entries);
    map.validated_count = map.validated_count.saturating_add(reference.validated);
    map.objects.push(reference);
}

async fn flush_object_shard(
    shards: &ObjectShardStorage,
    map: &mut StateShardMap,
    pending: &mut Vec<StoredObject>,
) -> Result<(), MetadataError> {
    if pending.is_empty() {
        return Ok(());
    }
    let shard = encode_object_shard(pending).map_err(|error| {
        MetadataError::Corruption(format!("encode logical object shard: {error}"))
    })?;
    shards.put(&shard).await?;
    append_object_shard_reference(map, shard.reference);
    pending.clear();
    Ok(())
}

async fn push_root_shard_entry(
    shards: &ObjectShardStorage,
    map: &mut StateShardMap,
    pending: &mut Vec<RootRecord>,
    pending_bytes: &mut u64,
    entry: RootRecord,
) -> Result<(), MetadataError> {
    let encoded_bytes = entry.encode().len() as u64 + 8;
    if !pending.is_empty()
        && pending_bytes.saturating_add(encoded_bytes) > DEFAULT_ROOT_SHARD_TARGET_BYTES
    {
        flush_root_shard(shards, map, pending).await?;
        *pending_bytes = 0;
    }
    *pending_bytes = pending_bytes.saturating_add(encoded_bytes);
    pending.push(entry);
    Ok(())
}

fn append_root_shard_reference(
    map: &mut StateShardMap,
    reference: super::s3wal_shard::RootShardRef,
) {
    map.root_count = map.root_count.saturating_add(reference.entries);
    map.roots.push(reference);
}

async fn flush_root_shard(
    shards: &ObjectShardStorage,
    map: &mut StateShardMap,
    pending: &mut Vec<RootRecord>,
) -> Result<(), MetadataError> {
    if pending.is_empty() {
        return Ok(());
    }
    let shard = encode_root_shard(pending).map_err(|error| {
        MetadataError::Corruption(format!("encode logical root shard: {error}"))
    })?;
    shards.put_root(&shard).await?;
    append_root_shard_reference(map, shard.reference);
    pending.clear();
    Ok(())
}

/// Move the prior tail into an ordinary commit; collection starts a fresh tail.
fn take_commit_tail(tail: &mut Vec<StateDelta>, delta: Option<StateDelta>) -> Vec<StateDelta> {
    match delta {
        Some(delta) => {
            let mut tail = std::mem::take(tail);
            tail.push(delta);
            tail
        }
        None => Vec::new(),
    }
}

/// Only serialize tails that could be appended without a full checkpoint.
fn encode_commit_delta(
    base_position: s3wal::LogPosition,
    deltas: &[StateDelta],
) -> Option<Vec<u8>> {
    if deltas.is_empty() || deltas.len() > MAX_TAIL_DELTAS {
        return None;
    }
    let record = encode_delta_record(base_position, deltas);
    (record.len() <= MAX_DELTA_RECORD_BYTES).then_some(record)
}

fn encode_delta_record(base_position: s3wal::LogPosition, deltas: &[StateDelta]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(DELTA_MAGIC_V1);
    out.extend_from_slice(&base_position.offset().to_le_bytes());
    put_entries(&mut out, deltas.iter().map(encode_delta));
    out
}

fn encode_delta(delta: &StateDelta) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(delta.expected.as_bytes());
    out.extend_from_slice(delta.revision.as_bytes());
    put_entries(&mut out, delta.objects.iter().map(ObjectRecord::encode));
    put_entries(&mut out, delta.roots.iter().map(encode_root_change));
    put_entries(&mut out, delta.validated.iter().map(ObjectKey::encode));
    match &delta.payload_catalog {
        Some(catalog) => {
            out.push(1);
            out.extend_from_slice(&(catalog.len() as u64).to_le_bytes());
            out.extend_from_slice(catalog);
        }
        None => out.push(0),
    }
    out
}

fn encode_root_change(change: &RootChange) -> Vec<u8> {
    let mut out = Vec::new();
    match change {
        RootChange::Set { name, target } => {
            out.push(1);
            put_bytes(&mut out, name.as_str().as_bytes());
            put_bytes(&mut out, &target.encode());
        }
        RootChange::Remove { name } => {
            out.push(0);
            put_bytes(&mut out, name.as_str().as_bytes());
        }
    }
    out
}

fn decode_delta_record(
    bytes: &[u8],
) -> Result<(s3wal::LogPosition, Vec<StateDelta>), MetadataError> {
    if bytes.len() > MAX_DELTA_RECORD_BYTES {
        return Err(MetadataError::Corruption(format!(
            "s3wal delta record has {} bytes, limit is {MAX_DELTA_RECORD_BYTES}",
            bytes.len()
        )));
    }
    let mut input = Input::new(bytes);
    if input.take(DELTA_MAGIC_V1.len())? != DELTA_MAGIC_V1 {
        return Err(MetadataError::Corruption(
            "unknown s3wal delta record format".to_owned(),
        ));
    }
    let base_position = s3wal::LogPosition::from_offset(input.u64()?);
    let entries = input.entries()?;
    if entries.is_empty() || entries.len() > MAX_TAIL_DELTAS {
        return Err(MetadataError::Corruption(format!(
            "s3wal delta tail has {} entries, expected 1..={MAX_TAIL_DELTAS}",
            entries.len()
        )));
    }
    let deltas = entries
        .into_iter()
        .map(decode_delta)
        .collect::<Result<Vec<_>, _>>()?;
    input.finish()?;
    Ok((base_position, deltas))
}

fn decode_delta(bytes: &[u8]) -> Result<StateDelta, MetadataError> {
    let mut input = Input::new(bytes);
    let expected = RepositoryRevision::from_bytes(input.take(32)?.try_into().expect("exact width"));
    let revision = RepositoryRevision::from_bytes(input.take(32)?.try_into().expect("exact width"));
    let mut objects = Vec::new();
    let mut previous_object = None;
    for entry in input.entries()? {
        let record = ObjectRecord::decode(entry).map_err(|error| {
            MetadataError::Corruption(format!("invalid s3wal delta object record: {error}"))
        })?;
        if previous_object
            .as_ref()
            .is_some_and(|key| key >= record.key())
        {
            return Err(MetadataError::Corruption(
                "s3wal delta objects are not strictly ordered".to_owned(),
            ));
        }
        previous_object = Some(record.key().clone());
        objects.push(record);
    }
    let mut roots = Vec::new();
    let mut previous_root = None;
    for entry in input.entries()? {
        let change = decode_root_change(entry)?;
        if previous_root
            .as_ref()
            .is_some_and(|name: &RootName| name >= change.name())
        {
            return Err(MetadataError::Corruption(
                "s3wal delta root changes are not strictly ordered".to_owned(),
            ));
        }
        previous_root = Some(change.name().clone());
        roots.push(change);
    }
    let mut validated = Vec::new();
    for entry in input.entries()? {
        let key = ObjectKey::decode(entry).map_err(|error| {
            MetadataError::Corruption(format!("invalid s3wal delta validation key: {error}"))
        })?;
        if validated.last().is_some_and(|previous| previous >= &key) {
            return Err(MetadataError::Corruption(
                "s3wal delta validation keys are not strictly ordered".to_owned(),
            ));
        }
        validated.push(key);
    }
    let payload_catalog = match input.u8()? {
        0 => None,
        1 => {
            let len = usize::try_from(input.u64()?).map_err(|_| {
                MetadataError::Corruption("s3wal delta payload catalog is too large".to_owned())
            })?;
            if len == 0 || len > MAX_PAYLOAD_CATALOG_BYTES {
                return Err(MetadataError::Corruption(
                    "s3wal delta has an invalid payload catalog".to_owned(),
                ));
            }
            Some(input.take(len)?.to_vec())
        }
        _ => {
            return Err(MetadataError::Corruption(
                "s3wal delta has an invalid payload catalog tag".to_owned(),
            ));
        }
    };
    input.finish()?;
    Ok(StateDelta {
        expected,
        revision,
        objects,
        roots,
        validated,
        payload_catalog,
    })
}

fn decode_root_change(bytes: &[u8]) -> Result<RootChange, MetadataError> {
    let mut input = Input::new(bytes);
    let tag = input.u8()?;
    let name_bytes = input.bytes()?;
    let name = std::str::from_utf8(name_bytes)
        .map_err(|_| MetadataError::Corruption("s3wal delta root name is not UTF-8".to_owned()))?;
    let name = RootName::try_from(name)
        .map_err(|error| MetadataError::Corruption(format!("invalid s3wal delta root: {error}")))?;
    let change = match tag {
        0 => RootChange::Remove { name },
        1 => {
            let target = ObjectKey::decode(input.bytes()?).map_err(|error| {
                MetadataError::Corruption(format!("invalid s3wal delta root target: {error}"))
            })?;
            RootChange::Set { name, target }
        }
        _ => {
            return Err(MetadataError::Corruption(
                "s3wal delta has an invalid root-change tag".to_owned(),
            ));
        }
    };
    input.finish()?;
    Ok(change)
}

fn encode_state(state: &StateData) -> Result<Vec<u8>, MetadataError> {
    if !state.objects.is_empty()
        || !state.birth_generations.is_empty()
        || !state.validated.is_empty()
    {
        return Err(MetadataError::Corruption(
            "refusing to checkpoint an unmerged logical-state overlay".to_owned(),
        ));
    }
    let mut out = Vec::new();
    out.extend_from_slice(STATE_MAGIC_V4);
    out.extend_from_slice(state.revision.as_bytes());
    out.extend_from_slice(&state.generation.to_le_bytes());
    let map = encode_state_shard_map(state.base_objects.as_ref()).map_err(|error| {
        MetadataError::Corruption(format!("encode logical state shard map: {error}"))
    })?;
    put_bytes(&mut out, &map);
    out.extend_from_slice(&(state.payload_catalog.len() as u64).to_le_bytes());
    out.extend_from_slice(&state.payload_catalog);
    Ok(out)
}

fn put_entries(out: &mut Vec<u8>, entries: impl ExactSizeIterator<Item = Vec<u8>>) {
    out.extend_from_slice(&(entries.len() as u64).to_le_bytes());
    for entry in entries {
        out.extend_from_slice(&(entry.len() as u64).to_le_bytes());
        out.extend_from_slice(&entry);
    }
}

fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
    out.extend_from_slice(bytes);
}

fn decode_state(bytes: &[u8]) -> Result<StateData, MetadataError> {
    let mut input = Input::new(bytes);
    let magic = input.take(STATE_MAGIC_V3.len())?;
    if magic != STATE_MAGIC_V3 && magic != STATE_MAGIC_V4 {
        return Err(MetadataError::Corruption(
            "unknown s3wal state record format".to_owned(),
        ));
    }
    let revision = RepositoryRevision::from_bytes(input.take(32)?.try_into().expect("exact width"));
    let generation = if magic == STATE_MAGIC_V4 {
        input.u64()?
    } else {
        0
    };
    let base_objects = decode_state_shard_map(input.bytes()?).map_err(|error| {
        MetadataError::Corruption(format!("invalid logical state shard map: {error}"))
    })?;
    let len = usize::try_from(input.u64()?).map_err(|_| {
        MetadataError::Corruption("payload catalog length overflows usize".to_owned())
    })?;
    if len == 0 || len > MAX_PAYLOAD_CATALOG_BYTES {
        return Err(MetadataError::Corruption(format!(
            "payload catalog has invalid length {len}"
        )));
    }
    let payload_catalog = input.take(len)?.to_vec();
    input.finish()?;
    let root_count = base_objects.root_count;
    Ok(StateData {
        revision,
        generation,
        birth_generations: BTreeMap::new(),
        base_objects: Arc::new(base_objects),
        objects: BTreeMap::new(),
        roots: BTreeMap::new(),
        root_count,
        validated: BTreeSet::new(),
        payload_catalog,
    })
}

struct Input<'a> {
    reader: crate::binary::Reader<'a, MetadataError>,
}

impl<'a> Input<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self {
            reader: crate::binary::Reader::new(bytes, |error| {
                let message = match error {
                    crate::binary::ReadError::UnexpectedEof => "truncated s3wal state record",
                    crate::binary::ReadError::LengthOverflow => "s3wal byte string is too large",
                    crate::binary::ReadError::TrailingBytes => {
                        "trailing bytes in s3wal state record"
                    }
                };
                MetadataError::Corruption(message.to_owned())
            }),
        }
    }

    fn take(&mut self, len: usize) -> Result<&'a [u8], MetadataError> {
        self.reader.read(len)
    }

    fn u64(&mut self) -> Result<u64, MetadataError> {
        self.reader.read_u64()
    }

    fn u8(&mut self) -> Result<u8, MetadataError> {
        self.reader.read_u8()
    }

    fn bytes(&mut self) -> Result<&'a [u8], MetadataError> {
        self.reader.read_len_prefixed()
    }

    fn entries(&mut self) -> Result<Vec<&'a [u8]>, MetadataError> {
        let count = usize::try_from(self.u64()?).map_err(|_| {
            MetadataError::Corruption("s3wal state entry count overflows usize".to_owned())
        })?;
        if count > self.reader.remaining() / 8 {
            return Err(MetadataError::Corruption(
                "s3wal state entry count exceeds remaining bytes".to_owned(),
            ));
        }
        let mut entries = Vec::with_capacity(count);
        for _ in 0..count {
            let len = usize::try_from(self.u64()?).map_err(|_| {
                MetadataError::Corruption("s3wal state entry length overflows usize".to_owned())
            })?;
            entries.push(self.take(len)?);
        }
        Ok(entries)
    }

    fn finish(&self) -> Result<(), MetadataError> {
        self.reader.finish()
    }
}

fn s3wal_error(error: s3wal::Error) -> MetadataError {
    match error {
        s3wal::Error::Backoff | s3wal::Error::LogContentionRetry => {
            MetadataError::Transient(format!("s3wal: {error}"))
        }
        s3wal::Error::CorruptManifest(_)
        | s3wal::Error::CorruptFragment(_)
        | s3wal::Error::CorruptCursor(_)
        | s3wal::Error::CorruptGarbage(_)
        | s3wal::Error::ScrubError(_) => MetadataError::Corruption(format!("s3wal: {error}")),
        error => MetadataError::Backend(format!("s3wal: {error}")),
    }
}

#[cfg(test)]
#[path = "../../tests/support/rustfs/server.rs"]
mod rustfs_server;

#[cfg(test)]
mod tests {
    include!("s3wal/coordination_tests.rs");
    include!("s3wal/lookup_tests.rs");
    use super::*;
    use futures::TryStreamExt;
    use rustfs_server::Rustfs;
    use std::io::Cursor;
    use std::net::{TcpListener, UdpSocket};
    use std::sync::OnceLock;
    use std::time::Duration;

    // Reconcile a delayed acknowledgement after another handle has read
    // and extended the first writer's commit. No timing assumptions.
    #[tokio::test]
    async fn reconcile_published_record_behind_a_successor() {
        check_delayed_ack(0).await;
        check_delayed_ack(MAX_TAIL_DELTAS).await;
    }

    async fn check_delayed_ack(before: usize) {
        use s3wal::AppendContention::{Durable, Indeterminate, Retryable};

        let storage = Arc::new(object_store::memory::InMemory::new());
        let a = S3WalMetadataStore::open(storage.clone(), "casita/state", "first")
            .await
            .unwrap();
        let mut original = a.opened_snapshot().revision();
        for _ in 0..before {
            original = a
                .commit(&original, MetadataMutation::new())
                .await
                .unwrap()
                .revision;
        }
        let position = a
            .load_state_at_manifest()
            .await
            .unwrap()
            .next_write_position;
        let first = a
            .commit(&original, MetadataMutation::new())
            .await
            .unwrap()
            .revision;
        let view = a.load_state_at_manifest().await.unwrap();
        let record = a
            .read_record_at(
                &a.reader().await.unwrap(),
                &view.manifest_and_witness.manifest,
                position,
            )
            .await
            .unwrap();

        let b = S3WalMetadataStore::open(storage, "casita/state", "second")
            .await
            .unwrap();
        assert_eq!(b.opened_snapshot().revision(), first);
        let second = b
            .commit(&first, MetadataMutation::new())
            .await
            .unwrap()
            .revision;
        for kind in [Durable, Indeterminate] {
            let result =
                reconcile_contention(&a, original, first, None, kind, position, &record).await;
            assert!(matches!(result, Ok(None)), "lost acknowledgement: {kind:?}");
            assert_eq!(a.opened_snapshot().revision(), second);
        }

        // A different record at the same slot must never authorize success.
        let other = fresh_revision(Some(original)).unwrap();
        for kind in [Retryable, Indeterminate] {
            assert!(matches!(
                reconcile_contention(&a, original, other, None, kind, position, b"other").await,
                Err(MetadataError::StaleRevision { actual, .. }) if actual == second
            ));
        }
        assert!(matches!(
            reconcile_contention(&a, original, other, None, Durable, position, b"other").await,
            Err(MetadataError::Backend(_))
        ));

        // Removing the evidence must not turn an ambiguous write into a
        // retryable stale revision.
        b.collect_wal(Duration::ZERO).await.unwrap();
        let after = b.load_state_at_manifest().await.unwrap();
        assert!(after.manifest_and_witness.manifest.oldest_timestamp() > position);
        for kind in [Indeterminate, Durable] {
            assert!(matches!(
                reconcile_contention(&a, original, first, None, kind, position, &record).await,
                Err(MetadataError::Backend(_))
            ));
        }
    }

    async fn verified_blob(bytes: &[u8]) -> crate::VerifiedObject {
        use crate::format::{FormatLimits, FormatRegistry};

        let key = ObjectKey::blob(crate::BlobId::new(crate::Digest::hash(bytes)));
        let mut reader = Cursor::new(bytes.to_vec());
        FormatRegistry::builtin()
            .verify(
                &key,
                &mut reader as &mut dyn crate::PayloadReader,
                &FormatLimits::default(),
            )
            .await
            .unwrap()
    }

    async fn directory_with_missing_blob(missing: crate::BlobId) -> crate::VerifiedObject {
        use crate::format::{FormatLimits, FormatRegistry};
        use crate::{Directory, Node, PathComponent};

        let directory = Directory::try_from_iter([(
            PathComponent::try_from("missing").unwrap(),
            Node::File {
                digest: missing,
                size: 4,
                executable: false,
            },
        )])
        .unwrap();
        FormatRegistry::builtin()
            .verify(
                &ObjectKey::directory(directory.digest()),
                &mut Cursor::new(directory.encode()) as &mut dyn crate::PayloadReader,
                &FormatLimits::default(),
            )
            .await
            .unwrap()
    }

    async fn assert_damaged_witness_rejected(tail_len: usize) {
        let storage = Arc::new(object_store::memory::InMemory::new());
        let store = S3WalMetadataStore::open(storage.clone(), "casita/state", "writer")
            .await
            .unwrap();
        let blob = crate::BlobId::new(crate::Digest::from([0x7a; 32]));
        let directory = directory_with_missing_blob(blob).await;
        let key = directory.record().key().clone();
        let unwitnessed =
            WitnessedClosureRecord::new(directory.record().clone(), ClosureWitness::Absent);
        let mut seed = MetadataMutation::new();
        seed.add_object(directory);
        let mut revision = store
            .commit(&store.opened_snapshot().revision(), seed)
            .await
            .unwrap()
            .revision;
        // Checkpoint the directory, then position the next commit within the tail.
        for _ in 0..MAX_TAIL_DELTAS + tail_len {
            revision = store
                .commit(&revision, MetadataMutation::new())
                .await
                .unwrap()
                .revision;
        }
        let loaded = store.load_state_at_manifest().await.unwrap();
        assert_eq!(loaded.tail_deltas.len(), tail_len);
        let shard = &loaded.state.as_ref().unwrap().base_objects.objects[0];
        let name = RootName::try_from("broken").unwrap();
        let mut change = MetadataMutation::new();
        change.set_root(name.clone(), key.clone());
        let assert_missing_child = |result| {
            assert!(matches!(
                result,
                Err(MetadataError::MissingObject { missing, from: Some(parent) })
                    if missing == ObjectKey::blob(blob) && parent == key
            ));
        };
        assert_missing_child(store.commit(&revision, change.clone()).await);

        store.object_shards.damage_cached_validation(shard);
        let snapshot = store.snapshot().await.unwrap();
        assert_eq!(
            snapshot
                .validated_closures(std::slice::from_ref(&key))
                .await
                .unwrap(),
            [false]
        );
        store.object_shards.damage_cached_validation(shard);
        assert_eq!(
            snapshot
                .witnessed_object_batch(&[key.clone(), key.clone()])
                .await
                .unwrap(),
            [Some(unwitnessed.clone()), Some(unwitnessed)]
        );
        drop(snapshot);

        // Damage the repaired cache again so the commit must detect the fault itself.
        store.object_shards.damage_cached_validation(shard);
        assert_missing_child(store.commit(&revision, change).await);
        drop(store);

        let reopened = S3WalMetadataStore::open(storage, "casita/state", "reader")
            .await
            .unwrap();
        let snapshot = reopened.opened_snapshot();
        assert_eq!(snapshot.revision(), revision);
        assert_eq!(snapshot.root(&name).await.unwrap(), None);
    }

    #[tokio::test]
    async fn damaged_cached_witness_cannot_authorize_a_delta() {
        assert_damaged_witness_rejected(0).await;
    }

    #[tokio::test]
    async fn damaged_cached_witness_cannot_authorize_a_checkpoint() {
        assert_damaged_witness_rejected(MAX_TAIL_DELTAS).await;
    }

    fn logical_key(index: u32) -> ObjectKey {
        ObjectKey::new(
            crate::NamespaceId::try_from("test.logical.v1").unwrap(),
            index.to_be_bytes().to_vec(),
        )
        .unwrap()
    }

    fn logical_record(index: u32) -> ObjectRecord {
        let key = logical_key(index);
        let payload = crate::BlobId::new(crate::Digest::from(
            *blake3::hash(&index.to_le_bytes()).as_bytes(),
        ));
        ObjectRecord::new(key, payload, 4, Vec::new()).unwrap()
    }

    #[derive(Debug)]
    struct ProbedRetained {
        keys: Vec<ObjectKey>,
        page_calls: Arc<AtomicU64>,
        contains_calls: Arc<AtomicU64>,
    }

    #[async_trait]
    impl RetainedObjects for ProbedRetained {
        fn len(&self) -> usize {
            self.keys.len()
        }

        async fn page(
            &self,
            after: Option<ObjectKey>,
            limit: usize,
        ) -> Result<Vec<ObjectKey>, MetadataError> {
            self.page_calls.fetch_add(1, Ordering::Relaxed);
            let start = after
                .as_ref()
                .map_or(0, |after| self.keys.partition_point(|key| key <= after));
            Ok(self.keys[start..].iter().take(limit).cloned().collect())
        }

        async fn contains(&self, key: &ObjectKey) -> Result<bool, MetadataError> {
            self.contains_calls.fetch_add(1, Ordering::Relaxed);
            Ok(self.keys.binary_search(key).is_ok())
        }
    }

    #[test]
    fn s3wal_errors_preserve_retry_and_corruption_semantics() {
        assert!(matches!(
            s3wal_error(s3wal::Error::Backoff),
            MetadataError::Transient(_)
        ));
        assert!(matches!(
            s3wal_error(s3wal::Error::LogContentionRetry),
            MetadataError::Transient(_)
        ));
        assert!(matches!(
            s3wal_error(s3wal::Error::CorruptManifest("bad checksum".to_owned())),
            MetadataError::Corruption(_)
        ));
        assert!(matches!(
            s3wal_error(s3wal::Error::LogContentionFailure),
            MetadataError::Backend(_)
        ));
    }

    #[test]
    fn rustfs_port_stays_reserved_during_tcp_handoff() {
        let reservation = rustfs_server::reserve_port();
        let address = reservation.local_addr().unwrap();

        // TCP is available to the child, but another fixture cannot take
        // the matching reservation while the child starts.
        let _listener = TcpListener::bind(address).unwrap();
        assert!(matches!(
            UdpSocket::bind(address).unwrap_err().kind(),
            std::io::ErrorKind::AddrInUse | std::io::ErrorKind::PermissionDenied
        ));
        drop(reservation);
        UdpSocket::bind(address).unwrap();
    }

    fn rustfs_test_lock() -> &'static tokio::sync::Mutex<()> {
        static LOCK: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();
        LOCK.get_or_init(|| tokio::sync::Mutex::new(()))
    }

    async fn rustfs_storage(rustfs: &Rustfs) -> Arc<dyn object_store::ObjectStore> {
        let bucket = "casita-test";
        let credentials = aws_sdk_s3::config::Credentials::new(
            "minio",
            "minio123",
            None,
            None,
            "casita-rustfs-test",
        );
        let client_config = aws_sdk_s3::config::Builder::new()
            .endpoint_url(rustfs.endpoint())
            .credentials_provider(credentials)
            .behavior_version_latest()
            .region(aws_sdk_s3::config::Region::new("us-east-1"))
            .force_path_style(true)
            .build();
        aws_sdk_s3::Client::from_conf(client_config)
            .create_bucket()
            .bucket(bucket)
            .send()
            .await
            .unwrap();

        Arc::new(
            object_store::aws::AmazonS3Builder::new()
                .with_bucket_name(bucket)
                .with_access_key_id("minio")
                .with_secret_access_key("minio123")
                .with_region("us-east-1")
                .with_endpoint(rustfs.endpoint())
                .with_allow_http(true)
                .with_checksum_algorithm(object_store::aws::Checksum::SHA256)
                .build()
                .unwrap(),
        )
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "run through benchmark run s3wal-checkpoint-s3 with rustfs on PATH"]
    async fn benchmark_checkpoint_s3() {
        let _lock = rustfs_test_lock().lock().await;
        let server = Rustfs::start();
        experiments::cold_reads(rustfs_storage(&server).await).await;
    }

    async fn rustfs_repository(
        storage: Arc<dyn object_store::ObjectStore>,
        prefix: &str,
        writer: &str,
    ) -> crate::repository::Repository<crate::ChunkedBlobStore, S3WalMetadataStore> {
        let state = S3WalMetadataStore::open(storage.clone(), format!("{prefix}/state"), writer)
            .await
            .unwrap();
        let snapshot = state.opened_snapshot();
        let payloads = crate::ChunkedBlobStore::packed_with_catalog(
            storage,
            crate::object_store::path::Path::from(format!("{prefix}/payloads")),
            crate::blob::DEFAULT_AVG_CHUNK_SIZE,
            crate::PackOptions {
                target_size: crate::DEFAULT_PACK_TARGET_SIZE,
                cache_capacity: crate::DEFAULT_PACK_CACHE_CAPACITY,
            },
            snapshot.payload_catalog().unwrap(),
        )
        .await
        .unwrap();
        drop(snapshot);
        crate::repository::Repository::new(payloads, state)
    }

    #[test]
    fn legacy_checkpoints_receive_generation_zero() {
        let mut state = StateData::empty().unwrap();
        state.generation = 123;
        let encoded = encode_state(&state).unwrap();
        assert_eq!(decode_state(&encoded).unwrap().generation, 123);
        let mut legacy = encoded;
        legacy[..STATE_MAGIC_V3.len()].copy_from_slice(STATE_MAGIC_V3);
        let generation_offset = STATE_MAGIC_V3.len() + 32;
        legacy.drain(generation_offset..generation_offset + 8);
        let decoded = decode_state(&legacy).unwrap();
        assert_eq!(decoded.generation, 0);
        assert_eq!(decoded.revision, state.revision);
    }

    #[test]
    fn empty_state_encoding_round_trips() {
        let original = StateData::empty().unwrap();
        let decoded = decode_state(&encode_state(&original).unwrap()).unwrap();
        assert_eq!(decoded.revision, original.revision);
        assert_eq!(decoded.base_objects.object_count, 0);
        assert!(decoded.objects.is_empty());
        assert!(decoded.roots.is_empty());
        assert!(decoded.validated.is_empty());
        assert!(decoded.payload_catalog.starts_with(b"casitap1"));
    }

    #[tokio::test]
    async fn remote_exact_collection_recovery_preserves_live_pins() {
        let _lock = rustfs_test_lock().lock().await;
        let rustfs = Rustfs::start();
        let state =
            S3WalMetadataStore::open(rustfs_storage(&rustfs).await, "recovery/state", "recoverer")
                .await
                .unwrap();
        super::super::tests::assert_exact_collection_recovery(state).await;
    }

    #[tokio::test]
    async fn remote_online_snapshot_excludes_future_garbage() {
        let _lock = rustfs_test_lock().lock().await;
        let rustfs = Rustfs::start();
        let state = S3WalMetadataStore::open(
            rustfs_storage(&rustfs).await,
            "snapshot-birth/state",
            "reader",
        )
        .await
        .unwrap();
        super::super::tests::assert_online_snapshot_excludes_future_garbage(state).await;
    }

    #[tokio::test]
    async fn wal_snapshot_generations_survive_replay_and_checkpoint() {
        let storage = Arc::new(object_store::memory::InMemory::new());
        let state = S3WalMetadataStore::open(storage.clone(), "births", "writer")
            .await
            .unwrap();
        super::super::tests::assert_snapshot_generations(&state).await;
        let before = state.snapshot().await.unwrap();
        let watermark = before.generation().unwrap();
        let expected = before
            .objects_created_through(watermark)
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        drop(before);
        for index in 0..=MAX_TAIL_DELTAS {
            let reopened = S3WalMetadataStore::open(storage.clone(), "births", "reader")
                .await
                .unwrap();
            let snapshot = reopened.snapshot().await.unwrap();
            assert_eq!(
                snapshot
                    .objects_created_through(watermark)
                    .try_collect::<Vec<_>>()
                    .await
                    .unwrap(),
                expected
            );
            assert_eq!(snapshot.generation().unwrap(), watermark + index as u64);
            let mut mutation = MetadataMutation::new();
            mutation.add_object(verified_blob(format!("new birth {index}").as_bytes()).await);
            state.commit(&snapshot.revision(), mutation).await.unwrap();
        }
        let final_state = state.snapshot().await.unwrap();
        assert!(
            !final_state.retention_resources().is_empty(),
            "test must cross a shard checkpoint"
        );
        assert_eq!(
            final_state
                .objects_created_through(watermark)
                .try_collect::<Vec<_>>()
                .await
                .unwrap(),
            expected
        );
    }

    #[test]
    fn state_encoding_round_trips_payload_catalog() {
        let mut original = StateData::empty().unwrap();
        original.payload_catalog = b"exact v1 catalog root".to_vec();
        let encoded = encode_state(&original).unwrap();
        assert!(encoded.starts_with(STATE_MAGIC_V4));
        let decoded = decode_state(&encoded).unwrap();
        assert_eq!(decoded.payload_catalog, original.payload_catalog);
    }

    #[test]
    fn validation_witnesses_cost_one_bit_per_object() {
        let mut state = StateData::empty().unwrap();
        for index in 0..10_000u32 {
            let digest = crate::Digest::from(*blake3::hash(&index.to_le_bytes()).as_bytes());
            let payload = crate::BlobId::new(digest);
            let key = ObjectKey::blob(payload);
            state.objects.insert(
                key.clone(),
                ObjectRecord::new(key.clone(), payload, 4, Vec::new()).unwrap(),
            );
            state.birth_generations.insert(key.clone(), 0);
            state.validated.insert(key);
        }
        let entries = state
            .objects
            .values()
            .cloned()
            .map(|record| StoredObject::unvalidated(record).witnessed())
            .collect::<Vec<_>>();
        let fully_validated = encode_object_shard(&entries).unwrap();
        let unvalidated = encode_object_shard(
            &entries
                .iter()
                .map(|stored| StoredObject {
                    witness: ClosureWitness::Absent,
                    ..stored.clone()
                })
                .collect::<Vec<_>>(),
        )
        .unwrap();
        assert_eq!(fully_validated.bytes.len(), unvalidated.bytes.len());
        assert_eq!(fully_validated.reference.validated, 10_000);
        assert_eq!(unvalidated.reference.validated, 0);
    }

    #[test]
    fn cumulative_delta_tail_is_bounded_and_independent_of_checkpoint_size() {
        let mut state = StateData::empty().unwrap();
        for index in 0..10_000u32 {
            let digest = crate::Digest::from(*blake3::hash(&index.to_le_bytes()).as_bytes());
            let payload = crate::BlobId::new(digest);
            let key = ObjectKey::blob(payload);
            state.objects.insert(
                key.clone(),
                ObjectRecord::new(key, payload, 4, Vec::new()).unwrap(),
            );
        }
        let entries = state
            .objects
            .values()
            .cloned()
            .map(StoredObject::unvalidated)
            .collect::<Vec<_>>();
        let shard = encode_object_shard(&entries).unwrap();
        let shard_bytes = shard.bytes.len();
        state.base_objects = Arc::new(StateShardMap {
            objects: vec![shard.reference],
            object_count: entries.len() as u64,
            validated_count: 0,
            ..StateShardMap::default()
        });
        state.objects.clear();
        let checkpoint_bytes = encode_state(&state).unwrap().len();
        let mut deltas = Vec::new();
        for _ in 0..MAX_TAIL_DELTAS {
            let revision = fresh_revision(Some(state.revision)).unwrap();
            deltas.push(StateDelta {
                expected: state.revision,
                revision,
                objects: Vec::new(),
                roots: Vec::new(),
                validated: Vec::new(),
                payload_catalog: None,
            });
            state.revision = revision;
        }
        let encoded = encode_delta_record(s3wal::LogPosition::from_offset(7), &deltas);
        let (base, decoded) = decode_delta_record(&encoded).unwrap();

        assert_eq!(base.offset(), 7);
        assert_eq!(decoded, deltas);
        assert!(encoded.len() < 1_000);
        assert!(checkpoint_bytes < 1_000);
        assert!(shard_bytes > checkpoint_bytes * 100);
    }

    #[tokio::test]
    async fn delta_recovery_classifies_invalid_validation_as_corruption() {
        let mut state = StateData::empty().unwrap();
        let revision = fresh_revision(Some(state.revision)).unwrap();
        let missing = ObjectKey::blob(crate::BlobId::new(crate::Digest::from([0x61; 32])));
        let delta = StateDelta {
            expected: state.revision,
            revision,
            objects: Vec::new(),
            roots: Vec::new(),
            validated: vec![missing],
            payload_catalog: None,
        };
        let storage = Arc::new(object_store::memory::InMemory::new());
        let shards = ObjectShardStorage::new(storage, "state".into(), 1024);
        assert!(matches!(
            apply_delta(&shards, &mut state, &delta).await,
            Err(MetadataError::Corruption(_))
        ));
    }

    #[tokio::test]
    async fn checkpoint_rewrites_only_the_object_shard_touched_by_an_insert() {
        let storage = Arc::new(object_store::memory::InMemory::new());
        let writer = ObjectShardStorage::new(storage.clone(), "state".into(), 0);
        let groups = [
            (0..10).map(|index| index * 2).collect::<Vec<_>>(),
            (10..20).map(|index| index * 2).collect::<Vec<_>>(),
            (20..30).map(|index| index * 2).collect::<Vec<_>>(),
        ];
        let mut map = StateShardMap::default();
        for group in groups {
            let entries = group
                .into_iter()
                .map(|index| StoredObject::unvalidated(logical_record(index)))
                .collect::<Vec<_>>();
            let shard = encode_object_shard(&entries).unwrap();
            writer.put(&shard).await.unwrap();
            append_object_shard_reference(&mut map, shard.reference);
        }
        let original = map.objects.clone();
        let inserted = logical_record(25);
        let inserted_key = inserted.key().clone();
        let mut state = StateData::empty().unwrap();
        state.base_objects = Arc::new(map);
        state
            .birth_generations
            .insert(inserted_key.clone(), state.generation);

        state.objects.insert(inserted_key.clone(), inserted);

        let compactor = ObjectShardStorage::new(storage, "state".into(), 0);
        let compacted = compact_state_objects(&compactor, &state).await.unwrap();
        let stats = compactor.stats();
        assert_eq!(stats.get_requests, 1);
        assert_eq!(stats.put_requests, 1);
        assert_eq!(compacted.base_objects.object_count, 31);
        assert_eq!(compacted.base_objects.objects.len(), 3);
        assert_eq!(compacted.base_objects.objects[0], original[0]);
        assert_ne!(compacted.base_objects.objects[1], original[1]);
        assert_eq!(compacted.base_objects.objects[2], original[2]);
        assert!(
            compactor
                .lookup::<ObjectRecord>(compacted.base_objects.as_ref(), &inserted_key)
                .await
                .unwrap()
                .is_some()
        );
    }

    #[tokio::test]
    async fn checkpoint_rewrites_only_the_root_shard_touched_by_a_change() {
        let storage = Arc::new(object_store::memory::InMemory::new());
        let writer = ObjectShardStorage::new(storage.clone(), "state".into(), 0);
        let mut map = StateShardMap::default();
        for group in 0..3_u32 {
            let roots = (0..10_u32)
                .map(|offset| {
                    let index = group * 10 + offset;
                    RootRecord::new(
                        RootName::try_from(format!("root-{index:03}")).unwrap(),
                        logical_record(index).key().clone(),
                    )
                })
                .collect::<Vec<_>>();
            let shard = encode_root_shard(&roots).unwrap();
            writer.put_root(&shard).await.unwrap();
            append_root_shard_reference(&mut map, shard.reference);
        }
        let original = map.roots.clone();
        let changed_name = RootName::try_from("root-015").unwrap();
        let changed_target = logical_record(1_000).key().clone();
        let mut state = StateData::empty().unwrap();
        state.base_objects = Arc::new(map);
        state.root_count = 30;
        state
            .roots
            .insert(changed_name.clone(), Some(changed_target.clone()));

        let compactor = ObjectShardStorage::new(storage, "state".into(), 0);
        let compacted = compact_state_objects(&compactor, &state).await.unwrap();
        let stats = compactor.stats();
        assert_eq!(stats.get_requests, 1);
        assert_eq!(stats.put_requests, 1);
        assert_eq!(compacted.base_objects.root_count, 30);
        assert_eq!(compacted.base_objects.roots.len(), 3);
        assert_eq!(compacted.base_objects.roots[0], original[0]);
        assert_ne!(compacted.base_objects.roots[1], original[1]);
        assert_eq!(compacted.base_objects.roots[2], original[2]);
        assert_eq!(
            compactor
                .lookup_root(compacted.base_objects.as_ref(), &changed_name)
                .await
                .unwrap(),
            Some(changed_target)
        );
    }

    #[tokio::test]
    async fn simulated_500_tb_clean_checkpoint_performs_zero_shard_io() {
        let storage = Arc::new(object_store::memory::InMemory::new());
        let shards = ObjectShardStorage::new(storage, "state".into(), 0);
        let mut map = StateShardMap::default();
        for index in 0..50_000_u32 {
            let key = logical_record(index).key().clone();
            append_object_shard_reference(
                &mut map,
                crate::metadata::s3wal_shard::ObjectShardRef {
                    first: key.clone(),
                    last: key,
                    digest: crate::Digest::from(*blake3::hash(&index.to_le_bytes()).as_bytes()),
                    entries: 1,
                    validated: u64::from(index % 3 == 0),
                    encoded_bytes: 1,
                },
            );
        }
        let mut state = StateData::empty().unwrap();
        state.base_objects = Arc::new(map);
        let compacted = compact_state_objects(&shards, &state).await.unwrap();

        assert_eq!(compacted.base_objects, state.base_objects);
        assert_eq!(shards.stats().get_requests, 0);
        assert_eq!(shards.stats().put_requests, 0);
        assert!(encode_state(&compacted).unwrap().len() < MAX_STATE_MAP_BYTES);
    }

    #[tokio::test]
    async fn sparse_collection_recovers_cached_birth_and_rejects_corrupt_storage() {
        let storage = Arc::new(object_store::memory::InMemory::new());
        let shards = ObjectShardStorage::new(storage.clone(), "state".into(), 1 << 20);
        let entries = (0..3)
            .map(|index| {
                StoredObject::unvalidated(logical_record(index))
                    .born_at(2)
                    .witnessed()
            })
            .collect::<Vec<_>>();
        let encoded = encode_object_shard(&entries).unwrap();
        shards.put(&encoded).await.unwrap();
        let damaged = shards.damage_cached_birth(&encoded);
        let mut map = StateShardMap::default();
        append_object_shard_reference(&mut map, encoded.reference);
        let mut state = StateData::empty().unwrap();
        state.generation = 4;
        state.base_objects = Arc::new(map);
        let collect = |source, state| {
            let keys = BTreeSet::from([entries[2].record.key().clone()]);
            let mutation = MetadataMutation::install_retained_objects(keys);
            let retained = mutation.retained_objects().unwrap().clone();
            apply_mutation(source, state, mutation, Some(retained), None)
        };
        let (collected, _) = collect(&shards, state.clone()).await.unwrap();
        assert_eq!(shards.stats().get_requests, 1);
        let reader = ObjectShardStorage::new(storage.clone(), "state".into(), 0);
        let persisted = reader
            .read(&collected.base_objects.objects[0])
            .await
            .unwrap();
        assert_eq!(persisted, entries[2..]);

        let corrupt = ObjectShardStorage::new(storage, "corrupt".into(), 0);
        corrupt.put(&damaged).await.unwrap();
        corrupt.reset_stats();
        assert!(matches!(
            collect(&corrupt, state).await,
            Err(MetadataError::Corruption(_))
        ));
        assert_eq!(corrupt.stats().get_requests, 1);
        assert_eq!(corrupt.stats().put_requests, 0);
    }

    #[tokio::test]
    async fn collection_batches_retained_pages_below_the_dense_threshold() {
        let storage = Arc::new(object_store::memory::InMemory::new());
        let shards = ObjectShardStorage::new(storage, "state".into(), 0);
        let mut entries = (0..2052_u32)
            .map(|index| {
                let entry = StoredObject::unvalidated(logical_record(index)).born_at(index.into());
                if index % 3 == 0 {
                    entry.witnessed()
                } else {
                    entry
                }
            })
            .collect::<Vec<_>>();
        let mut map = StateShardMap::default();
        for chunk in [&entries[..1024], &entries[1024..1536], &entries[1536..]] {
            let encoded = encode_object_shard(chunk).unwrap();
            shards.put(&encoded).await.unwrap();
            append_object_shard_reference(&mut map, encoded.reference);
        }
        let mut state = StateData::empty().unwrap();
        state.base_objects = Arc::new(map);
        state.generation = 2052;
        // Below half, a second page reads just its one shard. At half,
        // dense collection must read even the entirely omitted third shard.
        for (keep, reads) in [(1027, 3), (1026, 3), (1025, 2), (1024, 1)] {
            if keep == 1024 {
                let record = logical_record(3);
                state.birth_generations.insert(record.key().clone(), 42);
                state.objects.insert(record.key().clone(), record.clone());
                entries[3] = StoredObject::unvalidated(record).born_at(42);
                state.validated.insert(entries[1].record.key().clone());
                entries[1].witness = ClosureWitness::Recorded;
            }
            let keys = entries[..keep]
                .iter()
                .map(|entry| entry.record.key().clone())
                .collect();
            let mutation = MetadataMutation::install_retained_objects(keys);
            let retained = mutation.retained_objects().unwrap().clone();
            shards.reset_stats();
            let (collected, _) =
                apply_mutation(&shards, state.clone(), mutation, Some(retained), None)
                    .await
                    .unwrap();
            assert_eq!(shards.stats().get_requests, reads);
            let mut actual = Vec::new();
            for reference in &collected.base_objects.objects {
                actual.extend(shards.read(reference).await.unwrap());
            }
            assert_eq!(actual, entries[..keep]);
        }
    }

    #[tokio::test]
    async fn no_op_collection_validates_but_reuses_every_object_shard() {
        let storage = Arc::new(object_store::memory::InMemory::new());
        let writer = ObjectShardStorage::new(storage.clone(), "state".into(), 0);
        let mut map = StateShardMap::default();
        let mut retained = BTreeSet::new();
        let mut total_bytes = 0_usize;
        for group in 0..3_u32 {
            let entries = (0..10_u32)
                .map(|offset| {
                    let record = logical_record(group * 10 + offset);
                    retained.insert(record.key().clone());
                    StoredObject::unvalidated(record)
                })
                .collect::<Vec<_>>();
            let shard = encode_object_shard(&entries).unwrap();
            total_bytes += shard.bytes.len();
            writer.put(&shard).await.unwrap();
            append_object_shard_reference(&mut map, shard.reference);
        }
        let mut state = StateData::empty().unwrap();
        state.base_objects = Arc::new(map);
        let original = state.base_objects.clone();
        let mutation = MetadataMutation::install_retained_objects(retained);
        let retained_source = mutation.retained_objects().unwrap().clone();
        let reader = ObjectShardStorage::new(storage, "state".into(), total_bytes * 2);

        let (collected, result) =
            apply_mutation(&reader, state, mutation, Some(retained_source), None)
                .await
                .unwrap();

        assert_eq!(result.objects_removed, 0);
        assert_eq!(collected.base_objects, original);
        assert_eq!(reader.stats().get_requests, 3);
        assert_eq!(reader.stats().put_requests, 0);
    }

    #[tokio::test]
    async fn dense_collection_puts_only_the_shard_containing_a_deletion() {
        let storage = Arc::new(object_store::memory::InMemory::new());
        let writer = ObjectShardStorage::new(storage.clone(), "state".into(), 0);
        let mut map = StateShardMap::default();
        let mut retained = BTreeSet::new();
        let mut total_bytes = 0_usize;
        for group in 0..3_u32 {
            let entries = (0..10_u32)
                .map(|offset| {
                    let record = logical_record(group * 10 + offset);
                    retained.insert(record.key().clone());
                    StoredObject::unvalidated(record)
                })
                .collect::<Vec<_>>();
            let shard = encode_object_shard(&entries).unwrap();
            total_bytes += shard.bytes.len();
            writer.put(&shard).await.unwrap();
            append_object_shard_reference(&mut map, shard.reference);
        }
        let original = map.objects.clone();
        retained.remove(logical_record(15).key());
        let mut state = StateData::empty().unwrap();
        state.base_objects = Arc::new(map);
        let mutation = MetadataMutation::install_retained_objects(retained);
        let retained_source = mutation.retained_objects().unwrap().clone();
        let reader = ObjectShardStorage::new(storage, "state".into(), total_bytes * 2);

        let (collected, result) =
            apply_mutation(&reader, state, mutation, Some(retained_source), None)
                .await
                .unwrap();

        assert_eq!(result.objects_removed, 1);
        assert_eq!(reader.stats().get_requests, 3);
        assert_eq!(reader.stats().put_requests, 1);
        assert_eq!(collected.base_objects.objects.len(), 3);
        assert_eq!(collected.base_objects.objects[0], original[0]);
        assert_ne!(collected.base_objects.objects[1], original[1]);
        assert_eq!(collected.base_objects.objects[2], original[2]);
    }

    #[test]
    fn state_encoding_rejects_truncation() {
        let state = StateData::empty().unwrap();
        let bytes = encode_state(&state).unwrap();
        for end in 0..bytes.len() {
            assert!(
                matches!(
                    decode_state(&bytes[..end]),
                    Err(MetadataError::Corruption(_))
                ),
                "truncated at {end}"
            );
        }
        assert!(matches!(
            decode_state(&bytes[..bytes.len() - 1]),
            Err(MetadataError::Corruption(message)) if message == "truncated s3wal state record"
        ));

        let mut trailing = bytes;
        trailing.push(0);
        assert!(matches!(
            decode_state(&trailing),
            Err(MetadataError::Corruption(message)) if message == "trailing bytes in s3wal state record"
        ));
    }

    #[test]
    fn state_encoding_rejects_unknown_format() {
        let mut bytes = encode_state(&StateData::empty().unwrap()).unwrap();
        bytes[STATE_MAGIC_V3.len() - 2] = b'9';
        assert!(matches!(
            decode_state(&bytes),
            Err(MetadataError::Corruption(_))
        ));
    }

    #[tokio::test]
    async fn separate_handles_recover_the_shared_state_and_detect_staleness() {
        let storage = Arc::new(object_store::memory::InMemory::new());
        let first = S3WalMetadataStore::open(storage.clone(), "casita/state", "first")
            .await
            .unwrap();
        let initial = first.snapshot().await.unwrap().revision();
        let committed = first
            .commit(&initial, MetadataMutation::new())
            .await
            .unwrap();

        let second = S3WalMetadataStore::open(storage, "casita/state", "second")
            .await
            .unwrap();
        assert_eq!(
            second.snapshot().await.unwrap().revision(),
            committed.revision
        );
        assert!(matches!(
            second.commit(&initial, MetadataMutation::new()).await,
            Err(MetadataError::StaleRevision { .. })
        ));
    }

    #[tokio::test]
    async fn duplicate_idempotent_objects_produce_a_canonical_reopenable_delta() {
        for checkpointed in [false, true] {
            let storage = Arc::new(object_store::memory::InMemory::new());
            let store = S3WalMetadataStore::open(storage.clone(), "casita/state", "first")
                .await
                .unwrap();
            if checkpointed {
                let mut seed = MetadataMutation::new();
                seed.add_object(verified_blob(b"checkpoint seed").await);
                let revision = store.opened_snapshot().revision();
                store.commit(&revision, seed).await.unwrap();
                for _ in 0..MAX_TAIL_DELTAS {
                    let revision = store.snapshot().await.unwrap().revision();
                    store
                        .commit(&revision, MetadataMutation::new())
                        .await
                        .unwrap();
                }
                assert!(
                    !store
                        .snapshot()
                        .await
                        .unwrap()
                        .retention_resources()
                        .is_empty()
                );
            }
            let object = verified_blob(b"idempotent delta object").await;
            let key = object.record().key().clone();
            let mut mutation = MetadataMutation::new();
            mutation.add_object(object.clone()).add_object(object);
            let revision = store.snapshot().await.unwrap().revision();
            let committed = store.commit(&revision, mutation).await.unwrap();
            drop(store);

            let reopened = S3WalMetadataStore::open(storage, "casita/state", "second")
                .await
                .unwrap();
            let snapshot = reopened.opened_snapshot();
            assert_eq!(snapshot.revision(), committed.revision);
            assert!(snapshot.object(&key).await.unwrap().is_some());
        }
    }

    #[tokio::test]
    async fn republished_objects_and_witnesses_add_nothing_to_the_delta() {
        let storage = Arc::new(object_store::memory::InMemory::new());
        let store = S3WalMetadataStore::open(storage.clone(), "casita/state", "first")
            .await
            .unwrap();
        let object = verified_blob(b"republished delta object").await;
        let key = object.record().key().clone();
        let name = RootName::try_from("republished").unwrap();
        let mut revision = store.opened_snapshot().revision();
        for named in [false, true] {
            // The second commit also names the already witnessed object, so
            // replay must accept a root whose witness predates its delta.
            let mut mutation = MetadataMutation::new();
            mutation
                .add_object(object.clone())
                .mark_validated_closures([key.clone()]);
            if named {
                mutation.set_root(name.clone(), key.clone());
            }
            revision = store.commit(&revision, mutation).await.unwrap().revision;
        }
        let loaded = store.load_state_at_manifest().await.unwrap();
        let [first, second] = loaded.tail_deltas.as_slice() else {
            panic!(
                "expected two tail deltas, found {}",
                loaded.tail_deltas.len()
            );
        };
        assert_eq!(first.objects, vec![object.record().clone()]);
        assert_eq!(first.validated, vec![key.clone()]);
        assert!(second.objects.is_empty() && second.validated.is_empty());
        assert_eq!(second.roots.len(), 1);
        drop(store);

        let reopened = S3WalMetadataStore::open(storage, "casita/state", "second")
            .await
            .unwrap();
        let snapshot = reopened.opened_snapshot();
        assert_eq!(snapshot.revision(), revision);
        assert_eq!(snapshot.root(&name).await.unwrap(), Some(key.clone()));
        assert_eq!(
            snapshot.validated_closures(&[key]).await.unwrap(),
            vec![true]
        );
    }

    /// A republication that only adds a witness writes a delta naming no
    /// object, so replay must find the object in an earlier delta or in the
    /// checkpoint's shards.
    #[tokio::test]
    async fn witness_only_deltas_replay_against_earlier_deltas_and_checkpoints() {
        for checkpointed in [false, true] {
            let storage = Arc::new(object_store::memory::InMemory::new());
            let store = S3WalMetadataStore::open(storage.clone(), "casita/state", "first")
                .await
                .unwrap();
            let object = verified_blob(b"witnessed by a later delta").await;
            let key = object.record().key().clone();
            let mut mutation = MetadataMutation::new();
            mutation.add_object(object.clone());
            let mut revision = store
                .commit(&store.opened_snapshot().revision(), mutation)
                .await
                .unwrap()
                .revision;
            if checkpointed {
                // The ninth commit after opening writes a checkpoint.
                for _ in 0..MAX_TAIL_DELTAS {
                    revision = store
                        .commit(&revision, MetadataMutation::new())
                        .await
                        .unwrap()
                        .revision;
                }
                let loaded = store.load_state_at_manifest().await.unwrap();
                assert!(loaded.tail_deltas.is_empty());
            }
            let mut mutation = MetadataMutation::new();
            mutation
                .add_object(object)
                .mark_validated_closures([key.clone()]);
            revision = store.commit(&revision, mutation).await.unwrap().revision;
            let loaded = store.load_state_at_manifest().await.unwrap();
            let witnessed = loaded.tail_deltas.last().unwrap();
            assert!(witnessed.objects.is_empty());
            assert_eq!(witnessed.validated, vec![key.clone()]);
            drop(store);

            let reopened = S3WalMetadataStore::open(storage, "casita/state", "second")
                .await
                .unwrap();
            let snapshot = reopened.opened_snapshot();
            assert_eq!(snapshot.revision(), revision);
            assert!(snapshot.object(&key).await.unwrap().is_some());
            assert_eq!(
                snapshot.validated_closures(&[key]).await.unwrap(),
                vec![true],
                "checkpointed: {checkpointed}"
            );
        }
    }

    #[tokio::test]
    async fn reopen_replays_at_most_eight_deltas_then_ninth_commit_checkpoints() {
        let storage = Arc::new(object_store::memory::InMemory::new());
        let store = S3WalMetadataStore::open(storage.clone(), "casita/state", "first")
            .await
            .unwrap();
        let mut revision = store.opened_snapshot().revision();
        for _ in 0..MAX_TAIL_DELTAS {
            revision = store
                .commit(&revision, MetadataMutation::new())
                .await
                .unwrap()
                .revision;
        }
        let loaded = store.load_state_at_manifest().await.unwrap();
        assert_eq!(loaded.tail_deltas.len(), MAX_TAIL_DELTAS);
        assert_eq!(loaded.state.as_ref().unwrap().revision, revision);

        let reopened = S3WalMetadataStore::open(storage, "casita/state", "second")
            .await
            .unwrap();
        assert_eq!(reopened.opened_snapshot().revision(), revision);
        let committed = reopened
            .commit(&revision, MetadataMutation::new())
            .await
            .unwrap();
        let checkpoint = reopened.load_state_at_manifest().await.unwrap();
        assert!(checkpoint.tail_deltas.is_empty());
        assert_eq!(
            checkpoint.state.as_ref().unwrap().revision,
            committed.revision
        );
        assert_eq!(
            checkpoint.base_position.unwrap(),
            checkpoint.next_write_position - 1
        );
    }

    #[tokio::test]
    async fn ninth_commit_shards_objects_and_reopen_loads_them_lazily() {
        let storage = Arc::new(object_store::memory::InMemory::new());
        let store = S3WalMetadataStore::open(storage.clone(), "casita/state", "first")
            .await
            .unwrap();
        let object = verified_blob(b"sharded checkpoint object").await;
        let key = object.record().key().clone();
        let mut mutation = MetadataMutation::new();
        mutation.add_object(object);
        let mut revision = store
            .commit(&store.opened_snapshot().revision(), mutation)
            .await
            .unwrap()
            .revision;
        for _ in 1..=MAX_TAIL_DELTAS {
            revision = store
                .commit(&revision, MetadataMutation::new())
                .await
                .unwrap()
                .revision;
        }
        let loaded = store.load_state_at_manifest().await.unwrap();
        let state = loaded.state.as_ref().unwrap();
        assert!(loaded.tail_deltas.is_empty());
        assert_eq!(state.base_objects.object_count, 1);
        assert!(state.objects.is_empty());
        assert!(loaded.checkpoint_bytes < 1_024);
        drop(store);

        let reopened = S3WalMetadataStore::open(storage, "casita/state", "second")
            .await
            .unwrap();
        reopened.reset_read_stats();
        let snapshot = reopened.opened_snapshot();
        assert_eq!(snapshot.revision(), revision);
        assert!(snapshot.object(&key).await.unwrap().is_some());
        assert!(snapshot.object(&key).await.unwrap().is_some());
        let stats = reopened.read_stats();
        assert_eq!(stats.logical_shard_get_requests, 1);
        assert_eq!(stats.logical_shard_cache_hits, 1);
        assert!(stats.logical_shard_get_bytes > 0);
    }

    #[tokio::test]
    async fn wal_snapshot_replay_and_commit_read_shards_through_a_logical_prune_fence() {
        let storage = Arc::new(object_store::memory::InMemory::new());
        let store = S3WalMetadataStore::open(storage, "fenced/state", "writer")
            .await
            .unwrap();
        let object = verified_blob(b"fenced metadata read").await;
        let key = object.record().key().clone();
        let mut mutation = MetadataMutation::new();
        mutation.add_object(object);
        let mut revision = store
            .commit(&store.opened_snapshot().revision(), mutation)
            .await
            .unwrap()
            .revision;
        for _ in 0..MAX_TAIL_DELTAS {
            revision = store
                .commit(&revision, MetadataMutation::new())
                .await
                .unwrap()
                .revision;
        }
        assert!(
            !store
                .snapshot()
                .await
                .unwrap()
                .retention_resources()
                .is_empty()
        );
        // This delta needs the existing object shard during replay.
        let mut mutation = MetadataMutation::new();
        mutation.set_root("held/root".parse().unwrap(), key.clone());
        revision = store.commit(&revision, mutation).await.unwrap().revision;
        super::super::flush_pin_releases().await;
        let ledger = store.pin_store().await.unwrap();
        let fence = ledger
            .begin_prune(ledger.inventory().await.unwrap().revision)
            .await
            .unwrap()
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            let snapshot = store.snapshot().await.unwrap();
            assert_eq!(snapshot.revision(), revision);
            assert!(snapshot.object(&key).await.unwrap().is_some());
            // Retain the object so the still-named root remains valid.
            store
                .commit(
                    &revision,
                    MetadataMutation::install_retained_objects(BTreeSet::from([key])),
                )
                .await
                .unwrap();
        })
        .await
        .expect("metadata reads must not wait on their own logical prune fence");
        assert_eq!(
            ledger.inventory().await.unwrap().logical_prune,
            Some(fence.clone())
        );
        ledger.finish_prune(&fence).await.unwrap();
        super::super::flush_pin_releases().await;
        assert!(ledger.inventory().await.unwrap().pins.is_empty());
    }

    #[tokio::test]
    async fn metadata_deletion_recovery_keeps_claims_through_cancelled_io() {
        let _lock = rustfs_test_lock().lock().await;
        let rustfs = Rustfs::start();
        let store = S3WalMetadataStore::open(
            rustfs_storage(&rustfs).await,
            "recover-wal/state",
            "recoverer",
        )
        .await
        .unwrap();
        let orphan = encode_object_shard(&[StoredObject::unvalidated(
            verified_blob(b"recover metadata orphan")
                .await
                .record()
                .clone(),
        )])
        .unwrap();
        store.object_shards.put(&orphan).await.unwrap();
        super::super::flush_pin_releases().await;
        let path = store
            .object_shards
            .list_paths()
            .await
            .unwrap()
            .pop()
            .unwrap();
        let pins = store.pin_store().await.unwrap();
        let claim = pins
            .claim_deletions(
                pins.inventory().await.unwrap().revision,
                BTreeSet::from([super::super::PinResource::MetadataObject(path.clone())]),
            )
            .await
            .unwrap()
            .unwrap();
        let claims = BTreeSet::from([claim.clone()]);
        let wrong = BTreeSet::from(["11".repeat(32).parse().unwrap()]);
        assert!(store.recover_wal_deletions(wrong).await.is_err());
        crate::flush_repository_leases().await.unwrap();
        let before = pins.inventory().await.unwrap();
        let pause = store.object_shards.pause_deletion();
        let recoverer = store.clone();
        let requested = claims.clone();
        let task = tokio::spawn(async move { recoverer.recover_wal_deletions(requested).await });
        tokio::time::timeout(Duration::from_secs(10), pause.reached.notified())
            .await
            .unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert!(
            tokio::time::timeout(Duration::from_millis(100), crate::flush_repository_leases())
                .await
                .is_err()
        );
        assert_eq!(pins.inventory().await.unwrap().deletions, before.deletions);
        assert!(matches!(
            store.object_shards.put(&orphan).await,
            Err(MetadataError::Transient(_))
        ));
        assert!(store.try_collection_lease().await.unwrap().is_none());
        pause.resume.notify_one();
        tokio::time::timeout(Duration::from_secs(10), crate::flush_repository_leases())
            .await
            .unwrap()
            .unwrap();
        assert!(pins.inventory().await.unwrap().deletions.is_empty());
        assert!(
            !store
                .object_shards
                .list_paths()
                .await
                .unwrap()
                .contains(&path)
        );
        assert!(store.repository_holds().await.unwrap().is_empty());
        assert!(store.recover_wal_deletions(claims).await.is_err());
        crate::flush_repository_leases().await.unwrap();
    }

    #[tokio::test]
    async fn coordination_metadata_deletion_recovery_uses_its_own_ledger() {
        let _lock = rustfs_test_lock().lock().await;
        let rustfs = Rustfs::start();
        let parent = S3WalMetadataStore::open(
            rustfs_storage(&rustfs).await,
            "recover-coordination/state",
            "recoverer",
        )
        .await
        .unwrap();
        let coordination = parent.repository_coordination().await.unwrap();
        let log = coordination.metadata_store();
        let orphan = encode_root_shard(&[RootRecord::new(
            "obsolete/root".parse().unwrap(),
            verified_blob(b"obsolete anchor")
                .await
                .record()
                .key()
                .clone(),
        )])
        .unwrap();
        log.object_shards.put_root(&orphan).await.unwrap();
        super::super::flush_pin_releases().await;
        let path = log.object_shards.list_paths().await.unwrap().pop().unwrap();
        let pins = log.pin_store().await.unwrap();
        let claim = pins
            .claim_deletions(
                pins.inventory().await.unwrap().revision,
                BTreeSet::from([super::super::PinResource::MetadataObject(path.clone())]),
            )
            .await
            .unwrap()
            .unwrap();
        let claims = BTreeSet::from([claim]);
        assert!(parent.recover_wal_deletions(claims.clone()).await.is_err());
        crate::flush_repository_leases().await.unwrap();
        parent
            .recover_repository_coordination_deletions(claims)
            .await
            .unwrap();
        crate::flush_repository_leases().await.unwrap();
        assert!(
            !log.object_shards
                .list_paths()
                .await
                .unwrap()
                .contains(&path)
        );
        assert!(
            parent
                .repository_coordination_pin_store()
                .await
                .unwrap()
                .inventory()
                .await
                .unwrap()
                .deletions
                .is_empty()
        );
        assert!(parent.repository_holds().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn cancelled_metadata_gc_keeps_its_claim_until_deletion_settles() {
        use crate::metadata::{DataPin, PinResource, PinScope};
        let _lock = rustfs_test_lock().lock().await;
        let rustfs = Rustfs::start();
        let storage = rustfs_storage(&rustfs).await;
        let store = S3WalMetadataStore::open(storage, "cancel-metadata/state", "collector")
            .await
            .unwrap();
        let orphan = encode_object_shard(&[StoredObject::unvalidated(
            verified_blob(b"cancelled metadata deletion")
                .await
                .record()
                .clone(),
        )])
        .unwrap();
        let orphan_path = store
            .object_shards
            .referenced_paths(&StateShardMap {
                objects: vec![orphan.reference.clone()],
                object_count: 1,
                ..Default::default()
            })
            .into_iter()
            .next()
            .unwrap();
        store.object_shards.put(&orphan).await.unwrap();
        let pause = store.object_shards.pause_deletion();
        let collector = store.clone();
        let task = tokio::spawn(async move { collector.collect_wal(Duration::ZERO).await });
        tokio::time::timeout(Duration::from_secs(10), pause.reached.notified())
            .await
            .unwrap();
        let pins = store.pin_store().await.unwrap();
        let claimed = pins.inventory().await.unwrap().deletions;
        assert_eq!(claimed.len(), 1);
        assert!(
            claimed
                .values()
                .next()
                .unwrap()
                .contains(&PinResource::MetadataObject(orphan_path.clone()))
        );
        assert!(
            pins.register(DataPin {
                scope: PinScope::Staging,
                catalog: None,
                resources: BTreeSet::from([PinResource::MetadataObject(orphan_path.clone())]),
            })
            .await
            .unwrap()
            .is_none()
        );
        let unrelated = pins
            .register(DataPin {
                scope: PinScope::Staging,
                catalog: None,
                resources: BTreeSet::from([PinResource::MetadataObject(
                    "unrelated/state-shard".into(),
                )]),
            })
            .await
            .unwrap()
            .unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert!(
            tokio::time::timeout(Duration::from_millis(100), crate::flush_repository_leases())
                .await
                .is_err()
        );
        assert_eq!(pins.inventory().await.unwrap().deletions, claimed);
        assert!(
            store
                .object_shards
                .list_paths()
                .await
                .unwrap()
                .contains(&orphan_path)
        );
        pause.resume.notify_one();
        tokio::time::timeout(Duration::from_secs(10), crate::flush_repository_leases())
            .await
            .unwrap()
            .unwrap();
        assert!(pins.inventory().await.unwrap().deletions.is_empty());
        assert!(
            pins.inventory()
                .await
                .unwrap()
                .pins
                .contains_key(&unrelated)
        );
        assert!(
            !store
                .object_shards
                .list_paths()
                .await
                .unwrap()
                .contains(&orphan_path)
        );
        assert!(store.repository_holds().await.unwrap().is_empty());
        pins.release(&unrelated).await.unwrap();
    }

    #[tokio::test]
    async fn metadata_gc_retains_pinned_lazy_snapshot_shards_and_collects_unrelated_files() {
        let _lock = rustfs_test_lock().lock().await;
        let rustfs = Rustfs::start();
        let storage = rustfs_storage(&rustfs).await;
        let store = S3WalMetadataStore::open(storage.clone(), "casita/state", "collector")
            .await
            .unwrap();
        let object = verified_blob(b"old lazy snapshot").await;
        let key = object.record().key().clone();
        let name: RootName = "old/root".parse().unwrap();
        let mut mutation = MetadataMutation::new();
        mutation
            .add_object(object)
            .set_root(name.clone(), key.clone());
        let mut revision = store
            .commit(&store.opened_snapshot().revision(), mutation)
            .await
            .unwrap()
            .revision;
        for _ in 0..MAX_TAIL_DELTAS {
            revision = store
                .commit(&revision, MetadataMutation::new())
                .await
                .unwrap()
                .revision;
        }
        // A separate handle has not cached the object or root shard contents.
        let reader = S3WalMetadataStore::open(storage, "casita/state", "reader")
            .await
            .unwrap();
        let (snapshot, pin) = super::super::read_snapshot(&reader).await.unwrap();
        assert!(pin.is_some());
        let resources = snapshot.retention_resources();
        assert!(
            resources.len() >= 2,
            "object and root shards must both be pinned"
        );
        let inventory = store.pin_store().await.unwrap().inventory().await.unwrap();
        assert!(inventory.pins.values().any(|pin| {
            pin.scope == super::super::PinScope::Metadata && pin.resources == resources
        }));
        // Model metadata becoming obsolete without retaining its logical graph.
        let mut remove = MetadataMutation::new();
        remove.remove_root(name.clone());
        revision = store.commit(&revision, remove).await.unwrap().revision;
        store
            .commit(
                &revision,
                MetadataMutation::install_retained_objects(BTreeSet::new()),
            )
            .await
            .unwrap();
        let orphan = encode_object_shard(&[StoredObject::unvalidated(
            verified_blob(b"unrelated metadata garbage")
                .await
                .record()
                .clone(),
        )])
        .unwrap();
        let orphan_path = store
            .object_shards
            .referenced_paths(&StateShardMap {
                objects: vec![orphan.reference.clone()],
                object_count: 1,
                ..Default::default()
            })
            .into_iter()
            .next()
            .unwrap();
        store.object_shards.put(&orphan).await.unwrap();
        store.collect_wal(Duration::ZERO).await.unwrap();
        let remaining = store.object_shards.list_paths().await.unwrap();
        assert!(!remaining.contains(&orphan_path));
        for resource in &resources {
            let super::super::PinResource::MetadataObject(path) = resource else {
                panic!("unexpected resource")
            };
            assert!(remaining.contains(path));
        }
        assert_eq!(snapshot.root(&name).await.unwrap(), Some(key.clone()));
        assert!(snapshot.object(&key).await.unwrap().is_some());
        assert!(
            store
                .pin_store()
                .await
                .unwrap()
                .inventory()
                .await
                .unwrap()
                .deletions
                .is_empty()
        );
        drop(snapshot);
        drop(pin);
        super::super::flush_pin_releases().await;
        store.collect_wal(Duration::ZERO).await.unwrap();
        let remaining = store.object_shards.list_paths().await.unwrap();
        for resource in &resources {
            let super::super::PinResource::MetadataObject(path) = resource else {
                unreachable!()
            };
            assert!(!remaining.contains(path));
        }
    }

    #[tokio::test]
    async fn collect_wal_deletes_orphaned_shards_and_retains_live_state() {
        let _lock = rustfs_test_lock().lock().await;
        let rustfs = Rustfs::start();
        let storage = rustfs_storage(&rustfs).await;
        let store = S3WalMetadataStore::open(storage.clone(), "casita/state", "collector")
            .await
            .unwrap();
        let live_object = verified_blob(b"live logical shard object").await;
        let live_key = live_object.record().key().clone();
        let mut mutation = MetadataMutation::new();
        mutation.add_object(live_object);
        let mut revision = store
            .commit(&store.opened_snapshot().revision(), mutation)
            .await
            .unwrap()
            .revision;
        for _ in 0..MAX_TAIL_DELTAS {
            revision = store
                .commit(&revision, MetadataMutation::new())
                .await
                .unwrap()
                .revision;
        }
        let checkpoint = store.load_state_at_manifest().await.unwrap();
        assert!(checkpoint.tail_deltas.is_empty());
        let live_paths = store
            .object_shards
            .referenced_paths(checkpoint.state.as_ref().unwrap().base_objects.as_ref());
        assert!(!live_paths.is_empty());

        let orphan_object = verified_blob(b"unpublished logical shard object").await;
        let orphan =
            encode_object_shard(&[StoredObject::unvalidated(orphan_object.record().clone())])
                .unwrap();
        let orphan_map = StateShardMap {
            objects: vec![orphan.reference.clone()],
            object_count: 1,
            ..StateShardMap::default()
        };
        let orphan_path = store
            .object_shards
            .referenced_paths(&orphan_map)
            .into_iter()
            .next()
            .unwrap();
        store.object_shards.put(&orphan).await.unwrap();
        assert!(
            store
                .object_shards
                .list_paths()
                .await
                .unwrap()
                .contains(&orphan_path)
        );

        store.reset_read_stats();
        store.collect_wal(Duration::ZERO).await.unwrap();

        let gc_stats = store.read_stats();
        assert_eq!(gc_stats.logical_shard_barrier_get_requests, 3);
        assert_eq!(gc_stats.logical_shard_barrier_put_requests, 2);
        assert_eq!(gc_stats.logical_shard_inventory_list_requests, 2);
        assert_eq!(gc_stats.logical_shard_delete_requests, 1);
        let remaining = store.object_shards.list_paths().await.unwrap();
        assert!(!remaining.contains(&orphan_path));
        assert!(live_paths.iter().all(|path| remaining.contains(path)));
        assert_eq!(store.snapshot().await.unwrap().revision(), revision);
        assert!(
            store
                .snapshot()
                .await
                .unwrap()
                .object(&live_key)
                .await
                .unwrap()
                .is_some()
        );
        drop(store);

        let reopened = S3WalMetadataStore::open(storage, "casita/state", "reopened")
            .await
            .unwrap();
        assert_eq!(reopened.opened_snapshot().revision(), revision);
        assert!(
            reopened
                .opened_snapshot()
                .object(&live_key)
                .await
                .unwrap()
                .is_some()
        );
    }

    #[tokio::test]
    async fn cancelled_checkpoint_keeps_its_write_pin_until_publication_settles() {
        let _lock = rustfs_test_lock().lock().await;
        let rustfs = Rustfs::start();
        let storage = rustfs_storage(&rustfs).await;
        let mut writer = S3WalMetadataStore::open(storage.clone(), "casita/state", "delayed")
            .await
            .unwrap();
        let mut expected = writer.opened_snapshot().revision();
        for _ in 0..MAX_TAIL_DELTAS {
            expected = writer
                .commit(&expected, MetadataMutation::new())
                .await
                .unwrap()
                .revision;
        }
        let collector = S3WalMetadataStore::open(storage, "casita/state", "collector")
            .await
            .unwrap();
        let object = verified_blob(b"checkpoint publication race").await;
        let key = object.record().key().clone();
        let birth = writer.snapshot().await.unwrap().generation().unwrap() + 1;
        let encoded = encode_object_shard(&[
            StoredObject::unvalidated(object.record().clone()).born_at(birth)
        ])
        .unwrap();
        let orphan_path = writer
            .object_shards
            .referenced_paths(&StateShardMap {
                objects: vec![encoded.reference],
                object_count: 1,
                ..StateShardMap::default()
            })
            .into_iter()
            .next()
            .unwrap();
        let pause = Arc::new(CheckpointPause::default());
        writer.checkpoint_pause = Some(pause.clone());
        let delayed = writer.clone();
        let delayed_object = object.clone();
        let commit = tokio::spawn(async move {
            let mut mutation = MetadataMutation::new();
            mutation.add_object(delayed_object);
            delayed.commit(&expected, mutation).await
        });

        pause.reached.notified().await;
        commit.abort();
        assert!(commit.await.unwrap_err().is_cancelled());
        assert!(
            tokio::time::timeout(Duration::from_millis(100), crate::flush_repository_leases())
                .await
                .is_err()
        );
        assert!(
            writer
                .object_shards
                .list_paths()
                .await
                .unwrap()
                .contains(&orphan_path)
        );
        collector.collect_wal(Duration::ZERO).await.unwrap();
        assert!(
            writer
                .object_shards
                .list_paths()
                .await
                .unwrap()
                .contains(&orphan_path)
        );
        pause.resume.notify_one();

        crate::flush_repository_leases().await.unwrap();
        collector.collect_wal(Duration::ZERO).await.unwrap();
        assert!(
            !writer
                .object_shards
                .list_paths()
                .await
                .unwrap()
                .contains(&orphan_path),
            "a settled, fenced-out write must no longer retain its candidate"
        );
        let stable = collector.snapshot().await.unwrap();
        assert_eq!(stable.revision(), expected);
        assert!(stable.object(&key).await.unwrap().is_none());

        writer.checkpoint_pause = None;
        let mut retry = MetadataMutation::new();
        retry.add_object(object);
        let committed = writer.commit(&expected, retry).await.unwrap();
        let snapshot = writer.snapshot().await.unwrap();
        assert_eq!(snapshot.revision(), committed.revision);
        assert!(snapshot.object(&key).await.unwrap().is_some());
    }

    #[tokio::test]
    async fn gc_fences_collection_shards_uploaded_before_publication() {
        let _lock = rustfs_test_lock().lock().await;
        let rustfs = Rustfs::start();
        let storage = rustfs_storage(&rustfs).await;
        let mut writer = S3WalMetadataStore::open(storage.clone(), "casita/state", "collector")
            .await
            .unwrap();
        let keep = verified_blob(b"retained across collection race").await;
        let remove = verified_blob(b"removed by collection race").await;
        let keep_key = keep.record().key().clone();
        let remove_key = remove.record().key().clone();
        let mut mutation = MetadataMutation::new();
        mutation.add_object(keep.clone()).add_object(remove);
        let mut expected = writer
            .commit(&writer.opened_snapshot().revision(), mutation)
            .await
            .unwrap()
            .revision;
        for _ in 0..MAX_TAIL_DELTAS {
            expected = writer
                .commit(&expected, MetadataMutation::new())
                .await
                .unwrap()
                .revision;
        }
        let maintenance = S3WalMetadataStore::open(storage, "casita/state", "maintenance")
            .await
            .unwrap();
        // Collection preserves the retained object's original first-commit birth.
        let replacement =
            encode_object_shard(&[StoredObject::unvalidated(keep.record().clone()).born_at(1)])
                .unwrap();
        let replacement_path = writer
            .object_shards
            .referenced_paths(&StateShardMap {
                objects: vec![replacement.reference],
                object_count: 1,
                ..StateShardMap::default()
            })
            .into_iter()
            .next()
            .unwrap();
        let pause = Arc::new(CheckpointPause::default());
        writer.checkpoint_pause = Some(pause.clone());
        let delayed = writer.clone();
        let retained = BTreeSet::from([keep_key.clone()]);
        let commit = tokio::spawn(async move {
            delayed
                .commit(
                    &expected,
                    MetadataMutation::install_retained_objects(retained),
                )
                .await
        });

        pause.reached.notified().await;
        assert!(
            writer
                .object_shards
                .list_paths()
                .await
                .unwrap()
                .contains(&replacement_path)
        );
        maintenance.collect_wal(Duration::ZERO).await.unwrap();
        assert!(
            writer
                .object_shards
                .list_paths()
                .await
                .unwrap()
                .contains(&replacement_path)
        );
        pause.resume.notify_one();
        let outcome = commit.await.unwrap();
        assert!(
            matches!(outcome, Err(MetadataError::Transient(_))),
            "unexpected delayed collection outcome: {outcome:?}"
        );
        crate::flush_repository_leases().await.unwrap();
        maintenance.collect_wal(Duration::ZERO).await.unwrap();
        assert!(
            !writer
                .object_shards
                .list_paths()
                .await
                .unwrap()
                .contains(&replacement_path),
            "a settled, fenced-out write must no longer retain its candidate"
        );
        let stable = maintenance.snapshot().await.unwrap();
        assert!(stable.object(&keep_key).await.unwrap().is_some());
        assert!(stable.object(&remove_key).await.unwrap().is_some());

        writer.checkpoint_pause = None;
        let committed = writer
            .commit(
                &expected,
                MetadataMutation::install_retained_objects(BTreeSet::from([keep_key.clone()])),
            )
            .await
            .unwrap();
        let collected = writer.snapshot().await.unwrap();
        assert_eq!(collected.revision(), committed.revision);
        assert!(collected.object(&keep_key).await.unwrap().is_some());
        assert!(collected.object(&remove_key).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn newer_gc_lease_fences_an_older_maintenance_runner() {
        let _lock = rustfs_test_lock().lock().await;
        let rustfs = Rustfs::start();
        let storage = rustfs_storage(&rustfs).await;
        let first = S3WalMetadataStore::open(storage.clone(), "casita/state", "first-gc")
            .await
            .unwrap();
        let second = S3WalMetadataStore::open(storage, "casita/state", "second-gc")
            .await
            .unwrap();

        let old = first.object_shards.acquire_gc_barrier().await.unwrap();
        let current = second.object_shards.acquire_gc_barrier().await.unwrap();
        assert!(!first.object_shards.owns_barrier(&old).await.unwrap());
        assert!(second.object_shards.owns_barrier(&current).await.unwrap());
        first.object_shards.release_barrier(&old).await.unwrap();
        assert!(second.object_shards.owns_barrier(&current).await.unwrap());
        second
            .object_shards
            .release_barrier(&current)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn repository_retries_checkpoint_admission_after_gc_releases_barrier() {
        let _lock = rustfs_test_lock().lock().await;
        let rustfs = Rustfs::start();
        let storage = rustfs_storage(&rustfs).await;
        let store = S3WalMetadataStore::open(storage.clone(), "retry/state", "checkpoint-writer")
            .await
            .unwrap();
        let mut revision = store.opened_snapshot().revision();
        for _ in 0..MAX_TAIL_DELTAS {
            revision = store
                .commit(&revision, MetadataMutation::new())
                .await
                .unwrap()
                .revision;
        }
        let gc = store.object_shards.acquire_gc_barrier().await.unwrap();
        store.reset_read_stats();
        let payloads = crate::MemoryBlobStore::new();
        let repository = Arc::new(crate::repository::Repository::new(payloads.clone(), store));
        let writer = repository.clone();
        let name = RootName::try_from("checkpoint/retry").unwrap();
        let output = name.clone();
        let publishing = tokio::spawn(async move {
            let session = writer.mutation_session().await.unwrap();
            let object = session
                .stage_blob(b"retry across GC barrier")
                .await
                .unwrap();
            let key = object.record().key().clone();
            session
                .publish_rooted(vec![object], output, key.clone())
                .await
                .unwrap();
            key
        });
        tokio::time::timeout(Duration::from_secs(10), async {
            while repository
                .metadata()
                .read_stats()
                .logical_shard_barrier_get_requests
                < 2
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        assert!(!publishing.is_finished());
        assert_eq!(repository.metadata().read_stats().fragment_put_requests, 0);
        repository
            .metadata()
            .object_shards
            .release_barrier(&gc)
            .await
            .unwrap();
        let key = publishing.await.unwrap();
        crate::flush_repository_leases().await.unwrap();
        let reopened = S3WalMetadataStore::open(storage, "retry/state", "fresh-reader")
            .await
            .unwrap();
        assert_eq!(
            reopened
                .snapshot()
                .await
                .unwrap()
                .root(&name)
                .await
                .unwrap(),
            Some(key.clone())
        );
        let reader = crate::repository::Repository::new(payloads, reopened);
        let (_, mut stream) = reader.open_payload(&key).await.unwrap().unwrap();
        let mut bytes = Vec::new();
        tokio::io::AsyncReadExt::read_to_end(&mut stream, &mut bytes)
            .await
            .unwrap();
        assert_eq!(bytes, b"retry across GC barrier");
    }

    #[tokio::test]
    async fn steady_checkpoint_barrier_costs_one_get_and_two_puts() {
        let _lock = rustfs_test_lock().lock().await;
        let rustfs = Rustfs::start();
        let storage = rustfs_storage(&rustfs).await;
        let store = S3WalMetadataStore::open(storage, "casita/state", "request-counter")
            .await
            .unwrap();
        let mut revision = store.opened_snapshot().revision();

        // Cross the first checkpoint boundary to initialize the barrier marker.
        for _ in 0..=MAX_TAIL_DELTAS {
            revision = store
                .commit(&revision, MetadataMutation::new())
                .await
                .unwrap()
                .revision;
        }
        store.reset_read_stats();

        for _ in 0..MAX_TAIL_DELTAS {
            revision = store
                .commit(&revision, MetadataMutation::new())
                .await
                .unwrap()
                .revision;
        }
        let delta_stats = store.read_stats();
        assert_eq!(delta_stats.logical_shard_barrier_get_requests, 0);
        assert_eq!(delta_stats.logical_shard_barrier_put_requests, 0);

        revision = store
            .commit(&revision, MetadataMutation::new())
            .await
            .unwrap()
            .revision;
        let checkpoint_stats = store.read_stats();
        assert_eq!(checkpoint_stats.fragment_put_requests, 9);
        assert_eq!(checkpoint_stats.manifest_put_requests, 9);
        assert_eq!(checkpoint_stats.logical_shard_barrier_get_requests, 1);
        assert_eq!(checkpoint_stats.logical_shard_barrier_put_requests, 2);
        assert_eq!(store.snapshot().await.unwrap().revision(), revision);
    }

    #[tokio::test]
    async fn collection_pages_retained_state_without_materializing_a_global_set() {
        let storage = Arc::new(object_store::memory::InMemory::new());
        let store = S3WalMetadataStore::open(storage, "casita/state", "collector")
            .await
            .unwrap();
        let mut objects = Vec::new();
        for index in 0..1_300_u32 {
            objects.push(verified_blob(&index.to_le_bytes()).await);
        }
        let mut retained = objects
            .iter()
            .map(|object| object.record().key().clone())
            .collect::<Vec<_>>();
        retained.sort();
        retained.truncate(1_100);
        let root = RootName::try_from("main").unwrap();
        let mut mutation = MetadataMutation::new();
        mutation
            .add_objects(objects)
            .set_root(root.clone(), retained[0].clone());
        let revision = store
            .commit(&store.opened_snapshot().revision(), mutation)
            .await
            .unwrap()
            .revision;
        let page_calls = Arc::new(AtomicU64::new(0));
        let contains_calls = Arc::new(AtomicU64::new(0));
        let source = Arc::new(ProbedRetained {
            keys: retained.clone(),
            page_calls: page_calls.clone(),
            contains_calls: contains_calls.clone(),
        });
        let collected = store
            .commit(&revision, MetadataMutation::install_retained_source(source))
            .await
            .unwrap();
        assert_eq!(collected.objects_removed, 200);
        assert_eq!(page_calls.load(Ordering::Relaxed), 3);
        assert!(contains_calls.load(Ordering::Relaxed) >= 1);

        let snapshot = store.snapshot().await.unwrap();
        assert_eq!(
            snapshot.root(&root).await.unwrap(),
            Some(retained[0].clone())
        );
        let records = snapshot.objects().try_collect::<Vec<_>>().await.unwrap();
        assert_eq!(records.len(), 1_100);
        assert!(records.windows(2).all(|pair| pair[0].key() < pair[1].key()));
        assert_eq!(
            records
                .iter()
                .map(|record| record.key().clone())
                .collect::<Vec<_>>(),
            retained
        );
    }

    #[tokio::test]
    async fn root_shard_tombstones_survive_checkpoint_and_reopen() {
        let storage = Arc::new(object_store::memory::InMemory::new());
        let store = S3WalMetadataStore::open(storage.clone(), "casita/state", "first")
            .await
            .unwrap();
        let object = verified_blob(b"root shard target").await;
        let key = object.record().key().clone();
        let name = RootName::try_from("main").unwrap();
        let mut mutation = MetadataMutation::new();
        mutation
            .add_object(object)
            .set_root(name.clone(), key.clone());
        let mut revision = store
            .commit(&store.opened_snapshot().revision(), mutation)
            .await
            .unwrap()
            .revision;
        for _ in 0..MAX_TAIL_DELTAS {
            revision = store
                .commit(&revision, MetadataMutation::new())
                .await
                .unwrap()
                .revision;
        }
        drop(store);

        let reopened = S3WalMetadataStore::open(storage.clone(), "casita/state", "second")
            .await
            .unwrap();
        reopened.reset_read_stats();
        assert_eq!(
            reopened.opened_snapshot().root(&name).await.unwrap(),
            Some(key)
        );
        assert_eq!(reopened.read_stats().logical_shard_get_requests, 1);
        let mut removal = MetadataMutation::new();
        removal.remove_root(name.clone());
        revision = reopened.commit(&revision, removal).await.unwrap().revision;
        assert_eq!(reopened.opened_snapshot().root(&name).await.unwrap(), None);
        for _ in 0..MAX_TAIL_DELTAS {
            revision = reopened
                .commit(&revision, MetadataMutation::new())
                .await
                .unwrap()
                .revision;
        }
        drop(reopened);

        let final_store = S3WalMetadataStore::open(storage, "casita/state", "third")
            .await
            .unwrap();
        let state = final_store
            .checkpoint
            .lock()
            .unwrap()
            .clone()
            .unwrap()
            .state;
        assert_eq!(state.revision, revision);
        assert_eq!(state.root_count, 0);
        assert!(state.base_objects.roots.is_empty());
        assert_eq!(
            final_store.opened_snapshot().root(&name).await.unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn racing_initializers_publish_exactly_one_initial_checkpoint() {
        let _lock = rustfs_test_lock().lock().await;
        let rustfs = Rustfs::start();
        let storage = rustfs_storage(&rustfs).await;

        let (first, second) = tokio::join!(
            S3WalMetadataStore::open(storage.clone(), "casita/state", "first"),
            S3WalMetadataStore::open(storage, "casita/state", "second")
        );
        let first = first.unwrap();
        let second = second.unwrap();
        let revision = first.snapshot().await.unwrap().revision();

        assert_eq!(second.snapshot().await.unwrap().revision(), revision);
        assert_eq!(
            first
                .reader()
                .await
                .unwrap()
                .next_write_timestamp()
                .await
                .unwrap()
                .offset(),
            2
        );
    }

    #[tokio::test]
    async fn unchanged_manifest_reuses_the_validated_checkpoint() {
        let _lock = rustfs_test_lock().lock().await;
        let rustfs = Rustfs::start();
        let storage = rustfs_storage(&rustfs).await;
        let store = S3WalMetadataStore::open(storage, "casita/state", "reader")
            .await
            .unwrap();
        let cached_before = store
            .checkpoint
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .state
            .clone();
        let open_stats = store.read_stats();
        assert_eq!(open_stats.fragment_get_requests, 0);
        assert_eq!(open_stats.fragment_get_bytes, 0);
        assert!(open_stats.checkpoint_bytes > 0);
        assert_eq!(open_stats.checkpoint_objects, 0);
        assert_eq!(open_stats.checkpoint_roots, 0);
        store.reset_read_stats();

        assert_eq!(store.opened_snapshot().revision(), cached_before.revision);
        let seeded_stats = store.read_stats();
        assert_eq!(seeded_stats.manifest_refresh_requests, 0);
        assert_eq!(seeded_stats.fragment_get_requests, 0);

        assert_eq!(
            store.snapshot().await.unwrap().revision(),
            cached_before.revision
        );
        let snapshot_stats = store.read_stats();
        assert_eq!(snapshot_stats.manifest_refresh_requests, 1);
        assert_eq!(snapshot_stats.checkpoint_cache_hits, 1);
        assert_eq!(snapshot_stats.checkpoint_cache_misses, 0);
        assert_eq!(snapshot_stats.manifest_load_requests, 0);
        assert_eq!(snapshot_stats.fragment_get_requests, 0);

        let cached_after = store
            .checkpoint
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .state
            .clone();
        assert!(Arc::ptr_eq(&cached_before, &cached_after));

        store.reset_read_stats();
        store
            .commit(&cached_after.revision, MetadataMutation::new())
            .await
            .unwrap();
        let commit_stats = store.read_stats();
        assert_eq!(commit_stats.manifest_refresh_requests, 0);
        assert_eq!(commit_stats.manifest_load_requests, 0);
        assert_eq!(commit_stats.fragment_get_requests, 0);
        assert_eq!(commit_stats.fragment_put_requests, 1);
        assert_eq!(commit_stats.manifest_put_requests, 1);
    }

    #[tokio::test]
    async fn changed_manifest_refreshes_the_cached_checkpoint() {
        let _lock = rustfs_test_lock().lock().await;
        let rustfs = Rustfs::start();
        let storage = rustfs_storage(&rustfs).await;
        let reader = S3WalMetadataStore::open(storage.clone(), "casita/state", "reader")
            .await
            .unwrap();
        let writer = S3WalMetadataStore::open(storage, "casita/state", "writer")
            .await
            .unwrap();
        let expected = reader.snapshot().await.unwrap().revision();
        let cached_before = reader
            .checkpoint
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .state
            .clone();
        let committed = writer
            .commit(&expected, MetadataMutation::new())
            .await
            .unwrap();
        reader.reset_read_stats();

        assert_eq!(
            reader.snapshot().await.unwrap().revision(),
            committed.revision
        );
        let refresh_stats = reader.read_stats();
        assert_eq!(refresh_stats.manifest_refresh_requests, 1);
        assert_eq!(refresh_stats.checkpoint_cache_hits, 0);
        assert_eq!(refresh_stats.checkpoint_cache_misses, 1);
        assert_eq!(refresh_stats.manifest_load_requests, 1);
        // One GET for the cumulative delta tail and one for its immutable
        // checkpoint, independent of the number of deltas in that tail.
        assert_eq!(refresh_stats.fragment_get_requests, 2);
        assert_eq!(refresh_stats.fragment_records, 2);
        assert!(refresh_stats.fragment_record_bytes >= refresh_stats.checkpoint_bytes);
        assert!(refresh_stats.fragment_get_bytes >= refresh_stats.checkpoint_bytes);

        let cached_after = reader
            .checkpoint
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .state
            .clone();
        assert!(!Arc::ptr_eq(&cached_before, &cached_after));
    }

    #[tokio::test]
    async fn cloned_handle_serializes_same_revision_commits() {
        let storage = Arc::new(object_store::memory::InMemory::new());
        let store = S3WalMetadataStore::open(storage, "casita/state", "writer")
            .await
            .unwrap();
        let clone = store.clone();
        let expected = store.snapshot().await.unwrap().revision();

        let (left, right) = tokio::join!(
            store.commit(&expected, MetadataMutation::new()),
            clone.commit(&expected, MetadataMutation::new())
        );
        let outcomes = [left, right];
        assert_eq!(outcomes.iter().filter(|outcome| outcome.is_ok()).count(), 1);
        assert!(
            outcomes
                .iter()
                .any(|outcome| matches!(outcome, Err(MetadataError::StaleRevision { .. })))
        );
    }

    #[tokio::test]
    async fn high_fanout_cloned_commits_have_one_durable_winner() {
        let storage = Arc::new(object_store::memory::InMemory::new());
        let store = S3WalMetadataStore::open(storage, "casita/state", "writer")
            .await
            .unwrap();
        let expected = store.snapshot().await.unwrap().revision();
        let outcomes = futures::future::join_all((0..8).map(|_| {
            let store = store.clone();
            boxed_wal_future(async move { store.commit(&expected, MetadataMutation::new()).await })
        }))
        .await;
        let winners = outcomes
            .iter()
            .filter_map(|outcome| outcome.as_ref().ok())
            .collect::<Vec<_>>();

        assert_eq!(winners.len(), 1, "unexpected commit outcomes: {outcomes:?}");
        assert_eq!(
            outcomes
                .iter()
                .filter(|outcome| matches!(outcome, Err(MetadataError::StaleRevision { .. })))
                .count(),
            7,
            "unexpected commit outcomes: {outcomes:?}"
        );
        assert_eq!(
            store.snapshot().await.unwrap().revision(),
            winners[0].revision
        );
    }

    #[tokio::test]
    async fn tail_checkpoint_is_selected_from_a_multi_record_fragment() {
        let _lock = rustfs_test_lock().lock().await;
        let rustfs = Rustfs::start();
        let storage = rustfs_storage(&rustfs).await;
        let store = S3WalMetadataStore::open(storage, "casita/state", "writer")
            .await
            .unwrap();
        let loaded = store.load_state_at_manifest().await.unwrap();
        let first = StateData::empty().unwrap();
        let second = StateData::empty().unwrap();
        store
            .writer
            .append_many_with_options(
                vec![
                    encode_state(&first).unwrap(),
                    encode_state(&second).unwrap(),
                ],
                Some(
                    s3wal::AppendOptions::default()
                        .with_required_fragment_start(loaded.next_write_position),
                ),
                None,
            )
            .await
            .unwrap();

        assert_eq!(store.snapshot().await.unwrap().revision(), second.revision);
        let committed = store
            .commit(&second.revision, MetadataMutation::new())
            .await
            .unwrap();
        assert_eq!(
            committed.revision,
            store.snapshot().await.unwrap().revision()
        );
    }

    #[tokio::test]
    async fn commit_conditions_on_the_manifest_that_supplied_its_state() {
        let _lock = rustfs_test_lock().lock().await;
        let rustfs = Rustfs::start();
        let storage = rustfs_storage(&rustfs).await;
        let delayed = S3WalMetadataStore::open(storage.clone(), "casita/state", "delayed")
            .await
            .unwrap();
        let winner = S3WalMetadataStore::open(storage, "casita/state", "winner")
            .await
            .unwrap();
        let expected = delayed.snapshot().await.unwrap().revision();
        let loaded = delayed.load_state_at_manifest().await.unwrap();
        let committed = winner
            .commit(&expected, MetadataMutation::new())
            .await
            .unwrap();

        let outcome = delayed
            .commit_loaded(expected, MetadataMutation::new(), None, loaded)
            .await;
        assert!(
            matches!(
                outcome,
                Err(MetadataError::StaleRevision { actual, .. }) if actual == committed.revision
            ),
            "unexpected delayed commit outcome: {outcome:?}"
        );
    }

    // A GC split can leave a shallower snapshot after a full run. Rolling
    // the middle pair must preserve both neighbours in log order.
    #[test]
    fn snapshot_rollover_preserves_retained_ranges_after_collection() {
        use s3wal::{
            FragmentSeqNo, LogPosition, Manifest, Setsum, SnapshotOptions, SnapshotPointer,
        };

        let mut manifest = Manifest::new_empty("rollover");
        for (offset, depth) in (1_u8..).zip([3, 2, 2, 1]) {
            let start = LogPosition::from_offset(u64::from(offset));
            let mut setsum = Setsum::default();
            setsum.insert(&[offset]);
            manifest.setsum += setsum;
            manifest.acc_bytes += 1;
            manifest.snapshots.push(SnapshotPointer {
                path_to_snapshot: s3wal::unprefixed_snapshot_path(setsum),
                depth,
                setsum,
                start,
                limit: start + 1usize,
                num_bytes: 1,
            });
        }
        let seq_no = FragmentSeqNo::from_u64(5);
        manifest.apply_fragment(s3wal::Fragment {
            path: s3wal::unprefixed_fragment_path(seq_no),
            seq_no,
            start: LogPosition::from_offset(5),
            limit: LogPosition::from_offset(6),
            num_bytes: 1,
            setsum: Setsum::default(),
        });
        manifest.scrub().unwrap();
        let before = manifest.clone();
        let options = SnapshotOptions {
            snapshot_rollover_threshold: 2,
            fragment_rollover_threshold: 2,
        };
        let parent = manifest.generate_snapshot(options, "rollover").unwrap();
        assert_eq!(parent.snapshots, before.snapshots[1..3]);
        manifest.apply_snapshot(&parent).unwrap();
        assert_eq!(
            manifest.snapshots,
            [
                before.snapshots[0].clone(),
                parent.to_pointer(),
                before.snapshots[3].clone()
            ]
        );
        assert_eq!(manifest.fragments, before.fragments);
        manifest.scrub().unwrap();
    }

    #[tokio::test]
    async fn collect_wal_replaces_the_delta_tail_with_a_latest_fence() {
        let _lock = rustfs_test_lock().lock().await;
        let rustfs = Rustfs::start();
        let storage = rustfs_storage(&rustfs).await;
        let store = S3WalMetadataStore::open(storage, "casita/state", "maintenance")
            .await
            .unwrap();
        let mut expected = store.snapshot().await.unwrap().revision();
        for _ in 0..3 {
            expected = store
                .commit(&expected, MetadataMutation::new())
                .await
                .unwrap()
                .revision;
        }
        let old_checkpoint_position = store
            .load_state_at_manifest()
            .await
            .unwrap()
            .base_position()
            .unwrap();

        store.collect_wal(Duration::ZERO).await.unwrap();
        store.collect_wal(Duration::ZERO).await.unwrap();

        assert_eq!(store.snapshot().await.unwrap().revision(), expected);
        let fenced = store.load_state_at_manifest().await.unwrap();
        let fence_position = fenced.base_position().unwrap();
        assert!(fenced.tail_deltas.is_empty());
        assert_eq!(fence_position, fenced.latest_position().unwrap());
        assert!(fence_position > old_checkpoint_position);
        assert_eq!(
            store
                .reader()
                .await
                .unwrap()
                .oldest_timestamp()
                .await
                .unwrap(),
            fence_position
        );
    }

    #[tokio::test]
    async fn collect_wal_honors_an_older_named_cursor() {
        let _lock = rustfs_test_lock().lock().await;
        let rustfs = Rustfs::start();
        let storage = rustfs_storage(&rustfs).await;
        let prefix = "casita/state";
        let store = S3WalMetadataStore::open(storage.clone(), prefix, "maintenance")
            .await
            .unwrap();
        let old_object = verified_blob(b"state retained only by an older cursor").await;
        let old_key = old_object.record().key().clone();
        let mut mutation = MetadataMutation::new();
        mutation.add_object(old_object);
        let mut expected = store
            .commit(&store.snapshot().await.unwrap().revision(), mutation)
            .await
            .unwrap()
            .revision;
        for _ in 0..MAX_TAIL_DELTAS {
            expected = store
                .commit(&expected, MetadataMutation::new())
                .await
                .unwrap()
                .revision;
        }
        let pinned = store.load_state_at_manifest().await.unwrap();
        assert!(pinned.tail_deltas.is_empty());
        let pinned_position = pinned.latest_position().unwrap();
        let old_paths = store
            .object_shards
            .referenced_paths(pinned.state.as_ref().unwrap().base_objects.as_ref());
        assert!(!old_paths.is_empty());
        expected = store
            .commit(
                &expected,
                MetadataMutation::install_retained_objects(BTreeSet::new()),
            )
            .await
            .unwrap()
            .revision;
        assert!(
            store
                .snapshot()
                .await
                .unwrap()
                .object(&old_key)
                .await
                .unwrap()
                .is_none()
        );
        let cursor_store = s3wal::CursorStore::new(
            s3wal::CursorStoreOptions::default(),
            Arc::new(s3wal::Storage::new(storage)),
            prefix.to_owned(),
            "emergency".to_owned(),
        );
        let cursor_name = s3wal::CursorName::new("emergency").unwrap();
        let cursor = s3wal::Cursor {
            position: pinned_position,
            epoch_us: s3wal::now_micros(),
            writer: String::new(),
        };
        boxed_wal_future(cursor_store.init(&cursor_name, cursor))
            .await
            .unwrap();

        boxed_wal_future(store.collect_wal(Duration::ZERO))
            .await
            .unwrap();

        assert_eq!(store.snapshot().await.unwrap().revision(), expected);
        let remaining = store.object_shards.list_paths().await.unwrap();
        assert!(old_paths.iter().all(|path| remaining.contains(path)));
        assert_eq!(
            store
                .reader()
                .await
                .unwrap()
                .oldest_timestamp()
                .await
                .unwrap(),
            pinned_position
        );
    }

    #[tokio::test]
    async fn open_rejects_unversioned_manifest_without_overwriting_it() {
        use object_store::{ObjectStoreExt, path::Path};
        let storage = Arc::new(object_store::memory::InMemory::new());
        let path = Path::from("legacy/manifest/MANIFEST");
        let legacy = br#"{"fragments":[],"snapshots":[]}"#;
        storage.put(&path, legacy.as_slice().into()).await.unwrap();
        assert!(matches!(
            S3WalMetadataStore::open(storage.clone(), "legacy", "writer").await,
            Err(MetadataError::Corruption(_))
        ));
        assert_eq!(
            storage
                .get(&path)
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap()
                .as_ref(),
            legacy
        );
    }

    #[tokio::test]
    async fn reopen_rejects_valid_fragment_with_the_wrong_setsum() {
        use object_store::{ObjectStoreExt, path::Path};
        let storage = Arc::new(object_store::memory::InMemory::new());
        for prefix in ["target", "source"] {
            S3WalMetadataStore::open(storage.clone(), prefix, prefix)
                .await
                .unwrap();
        }
        let fragment = s3wal::unprefixed_fragment_path(s3wal::FragmentSeqNo::BEGIN);
        let source = Path::from(format!("source/{fragment}"));
        let target = Path::from(format!("target/{fragment}"));
        storage.copy(&source, &target).await.unwrap();

        assert!(matches!(
            S3WalMetadataStore::open(storage, "target", "reader").await,
            Err(MetadataError::Corruption(message)) if message.contains("mismatched setsum")
        ));
    }

    #[tokio::test]
    async fn rustfs_metadata_handles_share_online_pins_without_logical_commits() {
        let _lock = rustfs_test_lock().lock().await;
        let rustfs = Rustfs::start();
        let storage = rustfs_storage(&rustfs).await;
        let first = S3WalMetadataStore::open(storage.clone(), "pin-identity/state", "first")
            .await
            .unwrap();
        let second = S3WalMetadataStore::open(storage, "pin-identity/state", "second")
            .await
            .unwrap();
        let revision = first.snapshot().await.unwrap().revision();
        let pin = crate::metadata::DataPinLease::acquire(
            first.pin_store().await.unwrap(),
            crate::metadata::DataPin {
                scope: crate::metadata::PinScope::Staging,
                catalog: None,
                resources: BTreeSet::new(),
            },
        )
        .await
        .unwrap();
        let ledger = second.pin_store().await.unwrap();
        assert!(
            ledger
                .inventory()
                .await
                .unwrap()
                .pins
                .contains_key(pin.token())
        );
        assert_eq!(second.snapshot().await.unwrap().revision(), revision);
        drop(pin);
        crate::flush_repository_leases().await.unwrap();
        assert!(ledger.inventory().await.unwrap().pins.is_empty());
    }

    #[tokio::test]
    async fn rustfs_serializes_racing_writers_with_the_wal_manifest() {
        let _lock = rustfs_test_lock().lock().await;
        let rustfs = Rustfs::start();
        let storage = rustfs_storage(&rustfs).await;
        let first = S3WalMetadataStore::open(storage.clone(), "casita/state", "first")
            .await
            .unwrap();
        let second = S3WalMetadataStore::open(storage, "casita/state", "second")
            .await
            .unwrap();
        let expected = first.snapshot().await.unwrap().revision();
        assert_eq!(second.snapshot().await.unwrap().revision(), expected);

        let (left, right) = tokio::join!(
            first.commit(&expected, MetadataMutation::new()),
            second.commit(&expected, MetadataMutation::new())
        );
        let outcomes = [left, right];
        assert_eq!(outcomes.iter().filter(|result| result.is_ok()).count(), 1);
        assert!(
            outcomes
                .iter()
                .any(|result| matches!(result, Err(MetadataError::StaleRevision { .. }))),
            "unexpected racing writer outcomes: {outcomes:?}"
        );
    }

    #[tokio::test]
    async fn rustfs_transfers_payloads_and_publishes_the_root_between_s3_prefixes() {
        let _lock = rustfs_test_lock().lock().await;
        let rustfs = Rustfs::start();
        let storage = rustfs_storage(&rustfs).await;
        let source = rustfs_repository(storage.clone(), "source", "source-runner").await;
        let destination =
            rustfs_repository(storage.clone(), "destination", "destination-runner").await;
        let input = tempfile::tempdir().unwrap();
        source.payloads().reset_pack_read_stats();
        let mut payload = vec![0; 1024 * 1024];
        let mut random = 0x4d59_5df4_d0f3_3173_u64;
        for byte in &mut payload {
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            *byte = random as u8;
        }
        std::fs::write(input.path().join("payload"), payload).unwrap();
        let name = RootName::try_from("releases/current").unwrap();
        let root = source
            .import(crate::import::FilesystemImport::new(
                input.path(),
                name.clone(),
            ))
            .await
            .unwrap();
        let publication = source.payloads().pack_read_stats().unwrap();
        assert_eq!(publication.index_put_requests, 0);
        assert!(
            source
                .metadata()
                .snapshot()
                .await
                .unwrap()
                .payload_catalog()
                .is_some()
        );
        let source_reader = rustfs_repository(storage.clone(), "source", "source-reader").await;
        source_reader.payloads().reset_pack_read_stats();

        let result = crate::transfer(
            &source_reader,
            &destination,
            crate::TransferRequest {
                objects: vec![crate::ObjectRequest {
                    key: root.clone(),
                    recursive: true,
                }],
                roots: vec![crate::DestinationRoot {
                    name: name.clone(),
                    target: root.clone(),
                }],
            },
            crate::sync::TransferOptions::default(),
        )
        .await
        .unwrap();
        assert!(result.progress.payloads_sent > 0);
        assert!(result.progress.chunks_sent > 0);
        let source_reads = source_reader.payloads().pack_read_stats().unwrap();
        assert!(source_reads.chunk_range_requests > 0);
        assert!(source_reads.whole_pack_requests <= source_reads.chunk_range_requests);
        // Concurrent traversal need not visit adjacent ranges consecutively.
        // Whether it retained ranges or promoted packs, the whole small fixture
        // must now be readable from the bounded cache without backend reads.
        source_reader.payloads().reset_pack_read_stats();
        assert!(matches!(
            source_reader.verify_closure(&root).await.unwrap(),
            crate::ClosureStatus::Complete { .. }
        ));
        let warm_reads = source_reader.payloads().pack_read_stats().unwrap();
        assert!(warm_reads.cache_hits > 0);
        assert_eq!(warm_reads.chunk_range_requests, 0);
        assert_eq!(warm_reads.whole_pack_requests, 0);
        assert_eq!(
            destination
                .metadata()
                .snapshot()
                .await
                .unwrap()
                .root(&name)
                .await
                .unwrap(),
            Some(root.clone())
        );
        assert!(matches!(
            destination.verify_closure(&root).await.unwrap(),
            crate::ClosureStatus::Complete { .. }
        ));

        let objects = storage;
        for prefix in ["source", "destination"] {
            let packs = objects
                .list(Some(&crate::object_store::path::Path::from(format!(
                    "{prefix}/payloads/packs/b3"
                ))))
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            let loose = objects
                .list(Some(&crate::object_store::path::Path::from(format!(
                    "{prefix}/payloads/chunks/b3"
                ))))
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert!(!packs.is_empty(), "{prefix} wrote no chunk pack");
            assert!(loose.is_empty(), "{prefix} still wrote loose chunks");
        }
    }

    #[tokio::test]
    async fn rustfs_racing_repositories_rebase_state_catalog_without_losing_packs() {
        let _lock = rustfs_test_lock().lock().await;
        let rustfs = Rustfs::start();
        let storage = rustfs_storage(&rustfs).await;
        let first = rustfs_repository(storage.clone(), "racing", "first-runner").await;
        let second = rustfs_repository(storage.clone(), "racing", "second-runner").await;
        first
            .payloads()
            .set_pack_catalog_rebase_run_bytes_for_test(1);
        second
            .payloads()
            .set_pack_catalog_rebase_run_bytes_for_test(1);
        first.payloads().reset_pack_read_stats();
        second.payloads().reset_pack_read_stats();

        let first_input = tempfile::tempdir().unwrap();
        let second_input = tempfile::tempdir().unwrap();
        std::fs::write(first_input.path().join("first"), b"first racing payload").unwrap();
        std::fs::write(second_input.path().join("second"), b"second racing payload").unwrap();
        let first_name = RootName::try_from("racing/first").unwrap();
        let second_name = RootName::try_from("racing/second").unwrap();
        let (first_result, second_result) = tokio::join!(
            first.import(crate::import::FilesystemImport::new(
                first_input.path(),
                first_name.clone()
            )),
            second.import(crate::import::FilesystemImport::new(
                second_input.path(),
                second_name.clone()
            )),
        );
        let first_root = first_result.unwrap();
        let second_root = second_result.unwrap();
        crate::flush_repository_leases().await.unwrap();
        // The winner may start the forced immutable-shard rebase while the
        // stale racer rebases its WAL mutation without duplicating that work.
        let first_index_puts = first
            .payloads()
            .pack_read_stats()
            .unwrap()
            .index_put_requests;
        let second_index_puts = second
            .payloads()
            .pack_read_stats()
            .unwrap()
            .index_put_requests;
        assert!(first_index_puts + second_index_puts > 0);

        // Open a fresh handle on the winning WAL root. A normal commit starts
        // the shard rewrite; draining waits for its independent atomic catalog
        // publication without requiring another user write.
        let installer = rustfs_repository(storage.clone(), "racing", "installer-runner").await;
        installer
            .payloads()
            .set_pack_catalog_rebase_run_bytes_for_test(1);
        let trigger_input = tempfile::tempdir().unwrap();
        std::fs::write(
            trigger_input.path().join("trigger"),
            b"trigger background catalog rebase",
        )
        .unwrap();
        installer
            .import(crate::import::FilesystemImport::new(
                trigger_input.path(),
                RootName::try_from("racing/trigger").unwrap(),
            ))
            .await
            .unwrap();
        crate::flush_repository_leases().await.unwrap();
        let install_input = tempfile::tempdir().unwrap();
        std::fs::write(
            install_input.path().join("install"),
            b"install completed catalog rebase",
        )
        .unwrap();
        installer
            .import(crate::import::FilesystemImport::new(
                install_input.path(),
                RootName::try_from("racing/install").unwrap(),
            ))
            .await
            .unwrap();
        crate::flush_repository_leases().await.unwrap();

        let reader = rustfs_repository(storage, "racing", "reader").await;
        let reader_stats = reader.payloads().pack_read_stats().unwrap();
        assert!(reader_stats.index_sharded_base);
        assert!(!reader_stats.index_checkpoint_base);
        assert_eq!(reader_stats.index_run_objects, 0);
        assert_eq!(reader_stats.index_pointer_requests, 0);
        assert_eq!(reader_stats.index_requests, 1);
        assert_eq!(reader_stats.list_requests, 0);
        let hold = reader.retention_hold().await.unwrap();
        assert_eq!(
            hold.snapshot().root(&first_name).await.unwrap(),
            Some(first_root.clone())
        );
        assert_eq!(
            hold.snapshot().root(&second_name).await.unwrap(),
            Some(second_root.clone())
        );
        assert!(matches!(
            hold.verify_closure(&first_root).await.unwrap(),
            crate::ClosureStatus::Complete { .. }
        ));
        assert!(matches!(
            hold.verify_closure(&second_root).await.unwrap(),
            crate::ClosureStatus::Complete { .. }
        ));
    }

    // A WAL collection appends a checkpoint without changing the revision. A
    // writer whose view of the log predates it misses that checkpoint's
    // position, reloads the same revision, and must rebuild its append on the
    // log as it now is. The writer's cached base references no shards, so it
    // is used without re-reading the manifest, which makes the miss certain.

    async fn assert_a_fresh_handle_reads(
        storage: Arc<dyn object_store::ObjectStore>,
        prefix: &str,
        revision: RepositoryRevision,
        present: &[ObjectKey],
        absent: &[ObjectKey],
    ) {
        let reader = S3WalMetadataStore::open(storage, prefix, "reader")
            .await
            .unwrap();
        let snapshot = reader.snapshot().await.unwrap();
        assert_eq!(snapshot.revision(), revision);
        for key in present {
            assert!(snapshot.object(key).await.unwrap().is_some(), "{key}");
        }
        for key in absent {
            assert!(snapshot.object(key).await.unwrap().is_none(), "{key}");
        }
    }

    #[tokio::test]
    async fn rustfs_a_delta_commit_retried_past_a_wal_collection_keeps_the_log_readable() {
        let _lock = rustfs_test_lock().lock().await;
        let rustfs = Rustfs::start();
        let storage = rustfs_storage(&rustfs).await;
        let prefix = "retried-delta/state";
        let writer = S3WalMetadataStore::open(storage.clone(), prefix, "writer")
            .await
            .unwrap();
        let collector = S3WalMetadataStore::open(storage.clone(), prefix, "collector")
            .await
            .unwrap();
        let objects = [
            verified_blob(b"written before the collection").await,
            verified_blob(b"written after the collection").await,
            verified_blob(b"written by the next commit").await,
        ];
        let keys = objects
            .iter()
            .map(|object| object.record().key().clone())
            .collect::<Vec<_>>();
        let [before, retried, next] = objects;

        let mut mutation = MetadataMutation::new();
        mutation.add_object(before);
        let expected = writer
            .commit(&writer.opened_snapshot().revision(), mutation)
            .await
            .unwrap()
            .revision;
        collector.collect_wal(Duration::ZERO).await.unwrap();

        let mut mutation = MetadataMutation::new();
        mutation.add_object(retried);
        let expected = writer.commit(&expected, mutation).await.unwrap().revision;
        let mut mutation = MetadataMutation::new();
        mutation.add_object(next);
        let committed = writer.commit(&expected, mutation).await.unwrap().revision;
        assert_a_fresh_handle_reads(storage, prefix, committed, &keys, &[]).await;
    }

    #[tokio::test]
    async fn rustfs_a_checkpointing_commit_retried_past_a_wal_collection_keeps_the_log_readable() {
        let _lock = rustfs_test_lock().lock().await;
        let rustfs = Rustfs::start();
        let storage = rustfs_storage(&rustfs).await;
        let prefix = "retried-checkpoint/state";
        let writer = S3WalMetadataStore::open(storage.clone(), prefix, "writer")
            .await
            .unwrap();
        let collector = S3WalMetadataStore::open(storage.clone(), prefix, "collector")
            .await
            .unwrap();
        let mut expected = writer.opened_snapshot().revision();
        for _ in 0..MAX_TAIL_DELTAS {
            expected = writer
                .commit(&expected, MetadataMutation::new())
                .await
                .unwrap()
                .revision;
        }
        collector.collect_wal(Duration::ZERO).await.unwrap();

        // One delta past a full tail: this commit plans a checkpoint.
        let object = verified_blob(b"committed past the collection").await;
        let key = object.record().key().clone();
        let mut mutation = MetadataMutation::new();
        mutation.add_object(object);
        let expected = writer.commit(&expected, mutation).await.unwrap().revision;
        let committed = writer
            .commit(&expected, MetadataMutation::new())
            .await
            .unwrap()
            .revision;
        assert_a_fresh_handle_reads(storage, prefix, committed, &[key], &[]).await;
    }

    #[tokio::test]
    async fn rustfs_a_logical_collection_retried_past_a_wal_collection_keeps_the_log_readable() {
        let _lock = rustfs_test_lock().lock().await;
        let rustfs = Rustfs::start();
        let storage = rustfs_storage(&rustfs).await;
        let prefix = "retried-collection/state";
        let writer = S3WalMetadataStore::open(storage.clone(), prefix, "writer")
            .await
            .unwrap();
        let collector = S3WalMetadataStore::open(storage.clone(), prefix, "collector")
            .await
            .unwrap();
        let kept = verified_blob(b"kept by the logical collection").await;
        let dropped = verified_blob(b"dropped by the logical collection").await;
        let later = verified_blob(b"written after the logical collection").await;
        let kept_key = kept.record().key().clone();
        let dropped_key = dropped.record().key().clone();
        let later_key = later.record().key().clone();

        let mut mutation = MetadataMutation::new();
        mutation.add_object(kept).add_object(dropped);
        let expected = writer
            .commit(&writer.opened_snapshot().revision(), mutation)
            .await
            .unwrap()
            .revision;
        collector.collect_wal(Duration::ZERO).await.unwrap();

        let collected = writer
            .commit(
                &expected,
                MetadataMutation::install_retained_objects(BTreeSet::from([kept_key.clone()])),
            )
            .await
            .unwrap();
        assert_eq!(collected.objects_removed, 1);
        let mut mutation = MetadataMutation::new();
        mutation.add_object(later);
        let committed = writer
            .commit(&collected.revision, mutation)
            .await
            .unwrap()
            .revision;
        assert_a_fresh_handle_reads(
            storage,
            prefix,
            committed,
            &[kept_key, later_key],
            &[dropped_key],
        )
        .await;
    }
}
