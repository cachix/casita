//! Immutable, content-addressed logical-state shards for s3wal checkpoints.
//!
//! Object and named-root shards preserve canonical order so complete
//! inventories can concatenate them without a global merge. Object shards
//! contain authenticated blocks and a compact trailing directory; a lookup
//! routes map -> shard -> block. Each fetch authenticates the whole shard.
//! Every read checks the directory and each selected block, including cache
//! hits. Only the requested fields of matching records are decoded.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::io;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, stream};
use object_store::{
    Error as StorageError, ObjectStore, ObjectStoreExt, PutMode, UpdateVersion, path::Path,
};
use tokio::sync::broadcast;

use super::closure::{ClosureWitness, WitnessedClosureRecord};
use crate::Digest;
use crate::metadata::MetadataError;
use crate::object::{BorrowedObjectKey, ObjectKey, ObjectRecord, RootName, RootRecord};

#[cfg(test)]
mod concurrent_reads;
#[cfg(test)]
pub(super) mod decoded_records;
#[cfg(test)]
use decoded_records::DecodedRecordTracker;

const MAP_MAGIC_V1: &[u8; 8] = b"casism01";
const SHARD_MAGIC_V1: &[u8; 8] = b"casis001";
const ROOT_SHARD_MAGIC_V1: &[u8; 8] = b"casir001";
const BLOCK_MAGIC_V2: &[u8; 8] = b"casib002";
const BLOCK_MAGIC_V1: &[u8; 8] = b"casib001";
const DIRECTORY_MAGIC_V1: &[u8; 8] = b"casid001";
const TRAILER_MAGIC_V1: &[u8; 8] = b"casit001";
const MAP_DOMAIN: &[u8] = b"casita logical state shard map v1\0";
const SHARD_DOMAIN: &[u8] = b"casita logical object shard v1\0";
const ROOT_SHARD_DOMAIN: &[u8] = b"casita logical root shard v1\0";
const BARRIER_MAGIC_V1: &[u8; 8] = b"casigc01";
const BARRIER_DOMAIN: &[u8] = b"casita logical shard publication barrier v1\0";
pub(super) const OBJECT_BLOCK_ENTRIES: usize = 512;
const DIGEST_BYTES: usize = 32;
const TRAILER_BYTES: usize = 8 + 8 + 8 + DIGEST_BYTES;
pub(super) const DEFAULT_OBJECT_SHARD_TARGET_BYTES: u64 = 8 * 1024 * 1024;
pub(super) const DEFAULT_ROOT_SHARD_TARGET_BYTES: u64 = 256 * 1024;
pub(super) const MAX_OBJECT_SHARD_BYTES: usize = 64 * 1024 * 1024;
pub(super) const MAX_STATE_MAP_BYTES: usize = 32 * 1024 * 1024;
pub(super) const DEFAULT_SHARD_CACHE_BYTES: usize = 128 * 1024 * 1024;
const MAX_SHARD_REFS: usize = 1 << 20;

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct ObjectShardRef {
    pub(super) first: ObjectKey,
    pub(super) last: ObjectKey,
    pub(super) digest: Digest,
    pub(super) entries: u64,
    pub(super) validated: u64,
    pub(super) encoded_bytes: u64,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(super) struct StateShardMap {
    pub(super) objects: Vec<ObjectShardRef>,
    pub(super) object_count: u64,
    pub(super) validated_count: u64,
    pub(super) roots: Vec<RootShardRef>,
    pub(super) root_count: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct RootShardRef {
    pub(super) first: RootName,
    pub(super) last: RootName,
    pub(super) digest: Digest,
    pub(super) entries: u64,
    pub(super) encoded_bytes: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct ObjectBlockRef {
    first: ObjectKey,
    last: ObjectKey,
    offset: u64,
    encoded_bytes: u64,
    digest: Digest,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct EncodedObjectShard {
    pub(super) reference: ObjectShardRef,
    pub(super) bytes: Bytes,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct EncodedRootShard {
    pub(super) reference: RootShardRef,
    pub(super) bytes: Bytes,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum BarrierMode {
    Idle = 0,
    Checkpoint = 1,
    GarbageCollection = 2,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct BarrierState {
    generation: u64,
    mode: BarrierMode,
    token: [u8; 32],
}

#[derive(Clone, Debug)]
pub(super) struct ShardBarrierLease {
    generation: u64,
    token: [u8; 32],
    etag: Option<UpdateVersion>,
}

/// Cumulative immutable-state shard work for one s3wal handle.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(super) struct ObjectShardStats {
    pub(super) get_requests: u64,
    pub(super) get_bytes: u64,
    pub(super) put_requests: u64,
    pub(super) cache_hits: u64,
    #[cfg(test)]
    pub(super) coalesced_reads: u64,
    pub(super) barrier_get_requests: u64,
    pub(super) barrier_put_requests: u64,
    pub(super) inventory_list_requests: u64,
    pub(super) delete_requests: u64,
}

#[derive(Default)]
struct ObjectShardMetrics {
    get_requests: AtomicU64,
    get_bytes: AtomicU64,
    put_requests: AtomicU64,
    cache_hits: AtomicU64,
    #[cfg(test)]
    coalesced_reads: AtomicU64,
    barrier_get_requests: AtomicU64,
    barrier_put_requests: AtomicU64,
    inventory_list_requests: AtomicU64,
    delete_requests: AtomicU64,
}

/// Immutable object shards below one s3wal repository prefix.
///
/// A point lookup downloads a complete shard on the first access. This keeps
/// cold S3 lookup cost to one request; subsequent records in that shard are
/// served by a strictly byte-bounded local cache.
#[derive(Clone)]
pub(super) struct ObjectShardStorage {
    storage: Arc<dyn ObjectStore>,
    prefix: Arc<Path>,
    pub(super) pins: Arc<dyn super::PinStore>,
    cache: Arc<Mutex<ShardCache>>,
    metrics: Arc<ObjectShardMetrics>,
    // Only operation-scoped clones carry this cell. Cached metadata views and
    // the long-lived store never keep abandoned write candidates pinned.
    write_pin: Option<Arc<tokio::sync::OnceCell<super::DataPinLease>>>,
    #[cfg(test)]
    deletion_pause: Arc<Mutex<Option<Arc<MetadataDeletionPause>>>>,
    #[cfg(test)]
    fetch_control: Option<Arc<concurrent_reads::FetchControl>>,
    #[cfg(test)]
    fetch_delay: Option<FetchDelay>,
}

#[cfg(test)]
#[derive(Default)]
pub(super) struct MetadataDeletionPause {
    pub(super) reached: tokio::sync::Notify,
    pub(super) resume: tokio::sync::Notify,
}

#[cfg(test)]
#[derive(Clone, Copy)]
struct FetchDelay {
    digest: Digest,
    delay: std::time::Duration,
}

// A verified fetch depends on the digest and declared size. Each caller
// still checks the directory and selected blocks against its own reference.
#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
struct FetchKey {
    digest: Digest,
    encoded_bytes: u64,
}

type FetchResult = Result<VerifiedObjectShard, MetadataError>;
// A lone reader needs only the map entry. Allocate a channel when a
// second reader actually needs to wait for the transfer.
type PendingFetches = BTreeMap<FetchKey, Option<broadcast::Sender<FetchResult>>>;

enum Acquisition<'a> {
    Cached(Arc<Bytes>),
    Wait(broadcast::Receiver<FetchResult>),
    Download(PendingFetch<'a>),
}

/// Only fresh storage results can be shared with a caller repairing damage.
enum ShardRead {
    Cached(Arc<Bytes>),
    Downloaded(VerifiedObjectShard),
}

struct PendingFetch<'a> {
    cache: &'a Mutex<ShardCache>,
    key: Option<FetchKey>,
}

impl PendingFetch<'_> {
    fn unregister(&mut self) -> Option<broadcast::Sender<FetchResult>> {
        let key = self.key.take()?;
        // A stranded sender would keep waiters asleep. Recover the guard
        // only for cleanup and leave the cache poisoned for future reads.
        let mut cache = self.cache.lock().unwrap_or_else(|error| error.into_inner());
        cache.pending.remove(&key).flatten()
    }
}

impl Drop for PendingFetch<'_> {
    fn drop(&mut self) {
        self.unregister();
    }
}

struct ShardCache {
    pending: PendingFetches,
    capacity: usize,
    bytes: usize,
    values: BTreeMap<Digest, Arc<Bytes>>,
    recency: VecDeque<Digest>,
}

/// Retain a single response buffer directly. For streamed responses, check
/// every chunk before appending so a bad body cannot grow past the shard size.
async fn read_shard_body(
    object: object_store::GetResult,
    path: &str,
    expected: u64,
) -> Result<Bytes, MetadataError> {
    let invalid = || {
        MetadataError::Corruption(format!(
            "invalid logical shard length at {path}, expected {expected} bytes"
        ))
    };
    let backend = |error| MetadataError::Backend(format!("read logical shard {path}: {error}"));
    if !(1..=MAX_OBJECT_SHARD_BYTES as u64).contains(&expected)
        || object.meta.size != expected
        || object.range != (0..expected)
    {
        return Err(invalid());
    }
    let object_store::GetResultPayload::Stream(chunks) = object.payload else {
        // Local files support a single bounded range read.
        return object.bytes().await.map_err(backend);
    };
    let mut remaining = expected;
    let bounded = chunks.map(|chunk| {
        let bytes = chunk.map_err(backend)?;
        remaining = remaining
            .checked_sub(bytes.len() as u64)
            .ok_or_else(invalid)?;
        Ok::<_, MetadataError>(bytes)
    });
    let bytes = object_store::collect_bytes(bounded, Some(expected)).await?;
    if remaining != 0 {
        return Err(invalid());
    }
    Ok(bytes)
}

// Listed keys and pin resources already contain the literal repository
// prefix. Path::from would percent-encode it again during recovery.
fn shard_location(key: &str) -> Result<Path, MetadataError> {
    Path::parse(key)
        .map_err(|error| MetadataError::Corruption(format!("invalid shard key: {error}")))
}

impl ObjectShardStorage {
    pub(super) fn new(storage: Arc<dyn ObjectStore>, prefix: Path, cache_bytes: usize) -> Self {
        Self {
            pins: Arc::new(super::ObjectPinStore::new(
                storage.clone(),
                prefix.clone().join("online-pins-v1"),
            )),
            storage,
            prefix: Arc::new(prefix),
            cache: Arc::new(Mutex::new(ShardCache::new(cache_bytes))),
            metrics: Arc::new(ObjectShardMetrics::default()),
            write_pin: None,
            #[cfg(test)]
            deletion_pause: Arc::default(),
            #[cfg(test)]
            fetch_control: None,
            #[cfg(test)]
            fetch_delay: None,
        }
    }

    #[cfg(test)]
    pub(super) fn delay_fetch(&mut self, digest: Digest, delay: std::time::Duration) {
        self.fetch_delay = Some(FetchDelay { digest, delay });
    }

    pub(super) fn for_write_operation(&self) -> Self {
        let mut scoped = self.clone();
        scoped.write_pin = Some(Arc::new(tokio::sync::OnceCell::new()));
        scoped
    }

    async fn pin_write(&self, path: &str) -> Result<super::DataPinLease, MetadataError> {
        let resources = BTreeSet::from([super::PinResource::MetadataObject(path.to_owned())]);
        let claimed =
            || MetadataError::Transient("metadata write path is claimed for deletion".into());
        let acquire = || async {
            super::DataPinLease::try_acquire(
                self.pins.clone(),
                super::DataPin {
                    scope: super::PinScope::Metadata,
                    catalog: None,
                    resources: resources.clone(),
                },
            )
            .await?
            .ok_or_else(claimed)
        };
        let pin = match &self.write_pin {
            Some(cell) => cell.get_or_try_init(acquire).await?.clone(),
            None => acquire().await?,
        };
        // A stale candidate must fail promptly, not wait forever on a durable
        // claim left by a failed collector. Its caller can retry after recovery.
        if !pin.try_protect(resources).await? {
            return Err(claimed());
        }
        Ok(pin)
    }

    #[cfg(test)]
    pub(super) fn pause_deletion(&self) -> Arc<MetadataDeletionPause> {
        let pause = Arc::new(MetadataDeletionPause::default());
        *self.deletion_pause.lock().unwrap() = Some(pause.clone());
        pause
    }

    pub(super) fn stats(&self) -> ObjectShardStats {
        ObjectShardStats {
            get_requests: self.metrics.get_requests.load(Ordering::Relaxed),
            get_bytes: self.metrics.get_bytes.load(Ordering::Relaxed),
            put_requests: self.metrics.put_requests.load(Ordering::Relaxed),
            cache_hits: self.metrics.cache_hits.load(Ordering::Relaxed),
            #[cfg(test)]
            coalesced_reads: self.metrics.coalesced_reads.load(Ordering::Relaxed),
            barrier_get_requests: self.metrics.barrier_get_requests.load(Ordering::Relaxed),
            barrier_put_requests: self.metrics.barrier_put_requests.load(Ordering::Relaxed),
            inventory_list_requests: self.metrics.inventory_list_requests.load(Ordering::Relaxed),
            delete_requests: self.metrics.delete_requests.load(Ordering::Relaxed),
        }
    }

    pub(super) fn reset_stats(&self) {
        self.metrics.get_requests.store(0, Ordering::Relaxed);
        self.metrics.get_bytes.store(0, Ordering::Relaxed);
        self.metrics.put_requests.store(0, Ordering::Relaxed);
        self.metrics.cache_hits.store(0, Ordering::Relaxed);
        #[cfg(test)]
        self.metrics.coalesced_reads.store(0, Ordering::Relaxed);
        self.metrics
            .barrier_get_requests
            .store(0, Ordering::Relaxed);
        self.metrics
            .barrier_put_requests
            .store(0, Ordering::Relaxed);
        self.metrics
            .inventory_list_requests
            .store(0, Ordering::Relaxed);
        self.metrics.delete_requests.store(0, Ordering::Relaxed);
    }

    pub(super) async fn acquire_checkpoint_barrier(
        &self,
    ) -> Result<ShardBarrierLease, MetadataError> {
        self.acquire_barrier(BarrierMode::Checkpoint, false).await
    }

    pub(super) async fn acquire_gc_barrier(&self) -> Result<ShardBarrierLease, MetadataError> {
        self.acquire_barrier(BarrierMode::GarbageCollection, true)
            .await
    }

    pub(super) async fn owns_barrier(
        &self,
        lease: &ShardBarrierLease,
    ) -> Result<bool, MetadataError> {
        let (state, _) = self.load_or_initialize_barrier().await?;
        Ok(state.generation == lease.generation && state.token == lease.token)
    }

    pub(super) async fn release_barrier(
        &self,
        lease: &ShardBarrierLease,
    ) -> Result<(), MetadataError> {
        if let Some(etag) = &lease.etag {
            let idle = BarrierState {
                generation: lease.generation,
                mode: BarrierMode::Idle,
                token: [0; 32],
            };
            return match self.put_barrier(&idle, PutMode::Update(etag.clone())).await {
                Ok(_) | Err(MetadataError::Transient(_)) => Ok(()),
                Err(error) => Err(error),
            };
        }
        for _ in 0..8 {
            let (state, etag) = self.load_or_initialize_barrier().await?;
            if state.generation != lease.generation || state.token != lease.token {
                return Ok(());
            }
            let idle = BarrierState {
                generation: state.generation,
                mode: BarrierMode::Idle,
                token: [0; 32],
            };
            match self.put_barrier(&idle, PutMode::Update(etag)).await {
                Ok(_) => return Ok(()),
                Err(MetadataError::Transient(_)) => continue,
                Err(error) => return Err(error),
            }
        }
        Err(MetadataError::Transient(
            "logical shard barrier release remained contended".to_owned(),
        ))
    }

    async fn acquire_barrier(
        &self,
        mode: BarrierMode,
        force: bool,
    ) -> Result<ShardBarrierLease, MetadataError> {
        for _ in 0..8 {
            let (current, etag) = self.load_or_initialize_barrier().await?;
            if !force && current.mode != BarrierMode::Idle {
                return Err(MetadataError::MaintenanceFenced);
            }
            let generation = current.generation.checked_add(1).ok_or_else(|| {
                MetadataError::Corruption("logical shard barrier overflow".to_owned())
            })?;
            let mut token = [0_u8; 32];
            getrandom::fill(&mut token).map_err(|error| {
                MetadataError::Backend(format!("logical shard barrier entropy: {error}"))
            })?;
            let next = BarrierState {
                generation,
                mode,
                token,
            };
            match self.put_barrier(&next, PutMode::Update(etag)).await {
                Ok(etag) => {
                    return Ok(ShardBarrierLease {
                        generation,
                        token,
                        etag,
                    });
                }
                Err(MetadataError::Transient(_)) => continue,
                Err(error) => return Err(error),
            }
        }
        Err(MetadataError::Transient(
            "logical shard barrier acquisition remained contended".to_owned(),
        ))
    }

    async fn load_or_initialize_barrier(
        &self,
    ) -> Result<(BarrierState, UpdateVersion), MetadataError> {
        let path = self.barrier_path();
        loop {
            self.metrics
                .barrier_get_requests
                .fetch_add(1, Ordering::Relaxed);
            match self.storage.get(&path).await {
                Ok(object) => {
                    let version = UpdateVersion {
                        e_tag: object.meta.e_tag.clone(),
                        version: object.meta.version.clone(),
                    };
                    if version.e_tag.is_none() && version.version.is_none() {
                        return Err(MetadataError::Backend(
                            "logical shard barrier read returned no version".to_owned(),
                        ));
                    }
                    let bytes = object.bytes().await.map_err(|error| {
                        MetadataError::Backend(format!(
                            "read logical shard barrier {path}: {error}"
                        ))
                    })?;
                    return Ok((decode_barrier(&bytes)?, version));
                }
                Err(StorageError::NotFound { .. }) => {
                    let idle = encode_barrier(&BarrierState {
                        generation: 0,
                        mode: BarrierMode::Idle,
                        token: [0; 32],
                    });
                    let options = PutMode::Create.into();
                    self.metrics
                        .barrier_put_requests
                        .fetch_add(1, Ordering::Relaxed);
                    match self.storage.put_opts(&path, idle.into(), options).await {
                        Ok(_)
                        | Err(StorageError::AlreadyExists { .. })
                        | Err(StorageError::Precondition { .. }) => continue,
                        Err(error) => {
                            return Err(MetadataError::Backend(format!(
                                "initialize logical shard barrier {path}: {error}"
                            )));
                        }
                    }
                }
                Err(error) => {
                    return Err(MetadataError::Backend(format!(
                        "read logical shard barrier {path}: {error}"
                    )));
                }
            }
        }
    }

    async fn put_barrier(
        &self,
        state: &BarrierState,
        mode: PutMode,
    ) -> Result<Option<UpdateVersion>, MetadataError> {
        let path = self.barrier_path();
        let options = mode.into();
        self.metrics
            .barrier_put_requests
            .fetch_add(1, Ordering::Relaxed);
        match self
            .storage
            .put_opts(&path, encode_barrier(state).into(), options)
            .await
        {
            Ok(result) => {
                Ok((result.e_tag.is_some() || result.version.is_some()).then(|| result.into()))
            }
            Err(StorageError::Precondition { .. }) | Err(StorageError::AlreadyExists { .. }) => {
                Err(MetadataError::Transient(
                    "logical shard barrier was concurrently changed".to_owned(),
                ))
            }
            Err(error) => Err(MetadataError::Backend(format!(
                "write logical shard barrier {path}: {error}"
            ))),
        }
    }

    /// Fetch the shard from storage, verify it as a whole and cache it.
    async fn download(
        &self,
        reference: &ObjectShardRef,
    ) -> Result<VerifiedObjectShard, MetadataError> {
        let path = self.path(reference.digest);
        self.metrics.get_requests.fetch_add(1, Ordering::Relaxed);
        #[cfg(test)]
        let _transfer = match &self.fetch_control {
            Some(control) => Some(control.begin(self, reference).await),
            None => None,
        };
        #[cfg(test)]
        if let Some(FetchDelay { digest, delay }) = self.fetch_delay
            && digest == reference.digest
        {
            tokio::time::sleep(delay).await;
        }
        let bytes = self.shard_bytes(&path, reference.encoded_bytes).await?;
        self.metrics
            .get_bytes
            .fetch_add(bytes.len() as u64, Ordering::Relaxed);
        let shard = VerifiedObjectShard::verify(bytes, reference)
            .map_err(|error| shard_corruption(reference, error))?;
        self.cache
            .lock()
            .map_err(|_| MetadataError::Poisoned)?
            .insert(reference.digest, shard.0.clone());
        Ok(shard)
    }

    pub(super) fn is_cached(&self, reference: &ObjectShardRef) -> bool {
        self.cache
            .lock()
            .is_ok_and(|cache| cache.values.contains_key(&reference.digest))
    }

    pub(super) async fn lookup<P: Projection>(
        &self,
        map: &StateShardMap,
        key: &ObjectKey,
    ) -> Result<Option<P>, MetadataError> {
        let Some(reference) = map.object_shard(key) else {
            return Ok(None);
        };
        self.read_checked(reference, |shard| {
            lookup_verified_object_shard(shard, reference, key)
        })
        .await
    }

    /// Read each routed shard once. A failed shard only invalidates results
    /// from its first affected input slot onward, regardless of read order.
    pub(super) async fn lookup_batch<P: Projection>(
        &self,
        map: &StateShardMap,
        keys: &[&ObjectKey],
    ) -> LookupBatch<P> {
        if let [key] = keys {
            return match self.lookup::<P>(map, key).await {
                Ok(entry) => LookupBatch::complete(vec![entry]),
                Err(error) => LookupBatch::failed(error),
            };
        }
        let mut batch = LookupBatch::complete(vec![None; keys.len()]);
        let mut requests = BTreeMap::<&ObjectKey, ShardRequest<'_>>::new();
        for (slot, key) in keys.iter().enumerate() {
            if let Some(reference) = map.object_shard(key) {
                requests
                    .entry(&reference.first)
                    .or_insert_with(|| ShardRequest {
                        reference,
                        slots: Vec::new(),
                    })
                    .slots
                    .push(slot);
            }
        }
        // Resolve every hit before a miss or refresh can evict another
        // shard in this batch. Only unresolved requests need storage.
        let (first, mut queued) = {
            let mut pending = requests.into_values().filter_map(|request| {
                let read = match self.cached(request.reference) {
                    Ok(None) => {
                        return Some(QueuedFetch {
                            request,
                            policy: ReadPolicy::UseCache,
                        });
                    }
                    Ok(Some(bytes)) => Ok(ShardRead::Cached(bytes)),
                    Err(error) => Err(error),
                };
                request.resolve(self, keys, &mut batch, read)
            });
            let Some(first) = pending.next() else {
                return batch;
            };
            (first, pending.collect::<VecDeque<_>>())
        };
        // A single fetch needs neither a queue allocation nor a boxed future.
        if queued.is_empty() {
            let mut pending = Some(first);
            while let Some(mut next) = pending {
                next.request.prune(&batch);
                if next.request.slots.is_empty() {
                    break;
                }
                let read = self.fetch(next.request.reference, next.policy).await;
                pending = next.request.resolve(self, keys, &mut batch, read);
            }
        } else {
            queued.push_front(first);
            self.read_concurrently(keys, queued, &mut batch).await;
        }
        batch
    }

    pub(super) async fn read(
        &self,
        reference: &ObjectShardRef,
    ) -> Result<Vec<StoredObject>, MetadataError> {
        self.read_checked(reference, |shard| {
            decode_verified_object_shard(shard, reference)
        })
        .await
    }

    /// Check a cache candidate outside the lock. Evict only the copy we checked.
    fn decode_cached<T>(
        &self,
        reference: &ObjectShardRef,
        bytes: Arc<Bytes>,
        decode: impl FnOnce(&VerifiedObjectShard) -> io::Result<T>,
    ) -> Result<CacheRead<T>, MetadataError> {
        if let Ok(entries) =
            VerifiedObjectShard::cached(bytes.clone(), reference).and_then(|shard| decode(&shard))
        {
            self.metrics.cache_hits.fetch_add(1, Ordering::Relaxed);
            return Ok(CacheRead::Hit(entries));
        }
        #[cfg(test)]
        if let Some(control) = &self.fetch_control {
            control.before_eviction(self, reference);
        }
        self.cache
            .lock()
            .map_err(|_| MetadataError::Poisoned)?
            .evict(reference.digest, &bytes);
        Ok(CacheRead::Damaged)
    }

    /// Retry a failed cache read once against authenticated storage bytes.
    async fn read_checked<T>(
        &self,
        reference: &ObjectShardRef,
        mut decode: impl FnMut(&VerifiedObjectShard) -> io::Result<T>,
    ) -> Result<T, MetadataError> {
        let mut policy = ReadPolicy::UseCache;
        loop {
            match self.fetch(reference, policy).await? {
                ShardRead::Cached(bytes) => {
                    match self.decode_cached(reference, bytes, &mut decode)? {
                        CacheRead::Hit(entries) => return Ok(entries),
                        CacheRead::Damaged => policy = ReadPolicy::Refresh,
                    }
                }
                ShardRead::Downloaded(shard) => {
                    return decode(&shard).map_err(|error| shard_corruption(reference, error));
                }
            }
        }
    }

    /// Refill each available slot with a miss or refresh. The byte budget
    /// applies to declared transfer sizes, with one oversized shard allowed
    /// when idle. After an error, skip queued reads and drop active reads
    /// whose first unresolved slot is at or after the failing input slot.
    /// Dropping the lookup drops all unfinished reads.
    async fn read_concurrently<P: Projection>(
        &self,
        keys: &[&ObjectKey],
        mut queued: VecDeque<QueuedFetch<'_>>,
        batch: &mut LookupBatch<P>,
    ) {
        use std::task::Poll;

        const MAX_READS: usize = 4;
        const MAX_BYTES: u64 = 2 * DEFAULT_OBJECT_SHARD_TARGET_BYTES;

        let mut active: Vec<(ShardRequest<'_>, _)> = Vec::with_capacity(MAX_READS);
        loop {
            // A later read may hold the store permit an earlier one needs.
            if batch.error.is_some() {
                active.retain(|(request, _)| request.first_unresolved_slot() < batch.entries.len());
            }
            let mut bytes: u64 = active.iter().map(|(r, _)| r.reference.encoded_bytes).sum();
            while active.len() < MAX_READS {
                let Some(next) = queued.front() else { break };
                if next.request.first_unresolved_slot() >= batch.entries.len() {
                    queued.pop_front();
                    continue;
                }
                let size = next.request.reference.encoded_bytes;
                if !active.is_empty() && bytes.saturating_add(size) > MAX_BYTES {
                    break;
                }
                let mut next = queued.pop_front().expect("peeked request");
                next.request.prune(batch);
                bytes += size;
                let fetch = Box::pin(self.fetch(next.request.reference, next.policy));
                active.push((next.request, fetch));
            }
            if active.is_empty() {
                break;
            }
            // Keep each request beside its future so we can drop individual
            // reads without waiting for them to wake. At most four are polled.
            let (index, fetched) = std::future::poll_fn(|cx| {
                for (index, (_, fetch)) in active.iter_mut().enumerate() {
                    if let Poll::Ready(result) = fetch.as_mut().poll(cx) {
                        return Poll::Ready((index, result));
                    }
                }
                Poll::Pending
            })
            .await;
            let (request, _) = active.remove(index);
            if let Some(refresh) = request.resolve(self, keys, batch, fetched) {
                // A late cache hit may have verified only a prefix. Reapply the
                // error cutoff to the remaining slots before starting storage.
                queued.push_front(refresh);
            }
        }
    }

    pub(super) async fn lookup_root(
        &self,
        map: &StateShardMap,
        name: &RootName,
    ) -> Result<Option<ObjectKey>, MetadataError> {
        let Some(reference) = map.root_shard(name) else {
            return Ok(None);
        };
        let bytes = self.get_root(reference).await?;
        lookup_verified_root_shard(&bytes, reference, name)
            .map_err(|error| root_shard_corruption(reference, error))
    }

    pub(super) async fn read_roots(
        &self,
        reference: &RootShardRef,
    ) -> Result<Vec<RootRecord>, MetadataError> {
        let bytes = self.get_root(reference).await?;
        decode_verified_root_shard(&bytes, reference)
            .map_err(|error| root_shard_corruption(reference, error))
    }

    #[cfg(test)]
    pub(super) fn damage_cached_birth(&self, shard: &EncodedObjectShard) -> EncodedObjectShard {
        let mut bytes = shard.bytes.to_vec();
        let last_birth = encoded_directory(&bytes).unwrap().offset as usize - 8;
        bytes[last_birth] ^= 1;
        self.cache
            .lock()
            .unwrap()
            .insert(shard.reference.digest, Arc::new(bytes.clone().into()));
        EncodedObjectShard {
            reference: shard.reference.clone(),
            bytes: bytes.into(),
        }
    }

    #[cfg(test)]
    pub(super) fn damage_cached_validation(&self, reference: &ObjectShardRef) {
        let shard =
            VerifiedObjectShard::cached(self.cached(reference).unwrap().unwrap(), reference)
                .unwrap();
        let blocks = decode_block_directory(&shard, reference).unwrap();
        let first = &blocks[0];
        let view = first.view(&shard).unwrap();
        let end = (first.offset + first.encoded_bytes) as usize;
        let at = end - view.birth_generations.map_or(0, <[u8]>::len) - view.validated.len();
        let mut bytes = shard.bytes().to_vec();
        bytes[at] ^= 1;
        self.cache
            .lock()
            .unwrap()
            .insert(reference.digest, Arc::new(bytes.into()));
    }

    pub(super) async fn put(&self, shard: &EncodedObjectShard) -> Result<(), MetadataError> {
        let path = self.path(shard.reference.digest);
        let _pin = self.pin_write(&path).await?;
        let location = shard_location(&path)?;
        let options = PutMode::Create.into();
        match self
            .storage
            .put_opts(&location, shard.bytes.clone().into(), options)
            .await
        {
            Ok(_)
            | Err(StorageError::AlreadyExists { .. })
            | Err(StorageError::Precondition { .. }) => {
                self.metrics.put_requests.fetch_add(1, Ordering::Relaxed);
                self.cache
                    .lock()
                    .map_err(|_| MetadataError::Poisoned)?
                    .insert(shard.reference.digest, Arc::new(shard.bytes.clone()));
                Ok(())
            }
            Err(error) => Err(MetadataError::Backend(format!(
                "write logical object shard {path}: {error}"
            ))),
        }
    }

    pub(super) async fn put_root(&self, shard: &EncodedRootShard) -> Result<(), MetadataError> {
        let path = self.root_path(shard.reference.digest);
        let _pin = self.pin_write(&path).await?;
        let location = shard_location(&path)?;
        let options = PutMode::Create.into();
        match self
            .storage
            .put_opts(&location, shard.bytes.clone().into(), options)
            .await
        {
            Ok(_)
            | Err(StorageError::AlreadyExists { .. })
            | Err(StorageError::Precondition { .. }) => {
                self.metrics.put_requests.fetch_add(1, Ordering::Relaxed);
                self.cache
                    .lock()
                    .map_err(|_| MetadataError::Poisoned)?
                    .insert(shard.reference.digest, Arc::new(shard.bytes.clone()));
                Ok(())
            }
            Err(error) => Err(MetadataError::Backend(format!(
                "write logical root shard {path}: {error}"
            ))),
        }
    }

    async fn shard_bytes(&self, path: &str, expected: u64) -> Result<Arc<Bytes>, MetadataError> {
        let backend = |error| MetadataError::Backend(format!("read logical shard {path}: {error}"));
        let object = self
            .storage
            .get(&shard_location(path)?)
            .await
            .map_err(backend)?;
        read_shard_body(object, path, expected).await.map(Arc::new)
    }

    /// The cached copy of the shard, if any, without counting a hit.
    fn cached(&self, reference: &ObjectShardRef) -> Result<Option<Arc<Bytes>>, MetadataError> {
        Ok(self
            .cache
            .lock()
            .map_err(|_| MetadataError::Poisoned)?
            .get(reference.digest))
    }

    /// Choose between a cache hit, joining a transfer, and registering a
    /// download under one lock. A completed download publishes its bytes
    /// before removing its registration, so a miss cannot slip between them.
    fn acquire(
        &self,
        reference: &ObjectShardRef,
        policy: ReadPolicy,
    ) -> Result<Acquisition<'_>, MetadataError> {
        use std::collections::btree_map::Entry;

        let key = FetchKey {
            digest: reference.digest,
            encoded_bytes: reference.encoded_bytes,
        };
        let mut cache = self.cache.lock().map_err(|_| MetadataError::Poisoned)?;
        if matches!(policy, ReadPolicy::UseCache)
            && let Some(bytes) = cache.get(key.digest)
        {
            return Ok(Acquisition::Cached(bytes));
        }
        Ok(match cache.pending.entry(key) {
            Entry::Occupied(entry) => Acquisition::Wait(
                entry
                    .into_mut()
                    .get_or_insert_with(|| broadcast::Sender::new(1))
                    .subscribe(),
            ),
            Entry::Vacant(entry) => {
                entry.insert(None);
                Acquisition::Download(PendingFetch {
                    cache: &self.cache,
                    key: Some(key),
                })
            }
        })
    }

    /// Only the transfer owner downloads. A cancelled owner closes the
    /// channel, so waiters repeat the entire acquisition with their own policy.
    async fn fetch(
        &self,
        reference: &ObjectShardRef,
        policy: ReadPolicy,
    ) -> Result<ShardRead, MetadataError> {
        #[cfg(test)]
        if let Some(control) = &self.fetch_control {
            control.before_registration(reference).await;
        }

        let mut registration = loop {
            match self.acquire(reference, policy)? {
                Acquisition::Cached(bytes) => return Ok(ShardRead::Cached(bytes)),
                Acquisition::Wait(mut waiter) => {
                    if let Ok(result) = waiter.recv().await {
                        #[cfg(test)]
                        self.metrics.coalesced_reads.fetch_add(1, Ordering::Relaxed);
                        return result.map(ShardRead::Downloaded);
                    }
                }
                Acquisition::Download(registration) => break registration,
            }
        };
        let result = self.download(reference).await;
        // Unregister before sending so late subscribers can never miss
        // the only notification. Failed transfers are never cached.
        if let Some(sender) = registration.unregister() {
            let _ = sender.send(result.clone());
        }
        result.map(ShardRead::Downloaded)
    }

    async fn get_root(&self, reference: &RootShardRef) -> Result<Arc<Bytes>, MetadataError> {
        if let Some(bytes) = self
            .cache
            .lock()
            .map_err(|_| MetadataError::Poisoned)?
            .get(reference.digest)
        {
            self.metrics.cache_hits.fetch_add(1, Ordering::Relaxed);
            return Ok(bytes);
        }
        let path = self.root_path(reference.digest);
        self.metrics.get_requests.fetch_add(1, Ordering::Relaxed);
        let bytes = self.shard_bytes(&path, reference.encoded_bytes).await?;
        self.metrics
            .get_bytes
            .fetch_add(bytes.len() as u64, Ordering::Relaxed);
        verify_root_shard(&bytes, reference)
            .map_err(|error| root_shard_corruption(reference, error))?;
        self.cache
            .lock()
            .map_err(|_| MetadataError::Poisoned)?
            .insert(reference.digest, bytes.clone());
        Ok(bytes)
    }

    fn path(&self, digest: Digest) -> String {
        let hex = digest.to_hex();
        format!("{}/state-objects/b3/{hex}", self.prefix)
    }

    fn root_path(&self, digest: Digest) -> String {
        let hex = digest.to_hex();
        format!("{}/state-roots/b3/{hex}", self.prefix)
    }

    fn barrier_path(&self) -> Path {
        self.prefix.as_ref().clone().join("state-shards-gc-current")
    }

    pub(super) fn referenced_paths(&self, map: &StateShardMap) -> BTreeSet<String> {
        map.objects
            .iter()
            .map(|reference| self.path(reference.digest))
            .chain(
                map.roots
                    .iter()
                    .map(|reference| self.root_path(reference.digest)),
            )
            .collect()
    }

    pub(super) async fn list_paths(&self) -> Result<Vec<String>, MetadataError> {
        let mut paths = Vec::new();
        for prefix in [
            format!("{}/state-objects/b3", self.prefix),
            format!("{}/state-roots/b3", self.prefix),
        ] {
            self.metrics
                .inventory_list_requests
                .fetch_add(1, Ordering::Relaxed);
            let mut listed = self.storage.list(Some(&shard_location(&prefix)?));
            while let Some(meta) = listed.try_next().await.map_err(|error| {
                MetadataError::Backend(format!("list immutable logical state at {prefix}: {error}"))
            })? {
                paths.push(meta.location.to_string());
            }
        }
        Ok(paths)
    }

    /// The caller owns the shard GC barrier and tracks this complete operation
    /// through cancellation. Claims remain durable if a DELETE fails.
    pub(super) async fn delete_paths_pinned(
        &self,
        paths: &[String],
        pins: Arc<dyn crate::metadata::PinStore>,
    ) -> Result<(), MetadataError> {
        use crate::metadata::PinResource;
        for batch in paths.chunks(1_000) {
            loop {
                let inventory = pins.inventory().await?;
                if !pins.allows_deletion(&inventory) {
                    return Err(MetadataError::Transient(
                        "logical prune fences metadata deletion".into(),
                    ));
                }
                let selected = batch
                    .iter()
                    .filter(|path| {
                        let resource = PinResource::MetadataObject((*path).clone());
                        !inventory
                            .pins
                            .values()
                            .any(|pin| pin.resources.contains(&resource))
                    })
                    .cloned()
                    .collect::<Vec<_>>();
                if selected.is_empty() {
                    break;
                }
                let resources = selected
                    .iter()
                    .cloned()
                    .map(PinResource::MetadataObject)
                    .collect::<BTreeSet<_>>();
                if inventory
                    .deletions
                    .values()
                    .any(|claim| !claim.is_disjoint(&resources))
                {
                    return Err(MetadataError::Transient(
                        "metadata deletion requires exact-claim recovery".into(),
                    ));
                }
                let Some(claim) = pins.claim_deletions(inventory.revision, resources).await? else {
                    continue;
                };
                #[cfg(test)]
                let pause = self.deletion_pause.lock().unwrap().take();
                #[cfg(test)]
                if let Some(pause) = pause {
                    pause.reached.notify_one();
                    pause.resume.notified().await;
                }
                self.delete_paths(&selected).await?;
                pins.finish_deletions(&claim).await?;
                break;
            }
        }
        Ok(())
    }

    pub(super) async fn delete_paths(&self, paths: &[String]) -> Result<(), MetadataError> {
        for batch in paths.chunks(1_000) {
            self.metrics.delete_requests.fetch_add(1, Ordering::Relaxed);
            let locations = batch
                .iter()
                .map(|path| shard_location(path))
                .collect::<Result<Vec<_>, _>>()?;
            let mut deleted = self
                .storage
                .delete_stream(stream::iter(locations.into_iter().map(Ok)).boxed());
            while let Some(result) = deleted.next().await {
                match result {
                    // Recovery can replay a partially completed deletion.
                    Ok(_) | Err(StorageError::NotFound { .. }) => {}
                    Err(error) => {
                        return Err(MetadataError::Backend(format!(
                            "delete {} orphaned logical state shards: {error}",
                            batch.len()
                        )));
                    }
                }
            }
        }
        Ok(())
    }

    pub(super) fn deletion_recovery_paths(
        &self,
        inventory: &super::PinInventory,
        expected: &BTreeSet<super::PinToken>,
        live: &BTreeSet<String>,
    ) -> Result<Vec<(super::PinToken, Vec<String>)>, MetadataError> {
        if inventory.collector.is_some() || inventory.logical_prune.is_some() {
            return Err(MetadataError::Transient(
                "payload collection requires its own recovery".into(),
            ));
        }
        if inventory.deletions.keys().cloned().collect::<BTreeSet<_>>() != *expected {
            return Err(MetadataError::Transient(
                "metadata deletion tokens no longer match".into(),
            ));
        }
        let prefixes = [
            format!("{}/state-objects/b3/", self.prefix),
            format!("{}/state-roots/b3/", self.prefix),
        ];
        inventory
            .deletions
            .iter()
            .map(|(token, resources)| {
                let paths = resources
                    .iter()
                    .map(|resource| {
                        let super::PinResource::MetadataObject(path) = resource else {
                            return Err(MetadataError::Corruption(
                                "metadata recovery cannot settle payload claims".into(),
                            ));
                        };
                        let digest = prefixes.iter().find_map(|prefix| path.strip_prefix(prefix));
                        if !digest.is_some_and(|digest| {
                            digest.len() == 64
                                && digest.bytes().all(|byte| {
                                    byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)
                                })
                        }) {
                            return Err(MetadataError::Corruption(
                                "metadata recovery path is outside this shard namespace".into(),
                            ));
                        }
                        if live.contains(path)
                            || inventory
                                .pins
                                .values()
                                .any(|pin| pin.resources.contains(resource))
                        {
                            return Err(MetadataError::Corruption(
                                "claimed metadata is still referenced; recovery refused".into(),
                            ));
                        }
                        Ok(path.clone())
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                Ok((token.clone(), paths))
            })
            .collect()
    }

    pub(super) async fn recover_deletion_paths(
        &self,
        paths: Vec<(super::PinToken, Vec<String>)>,
        pins: Arc<dyn super::PinStore>,
    ) -> Result<(), MetadataError> {
        for (token, paths) in paths {
            #[cfg(test)]
            let pause = self.deletion_pause.lock().unwrap().take();
            #[cfg(test)]
            if let Some(pause) = pause {
                pause.reached.notify_one();
                pause.resume.notified().await;
            }
            self.delete_paths(&paths).await?;
            pins.finish_deletions(&token).await?;
        }
        Ok(())
    }
}

impl ShardCache {
    fn new(capacity: usize) -> Self {
        Self {
            pending: BTreeMap::new(),
            capacity,
            bytes: 0,
            values: BTreeMap::new(),
            recency: VecDeque::new(),
        }
    }

    fn get(&mut self, digest: Digest) -> Option<Arc<Bytes>> {
        let value = self.values.get(&digest)?.clone();
        self.touch(digest);
        Some(value)
    }

    fn insert(&mut self, digest: Digest, bytes: Arc<Bytes>) {
        if bytes.len() > self.capacity {
            return;
        }
        if let Some(previous) = self.values.insert(digest, bytes.clone()) {
            self.bytes = self.bytes.saturating_sub(previous.len());
        }
        self.bytes = self.bytes.saturating_add(bytes.len());
        self.touch(digest);
        while self.bytes > self.capacity {
            let Some(oldest) = self.recency.pop_front() else {
                break;
            };
            if let Some(removed) = self.values.remove(&oldest) {
                self.bytes = self.bytes.saturating_sub(removed.len());
            }
        }
    }

    /// Drop `digest` if it still maps to `bytes`, which failed verification.
    fn evict(&mut self, digest: Digest, bytes: &Arc<Bytes>) {
        if self
            .values
            .get(&digest)
            .is_some_and(|current| Arc::ptr_eq(current, bytes))
        {
            self.values.remove(&digest);
            self.bytes = self.bytes.saturating_sub(bytes.len());
            self.recency.retain(|candidate| *candidate != digest);
        }
    }

    fn touch(&mut self, digest: Digest) {
        self.recency.retain(|candidate| *candidate != digest);
        self.recency.push_back(digest);
    }
}

fn shard_corruption(reference: &ObjectShardRef, error: io::Error) -> MetadataError {
    MetadataError::Corruption(format!(
        "logical object shard {} is invalid: {error}",
        reference.digest
    ))
}

fn root_shard_corruption(reference: &RootShardRef, error: io::Error) -> MetadataError {
    MetadataError::Corruption(format!(
        "logical root shard {} is invalid: {error}",
        reference.digest
    ))
}

fn encode_barrier(state: &BarrierState) -> Vec<u8> {
    let mut body = Vec::with_capacity(8 + 1 + 32);
    body.extend_from_slice(&state.generation.to_le_bytes());
    body.push(state.mode as u8);
    body.extend_from_slice(&state.token);
    let checksum = domain_hash(BARRIER_DOMAIN, &body);
    let mut encoded = Vec::with_capacity(8 + DIGEST_BYTES + body.len());
    encoded.extend_from_slice(BARRIER_MAGIC_V1);
    encoded.extend_from_slice(checksum.as_bytes());
    encoded.extend_from_slice(&body);
    encoded
}

fn decode_barrier(bytes: &[u8]) -> Result<BarrierState, MetadataError> {
    if bytes.len() != 8 + DIGEST_BYTES + 8 + 1 + 32 || &bytes[..8] != BARRIER_MAGIC_V1 {
        return Err(MetadataError::Corruption(
            "invalid logical shard barrier".to_owned(),
        ));
    }
    let expected = Digest::try_from(&bytes[8..8 + DIGEST_BYTES]).map_err(|error| {
        MetadataError::Corruption(format!("invalid logical shard barrier checksum: {error}"))
    })?;
    let body = &bytes[8 + DIGEST_BYTES..];
    if domain_hash(BARRIER_DOMAIN, body) != expected {
        return Err(MetadataError::Corruption(
            "logical shard barrier checksum mismatch".to_owned(),
        ));
    }
    let generation = u64::from_le_bytes(body[..8].try_into().expect("exact generation width"));
    let mode = match body[8] {
        0 => BarrierMode::Idle,
        1 => BarrierMode::Checkpoint,
        2 => BarrierMode::GarbageCollection,
        _ => {
            return Err(MetadataError::Corruption(
                "logical shard barrier has an invalid mode".to_owned(),
            ));
        }
    };
    let token = body[9..].try_into().expect("exact barrier token width");
    if (mode == BarrierMode::Idle) != (token == [0; 32]) {
        return Err(MetadataError::Corruption(
            "logical shard barrier token does not match its mode".to_owned(),
        ));
    }
    Ok(BarrierState {
        generation,
        mode,
        token,
    })
}

impl StateShardMap {
    pub(super) fn object_shard(&self, key: &ObjectKey) -> Option<&ObjectShardRef> {
        let at = self.objects.partition_point(|shard| shard.last < *key);
        self.objects.get(at).filter(|shard| shard.first <= *key)
    }

    pub(super) fn root_shard(&self, name: &RootName) -> Option<&RootShardRef> {
        let at = self.roots.partition_point(|shard| shard.last < *name);
        self.roots.get(at).filter(|shard| shard.first <= *name)
    }

    /// Each object shard encodes its entries in blocks of
    /// [`OBJECT_BLOCK_ENTRIES`], the last possibly partial.
    #[cfg(test)]
    pub(super) fn object_blocks(&self) -> usize {
        self.objects
            .iter()
            .map(|shard| {
                usize::try_from(shard.entries)
                    .expect("a decoded shard's entries fit in memory")
                    .div_ceil(OBJECT_BLOCK_ENTRIES)
            })
            .sum()
    }

    fn validate(&self) -> io::Result<()> {
        if self.objects.len() > MAX_SHARD_REFS {
            return Err(io::Error::other("too many logical object shard references"));
        }
        let mut previous = None;
        let mut object_count = 0_u64;
        let mut validated_count = 0_u64;
        for shard in &self.objects {
            if shard.first > shard.last
                || shard.entries == 0
                || shard.validated > shard.entries
                || !(1..=MAX_OBJECT_SHARD_BYTES as u64).contains(&shard.encoded_bytes)
                || previous.as_ref().is_some_and(|last| last >= &shard.first)
            {
                return Err(io::Error::other("invalid logical object shard reference"));
            }
            previous = Some(shard.last.clone());
            object_count = object_count
                .checked_add(shard.entries)
                .ok_or_else(|| io::Error::other("logical object count overflow"))?;
            validated_count = validated_count
                .checked_add(shard.validated)
                .ok_or_else(|| io::Error::other("logical validation count overflow"))?;
        }
        if object_count != self.object_count || validated_count != self.validated_count {
            return Err(io::Error::other(
                "logical shard-map totals do not match its references",
            ));
        }
        let mut previous = None;
        let mut root_count = 0_u64;
        for shard in &self.roots {
            if shard.first > shard.last
                || shard.entries == 0
                || !(1..=MAX_OBJECT_SHARD_BYTES as u64).contains(&shard.encoded_bytes)
                || previous.as_ref().is_some_and(|last| last >= &shard.first)
            {
                return Err(io::Error::other("invalid logical root shard reference"));
            }
            previous = Some(shard.last.clone());
            root_count = root_count
                .checked_add(shard.entries)
                .ok_or_else(|| io::Error::other("logical root count overflow"))?;
        }
        if self.roots.len() > MAX_SHARD_REFS || root_count != self.root_count {
            return Err(io::Error::other(
                "logical root shard-map totals do not match its references",
            ));
        }
        Ok(())
    }
}

pub(super) fn encode_state_shard_map(map: &StateShardMap) -> io::Result<Bytes> {
    map.validate()?;
    let mut body = Vec::new();
    body.extend_from_slice(&map.object_count.to_le_bytes());
    body.extend_from_slice(&map.validated_count.to_le_bytes());
    body.extend_from_slice(&(map.objects.len() as u64).to_le_bytes());
    for shard in &map.objects {
        put_bytes(&mut body, &shard.first.encode());
        put_bytes(&mut body, &shard.last.encode());
        body.extend_from_slice(shard.digest.as_bytes());
        body.extend_from_slice(&shard.entries.to_le_bytes());
        body.extend_from_slice(&shard.validated.to_le_bytes());
        body.extend_from_slice(&shard.encoded_bytes.to_le_bytes());
    }
    body.extend_from_slice(&map.root_count.to_le_bytes());
    body.extend_from_slice(&(map.roots.len() as u64).to_le_bytes());
    for shard in &map.roots {
        put_bytes(&mut body, shard.first.as_str().as_bytes());
        put_bytes(&mut body, shard.last.as_str().as_bytes());
        body.extend_from_slice(shard.digest.as_bytes());
        body.extend_from_slice(&shard.entries.to_le_bytes());
        body.extend_from_slice(&shard.encoded_bytes.to_le_bytes());
    }
    let checksum = domain_hash(MAP_DOMAIN, &body);
    let mut encoded = Vec::with_capacity(8 + DIGEST_BYTES + body.len());
    encoded.extend_from_slice(MAP_MAGIC_V1);
    encoded.extend_from_slice(checksum.as_bytes());
    encoded.extend_from_slice(&body);
    if encoded.len() > MAX_STATE_MAP_BYTES {
        return Err(io::Error::other(
            "logical state shard map exceeds its size limit",
        ));
    }
    Ok(encoded.into())
}

pub(super) fn decode_state_shard_map(bytes: &[u8]) -> io::Result<StateShardMap> {
    if bytes.len() < 8 + DIGEST_BYTES + 24
        || bytes.len() > MAX_STATE_MAP_BYTES
        || &bytes[..8] != MAP_MAGIC_V1
    {
        return Err(io::Error::other("invalid logical state shard map"));
    }
    let expected = Digest::try_from(&bytes[8..8 + DIGEST_BYTES]).map_err(io::Error::other)?;
    let body = &bytes[8 + DIGEST_BYTES..];
    if domain_hash(MAP_DOMAIN, body) != expected {
        return Err(io::Error::other(
            "logical state shard map checksum mismatch",
        ));
    }
    let mut input = Input::new(body);
    let object_count = input.u64()?;
    let validated_count = input.u64()?;
    let count = input.count(MAX_SHARD_REFS, 64)?;
    let mut objects = Vec::with_capacity(count);
    for _ in 0..count {
        let first = ObjectKey::decode(input.bytes()?).map_err(io::Error::other)?;
        let last = ObjectKey::decode(input.bytes()?).map_err(io::Error::other)?;
        let digest = Digest::try_from(input.take(DIGEST_BYTES)?).map_err(io::Error::other)?;
        objects.push(ObjectShardRef {
            first,
            last,
            digest,
            entries: input.u64()?,
            validated: input.u64()?,
            encoded_bytes: input.u64()?,
        });
    }
    let root_count = input.u64()?;
    let count = input.count(MAX_SHARD_REFS, 56)?;
    let mut roots = Vec::with_capacity(count);
    for _ in 0..count {
        let first = RootName::try_from(
            std::str::from_utf8(input.bytes()?)
                .map_err(|_| io::Error::other("logical root boundary is not UTF-8"))?,
        )
        .map_err(io::Error::other)?;
        let last = RootName::try_from(
            std::str::from_utf8(input.bytes()?)
                .map_err(|_| io::Error::other("logical root boundary is not UTF-8"))?,
        )
        .map_err(io::Error::other)?;
        roots.push(RootShardRef {
            first,
            last,
            digest: Digest::try_from(input.take(DIGEST_BYTES)?).map_err(io::Error::other)?,
            entries: input.u64()?,
            encoded_bytes: input.u64()?,
        });
    }
    input.finish()?;
    let map = StateShardMap {
        objects,
        object_count,
        validated_count,
        roots,
        root_count,
    };
    map.validate()?;
    Ok(map)
}

/// Decode only the fields requested by this lookup.
pub(super) trait Projection: Clone {
    fn from_block(block: &ObjectBlockView<'_>, at: usize) -> io::Result<Self>;
}

impl Projection for ObjectRecord {
    fn from_block(block: &ObjectBlockView<'_>, at: usize) -> io::Result<Self> {
        block.record(at)
    }
}

impl Projection for ClosureWitness {
    fn from_block(block: &ObjectBlockView<'_>, at: usize) -> io::Result<Self> {
        Ok(block.witness(at))
    }
}

/// A witness whose record was structurally checked before updating state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct CheckedClosureWitness {
    pub(super) witness: ClosureWitness,
}

impl Projection for CheckedClosureWitness {
    fn from_block(block: &ObjectBlockView<'_>, at: usize) -> io::Result<Self> {
        ObjectRecord::validate_encoded(block.records[at].bytes).map_err(io::Error::other)?;
        Ok(Self {
            witness: block.witness(at),
        })
    }
}

impl Projection for WitnessedClosureRecord {
    fn from_block(block: &ObjectBlockView<'_>, at: usize) -> io::Result<Self> {
        Ok(Self::new(block.record(at)?, block.witness(at)))
    }
}

impl Projection for StoredObject {
    fn from_block(block: &ObjectBlockView<'_>, at: usize) -> io::Result<Self> {
        block.entry(at)
    }
}

/// An object record as a s3wal checkpoint shard or state stores it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct StoredObject {
    pub(super) record: ObjectRecord,
    /// The object's closure has a stored validation witness.
    pub(super) witness: ClosureWitness,
    /// The generation that first committed this object in its current
    /// lifetime. Republishing the same record leaves it unchanged, and
    /// checkpoints, compaction and collection preserve it.
    pub(super) birth_generation: u64,
}

impl StoredObject {
    /// Add a validation witness recorded after this object was stored.
    pub(super) fn with_witness(mut self, witness: ClosureWitness) -> Self {
        self.witness = self.witness.merge(witness);
        self
    }
}

#[cfg(test)]
impl StoredObject {
    /// An object without a validation witness, born at generation 0.
    pub(super) fn unvalidated(record: ObjectRecord) -> Self {
        Self {
            record,
            witness: ClosureWitness::Absent,
            birth_generation: 0,
        }
    }

    /// This object, first committed at `birth_generation`.
    pub(super) fn born_at(mut self, birth_generation: u64) -> Self {
        self.birth_generation = birth_generation;
        self
    }

    /// This object with a validation witness.
    pub(super) fn witnessed(self) -> Self {
        self.with_witness(ClosureWitness::Recorded)
    }
}

pub(super) fn encode_object_shard(entries: &[StoredObject]) -> io::Result<EncodedObjectShard> {
    if entries.is_empty() {
        return Err(io::Error::other(
            "refusing to encode an empty logical object shard",
        ));
    }
    for pair in entries.windows(2) {
        if pair[0].record.key() >= pair[1].record.key() {
            return Err(io::Error::other(
                "logical object shard records are not strictly ordered",
            ));
        }
    }
    let mut body = Vec::new();
    let mut blocks = Vec::new();
    for chunk in entries.chunks(OBJECT_BLOCK_ENTRIES) {
        let offset = (8 + DIGEST_BYTES + body.len()) as u64;
        let block = encode_object_block(chunk);
        let digest = Digest::from(blake3::hash(&block));
        blocks.push(ObjectBlockRef {
            first: chunk.first().expect("nonempty block").record.key().clone(),
            last: chunk.last().expect("nonempty block").record.key().clone(),
            offset,
            encoded_bytes: block.len() as u64,
            digest,
        });
        body.extend_from_slice(&block);
    }
    let directory_offset = (8 + DIGEST_BYTES + body.len()) as u64;
    let directory = encode_block_directory(&blocks);
    let directory_digest = Digest::from(blake3::hash(&directory));
    body.extend_from_slice(&directory);
    body.extend_from_slice(TRAILER_MAGIC_V1);
    body.extend_from_slice(&directory_offset.to_le_bytes());
    body.extend_from_slice(&(directory.len() as u64).to_le_bytes());
    body.extend_from_slice(directory_digest.as_bytes());
    let checksum = domain_hash(SHARD_DOMAIN, &body);
    let mut encoded = Vec::with_capacity(8 + DIGEST_BYTES + body.len());
    encoded.extend_from_slice(SHARD_MAGIC_V1);
    encoded.extend_from_slice(checksum.as_bytes());
    encoded.extend_from_slice(&body);
    if encoded.len() > MAX_OBJECT_SHARD_BYTES {
        return Err(io::Error::other(
            "logical object shard exceeds its size limit",
        ));
    }
    let digest = Digest::from(blake3::hash(&encoded));
    let validated = entries
        .iter()
        .filter(|entry| entry.witness.is_recorded())
        .count() as u64;
    Ok(EncodedObjectShard {
        reference: ObjectShardRef {
            first: entries
                .first()
                .expect("nonempty shard")
                .record
                .key()
                .clone(),
            last: entries.last().expect("nonempty shard").record.key().clone(),
            digest,
            entries: entries.len() as u64,
            validated,
            encoded_bytes: encoded.len() as u64,
        },
        bytes: encoded.into(),
    })
}

pub(super) fn encode_root_shard(entries: &[RootRecord]) -> io::Result<EncodedRootShard> {
    if entries.is_empty() {
        return Err(io::Error::other(
            "refusing to encode an empty logical root shard",
        ));
    }
    for pair in entries.windows(2) {
        if pair[0].name() >= pair[1].name() {
            return Err(io::Error::other(
                "logical root shard records are not strictly ordered",
            ));
        }
    }
    let mut body = Vec::new();
    body.extend_from_slice(&(entries.len() as u64).to_le_bytes());
    for root in entries {
        put_bytes(&mut body, &root.encode());
    }
    let checksum = domain_hash(ROOT_SHARD_DOMAIN, &body);
    let mut encoded = Vec::with_capacity(8 + DIGEST_BYTES + body.len());
    encoded.extend_from_slice(ROOT_SHARD_MAGIC_V1);
    encoded.extend_from_slice(checksum.as_bytes());
    encoded.extend_from_slice(&body);
    if encoded.len() > MAX_OBJECT_SHARD_BYTES {
        return Err(io::Error::other(
            "logical root shard exceeds its size limit",
        ));
    }
    let digest = Digest::from(blake3::hash(&encoded));
    Ok(EncodedRootShard {
        reference: RootShardRef {
            first: entries.first().expect("nonempty root shard").name().clone(),
            last: entries.last().expect("nonempty root shard").name().clone(),
            digest,
            entries: entries.len() as u64,
            encoded_bytes: encoded.len() as u64,
        },
        bytes: encoded.into(),
    })
}

#[cfg(test)]
pub(super) fn decode_root_shard(
    bytes: &[u8],
    reference: &RootShardRef,
) -> io::Result<Vec<RootRecord>> {
    verify_root_shard(bytes, reference)?;
    decode_verified_root_shard(bytes, reference)
}

fn decode_verified_root_shard(
    bytes: &[u8],
    reference: &RootShardRef,
) -> io::Result<Vec<RootRecord>> {
    let mut input = Input::new(&bytes[8 + DIGEST_BYTES..]);
    let count = input.count(
        usize::try_from(reference.entries)
            .map_err(|_| io::Error::other("logical root count overflows usize"))?,
        8,
    )?;
    if count as u64 != reference.entries {
        return Err(io::Error::other("logical root shard count mismatch"));
    }
    let mut roots = Vec::with_capacity(count);
    for _ in 0..count {
        let root = RootRecord::decode(input.bytes()?).map_err(io::Error::other)?;
        if roots
            .last()
            .is_some_and(|previous: &RootRecord| previous.name() >= root.name())
        {
            return Err(io::Error::other(
                "logical root shard records are not strictly ordered",
            ));
        }
        roots.push(root);
    }
    input.finish()?;
    if roots.first().map(RootRecord::name) != Some(&reference.first)
        || roots.last().map(RootRecord::name) != Some(&reference.last)
    {
        return Err(io::Error::other("logical root shard metadata mismatch"));
    }
    Ok(roots)
}

#[cfg(test)]
pub(super) fn lookup_root_shard(
    bytes: &[u8],
    reference: &RootShardRef,
    name: &RootName,
) -> io::Result<Option<ObjectKey>> {
    verify_root_shard(bytes, reference)?;
    lookup_verified_root_shard(bytes, reference, name)
}

fn lookup_verified_root_shard(
    bytes: &[u8],
    reference: &RootShardRef,
    name: &RootName,
) -> io::Result<Option<ObjectKey>> {
    if name < &reference.first || name > &reference.last {
        return Ok(None);
    }
    let roots = decode_verified_root_shard(bytes, reference)?;
    Ok(roots
        .binary_search_by(|root| root.name().cmp(name))
        .ok()
        .map(|at| roots[at].target().clone()))
}

fn verify_root_shard(bytes: &[u8], reference: &RootShardRef) -> io::Result<()> {
    if bytes.len() < 8 + DIGEST_BYTES + 8
        || bytes.len() > MAX_OBJECT_SHARD_BYTES
        || &bytes[..8] != ROOT_SHARD_MAGIC_V1
        || bytes.len() as u64 != reference.encoded_bytes
        || Digest::from(blake3::hash(bytes)) != reference.digest
    {
        return Err(io::Error::other("invalid logical root shard"));
    }
    let expected = Digest::try_from(&bytes[8..8 + DIGEST_BYTES]).map_err(io::Error::other)?;
    if domain_hash(ROOT_SHARD_DOMAIN, &bytes[8 + DIGEST_BYTES..]) != expected {
        return Err(io::Error::other("logical root shard checksum mismatch"));
    }
    Ok(())
}

/// Blocks to check for a key inside the verified directory's outer bounds.
/// In a gap, either neighbor could hide the key behind a narrowed range.
fn candidate_blocks(blocks: &[ObjectBlockRef], key: &ObjectKey) -> Range<usize> {
    let at = blocks.partition_point(|block| block.last < *key);
    if blocks[at].first > *key {
        at - 1..at + 1
    } else {
        at..at + 1
    }
}

#[cfg(test)]
pub(super) fn lookup_object_shard(
    bytes: &[u8],
    reference: &ObjectShardRef,
    key: &ObjectKey,
) -> io::Result<Option<StoredObject>> {
    let shard = VerifiedObjectShard::verify(Arc::new(Bytes::copy_from_slice(bytes)), reference)?;
    lookup_verified_object_shard(&shard, reference, key)
}

fn lookup_verified_object_shard<P: Projection>(
    shard: &VerifiedObjectShard,
    reference: &ObjectShardRef,
    key: &ObjectKey,
) -> io::Result<Option<P>> {
    if key < &reference.first || key > &reference.last {
        return Ok(None);
    }
    let blocks = decode_block_directory(shard, reference)?;
    for index in candidate_blocks(&blocks, key) {
        let view = blocks[index].view(shard)?;
        if let Some(at) = view.find(key) {
            return P::from_block(&view, at).map(Some);
        }
    }
    Ok(None)
}

/// The complete input-ordered results, or a verified prefix followed by the
/// original read error. A miss in the prefix is distinct from a failed read.
pub(super) struct LookupBatch<P, E = MetadataError> {
    pub(super) entries: Vec<Option<P>>,
    pub(super) error: Option<E>,
}

impl<P, E> LookupBatch<P, E> {
    pub(super) fn complete(entries: Vec<Option<P>>) -> Self {
        Self {
            entries,
            error: None,
        }
    }

    pub(super) fn fail_at(&mut self, slot: usize, error: E) {
        self.entries.truncate(slot);
        self.error = Some(error);
    }

    fn failed(error: E) -> Self {
        Self {
            entries: Vec::new(),
            error: Some(error),
        }
    }

    pub(super) fn into_entries(self) -> Result<Vec<Option<P>>, E> {
        match self.error {
            Some(error) => Err(error),
            None => Ok(self.entries),
        }
    }

    pub(super) fn into_results(self) -> impl Iterator<Item = Result<Option<P>, E>> {
        self.entries.into_iter().map(Ok).chain(self.error.map(Err))
    }

    /// Keep the terminal miss so the caller can report its parent. A
    /// previously encountered error belonged to a later input slot.
    pub(super) fn missing_at(&mut self, slot: usize) {
        self.entries.truncate(slot + 1);
        self.error = None;
    }
}

enum CacheRead<T> {
    Hit(T),
    Damaged,
}

#[derive(Clone, Copy)]
enum ReadPolicy {
    /// An ordinary miss may have been filled since the initial cache pass.
    UseCache,
    /// A failed cache check requires authenticated storage bytes.
    Refresh,
}

/// A shard with unresolved slots after a cache lookup.
struct QueuedFetch<'a> {
    request: ShardRequest<'a>,
    policy: ReadPolicy,
}

/// The requests one routed object shard answers in a batch lookup.
struct ShardRequest<'a> {
    reference: &'a ObjectShardRef,
    /// Only unresolved slots, in input order.
    slots: Vec<usize>,
}

impl<'a> ShardRequest<'a> {
    fn first_unresolved_slot(&self) -> usize {
        *self
            .slots
            .first()
            .expect("a pending read has unresolved slots")
    }

    /// Scatter a verified prefix immediately. A damaged cache candidate
    /// leaves only the unresolved suffix for a storage refresh.
    fn resolve<P: Projection>(
        mut self,
        storage: &ObjectShardStorage,
        keys: &[&ObjectKey],
        batch: &mut LookupBatch<P>,
        read: Result<ShardRead, MetadataError>,
    ) -> Option<QueuedFetch<'a>> {
        let found = match read {
            Ok(ShardRead::Cached(bytes)) => {
                let cached = storage.decode_cached(self.reference, bytes, |shard| {
                    let found = self.decode(keys, shard);
                    let verified = found.entries.len();
                    self.scatter(LookupBatch::complete(found.entries), batch);
                    self.slots.drain(..verified);
                    match found.error {
                        Some(error) => Err(error),
                        None => Ok(()),
                    }
                });
                match cached {
                    Ok(CacheRead::Hit(())) => return None,
                    Ok(CacheRead::Damaged) => {
                        return Some(QueuedFetch {
                            request: self,
                            policy: ReadPolicy::Refresh,
                        });
                    }
                    Err(error) => LookupBatch::failed(error),
                }
            }
            Ok(ShardRead::Downloaded(shard)) => {
                let found = self.decode(keys, &shard);
                LookupBatch {
                    entries: found.entries,
                    error: found
                        .error
                        .map(|error| shard_corruption(self.reference, error)),
                }
            }
            Err(error) => LookupBatch::failed(error),
        };
        self.scatter(found, batch);
        None
    }

    fn decode<P: Projection>(
        &self,
        keys: &[&ObjectKey],
        shard: &VerifiedObjectShard,
    ) -> LookupBatch<P, io::Error> {
        let requested = self
            .slots
            .iter()
            .map(|&slot| keys[slot])
            .collect::<Vec<_>>();
        lookup_verified_object_shard_batch(shard, self.reference, &requested)
    }

    fn prune<P>(&mut self, batch: &LookupBatch<P>) {
        if batch.error.is_some() {
            self.slots.truncate(
                self.slots
                    .partition_point(|&slot| slot < batch.entries.len()),
            );
        }
    }

    fn scatter<P>(&self, found: LookupBatch<P>, batch: &mut LookupBatch<P>) {
        for (&slot, result) in self.slots.iter().zip(found.into_results()) {
            if slot >= batch.entries.len() {
                break;
            }
            match result {
                Ok(entry) => batch.entries[slot] = entry,
                Err(error) => batch.fail_at(slot, error),
            }
        }
    }
}

/// A requested key found in an object block.
struct BlockHit {
    /// The index of its record in the block.
    record: usize,
    /// The result slot it fills.
    slot: usize,
}

fn lookup_verified_object_shard_batch<P: Projection>(
    shard: &VerifiedObjectShard,
    reference: &ObjectShardRef,
    keys: &[&ObjectKey],
) -> LookupBatch<P, io::Error> {
    let blocks = match decode_block_directory(shard, reference) {
        Ok(blocks) => blocks,
        Err(error) => return LookupBatch::failed(error),
    };
    let mut found = LookupBatch::complete(vec![None; keys.len()]);
    // One bucket per directory entry. Only touched blocks allocate slots.
    let mut slots_by_block = vec![Vec::new(); blocks.len()];
    for (slot, key) in keys.iter().enumerate() {
        if *key < &reference.first || *key > &reference.last {
            continue;
        }
        for slots in &mut slots_by_block[candidate_blocks(&blocks, key)] {
            slots.push(slot);
        }
    }
    for (block_index, slots) in slots_by_block.into_iter().enumerate() {
        let Some(&first) = slots.first() else {
            continue;
        };
        if first >= found.entries.len() {
            continue;
        }
        let block = match blocks[block_index].view(shard) {
            Ok(block) => block,
            Err(error) => {
                found.fail_at(first, error);
                continue;
            }
        };
        let mut hits = slots
            .into_iter()
            .filter_map(|slot| {
                block
                    .find(keys[slot])
                    .map(|record| BlockHit { record, slot })
            })
            .collect::<Vec<_>>();
        // Decode each found record once; a key requested more than once
        // shares its decoding.
        hits.sort_unstable_by_key(|hit| hit.record);
        for same_record in hits.chunk_by(|left, right| left.record == right.record) {
            // Blocks and records are decoded in key order. An earlier input
            // slot can still supersede a failure from a previous record.
            let end = found.entries.len();
            let mut hits = same_record.iter().filter(|hit| hit.slot < end);
            let Some(first) = hits.next() else { continue };
            match P::from_block(&block, first.record) {
                Ok(stored) => {
                    for hit in hits {
                        found.entries[hit.slot] = Some(stored.clone());
                    }
                    found.entries[first.slot] = Some(stored);
                }
                Err(error) => {
                    let earliest = hits.fold(first.slot, |slot, hit| slot.min(hit.slot));
                    found.fail_at(earliest, error);
                }
            }
        }
    }
    found
}

#[cfg(test)]
pub(super) fn decode_object_shard(
    bytes: &[u8],
    reference: &ObjectShardRef,
) -> io::Result<Vec<StoredObject>> {
    let shard = VerifiedObjectShard::verify(Arc::new(Bytes::copy_from_slice(bytes)), reference)?;
    decode_verified_object_shard(&shard, reference)
}

fn decode_verified_object_shard(
    shard: &VerifiedObjectShard,
    reference: &ObjectShardRef,
) -> io::Result<Vec<StoredObject>> {
    let blocks = decode_block_directory(shard, reference)?;
    let capacity = usize::try_from(reference.entries)
        .map_err(|_| io::Error::other("logical object count overflows usize"))?;
    let mut entries = Vec::with_capacity(capacity);
    for block in blocks {
        let view = block.view(shard)?;
        for at in 0..view.records.len() {
            entries.push(view.entry(at)?);
        }
    }
    if entries.len() as u64 != reference.entries
        || entries
            .iter()
            .filter(|entry| entry.witness.is_recorded())
            .count() as u64
            != reference.validated
    {
        return Err(io::Error::other("logical object shard metadata mismatch"));
    }
    Ok(entries)
}

/// Object-shard bytes verified against their content address on fetch or
/// encoded by this process. Every read separately checks the parts it uses.
#[derive(Clone)]
struct VerifiedObjectShard(Arc<Bytes>);

impl VerifiedObjectShard {
    fn verify(bytes: Arc<Bytes>, reference: &ObjectShardRef) -> io::Result<Self> {
        verify_object_shard(&bytes, reference)?;
        Ok(Self(bytes))
    }

    /// The cache holds only bytes verified, or encoded, under the BLAKE3
    /// digest they are keyed by, but holds root shards too. Recheck what
    /// distinguishes an object shard of this reference.
    fn cached(bytes: Arc<Bytes>, reference: &ObjectShardRef) -> io::Result<Self> {
        if !bytes.starts_with(SHARD_MAGIC_V1) || bytes.len() as u64 != reference.encoded_bytes {
            return Err(io::Error::other(
                "cached logical object shard does not match its reference",
            ));
        }
        Ok(Self(bytes))
    }

    fn bytes(&self) -> &[u8] {
        &self.0
    }
}

fn verify_object_shard(bytes: &[u8], reference: &ObjectShardRef) -> io::Result<()> {
    if bytes.len() < 8 + DIGEST_BYTES + TRAILER_BYTES
        || bytes.len() > MAX_OBJECT_SHARD_BYTES
        || &bytes[..8] != SHARD_MAGIC_V1
        || bytes.len() as u64 != reference.encoded_bytes
        || Digest::from(blake3::hash(bytes)) != reference.digest
    {
        return Err(io::Error::other("invalid logical object shard"));
    }
    let expected = Digest::try_from(&bytes[8..8 + DIGEST_BYTES]).map_err(io::Error::other)?;
    if domain_hash(SHARD_DOMAIN, &bytes[8 + DIGEST_BYTES..]) != expected {
        return Err(io::Error::other("logical object shard checksum mismatch"));
    }
    Ok(())
}

fn encode_object_block(entries: &[StoredObject]) -> Vec<u8> {
    let mut encoded = Vec::new();
    encoded.extend_from_slice(BLOCK_MAGIC_V2);
    encoded.extend_from_slice(&(entries.len() as u64).to_le_bytes());
    for entry in entries {
        put_bytes(&mut encoded, &entry.record.encode());
    }
    let mut validated = vec![0_u8; entries.len().div_ceil(8)];
    for (index, entry) in entries.iter().enumerate() {
        if entry.witness.is_recorded() {
            validated[index / 8] |= 1 << (index % 8);
        }
    }
    encoded.extend_from_slice(&validated);
    for entry in entries {
        encoded.extend_from_slice(&entry.birth_generation.to_le_bytes());
    }
    encoded
}

#[cfg(test)]
fn lookup_object_block(bytes: &[u8], key: &ObjectKey) -> io::Result<Option<StoredObject>> {
    let block = ObjectBlockView::parse(bytes)?;
    block.find(key).map(|at| block.entry(at)).transpose()
}

impl ObjectBlockRef {
    fn view<'a>(&self, shard: &'a VerifiedObjectShard) -> io::Result<ObjectBlockView<'a>> {
        #[cfg(test)]
        DecodedRecordTracker::start_block();
        let bytes = exact_range(shard.bytes(), self.offset, self.encoded_bytes)?;
        if Digest::from(blake3::hash(bytes)) != self.digest {
            return Err(io::Error::other("logical object block checksum mismatch"));
        }
        let view = ObjectBlockView::parse(bytes)?;
        if view.records.first().map(|record| record.key)
            != Some(BorrowedObjectKey::from_key(&self.first))
            || view.records.last().map(|record| record.key)
                != Some(BorrowedObjectKey::from_key(&self.last))
        {
            return Err(io::Error::other(
                "logical object block does not match its directory range",
            ));
        }
        Ok(view)
    }
}

#[cfg(test)]
fn decode_object_block(bytes: &[u8]) -> io::Result<Vec<StoredObject>> {
    let block = ObjectBlockView::parse(bytes)?;
    (0..block.records.len()).map(|at| block.entry(at)).collect()
}

/// An object block whose framing, key order and trailing columns are checked,
/// with every record left encoded until [`Self::entry`] decodes it.
pub(super) struct ObjectBlockView<'a> {
    /// The block's records, in key order.
    records: Vec<EncodedRecord<'a>>,
    validated: &'a [u8],
    /// Absent from v1 blocks, whose records all have birth generation zero.
    birth_generations: Option<&'a [u8]>,
}

/// An object record left encoded, with its key borrowed from the encoding.
struct EncodedRecord<'a> {
    key: BorrowedObjectKey<'a>,
    /// The record's complete encoding, key included.
    bytes: &'a [u8],
}

impl<'a> ObjectBlockView<'a> {
    fn parse(bytes: &'a [u8]) -> io::Result<Self> {
        let mut input = Input::new(bytes);
        let magic = input.take(8)?;
        if magic != BLOCK_MAGIC_V1 && magic != BLOCK_MAGIC_V2 {
            return Err(io::Error::other("invalid logical object block"));
        }
        let count = input.count(OBJECT_BLOCK_ENTRIES, 8)?;
        let mut records = Vec::<EncodedRecord<'a>>::with_capacity(count);
        for _ in 0..count {
            let bytes = input.bytes()?;
            let previous = records.last().map(|record| record.key);
            let key = BorrowedObjectKey::from_record(bytes, previous).map_err(io::Error::other)?;
            if previous.is_some_and(|prior| prior >= key) {
                return Err(io::Error::other(
                    "logical object block records are not strictly ordered",
                ));
            }
            records.push(EncodedRecord { key, bytes });
        }
        let validated = input.take(count.div_ceil(8))?;
        if !count.is_multiple_of(8)
            && validated
                .last()
                .is_some_and(|last| last >> (count % 8) != 0)
        {
            return Err(io::Error::other(
                "logical validation bitset has nonzero padding bits",
            ));
        }
        let birth_generations = if magic == BLOCK_MAGIC_V2 {
            Some(input.take(count * 8)?)
        } else {
            None
        };
        input.finish()?;
        Ok(Self {
            records,
            validated,
            birth_generations,
        })
    }

    /// The index of the record whose key is `key`, without decoding records.
    fn find(&self, key: &ObjectKey) -> Option<usize> {
        let key = BorrowedObjectKey::from_key(key);
        self.records
            .binary_search_by(|candidate| candidate.key.cmp(&key))
            .ok()
    }

    fn record(&self, at: usize) -> io::Result<ObjectRecord> {
        let record = ObjectRecord::decode(self.records[at].bytes).map_err(io::Error::other)?;
        #[cfg(test)]
        DecodedRecordTracker::track(&record);
        Ok(record)
    }

    fn witness(&self, at: usize) -> ClosureWitness {
        if self.validated[at / 8] & (1 << (at % 8)) != 0 {
            ClosureWitness::Recorded
        } else {
            ClosureWitness::Absent
        }
    }

    /// Decode the record at `at`, with its validation and birth generation.
    fn entry(&self, at: usize) -> io::Result<StoredObject> {
        let record = self.record(at)?;
        let birth_generation = self.birth_generations.map_or(0, |birth_generations| {
            u64::from_le_bytes(
                birth_generations[at * 8..at * 8 + 8]
                    .try_into()
                    .expect("each birth generation is eight bytes"),
            )
        });
        Ok(StoredObject {
            record,
            witness: self.witness(at),
            birth_generation,
        })
    }
}

fn encode_block_directory(blocks: &[ObjectBlockRef]) -> Vec<u8> {
    let mut encoded = Vec::new();
    encoded.extend_from_slice(DIRECTORY_MAGIC_V1);
    encoded.extend_from_slice(&(blocks.len() as u64).to_le_bytes());
    for block in blocks {
        put_bytes(&mut encoded, &block.first.encode());
        put_bytes(&mut encoded, &block.last.encode());
        encoded.extend_from_slice(&block.offset.to_le_bytes());
        encoded.extend_from_slice(&block.encoded_bytes.to_le_bytes());
        encoded.extend_from_slice(block.digest.as_bytes());
    }
    encoded
}

/// A shard's encoded block directory, as its trailer locates it.
struct EncodedDirectory<'a> {
    /// Where the directory begins, which is also where the blocks end.
    offset: u64,
    bytes: &'a [u8],
    /// The digest the trailer records for the directory.
    digest: Digest,
}

/// Locate the encoded block directory of shard `bytes`.
fn encoded_directory(bytes: &[u8]) -> io::Result<EncodedDirectory<'_>> {
    let trailer_start = bytes
        .len()
        .checked_sub(TRAILER_BYTES)
        .ok_or_else(|| io::Error::other("truncated logical object shard trailer"))?;
    let mut trailer = Input::new(&bytes[trailer_start..]);
    if trailer.take(8)? != TRAILER_MAGIC_V1 {
        return Err(io::Error::other("invalid logical object shard trailer"));
    }
    let offset = trailer.u64()?;
    let len = trailer.u64()?;
    let digest = Digest::try_from(trailer.take(DIGEST_BYTES)?).map_err(io::Error::other)?;
    trailer.finish()?;
    let directory = exact_range(bytes, offset, len)?;
    if offset
        .checked_add(len)
        .is_none_or(|end| end != trailer_start as u64)
    {
        return Err(io::Error::other("invalid logical object directory range"));
    }
    Ok(EncodedDirectory {
        offset,
        bytes: directory,
        digest,
    })
}

fn decode_block_directory(
    shard: &VerifiedObjectShard,
    reference: &ObjectShardRef,
) -> io::Result<Vec<ObjectBlockRef>> {
    let directory = encoded_directory(shard.bytes())?;
    if Digest::from(blake3::hash(directory.bytes)) != directory.digest {
        return Err(io::Error::other(
            "logical object directory checksum mismatch",
        ));
    }
    let mut input = Input::new(directory.bytes);
    if input.take(8)? != DIRECTORY_MAGIC_V1 {
        return Err(io::Error::other("invalid logical object block directory"));
    }
    let count = input.count(MAX_SHARD_REFS, 64)?;
    if count as u64 != reference.entries.div_ceil(OBJECT_BLOCK_ENTRIES as u64) {
        return Err(io::Error::other("logical object block count mismatch"));
    }
    // Keys may have gaps, but the blocks must cover the entire shard body.
    // Otherwise a lookup could mistake an omitted block for a missing key.
    let mut next_offset = (8 + DIGEST_BYTES) as u64;
    let mut blocks = Vec::with_capacity(count);
    for _ in 0..count {
        let first = ObjectKey::decode(input.bytes()?).map_err(io::Error::other)?;
        let last = ObjectKey::decode(input.bytes()?).map_err(io::Error::other)?;
        let block = ObjectBlockRef {
            first,
            last,
            offset: input.u64()?,
            encoded_bytes: input.u64()?,
            digest: Digest::try_from(input.take(DIGEST_BYTES)?).map_err(io::Error::other)?,
        };
        if block.first > block.last
            || block.offset != next_offset
            || block.encoded_bytes == 0
            || blocks
                .last()
                .is_some_and(|previous: &ObjectBlockRef| previous.last >= block.first)
        {
            return Err(io::Error::other("invalid logical object block reference"));
        }
        next_offset = block
            .offset
            .checked_add(block.encoded_bytes)
            .ok_or_else(|| io::Error::other("logical object block range overflow"))?;
        blocks.push(block);
    }
    input.finish()?;
    if next_offset != directory.offset {
        return Err(io::Error::other(
            "logical object blocks do not end at the directory",
        ));
    }
    // A narrower directory could report a boundary key missing before
    // selecting the block whose contents would expose the mismatch.
    if blocks.first().map(|block| &block.first) != Some(&reference.first)
        || blocks.last().map(|block| &block.last) != Some(&reference.last)
    {
        return Err(io::Error::other(
            "logical object directory does not match its shard range",
        ));
    }
    Ok(blocks)
}

/// Estimate the number of fixed-byte shards and routing bytes without
/// allocating records. Used by the frontier benchmark to model billions of
/// logical objects backed by 500 TB of physical chunks.
#[cfg(test)]
pub(super) fn estimate_layout(
    entries: u64,
    average_record_bytes: u64,
    target_shard_bytes: u64,
    average_boundary_key_bytes: u64,
) -> io::Result<(u64, u64)> {
    if average_record_bytes == 0 || target_shard_bytes == 0 {
        return Err(io::Error::other(
            "logical shard layout inputs must be non-zero",
        ));
    }
    let total = u128::from(entries).saturating_mul(u128::from(average_record_bytes));
    let shards = total.div_ceil(u128::from(target_shard_bytes));
    let ref_bytes = u128::from(64 + average_boundary_key_bytes.saturating_mul(2));
    let map_bytes = 8_u128 + DIGEST_BYTES as u128 + 24 + shards.saturating_mul(ref_bytes);
    Ok((
        u64::try_from(shards).map_err(|_| io::Error::other("logical shard count overflow"))?,
        u64::try_from(map_bytes).map_err(|_| io::Error::other("logical map size overflow"))?,
    ))
}

fn domain_hash(domain: &[u8], body: &[u8]) -> Digest {
    let mut hasher = blake3::Hasher::new();
    hasher.update(domain);
    hasher.update(body);
    Digest::from(hasher.finalize())
}

fn exact_range(bytes: &[u8], offset: u64, len: u64) -> io::Result<&[u8]> {
    let start = usize::try_from(offset).map_err(|_| io::Error::other("range offset overflow"))?;
    let len = usize::try_from(len).map_err(|_| io::Error::other("range length overflow"))?;
    let end = start
        .checked_add(len)
        .ok_or_else(|| io::Error::other("range end overflow"))?;
    bytes
        .get(start..end)
        .ok_or_else(|| io::Error::other("range lies outside logical object shard"))
}

fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
    out.extend_from_slice(bytes);
}

struct Input<'a> {
    reader: crate::binary::Reader<'a, io::Error>,
}

impl<'a> Input<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self {
            reader: crate::binary::Reader::new(bytes, |error| {
                io::Error::other(match error {
                    crate::binary::ReadError::UnexpectedEof => "truncated logical state shard",
                    crate::binary::ReadError::LengthOverflow => {
                        "logical shard byte length overflow"
                    }
                    crate::binary::ReadError::TrailingBytes => {
                        "trailing bytes in logical state shard"
                    }
                })
            }),
        }
    }

    fn take(&mut self, len: usize) -> io::Result<&'a [u8]> {
        self.reader.read(len)
    }

    fn u64(&mut self) -> io::Result<u64> {
        self.reader.read_u64()
    }

    fn bytes(&mut self) -> io::Result<&'a [u8]> {
        self.reader.read_len_prefixed()
    }

    fn count(&mut self, limit: usize, minimum_entry_bytes: usize) -> io::Result<usize> {
        let count = usize::try_from(self.u64()?)
            .map_err(|_| io::Error::other("logical shard count overflow"))?;
        if count > limit
            || count
                > self
                    .reader
                    .remaining()
                    .checked_div(minimum_entry_bytes)
                    .unwrap_or(0)
        {
            return Err(io::Error::other(
                "logical shard count exceeds remaining bytes",
            ));
        }
        Ok(count)
    }

    fn finish(&self) -> io::Result<()> {
        self.reader.finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::BlobId;
    use crate::object::{LogicalEncodingError, MAX_NATIVE_ID_LEN, NamespaceId, NamespaceIdError};

    #[tokio::test]
    async fn shard_body_preserves_single_buffers_and_bounds_streams() {
        let store = object_store::memory::InMemory::new();
        let path = Path::from("body");
        store
            .put(&path, Bytes::from_static(b"abcd").into())
            .await
            .unwrap();
        let response = |chunks: Vec<Bytes>| async {
            let mut object = store.get(&path).await.unwrap();
            object.payload = object_store::GetResultPayload::Stream(
                stream::iter(chunks.into_iter().map(Ok)).boxed(),
            );
            object
        };
        let bytes = Bytes::from(vec![1, 2, 3, 4]);
        let body = read_shard_body(response(vec![bytes.clone()]).await, "body", 4)
            .await
            .unwrap();
        assert_eq!(body.as_ptr(), bytes.as_ptr());
        let halves = vec![bytes.slice(..2), bytes.slice(2..)];
        assert_eq!(
            read_shard_body(response(halves).await, "body", 4)
                .await
                .unwrap(),
            bytes
        );
        for chunks in [
            vec![],
            vec![bytes.slice(..3)],
            vec![bytes.clone(), bytes.clone()],
            vec![bytes.slice(..2), bytes.clone()],
            vec![Bytes::from_static(b"abcde")],
        ] {
            assert!(matches!(
                read_shard_body(response(chunks).await, "body", 4).await,
                Err(MetadataError::Corruption(_))
            ));
        }
        let mut partial = store.get(&path).await.unwrap();
        partial.range = 1..4;
        assert!(matches!(
            read_shard_body(partial, "body", 4).await,
            Err(MetadataError::Corruption(_))
        ));
        let wrong_size = store.get(&path).await.unwrap();
        assert!(matches!(
            read_shard_body(wrong_size, "body", 5).await,
            Err(MetadataError::Corruption(_))
        ));
    }

    pub(super) fn record(index: u32) -> ObjectRecord {
        let key = ObjectKey::new(
            NamespaceId::try_from("bench.logical.v1").unwrap(),
            index.to_be_bytes().to_vec(),
        )
        .unwrap();
        let payload = BlobId::new(Digest::from(*blake3::hash(&index.to_le_bytes()).as_bytes()));
        ObjectRecord::new(key, payload, index as u64, Vec::new()).unwrap()
    }

    fn root(index: u32) -> RootRecord {
        RootRecord::new(
            RootName::try_from(format!("root-{index:08}")).unwrap(),
            record(index).key().clone(),
        )
    }

    /// Mixed shard fixture with a witness on every third entry.
    fn sample_entry(record: ObjectRecord, index: u64) -> StoredObject {
        StoredObject {
            record,
            witness: if index.is_multiple_of(3) {
                ClosureWitness::Recorded
            } else {
                ClosureWitness::Absent
            },
            birth_generation: index,
        }
    }

    #[test]
    fn legacy_object_blocks_receive_generation_zero() {
        let entries = vec![
            StoredObject::unvalidated(record(1)).witnessed().born_at(17),
            StoredObject::unvalidated(record(2)).born_at(29),
        ];
        let mut bytes = encode_object_block(&entries);
        bytes[..8].copy_from_slice(BLOCK_MAGIC_V1);
        bytes.truncate(bytes.len() - entries.len() * 8);
        let decoded = decode_object_block(&bytes).unwrap();
        assert_eq!(
            decoded,
            vec![
                StoredObject::unvalidated(record(1)).witnessed(),
                StoredObject::unvalidated(record(2))
            ]
        );
        let current = encode_object_block(&decoded);
        assert_eq!(decode_object_block(&current).unwrap(), decoded);
        // Lookups read the same records from the legacy layout.
        assert_eq!(
            lookup_object_block(&bytes, record(2).key()).unwrap(),
            Some(StoredObject::unvalidated(record(2)))
        );
        assert_eq!(lookup_object_block(&bytes, record(3).key()).unwrap(), None);
        // A legacy block carries no generation column to trail its bitset.
        let mut trailing = bytes.clone();
        trailing.push(0);
        assert!(lookup_object_block(&trailing, record(1).key()).is_err());
    }

    #[test]
    fn block_lookups_order_borrowed_keys_as_decoded_keys() {
        // Namespaces that prefix one another or differ only after a shared
        // prefix, each with native identifiers that do the same.
        let namespaces = ["a.b.v1", "a.v1", "a.v10", "ab.v1"];
        let native_ids: [&[u8]; 5] = [&[], &[0], &[0, 0], &[1], &[0xff]];
        let key = |namespace: &str, native_id: &[u8]| {
            ObjectKey::new(
                NamespaceId::try_from(namespace).unwrap(),
                native_id.to_vec(),
            )
            .unwrap()
        };
        let mut keys = namespaces
            .iter()
            .flat_map(|namespace| native_ids.iter().map(|native_id| key(namespace, native_id)))
            .collect::<Vec<_>>();
        keys.sort();
        // Store every other key, so each absent key falls between two stored
        // keys that share its namespace or native-identifier prefix.
        let entries = keys
            .iter()
            .step_by(2)
            .enumerate()
            .map(|(index, key)| {
                let payload = BlobId::new(Digest::from(*blake3::hash(key.native_id()).as_bytes()));
                let record = ObjectRecord::new(key.clone(), payload, 1, Vec::new()).unwrap();
                sample_entry(record, index as u64)
            })
            .collect::<Vec<_>>();
        let bytes = encode_object_block(&entries);
        let view = ObjectBlockView::parse(&bytes).unwrap();
        assert_eq!(view.records.len(), entries.len());
        for (at, key) in keys.iter().enumerate() {
            let expected = (at % 2 == 0).then(|| entries[at / 2].clone());
            assert_eq!(lookup_object_block(&bytes, key).unwrap(), expected, "{key}");
        }
        // Encoded order is decoded order, so a misordered pair is rejected.
        let mut swapped = entries
            .iter()
            .map(|entry| entry.record.encode())
            .collect::<Vec<_>>();
        swapped.swap(3, 4);
        assert!(ObjectBlockView::parse(&raw_object_block(&swapped)).is_err());
    }

    #[tokio::test]
    async fn listed_shard_keys_match_pins_and_survive_repeated_deletion() {
        let storage = Arc::new(object_store::memory::InMemory::new());
        let shards = ObjectShardStorage::new(storage, Path::parse("test%23/state").unwrap(), 0);
        let object =
            encode_object_shard(&[StoredObject::unvalidated(record(1)).witnessed().born_at(1)])
                .unwrap();
        shards.put(&object).await.unwrap();
        let paths = shards.list_paths().await.unwrap();
        assert_eq!(paths, [shards.path(object.reference.digest)]);
        shards.delete_paths(&paths).await.unwrap();
        shards.delete_paths(&paths).await.unwrap();
        assert!(shards.list_paths().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn checkpoint_admission_reports_typed_preappend_fence() {
        let storage = Arc::new(object_store::memory::InMemory::new());
        let shards = ObjectShardStorage::new(storage, "checkpoint-fence".into(), 0);
        let gc = shards.acquire_gc_barrier().await.unwrap();
        assert!(matches!(
            shards.acquire_checkpoint_barrier().await,
            Err(MetadataError::MaintenanceFenced)
        ));
        assert!(shards.owns_barrier(&gc).await.unwrap());
        shards.release_barrier(&gc).await.unwrap();
        let checkpoint = shards.acquire_checkpoint_barrier().await.unwrap();
        assert!(shards.owns_barrier(&checkpoint).await.unwrap());
        shards.release_barrier(&checkpoint).await.unwrap();
    }

    #[tokio::test]
    async fn metadata_write_pins_refuse_claimed_paths_and_cover_the_whole_operation() {
        let storage = Arc::new(object_store::memory::InMemory::new());
        let shards = ObjectShardStorage::new(storage.clone(), "claimed-writes".into(), 0);
        let ledger: Arc<dyn super::super::PinStore> = Arc::new(super::super::ObjectPinStore::new(
            storage,
            "claimed-writes/online-pins-v1".into(),
        ));
        let object =
            encode_object_shard(&[StoredObject::unvalidated(record(1)).witnessed().born_at(1)])
                .unwrap();
        let root = encode_root_shard(&[root(1)]).unwrap();
        let object_path = shards.path(object.reference.digest);
        let root_path = shards.root_path(root.reference.digest);
        let object_resource = super::super::PinResource::MetadataObject(object_path.clone());
        let root_resource = super::super::PinResource::MetadataObject(root_path.clone());
        let claimed = ledger
            .claim_deletions(
                ledger.inventory().await.unwrap().revision,
                BTreeSet::from([object_resource.clone()]),
            )
            .await
            .unwrap()
            .unwrap();
        let operation = shards.for_write_operation();
        assert!(matches!(
            operation.put(&object).await,
            Err(MetadataError::Transient(_))
        ));
        assert!(!shards.list_paths().await.unwrap().contains(&object_path));
        ledger.finish_deletions(&claimed).await.unwrap();
        operation.put(&object).await.unwrap();
        let claimed = ledger
            .claim_deletions(
                ledger.inventory().await.unwrap().revision,
                BTreeSet::from([root_resource.clone()]),
            )
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            operation.put_root(&root).await,
            Err(MetadataError::Transient(_))
        ));
        assert!(!shards.list_paths().await.unwrap().contains(&root_path));
        ledger.finish_deletions(&claimed).await.unwrap();
        operation.put_root(&root).await.unwrap();
        let inventory = ledger.inventory().await.unwrap();
        assert_eq!(inventory.pins.len(), 1);
        assert_eq!(
            inventory.pins.values().next().unwrap().resources,
            BTreeSet::from([object_resource.clone(), root_resource])
        );
        assert!(
            ledger
                .claim_deletions(inventory.revision, BTreeSet::from([object_resource]))
                .await
                .unwrap()
                .is_none()
        );
        drop(operation);
        super::super::flush_pin_releases().await;
        assert!(ledger.inventory().await.unwrap().pins.is_empty());
    }

    #[test]
    fn metadata_recovery_rejects_referenced_foreign_and_payload_paths() {
        let storage = Arc::new(object_store::memory::InMemory::new());
        let shards = ObjectShardStorage::new(storage, "recovery-boundary".into(), 0);
        let token: super::super::PinToken = "22".repeat(32).parse().unwrap();
        let expected = BTreeSet::from([token.clone()]);
        let path = shards.path(Digest::hash(b"claimed"));
        let resource = super::super::PinResource::MetadataObject(path.clone());
        let mut inventory = super::super::PinInventory {
            deletions: BTreeMap::from([(token.clone(), BTreeSet::from([resource.clone()]))]),
            ..Default::default()
        };
        assert!(
            shards
                .deletion_recovery_paths(&inventory, &expected, &BTreeSet::from([path.clone()]))
                .is_err()
        );
        assert!(
            shards
                .deletion_recovery_paths(&inventory, &BTreeSet::new(), &BTreeSet::new())
                .is_err()
        );
        assert_eq!(
            shards
                .deletion_recovery_paths(&inventory, &expected, &BTreeSet::new())
                .unwrap(),
            vec![(token.clone(), vec![path])]
        );
        for invalid in [
            super::super::PinResource::MetadataObject("other/state-objects/b3/arbitrary".into()),
            super::super::PinResource::MetadataObject(
                "recovery-boundary/state-shards-gc-current".into(),
            ),
            super::super::PinResource::Blob(crate::BlobId::new(Digest::hash(b"payload"))),
        ] {
            inventory
                .deletions
                .insert(token.clone(), BTreeSet::from([invalid]));
            assert!(
                shards
                    .deletion_recovery_paths(&inventory, &expected, &BTreeSet::new())
                    .is_err()
            );
        }
        inventory
            .deletions
            .insert(token.clone(), BTreeSet::from([resource]));
        inventory.collector = Some(token);
        assert!(
            shards
                .deletion_recovery_paths(&inventory, &expected, &BTreeSet::new())
                .is_err()
        );
    }

    #[test]
    fn object_shard_routes_blocks_and_round_trips_in_key_order() {
        let entries = (0..1_100)
            .map(|index| sample_entry(record(index), index.into()))
            .collect::<Vec<_>>();
        let encoded = encode_object_shard(&entries).unwrap();
        let map = StateShardMap {
            objects: vec![encoded.reference.clone()],
            object_count: entries.len() as u64,
            validated_count: entries
                .iter()
                .filter(|entry| entry.witness.is_recorded())
                .count() as u64,
            ..StateShardMap::default()
        };
        let map = decode_state_shard_map(&encode_state_shard_map(&map).unwrap()).unwrap();
        assert_eq!(
            map.object_shard(entries[777].record.key()),
            map.objects.first()
        );
        assert_eq!(
            lookup_object_shard(
                &encoded.bytes,
                &encoded.reference,
                entries[777].record.key()
            )
            .unwrap(),
            Some(entries[777].clone())
        );
        assert_eq!(
            decode_object_shard(&encoded.bytes, &encoded.reference).unwrap(),
            entries
        );
    }

    #[tokio::test]
    async fn batch_lookup_consumes_resident_shards_before_local_misses() {
        let storage = Arc::new(object_store::memory::InMemory::new());
        let writer = ObjectShardStorage::new(storage.clone(), "batch".into(), 0);
        let mut map = StateShardMap::default();
        let mut bytes = 0;
        for index in 0..8 {
            let shard = encode_object_shard(&[StoredObject::unvalidated(record(index))]).unwrap();
            writer.put(&shard).await.unwrap();
            bytes += shard.bytes.len();
            map.object_count += shard.reference.entries;
            map.objects.push(shard.reference);
        }
        let expected = [1, 6, 4, 0, 5, 3, 7, 2].map(record);
        let keys = expected.each_ref().map(ObjectRecord::key);
        for (capacity, repeat) in [(0, 8), (bytes / 2, 4), (bytes - 1, 1), (bytes, 0)] {
            let reader = ObjectShardStorage::new(storage.clone(), "batch".into(), capacity);
            for gets in [8, repeat] {
                reader.reset_stats();
                let found = reader
                    .lookup_batch::<ObjectRecord>(&map, &keys)
                    .await
                    .into_entries()
                    .unwrap();
                assert!(
                    found
                        .iter()
                        .map(Option::as_ref)
                        .eq(expected.iter().map(Some))
                );
                assert_eq!(reader.stats().get_requests, gets, "capacity {capacity}");
                assert_eq!(reader.stats().cache_hits, 8 - gets);
            }
        }
    }

    #[tokio::test]
    async fn batch_lookup_preserves_order_missing_duplicates_and_block_boundaries() {
        let storage = Arc::new(object_store::memory::InMemory::new());
        let shards = ObjectShardStorage::new(storage, "batch/state".into(), 0);
        let mut map = StateShardMap::default();
        let entries = (1..=1_026)
            .map(|index| sample_entry(record(index * 2), index.into()))
            .collect::<Vec<_>>();
        for chunk in entries.chunks(513) {
            let encoded = encode_object_shard(chunk).unwrap();
            shards.put(&encoded).await.unwrap();
            map.object_count += encoded.reference.entries;
            map.validated_count += encoded.reference.validated;
            map.objects.push(encoded.reference);
        }
        assert!(
            shards
                .lookup_batch::<StoredObject>(&map, &[])
                .await
                .into_entries()
                .unwrap()
                .is_empty()
        );
        assert_eq!(shards.stats().get_requests, 0);
        let keys = [
            2053, 1024, 1022, 1026, 1025, 1027, 1028, 2048, 2050, 2052, 0, 3, 2, 1024,
        ]
        .map(|index| record(index).key().clone());
        let keys = keys.iter().collect::<Vec<_>>();
        let expected = keys
            .iter()
            .map(|key| {
                entries
                    .iter()
                    .find(|entry| entry.record.key() == *key)
                    .cloned()
            })
            .collect::<Vec<_>>();
        assert_eq!(
            shards
                .lookup_batch::<StoredObject>(&map, &keys)
                .await
                .into_entries()
                .unwrap(),
            expected
        );
        // A disabled cache proves each routed shard is loaded only once per batch.
        assert_eq!(shards.stats().get_requests, 2);
        assert_eq!(
            shards
                .lookup_batch::<ClosureWitness>(&map, &keys)
                .await
                .into_entries()
                .unwrap(),
            expected
                .iter()
                .map(|entry| entry.as_ref().map(|entry| entry.witness))
                .collect::<Vec<_>>()
        );
        assert_eq!(
            shards
                .lookup_batch::<ObjectRecord>(&map, &keys)
                .await
                .into_entries()
                .unwrap(),
            expected
                .iter()
                .map(|entry| entry.as_ref().map(|entry| entry.record.clone()))
                .collect::<Vec<_>>()
        );
        assert_eq!(
            shards
                .lookup_batch::<WitnessedClosureRecord>(&map, &keys)
                .await
                .into_entries()
                .unwrap(),
            expected
                .into_iter()
                .map(|entry| entry
                    .map(|entry| WitnessedClosureRecord::new(entry.record, entry.witness)))
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn batch_lookup_decodes_a_repeated_record_once() {
        let linked = record(2);
        let links = (100..1_100)
            .map(|index| record(index).key().clone())
            .collect();
        let linked = ObjectRecord::new(linked.key().clone(), linked.payload(), 7, links).unwrap();
        let encoded = encode_object_shard(&[
            StoredObject::unvalidated(record(1)).born_at(3),
            StoredObject::unvalidated(linked.clone())
                .witnessed()
                .born_at(5),
        ])
        .unwrap();
        let key = linked.key().clone();
        let absent = record(4).key().clone();
        let first = record(1).key().clone();
        let keys = [&key, &absent, &key, &first, &key];
        let found = lookup_verified_object_shard_batch::<StoredObject>(
            &verified(&encoded),
            &encoded.reference,
            &keys,
        )
        .into_entries()
        .unwrap();
        assert_eq!(found[1], None);
        assert_eq!(
            found[3],
            Some(StoredObject::unvalidated(record(1)).born_at(3))
        );
        let repeated = [0, 2, 4].map(|at| found[at].clone().unwrap());
        assert!(repeated.iter().all(|entry| {
            *entry
                == StoredObject::unvalidated(linked.clone())
                    .witnessed()
                    .born_at(5)
        }));
        // Every occurrence shares the one decoded link array.
        assert!(
            repeated
                .iter()
                .all(|entry| entry.record.links().as_ptr() == repeated[0].record.links().as_ptr())
        );
    }

    #[test]
    fn a_malformed_record_preserves_sharing_in_the_verified_prefix() {
        let bad = record(1).with_repeated_link(record(9).key().clone());
        let base = record(2);
        let good = ObjectRecord::new(
            base.key().clone(),
            base.payload(),
            7,
            vec![record(9).key().clone()],
        )
        .unwrap();
        let shard = encode_object_shard(&[bad, good].map(StoredObject::unvalidated)).unwrap();
        let reference = &shard.reference;
        let batch = lookup_verified_object_shard_batch::<ObjectRecord>(
            &verified(&shard),
            reference,
            &[
                &reference.last,
                &reference.last,
                &reference.first,
                &reference.last,
            ],
        );
        assert!(batch.error.is_some());
        let [Some(first), Some(second)] = batch.entries.as_slice() else {
            panic!("expected the two records before the malformed key");
        };
        assert_eq!(first.links().as_ptr(), second.links().as_ptr());
    }

    fn verified(encoded: &EncodedObjectShard) -> VerifiedObjectShard {
        VerifiedObjectShard::verify(Arc::new(encoded.bytes.clone()), &encoded.reference).unwrap()
    }

    #[test]
    fn shard_reads_require_whole_shard_verification() {
        let encoded = encode_object_shard(&[
            StoredObject::unvalidated(record(1)).witnessed().born_at(17),
            StoredObject::unvalidated(record(2)).born_at(19),
        ])
        .unwrap();
        let shard = verified(&encoded);
        let key = record(1).key().clone();
        assert_eq!(
            lookup_verified_object_shard_batch::<StoredObject>(
                &shard,
                &encoded.reference,
                &[&key, &key]
            )
            .into_entries()
            .unwrap(),
            vec![Some(StoredObject::unvalidated(record(1)).witnessed().born_at(17)); 2],
        );
        // Fetch verification covers the final generation beyond the requested record.
        let blocks = decode_block_directory(&shard, &encoded.reference).unwrap();
        let mut corrupt = encoded.bytes.to_vec();
        corrupt[(blocks[0].offset + blocks[0].encoded_bytes - 1) as usize] ^= 1;
        let verify = |bytes: &[u8], reference: &ObjectShardRef| {
            VerifiedObjectShard::verify(Arc::new(Bytes::copy_from_slice(bytes)), reference).is_err()
        };
        assert!(verify(&corrupt, &encoded.reference));
        for end in [0, 8, encoded.bytes.len() - 1] {
            assert!(verify(&encoded.bytes[..end], &encoded.reference));
        }

        // A cache hit is keyed by content digest but shared with root shards.
        let cached = |bytes: &[u8], reference: &ObjectShardRef| {
            VerifiedObjectShard::cached(Arc::new(Bytes::copy_from_slice(bytes)), reference).is_ok()
        };
        assert!(cached(&encoded.bytes, &encoded.reference));
        let root = encode_root_shard(&[RootRecord::new(
            RootName::try_from("probe").unwrap(),
            key.clone(),
        )])
        .unwrap();
        let mut reference = encoded.reference.clone();
        reference.encoded_bytes = root.bytes.len() as u64;
        assert!(!cached(&root.bytes, &reference));
        reference.encoded_bytes = encoded.reference.encoded_bytes + 1;
        assert!(!cached(&encoded.bytes, &reference));
    }

    /// The directory digest a resealed shard's trailer records.
    enum DirectoryDigest {
        /// The true digest of the new directory.
        Correct,
        /// This digest instead.
        Forced(Digest),
    }

    #[track_caller]
    fn assert_directory_rejected(bytes: Vec<u8>, reference: &ObjectShardRef, key: &ObjectKey) {
        let shard = VerifiedObjectShard::verify(Arc::new(bytes.into()), reference).unwrap();
        assert!(lookup_verified_object_shard::<ObjectRecord>(&shard, reference, key).is_err());
        assert!(
            lookup_verified_object_shard_batch::<ClosureWitness>(
                &shard,
                reference,
                &[key, &reference.last],
            )
            .into_entries()
            .is_err()
        );
        assert!(decode_verified_object_shard(&shard, reference).is_err());
    }

    /// Re-encode `encoded` with `blocks` as its directory, recording
    /// `directory_digest` for it, then seal the result as a well-formed
    /// shard so whole-shard verification accepts it.
    fn resealed(
        encoded: &EncodedObjectShard,
        blocks: &[ObjectBlockRef],
        directory_digest: DirectoryDigest,
    ) -> (Vec<u8>, ObjectShardRef) {
        let offset = encoded_directory(&encoded.bytes).unwrap().offset;
        let directory = encode_block_directory(blocks);
        let digest = match directory_digest {
            DirectoryDigest::Correct => Digest::from(blake3::hash(&directory)),
            DirectoryDigest::Forced(digest) => digest,
        };
        let mut body = encoded.bytes[8 + DIGEST_BYTES..offset as usize].to_vec();
        body.extend_from_slice(&directory);
        body.extend_from_slice(TRAILER_MAGIC_V1);
        body.extend_from_slice(&offset.to_le_bytes());
        body.extend_from_slice(&(directory.len() as u64).to_le_bytes());
        body.extend_from_slice(digest.as_bytes());
        let mut bytes = SHARD_MAGIC_V1.to_vec();
        bytes.extend_from_slice(domain_hash(SHARD_DOMAIN, &body).as_bytes());
        bytes.extend_from_slice(&body);
        let mut reference = encoded.reference.clone();
        reference.digest = Digest::from(blake3::hash(&bytes));
        reference.encoded_bytes = bytes.len() as u64;
        (bytes, reference)
    }

    #[test]
    fn lookups_and_full_reads_reject_inconsistent_directory_and_selected_blocks() {
        let entries = (1..=600)
            .map(|index| {
                let entry = StoredObject::unvalidated(record(index)).born_at(index.into());
                if index % 2 == 0 {
                    entry.witnessed()
                } else {
                    entry
                }
            })
            .collect::<Vec<_>>();
        let encoded = encode_object_shard(&entries).unwrap();
        let blocks = decode_block_directory(&verified(&encoded), &encoded.reference).unwrap();
        assert_eq!(blocks.len(), 2);
        let (bytes, reference) = resealed(&encoded, &blocks, DirectoryDigest::Correct);
        assert_eq!(bytes, encoded.bytes.to_vec(), "resealing is faithful");
        assert_eq!(reference, encoded.reference);

        let mut wrong_block_digest = blocks.clone();
        wrong_block_digest[1].digest = Digest::from([7; 32]);
        let mut wrong_range = blocks.clone();
        // Same-length key, so only the directory's claim changes.
        wrong_range[0].last = record(511).key().clone();
        for ((bytes, reference), message) in [
            (
                resealed(
                    &encoded,
                    &blocks,
                    DirectoryDigest::Forced(Digest::from([7; 32])),
                ),
                "logical object directory checksum mismatch",
            ),
            (
                resealed(&encoded, &wrong_block_digest, DirectoryDigest::Correct),
                "logical object block checksum mismatch",
            ),
            (
                resealed(&encoded, &wrong_range, DirectoryDigest::Correct),
                "logical object block does not match its directory range",
            ),
        ] {
            let shard = VerifiedObjectShard::verify(Arc::new(bytes.into()), &reference).unwrap();
            let keys = [entries[0].record.key(), entries[599].record.key()];
            assert_eq!(
                lookup_verified_object_shard_batch::<ClosureWitness>(&shard, &reference, &keys)
                    .into_entries()
                    .unwrap_err()
                    .to_string(),
                message
            );
            assert_eq!(
                decode_verified_object_shard(&shard, &reference)
                    .unwrap_err()
                    .to_string(),
                message
            );
        }
    }

    #[test]
    fn lookups_check_both_sides_of_a_directory_gap() {
        let entries = (1..=514)
            .map(|index| StoredObject::unvalidated(record(index * 2)))
            .collect::<Vec<_>>();
        let encoded = encode_object_shard(&entries).unwrap();
        let shard = verified(&encoded);
        let blocks = decode_block_directory(&shard, &encoded.reference).unwrap();
        let missing = record(1025);
        let key = missing.key();
        assert_eq!(
            lookup_verified_object_shard::<ObjectRecord>(&shard, &encoded.reference, key).unwrap(),
            None
        );
        assert_eq!(
            lookup_verified_object_shard_batch::<ClosureWitness>(
                &shard,
                &encoded.reference,
                &[key, entries[512].record.key(), key],
            )
            .into_entries()
            .unwrap(),
            [None, Some(ClosureWitness::Absent), None]
        );

        // Neither lookup selects the damaged block through another key.
        let mut narrow_left = blocks.clone();
        narrow_left[0].last = record(1023).key().clone();
        let mut narrow_right = blocks;
        narrow_right[1].first = record(1027).key().clone();
        for (blocks, key) in [
            (narrow_left, entries[511].record.key()),
            (narrow_right, entries[512].record.key()),
        ] {
            let (bytes, reference) = resealed(&encoded, &blocks, DirectoryDigest::Correct);
            let shard = VerifiedObjectShard::verify(Arc::new(bytes.into()), &reference).unwrap();
            let message = "logical object block does not match its directory range";
            assert_eq!(
                lookup_verified_object_shard::<ObjectRecord>(&shard, &reference, key)
                    .unwrap_err()
                    .to_string(),
                message
            );
            assert_eq!(
                lookup_verified_object_shard_batch::<ClosureWitness>(
                    &shard,
                    &reference,
                    &[key, key]
                )
                .into_entries()
                .unwrap_err()
                .to_string(),
                message
            );
        }
    }

    #[test]
    fn lookups_reject_a_directory_that_omits_a_shard_boundary() {
        let entries = [1, 2, 3].map(|index| StoredObject::unvalidated(record(index)));
        let encoded = encode_object_shard(&entries).unwrap();
        let blocks = decode_block_directory(&verified(&encoded), &encoded.reference).unwrap();
        let mut narrow_first = blocks.clone();
        narrow_first[0].first = record(2).key().clone();
        let mut narrow_last = blocks;
        narrow_last[0].last = record(2).key().clone();

        for (blocks, key) in [
            (narrow_first, &encoded.reference.first),
            (narrow_last, &encoded.reference.last),
        ] {
            let (bytes, reference) = resealed(&encoded, &blocks, DirectoryDigest::Correct);
            assert_directory_rejected(bytes, &reference, key);
        }
    }

    #[test]
    fn lookups_reject_incomplete_block_directories() {
        let entries = (1..=1025)
            .map(|index| StoredObject::unvalidated(record(index)))
            .collect::<Vec<_>>();
        let encoded = encode_object_shard(&entries).unwrap();
        let blocks = decode_block_directory(&verified(&encoded), &encoded.reference).unwrap();
        let check = |directory: &[ObjectBlockRef], count| {
            let (bytes, mut reference) = resealed(&encoded, directory, DirectoryDigest::Correct);
            reference.entries = count;
            assert_directory_rejected(bytes, &reference, entries[512].record.key());
        };

        let count = encoded.reference.entries;
        let mut omitted = blocks.clone();
        omitted.remove(1);
        check(&omitted, count);
        // Even a matching block count cannot excuse unreferenced bytes.
        check(&omitted, 513);
        check(&blocks, 1024);
        check(&blocks, 1537);

        let mut overlap = blocks.clone();
        overlap[0].encoded_bytes += 1;
        check(&overlap, count);
        overlap[0].encoded_bytes = u64::MAX;
        check(&overlap, count);
        let mut leading_gap = blocks.clone();
        leading_gap[0].offset += 1;
        leading_gap[0].encoded_bytes -= 1;
        check(&leading_gap, count);
        let mut trailing_gap = blocks;
        trailing_gap[2].encoded_bytes -= 1;
        check(&trailing_gap, count);
    }

    /// A v2 object block of already encoded records, none validated.
    fn raw_object_block(records: &[Vec<u8>]) -> Vec<u8> {
        let mut block = BLOCK_MAGIC_V2.to_vec();
        block.extend_from_slice(&(records.len() as u64).to_le_bytes());
        for record in records {
            put_bytes(&mut block, record);
        }
        block.resize(block.len() + records.len().div_ceil(8), 0);
        for generation in 0..records.len() as u64 {
            block.extend_from_slice(&generation.to_le_bytes());
        }
        block
    }

    #[test]
    fn block_lookups_decode_only_the_selected_record() {
        let invalid = record(3)
            .with_repeated_link(record(9).key().clone())
            .encode();
        let bytes = raw_object_block(&[record(1).encode(), record(2).encode(), invalid]);
        assert_eq!(
            lookup_object_block(&bytes, record(2).key()).unwrap(),
            Some(StoredObject::unvalidated(record(2)).born_at(1))
        );
        assert_eq!(lookup_object_block(&bytes, record(4).key()).unwrap(), None);
        assert!(lookup_object_block(&bytes, record(3).key()).is_err());
        let block = ObjectBlockView::parse(&bytes).unwrap();
        let at = block.find(record(3).key()).unwrap();
        assert_eq!(
            ClosureWitness::from_block(&block, at).unwrap(),
            ClosureWitness::Absent
        );
        assert!(CheckedClosureWitness::from_block(&block, at).is_err());
        assert!(ObjectRecord::from_block(&block, at).is_err());
        assert!(WitnessedClosureRecord::from_block(&block, at).is_err());
        assert!(decode_object_block(&bytes).is_err());
    }

    #[test]
    fn block_lookups_check_every_key_without_decoding_records() {
        let lookup = |records: &[Vec<u8>]| {
            lookup_object_block(&raw_object_block(records), record(1).key())
                .unwrap_err()
                .to_string()
        };
        for records in [
            [record(2).encode(), record(1).encode()],
            [record(1).encode(), record(1).encode()],
        ] {
            assert_eq!(
                lookup(&records),
                "logical object block records are not strictly ordered"
            );
        }
        let mut long_native_id = Vec::new();
        put_bytes(&mut long_native_id, b"bench.logical.v1");
        put_bytes(&mut long_native_id, &[0; MAX_NATIVE_ID_LEN + 1]);
        assert_eq!(
            lookup(&[record(1).encode(), long_native_id]),
            LogicalEncodingError::LengthLimit {
                declared: (MAX_NATIVE_ID_LEN + 1) as u64,
                limit: MAX_NATIVE_ID_LEN
            }
            .to_string()
        );
        for (namespace, error) in [
            (b"invalid".as_slice(), NamespaceIdError::InvalidSyntax),
            (b"invalid.v\xff", NamespaceIdError::NonAscii),
        ] {
            let mut invalid = Vec::new();
            put_bytes(&mut invalid, namespace);
            put_bytes(&mut invalid, &[2]);
            assert_eq!(lookup(&[record(1).encode(), invalid]), error.to_string());
        }
    }

    #[test]
    fn object_blocks_reject_truncation_and_trailing_bytes() {
        let bytes =
            encode_object_block(&[StoredObject::unvalidated(record(1)).witnessed().born_at(17)]);
        for end in 0..bytes.len() {
            assert!(
                decode_object_block(&bytes[..end]).is_err(),
                "truncated at {end}"
            );
        }
        assert_eq!(
            decode_object_block(&bytes[..bytes.len() - 1])
                .unwrap_err()
                .to_string(),
            "truncated logical state shard"
        );

        let mut trailing = bytes;
        trailing.push(0);
        assert_eq!(
            decode_object_block(&trailing).unwrap_err().to_string(),
            "trailing bytes in logical state shard"
        );
    }

    #[test]
    fn shard_and_map_corruption_are_rejected() {
        let encoded =
            encode_object_shard(&[StoredObject::unvalidated(record(1)).witnessed().born_at(17)])
                .unwrap();
        let mut corrupt = encoded.bytes.to_vec();
        let at = corrupt.len() / 2;
        corrupt[at] ^= 1;
        assert!(lookup_object_shard(&corrupt, &encoded.reference, record(1).key()).is_err());

        let mut impossible = encoded.reference.clone();
        impossible.entries = u64::MAX;
        assert!(decode_object_shard(&encoded.bytes, &impossible).is_err());

        let map = StateShardMap {
            objects: vec![encoded.reference],
            object_count: 1,
            validated_count: 1,
            ..StateShardMap::default()
        };
        let mut corrupt = encode_state_shard_map(&map).unwrap().to_vec();
        let last = corrupt.len() - 1;
        corrupt[last] ^= 1;
        assert!(decode_state_shard_map(&corrupt).is_err());
    }

    #[test]
    fn barrier_round_trips_and_rejects_corruption_and_invalid_state() {
        let state = BarrierState {
            generation: 42,
            mode: BarrierMode::GarbageCollection,
            token: [0x5a; 32],
        };
        let encoded = encode_barrier(&state);
        assert_eq!(decode_barrier(&encoded).unwrap(), state);

        let mut corrupt = encoded;
        let last = corrupt.len() - 1;
        corrupt[last] ^= 1;
        assert!(matches!(
            decode_barrier(&corrupt),
            Err(MetadataError::Corruption(_))
        ));
        assert!(matches!(
            decode_barrier(&encode_barrier(&BarrierState {
                generation: 43,
                mode: BarrierMode::Idle,
                token: [1; 32],
            })),
            Err(MetadataError::Corruption(_))
        ));
    }

    #[test]
    fn root_shard_and_routing_map_round_trip_in_name_order() {
        let roots = (0..1_100).map(root).collect::<Vec<_>>();
        let encoded = encode_root_shard(&roots).unwrap();
        let map = StateShardMap {
            roots: vec![encoded.reference.clone()],
            root_count: roots.len() as u64,
            ..StateShardMap::default()
        };
        let map = decode_state_shard_map(&encode_state_shard_map(&map).unwrap()).unwrap();
        assert_eq!(map.root_shard(roots[777].name()), map.roots.first());
        assert_eq!(
            lookup_root_shard(&encoded.bytes, &encoded.reference, roots[777].name()).unwrap(),
            Some(roots[777].target().clone())
        );
        assert_eq!(
            decode_root_shard(&encoded.bytes, &encoded.reference).unwrap(),
            roots
        );
    }

    #[test]
    fn simulated_500_tb_worst_case_routing_map_stays_bounded() {
        let chunks = 500_000_000_000_000_u64.div_ceil(256 * 1024);
        let (shards, map_bytes) =
            estimate_layout(chunks, 192, DEFAULT_OBJECT_SHARD_TARGET_BYTES, 128).unwrap();
        assert!(shards < 50_000, "unexpected shard count {shards}");
        assert!(
            map_bytes < MAX_STATE_MAP_BYTES as u64,
            "routing map needs {map_bytes} bytes"
        );
    }

    #[tokio::test]
    async fn immutable_storage_uses_one_cold_get_then_the_bounded_cache() {
        let storage = Arc::new(object_store::memory::InMemory::new());
        let entries = (0..1_100)
            .map(|index| sample_entry(record(index), index.into()))
            .collect::<Vec<_>>();
        let encoded = encode_object_shard(&entries).unwrap();
        let map = StateShardMap {
            objects: vec![encoded.reference.clone()],
            object_count: entries.len() as u64,
            validated_count: encoded.reference.validated,
            ..StateShardMap::default()
        };
        let writer = ObjectShardStorage::new(storage.clone(), "repo/state".into(), 0);
        writer.put(&encoded).await.unwrap();
        assert_eq!(writer.stats().put_requests, 1);

        let reader = ObjectShardStorage::new(storage, "repo/state".into(), encoded.bytes.len() * 2);
        assert_eq!(
            reader
                .lookup::<StoredObject>(&map, entries[700].record.key())
                .await
                .unwrap(),
            Some(entries[700].clone())
        );
        assert_eq!(
            reader
                .lookup::<StoredObject>(&map, entries[701].record.key())
                .await
                .unwrap(),
            Some(entries[701].clone())
        );
        assert_eq!(reader.stats().get_requests, 1);
        assert_eq!(reader.stats().cache_hits, 1);
        assert_eq!(reader.stats().get_bytes, encoded.bytes.len() as u64);
    }

    #[tokio::test]
    async fn shard_writes_cache_the_original_encoded_buffers() {
        let storage = Arc::new(object_store::memory::InMemory::new());
        let object = encode_object_shard(&[StoredObject::unvalidated(record(1))]).unwrap();
        let roots = encode_root_shard(&[root(1)]).unwrap();
        let capacity = object.bytes.len() + roots.bytes.len();
        let shards = ObjectShardStorage::new(storage, "writes".into(), capacity);

        shards.put(&object).await.unwrap();
        shards.put_root(&roots).await.unwrap();

        let mut cache = shards.cache.lock().unwrap();
        let cached = cache.get(object.reference.digest).unwrap();
        assert_eq!(cached.as_ptr(), object.bytes.as_ptr());
        assert_eq!(cached.len(), object.bytes.len());
        let cached = cache.get(roots.reference.digest).unwrap();
        assert_eq!(cached.as_ptr(), roots.bytes.as_ptr());
        assert_eq!(cached.len(), roots.bytes.len());
    }

    #[test]
    fn stale_eviction_preserves_replacement_bytes() {
        let mut cache = ShardCache::new(100);
        let digest = Digest::from([1; 32]);
        let original = Arc::new(Bytes::from_static(&[1]));
        let replacement = Arc::new(Bytes::from_static(&[1]));
        cache.insert(digest, original.clone());
        cache.insert(digest, replacement.clone());
        cache.evict(digest, &original);
        assert!(Arc::ptr_eq(&cache.get(digest).unwrap(), &replacement));
        assert_eq!(cache.bytes, 1);
    }

    #[tokio::test]
    async fn checked_reads_replace_a_cached_shard_damaged_in_memory() {
        let storage = Arc::new(object_store::memory::InMemory::new());
        let entries = (0..1_100)
            .map(|index| sample_entry(record(index), index.into()))
            .collect::<Vec<_>>();
        let encoded = encode_object_shard(&entries).unwrap();
        let reference = &encoded.reference;
        let map = StateShardMap {
            objects: vec![reference.clone()],
            object_count: entries.len() as u64,
            validated_count: reference.validated,
            ..StateShardMap::default()
        };
        let blocks = decode_block_directory(&verified(&encoded), &encoded.reference).unwrap();
        let last = blocks.last().unwrap();
        let last_count = entries.len() % OBJECT_BLOCK_ENTRIES;
        let first = &entries[entries.len() - last_count];
        let births = (last.offset + last.encoded_bytes) as usize - last_count * 8;
        let validation = births - last_count.div_ceil(8);
        // Block magic, count and record length precede the first record.
        let payload = last.offset as usize + 24 + first.record.key().encode().len();
        let directory_digest_entry = encoded.bytes.len() - TRAILER_BYTES - 1;
        // Each bit flip preserves framing. When the directory is damaged,
        // select an intact block so only the directory check detects it.
        for at in [births, validation, payload, directory_digest_entry] {
            let selected = if at == directory_digest_entry {
                &entries[0]
            } else {
                first
            };
            let shards = ObjectShardStorage::new(
                storage.clone(),
                "repo/state".into(),
                encoded.bytes.len() * 2,
            );
            shards.put(&encoded).await.unwrap();
            let mut damaged = encoded.bytes.to_vec();
            damaged[at] ^= 1;
            let damaged = Arc::new(Bytes::from(damaged));
            shards
                .cache
                .lock()
                .unwrap()
                .insert(reference.digest, damaged.clone());

            // Lookups need only the selected block, but always check the directory.
            if at != directory_digest_entry {
                assert_eq!(
                    shards
                        .lookup::<StoredObject>(&map, entries[3].record.key())
                        .await
                        .unwrap(),
                    Some(entries[3].clone())
                );
                assert_eq!(shards.stats().get_requests, 0);
            }
            shards.reset_stats();
            // A full read rejects it, fetches the shard again and caches that.
            assert_eq!(shards.read(reference).await.unwrap(), entries);
            assert_eq!(shards.stats().get_requests, 1);
            assert_eq!(shards.read(reference).await.unwrap(), entries);
            assert_eq!(shards.stats().get_requests, 1);
            assert_eq!(shards.stats().cache_hits, 1);

            shards.reset_stats();
            shards
                .cache
                .lock()
                .unwrap()
                .insert(reference.digest, damaged.clone());
            let keys = [entries[3].record.key(), selected.record.key()];
            for _ in 0..2 {
                let found = shards
                    .lookup_batch::<ClosureWitness>(&map, &keys)
                    .await
                    .into_entries()
                    .unwrap();
                assert_eq!(found, [Some(entries[3].witness), Some(selected.witness)]);
            }
            assert_eq!(shards.stats().get_requests, 1);
            assert_eq!(shards.stats().cache_hits, 1);

            shards.reset_stats();
            shards
                .cache
                .lock()
                .unwrap()
                .insert(reference.digest, damaged);
            for _ in 0..2 {
                let found = shards
                    .lookup_batch::<StoredObject>(&map, &[selected.record.key()])
                    .await
                    .into_entries()
                    .unwrap();
                assert_eq!(found, [Some(selected.clone())]);
            }
            assert_eq!(shards.stats().get_requests, 1);
            assert_eq!(shards.stats().cache_hits, 1);
        }
    }

    #[tokio::test]
    async fn full_reads_of_an_inconsistent_stored_shard_fail_after_one_fetch() {
        let storage = Arc::new(object_store::memory::InMemory::new());
        let entries = (1..=600)
            .map(|index| StoredObject::unvalidated(record(index)))
            .collect::<Vec<_>>();
        let encoded = encode_object_shard(&entries).unwrap();
        let mut blocks = decode_block_directory(&verified(&encoded), &encoded.reference).unwrap();
        blocks[1].digest = Digest::from([7; 32]);
        let (bytes, reference) = resealed(&encoded, &blocks, DirectoryDigest::Correct);

        let inconsistent = EncodedObjectShard {
            reference: reference.clone(),
            bytes: bytes.into(),
        };
        let shards = ObjectShardStorage::new(storage, "repo/state".into(), 1 << 20);
        shards.put(&inconsistent).await.unwrap();
        // The cached copy fails, so the read fetches the shard once, which
        // fails the same way: the error is reported, not retried.
        assert!(matches!(
            shards.read(&reference).await,
            Err(MetadataError::Corruption(message)) if message.contains("block checksum mismatch")
        ));
        assert_eq!(shards.stats().get_requests, 1);
        assert_eq!(shards.stats().cache_hits, 0);

        let map = StateShardMap {
            objects: vec![reference.clone()],
            object_count: reference.entries,
            ..StateShardMap::default()
        };
        shards.reset_stats();
        // Only selected blocks need checking during lookup.
        let first = entries.first().unwrap();
        assert_eq!(
            shards
                .lookup_batch::<StoredObject>(&map, &[first.record.key()])
                .await
                .into_entries()
                .unwrap(),
            [Some(first.clone())]
        );
        assert_eq!(shards.stats().get_requests, 0);
        assert!(matches!(
            shards.lookup_batch::<StoredObject>(&map, &[&reference.last]).await.into_entries(),
            Err(MetadataError::Corruption(message)) if message.contains("block checksum mismatch")
        ));
        assert_eq!(shards.stats().get_requests, 1);
    }

    #[test]
    #[ignore = "release-mode s3wal logical-state shard scale probe"]
    fn benchmark_logical_state_shards_scale() {
        let entries = std::env::var("CASITA_LOGICAL_STATE_BENCH_ENTRIES")
            .expect("CASITA_LOGICAL_STATE_BENCH_ENTRIES is required")
            .parse::<u32>()
            .expect("logical state entry count must fit u32");
        assert!(entries > 0);
        let started = std::time::Instant::now();
        let mut map = StateShardMap::default();
        let mut pending = Vec::new();
        let mut pending_bytes = 0_u64;
        let mut max_shard_bytes = 0_usize;
        let mut last_shard = None;
        for index in 0..entries {
            let entry = sample_entry(record(index), index.into());
            let encoded_bytes = entry.record.encode().len() as u64 + 9;
            if !pending.is_empty()
                && pending_bytes.saturating_add(encoded_bytes) > DEFAULT_OBJECT_SHARD_TARGET_BYTES
            {
                let shard = encode_object_shard(&pending).unwrap();
                max_shard_bytes = max_shard_bytes.max(shard.bytes.len());
                map.object_count += shard.reference.entries;
                map.validated_count += shard.reference.validated;
                map.objects.push(shard.reference.clone());
                last_shard = Some(shard);
                pending.clear();
                pending_bytes = 0;
            }
            pending_bytes = pending_bytes.saturating_add(encoded_bytes);
            pending.push(entry);
        }
        if !pending.is_empty() {
            let shard = encode_object_shard(&pending).unwrap();
            max_shard_bytes = max_shard_bytes.max(shard.bytes.len());
            map.object_count += shard.reference.entries;
            map.validated_count += shard.reference.validated;
            map.objects.push(shard.reference.clone());
            last_shard = Some(shard);
        }
        let encoded_map = encode_state_shard_map(&map).unwrap();
        let last_shard = last_shard.unwrap();
        let key = record(entries - 1).key().clone();
        assert!(
            lookup_object_shard(&last_shard.bytes, &last_shard.reference, &key)
                .unwrap()
                .is_some()
        );
        let peak_rss_kib = std::fs::read_to_string("/proc/self/status")
            .ok()
            .and_then(|status| {
                status.lines().find_map(|line| {
                    line.strip_prefix("VmHWM:")?
                        .split_whitespace()
                        .next()?
                        .parse::<u64>()
                        .ok()
                })
            })
            .unwrap_or_default();
        println!("logical_state_entries {entries}");
        println!("logical_state_shards {}", map.objects.len());
        println!("logical_state_routing_bytes {}", encoded_map.len());
        println!("logical_state_max_shard_bytes {max_shard_bytes}");
        println!(
            "logical_state_build_nanos {}",
            u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX)
        );
        println!("logical_state_peak_rss_kib {peak_rss_kib}");
    }
}
