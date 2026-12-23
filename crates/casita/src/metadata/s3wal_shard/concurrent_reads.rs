//! Drive the remote scheduler against local storage, one completion at a time.

use super::tests::record;
use super::*;
use std::pin::Pin;
use tokio::sync::oneshot;

struct Transfer {
    bytes: u64,
    release: oneshot::Sender<()>,
    dropped: oneshot::Receiver<()>,
}

#[derive(Default)]
pub(super) struct FetchControl {
    blocked: Mutex<BTreeMap<Digest, Transfer>>,
    hits_before_fetch: std::sync::OnceLock<u64>,
    replacement: Option<Arc<Bytes>>,
    pause_registration: Option<(Digest, Arc<tokio::sync::Notify>)>,
}

impl FetchControl {
    pub(super) async fn before_registration(&self, reference: &ObjectShardRef) {
        if let Some((digest, resume)) = &self.pause_registration
            && *digest == reference.digest
        {
            resume.notified().await;
        }
    }

    fn assert_cancelled(&self) {
        for transfer in self.blocked.lock().unwrap().values_mut() {
            assert!(transfer.release.is_closed());
            assert_eq!(
                transfer.dropped.try_recv(),
                Err(oneshot::error::TryRecvError::Closed)
            );
        }
    }

    // Model a second reader filling the cache between validation and eviction.
    pub(super) fn before_eviction(&self, storage: &ObjectShardStorage, reference: &ObjectShardRef) {
        if let Some(bytes) = &self.replacement {
            storage
                .cache
                .lock()
                .unwrap()
                .insert(reference.digest, bytes.clone());
        }
    }

    pub(super) async fn begin(
        &self,
        storage: &ObjectShardStorage,
        reference: &ObjectShardRef,
    ) -> oneshot::Sender<()> {
        self.hits_before_fetch
            .get_or_init(|| storage.stats().cache_hits);
        let (release, wait) = oneshot::channel();
        let (guard, dropped) = oneshot::channel();
        let transfer = Transfer {
            bytes: reference.encoded_bytes,
            release,
            dropped,
        };
        assert!(
            self.blocked
                .lock()
                .unwrap()
                .insert(reference.digest, transfer)
                .is_none()
        );
        wait.await.unwrap();
        guard
    }

    fn pending(&self) -> usize {
        self.blocked.lock().unwrap().len()
    }
}

struct Fixture {
    reader: ObjectShardStorage,
    map: StateShardMap,
}

fn shard(index: u32) -> EncodedObjectShard {
    encode_object_shard(&[StoredObject::unvalidated(record(index))]).unwrap()
}

impl Fixture {
    fn new(shards: &[EncodedObjectShard]) -> Self {
        let storage = Arc::new(object_store::memory::InMemory::new());
        let mut reader =
            ObjectShardStorage::new(storage, "repo/state".into(), DEFAULT_SHARD_CACHE_BYTES);
        reader.fetch_control = Some(Arc::default());
        let map = StateShardMap {
            objects: shards.iter().map(|s| s.reference.clone()).collect(),
            object_count: shards.iter().map(|s| s.reference.entries).sum(),
            ..StateShardMap::default()
        };
        Self { reader, map }
    }

    fn control(&self) -> &FetchControl {
        self.reader.fetch_control.as_deref().unwrap()
    }

    // Poll the lookup first so that scatter and any new admissions have
    // happened by the time we observe the transfer guard being dropped.
    async fn finish<F: Future>(&self, index: usize, lookup: Pin<&mut F>) -> Option<F::Output> {
        let digest = self.map.objects[index].digest;
        let transfer = self
            .control()
            .blocked
            .lock()
            .unwrap()
            .remove(&digest)
            .expect("fetch admitted");
        transfer.release.send(()).unwrap();
        tokio::select! {
            biased;
            result = lookup => Some(result),
            dropped = transfer.dropped => {
                assert!(dropped.is_err());
                None
            }
        }
    }

    async fn lookup(&self, indices: &[u32]) -> LookupBatch<ObjectRecord> {
        let records = indices.iter().copied().map(record).collect::<Vec<_>>();
        let keys = records.iter().map(ObjectRecord::key).collect::<Vec<_>>();
        self.reader.lookup_batch(&self.map, &keys).await
    }

    async fn store(&self, shard: &EncodedObjectShard) {
        let writer = ObjectShardStorage::new(
            self.reader.storage.clone(),
            self.reader.prefix.as_ref().clone(),
            0,
        );
        writer.put(shard).await.unwrap();
    }
}

#[tokio::test]
async fn a_free_slot_is_reused_while_the_first_get_is_blocked() {
    let shards = [0, 1, 2, 3, 4].map(shard);
    let fixture = Fixture::new(&shards);
    for shard in &shards {
        fixture.store(shard).await;
    }
    let keys = [0, 1, 2, 3, 4];
    let mut lookup = Box::pin(fixture.lookup(&keys));
    assert!(futures::poll!(&mut lookup).is_pending());
    assert_eq!(fixture.control().pending(), 4);
    assert!(fixture.finish(2, lookup.as_mut()).await.is_none());
    assert_eq!(fixture.control().pending(), 4);
    for index in [4, 1, 3] {
        assert!(fixture.finish(index, lookup.as_mut()).await.is_none());
    }
    let batch = fixture.finish(0, lookup.as_mut()).await.unwrap();
    assert_eq!(
        batch.into_entries().unwrap(),
        keys.map(|index| Some(record(index)))
    );
}

#[tokio::test]
async fn a_known_error_cancels_reads_beyond_the_verified_prefix() {
    let shards = [0, 1, 2].map(shard);
    for [first, second] in [[0, 1], [1, 0]] {
        let fixture = Fixture::new(&shards);
        fixture.store(&shards[0]).await;
        let mut lookup = Box::pin(fixture.lookup(&[0, 1, 2]));
        assert!(futures::poll!(&mut lookup).is_pending());
        assert_eq!(fixture.control().pending(), 3);
        assert!(fixture.finish(first, lookup.as_mut()).await.is_none());
        let batch = fixture
            .finish(second, lookup.as_mut())
            .await
            .expect("the blocked third read cannot change the result");
        assert_eq!(batch.entries, [Some(record(0))]);
        assert!(matches!(batch.error, Some(MetadataError::Backend(_))));
        assert_eq!(fixture.control().pending(), 1);
        fixture.control().assert_cancelled();
    }
}

#[tokio::test]
async fn queued_miss_uses_a_shard_cached_by_another_lookup() {
    let shards = [0, 1, 2, 3, 4].map(shard);
    let fixture = Fixture::new(&shards);
    for shard in &shards {
        fixture.store(shard).await;
    }
    let keys = [0, 1, 2, 3, 4];
    let mut lookup = Box::pin(fixture.lookup(&keys));
    assert!(futures::poll!(&mut lookup).is_pending());
    assert_eq!(fixture.control().pending(), 4);

    let mut other = Box::pin(fixture.lookup(&[4]));
    assert!(futures::poll!(&mut other).is_pending());
    let hit = fixture.finish(4, other.as_mut()).await.unwrap();
    assert_eq!(hit.into_entries().unwrap(), [Some(record(4))]);

    for index in 0..3 {
        assert!(fixture.finish(index, lookup.as_mut()).await.is_none());
    }
    assert_eq!(fixture.reader.stats().get_requests, 5);
    let batch = fixture.finish(3, lookup.as_mut()).await.unwrap();
    assert_eq!(batch.into_entries().unwrap(), keys.map(|i| Some(record(i))));
    assert_eq!(fixture.reader.stats().cache_hits, 1);
}

#[tokio::test]
async fn admitted_miss_uses_a_shard_cached_before_transfer_registration() {
    let shards = [0, 1, 2, 3, 4].map(shard);
    let mut fixture = Fixture::new(&shards);
    for shard in &shards {
        fixture.store(shard).await;
    }
    let mut other = Fixture {
        reader: fixture.reader.clone(),
        map: fixture.map.clone(),
    };
    other.reader.fetch_control = Some(Arc::default());
    let resume = Arc::new(tokio::sync::Notify::new());
    Arc::get_mut(fixture.reader.fetch_control.as_mut().unwrap())
        .unwrap()
        .pause_registration = Some((shards[4].reference.digest, resume.clone()));

    let keys = [0, 1, 2, 3, 4];
    let mut lookup = Box::pin(fixture.lookup(&keys));
    assert!(futures::poll!(&mut lookup).is_pending());
    assert_eq!(fixture.control().pending(), 4);
    let mut filling = Box::pin(other.lookup(&[4]));
    assert!(futures::poll!(&mut filling).is_pending());

    // Admit the fifth shard while its other reader is still downloading it.
    assert!(fixture.finish(0, lookup.as_mut()).await.is_none());
    let filled = other.finish(4, filling.as_mut()).await.unwrap();
    assert_eq!(filled.into_entries().unwrap(), [Some(record(4))]);
    resume.notify_one();
    assert!(futures::poll!(&mut lookup).is_pending());
    assert_eq!(fixture.reader.stats().get_requests, 5);
    for index in [1, 2] {
        assert!(fixture.finish(index, lookup.as_mut()).await.is_none());
    }
    let batch = fixture.finish(3, lookup.as_mut()).await.unwrap();
    assert_eq!(batch.into_entries().unwrap(), keys.map(|i| Some(record(i))));
    assert_eq!(fixture.reader.stats().cache_hits, 1);
}

#[tokio::test]
async fn cancelling_a_download_with_a_poisoned_cache_releases_the_waiter() {
    let fixture = Fixture::new(&[shard(0)]);
    let mut owner = Box::pin(fixture.lookup(&[0]));
    let mut waiter = Box::pin(fixture.lookup(&[0]));
    assert!(futures::poll!(&mut owner).is_pending());
    assert!(futures::poll!(&mut waiter).is_pending());
    assert_eq!(fixture.reader.stats().get_requests, 1);

    let cache = &fixture.reader.cache;
    let panic = std::panic::catch_unwind(|| {
        let _guard = cache.lock().unwrap();
        panic!("poison the cache during the shared download");
    });
    assert!(panic.is_err());
    drop(owner);
    fixture.control().assert_cancelled();

    let std::task::Poll::Ready(batch) = futures::poll!(&mut waiter) else {
        panic!("waiter still blocked on the cancelled download");
    };
    assert!(matches!(batch.error, Some(MetadataError::Poisoned)));
    assert!(cache.is_poisoned());
    assert_eq!(fixture.reader.stats().get_requests, 1);
}

#[tokio::test]
async fn late_waiter_reuses_the_first_waiters_completed_retry() {
    let shard = shard(0);
    let fixture = Fixture::new(std::slice::from_ref(&shard));
    fixture.store(&shard).await;
    let mut leader = Box::pin(fixture.lookup(&[0]));
    assert!(futures::poll!(&mut leader).is_pending());

    let mut reader = fixture.reader.clone();
    reader.fetch_control = None;
    let key = record(0);
    let lookup = || reader.lookup::<ObjectRecord>(&fixture.map, key.key());
    let mut first = Box::pin(lookup());
    let mut late = Box::pin(lookup());
    assert!(futures::poll!(&mut first).is_pending());
    assert!(futures::poll!(&mut late).is_pending());
    drop(leader);
    fixture.control().assert_cancelled();

    // Poll the second waiter only after the replacement GET has unregistered.
    assert_eq!(first.await.unwrap(), Some(record(0)));
    assert!(reader.cache.lock().unwrap().pending.is_empty());
    assert_eq!(late.await.unwrap(), Some(record(0)));
    assert_eq!(reader.stats().get_requests, 2);
    assert_eq!(reader.stats().cache_hits, 1);
}

#[tokio::test]
async fn refresh_waiter_still_requires_storage_after_owner_cancellation() {
    let shard = shard(0);
    let fixture = Fixture::new(std::slice::from_ref(&shard));
    let mut leader = Box::pin(fixture.lookup(&[0]));
    assert!(futures::poll!(&mut leader).is_pending());

    // The waiter observes damage and joins the existing storage transfer.
    let mut reader = fixture.reader.clone();
    reader.fetch_control = None;
    reader.damage_cached_birth(&shard);
    let key = record(0);
    let mut waiter = Box::pin(reader.lookup::<ObjectRecord>(&fixture.map, key.key()));
    assert!(futures::poll!(&mut waiter).is_pending());
    assert_eq!(reader.stats().get_requests, 1);
    drop(leader);
    fixture.control().assert_cancelled();

    // A good cache replacement cannot fulfill the outstanding refresh.
    reader
        .cache
        .lock()
        .unwrap()
        .insert(shard.reference.digest, Arc::new(shard.bytes.clone()));
    assert!(matches!(waiter.await, Err(MetadataError::Backend(_))));
    assert_eq!(reader.stats().get_requests, 2);
    assert_eq!(reader.stats().cache_hits, 0);
}

#[tokio::test]
async fn damage_discovered_on_refill_keeps_only_the_unresolved_suffix_active() {
    let last = 1000 + OBJECT_BLOCK_ENTRIES as u32;
    let entries = (1000..=last)
        .map(record)
        .map(StoredObject::unvalidated)
        .collect::<Vec<_>>();
    let wide = encode_object_shard(&entries).unwrap();
    let shards = [shard(0), shard(1), shard(2), shard(3), wide];
    let fixture = Fixture::new(&shards);
    fixture.store(&shards[0]).await;
    let keys = [1000, 1, last, 0, 2, 3];
    let mut lookup = Box::pin(fixture.lookup(&keys));
    assert!(futures::poll!(&mut lookup).is_pending());
    assert_eq!(fixture.control().pending(), 4);
    fixture.reader.damage_cached_birth(&shards[4]);
    assert!(fixture.finish(0, lookup.as_mut()).await.is_none());
    assert_eq!(fixture.reader.stats().get_requests, 5);
    let batch = fixture
        .finish(1, lookup.as_mut())
        .await
        .expect("the first cached block precedes the error, but its refresh does not");
    assert_eq!(batch.entries, [Some(record(1000))]);
    assert!(matches!(batch.error, Some(MetadataError::Backend(_))));
    fixture.control().assert_cancelled();
}

#[tokio::test]
async fn queued_refresh_still_reads_storage_after_cache_replacement() {
    let shards = [0, 1, 2, 3, 4].map(shard);
    let mut fixture = Fixture::new(&shards);
    for shard in &shards[..4] {
        fixture.store(shard).await;
    }
    // Only the cache has a valid replacement for the damaged fifth shard.
    fixture.reader.damage_cached_birth(&shards[4]);
    Arc::get_mut(fixture.reader.fetch_control.as_mut().unwrap())
        .unwrap()
        .replacement = Some(Arc::new(shards[4].bytes.clone()));

    let mut lookup = Box::pin(fixture.lookup(&[0, 1, 2, 3, 4]));
    assert!(futures::poll!(&mut lookup).is_pending());
    assert_eq!(fixture.control().pending(), 4);
    for index in 0..3 {
        assert!(fixture.finish(index, lookup.as_mut()).await.is_none());
    }
    assert_eq!(fixture.reader.stats().get_requests, 5);
    assert!(fixture.finish(3, lookup.as_mut()).await.is_none());
    let batch = fixture.finish(4, lookup.as_mut()).await.unwrap();
    assert_eq!(batch.entries, [0, 1, 2, 3].map(|i| Some(record(i))));
    assert!(matches!(batch.error, Some(MetadataError::Backend(_))));
}

#[tokio::test]
async fn admission_bounds_declared_bytes_and_transfer_count() {
    let limit = 2 * DEFAULT_OBJECT_SHARD_TARGET_BYTES;
    for (sizes, count) in [
        (vec![1; 3], 3),
        (vec![1; 4], 4),
        (vec![1; 5], 4),
        (vec![1, 2, limit - 4], 3),
        (vec![1, 2, limit - 3], 3),
        (vec![1, 2, limit - 2], 2),
        (vec![limit + 1, 1], 1),
    ] {
        let indices = (0..sizes.len() as u32).collect::<Vec<_>>();
        let shards = indices.iter().copied().map(shard).collect::<Vec<_>>();
        let mut fixture = Fixture::new(&shards);
        for (reference, size) in fixture.map.objects.iter_mut().zip(&sizes) {
            reference.encoded_bytes = *size;
        }
        let mut lookup = Box::pin(fixture.lookup(&indices));
        assert!(futures::poll!(&mut lookup).is_pending());
        let control = fixture.control();
        assert_eq!(control.pending(), count, "{sizes:?}");
        let bytes: u64 = control
            .blocked
            .lock()
            .unwrap()
            .values()
            .map(|t| t.bytes)
            .sum();
        assert_eq!(bytes, sizes[..count].iter().sum::<u64>());
        drop(lookup);
        control.assert_cancelled();
    }
}

#[tokio::test]
async fn cancellation_drops_pending_gets_and_retains_verified_entries() {
    let shards = [shard(0), shard(1), shard(2)];
    let fixture = Fixture::new(&shards);
    fixture.store(&shards[1]).await;
    let mut lookup = Box::pin(fixture.lookup(&[0, 1, 2]));
    assert!(futures::poll!(&mut lookup).is_pending());
    assert!(fixture.finish(1, lookup.as_mut()).await.is_none());
    drop(lookup);
    assert_eq!(fixture.control().pending(), 2);
    fixture.control().assert_cancelled();
    for (index, shard) in shards.iter().enumerate() {
        assert_eq!(fixture.reader.is_cached(&shard.reference), index == 1);
    }
    assert_eq!(
        fixture.lookup(&[1]).await.into_entries().unwrap(),
        [Some(record(1))]
    );
    assert_eq!(fixture.reader.stats().get_requests, 3);
}

#[tokio::test]
async fn cancelling_a_later_read_frees_the_budget_for_a_queued_prefix() {
    let shards = [0, 1, 2].map(shard);
    let mut fixture = Fixture::new(&shards);
    fixture.store(&shards[2]).await;
    // Shards 0 and 1 fill the budget, but shard 2 answers the first input.
    fixture.map.objects[0].encoded_bytes = 1;
    fixture.map.objects[1].encoded_bytes = 2 * DEFAULT_OBJECT_SHARD_TARGET_BYTES - 1;
    let mut lookup = Box::pin(fixture.lookup(&[2, 0, 1]));
    assert!(futures::poll!(&mut lookup).is_pending());
    assert_eq!(fixture.control().pending(), 2);
    assert!(fixture.finish(0, lookup.as_mut()).await.is_none());
    let batch = fixture.finish(2, lookup.as_mut()).await.unwrap();
    assert_eq!(batch.entries, [Some(record(2))]);
    assert!(matches!(batch.error, Some(MetadataError::Backend(_))));
    fixture.control().assert_cancelled();
}

#[tokio::test]
async fn cancelling_a_shared_read_lets_a_waiter_retry_while_the_prefix_is_blocked() {
    let shards = [0, 1, 2].map(shard);
    let fixture = Fixture::new(&shards);
    fixture.store(&shards[0]).await;
    fixture.store(&shards[2]).await;
    let mut leader = Box::pin(fixture.lookup(&[0, 1, 2]));
    assert!(futures::poll!(&mut leader).is_pending());

    // The waiter shares the registry but can finish its own GET without a gate.
    let mut reader = fixture.reader.clone();
    reader.fetch_control = None;
    let key = record(2);
    let mut waiter = Box::pin(reader.lookup::<ObjectRecord>(&fixture.map, key.key()));
    assert!(futures::poll!(&mut waiter).is_pending());
    assert_eq!(reader.stats().get_requests, 3);

    assert!(fixture.finish(1, leader.as_mut()).await.is_none());
    let std::task::Poll::Ready(result) = futures::poll!(&mut waiter) else {
        panic!("waiter still blocked on the cancelled download");
    };
    assert_eq!(result.unwrap(), Some(record(2)));
    assert_eq!(reader.stats().get_requests, 4);
    let batch = fixture.finish(0, leader.as_mut()).await.unwrap();
    assert_eq!(batch.entries, [Some(record(0))]);
    assert!(matches!(batch.error, Some(MetadataError::Backend(_))));
    fixture.control().assert_cancelled();
    assert!(reader.cache.lock().unwrap().pending.is_empty());
}

#[tokio::test]
async fn earliest_input_failure_wins_across_completion_orders() {
    let malformed = record(0).with_repeated_link(record(9).key().clone());
    let first =
        encode_object_shard(&[malformed, record(1)].map(StoredObject::unvalidated)).unwrap();
    let shards = [first, shard(2), shard(4), shard(6), shard(8), shard(10)];
    for failures in [[0, 2], [2, 0]] {
        for order in [[0, 1], [1, 0]] {
            let fixture = Fixture::new(&shards);
            // Shard 2 is missing. Shard 8 precedes either failure in input
            // order. The reads for 4 and 6 stay blocked until cancellation.
            fixture.store(&shards[0]).await;
            fixture.store(&shards[4]).await;
            let keys = [8, 1, 3, 1, failures[0], failures[1], 4, 6, 10];
            let mut lookup = Box::pin(fixture.lookup(&keys));
            assert!(futures::poll!(&mut lookup).is_pending());
            assert_eq!(fixture.control().pending(), 4);
            assert!(fixture.finish(order[0], lookup.as_mut()).await.is_none());
            // If record 0 already failed first in input order, the missing
            // shard is irrelevant. The shard containing record 1 is always needed.
            if order[0] == 1 || failures[0] == 2 {
                assert!(fixture.finish(order[1], lookup.as_mut()).await.is_none());
            }
            let batch = fixture.finish(4, lookup.as_mut()).await.unwrap();
            fixture.control().assert_cancelled();
            assert_eq!(
                batch.entries,
                [Some(record(8)), Some(record(1)), None, Some(record(1))]
            );
            match failures[0] {
                0 => assert!(matches!(batch.error, Some(MetadataError::Corruption(_)))),
                _ => assert!(matches!(batch.error, Some(MetadataError::Backend(_)))),
            }
            assert_eq!(fixture.reader.stats().get_requests, 5);
        }
    }
}

#[tokio::test]
async fn verified_prefix_survives_cancelling_a_queued_or_active_refresh() {
    enum RefreshState {
        Queued,
        Active,
    }

    let last = 1000 + OBJECT_BLOCK_ENTRIES as u32;
    let entries = (1000..=last)
        .map(record)
        .map(StoredObject::unvalidated)
        .collect::<Vec<_>>();
    let wide = encode_object_shard(&entries).unwrap();
    for state in [RefreshState::Queued, RefreshState::Active] {
        let mut fixture = Fixture::new(&[shard(0), wide.clone()]);
        let reads = match state {
            RefreshState::Queued => {
                fixture.map.objects[0].encoded_bytes = 2 * DEFAULT_OBJECT_SHARD_TARGET_BYTES;
                1
            }
            RefreshState::Active => 2,
        };
        fixture.reader.damage_cached_birth(&wide);
        let keys = [1000, 0, last];
        let mut lookup = Box::pin(fixture.lookup(&keys));
        assert!(futures::poll!(&mut lookup).is_pending());
        assert_eq!(fixture.control().pending(), reads);
        let batch = fixture
            .finish(0, lookup.as_mut())
            .await
            .expect("only the last slot needs a refresh");
        assert_eq!(batch.entries, [Some(record(1000))]);
        assert!(matches!(batch.error, Some(MetadataError::Backend(_))));
        assert_eq!(fixture.reader.stats().get_requests, reads as u64);
        fixture.control().assert_cancelled();
    }
}

#[tokio::test]
async fn failed_refresh_preserves_prefix_and_concurrent_replacement() {
    let entries = (0..=OBJECT_BLOCK_ENTRIES as u32)
        .map(record)
        .map(StoredObject::unvalidated)
        .collect::<Vec<_>>();
    let wide = encode_object_shard(&entries).unwrap();
    let other = shard(1000);
    let resident = shard(2000);
    let mut fixture = Fixture::new(&[wide.clone(), other.clone(), resident.clone()]);
    fixture.reader.put(&resident).await.unwrap();
    fixture.store(&other).await;
    fixture.reader.damage_cached_birth(&wide);
    let replacement = Arc::new(wide.bytes.clone());
    Arc::get_mut(fixture.reader.fetch_control.as_mut().unwrap())
        .unwrap()
        .replacement = Some(replacement.clone());
    let keys = [0, 1000, 2000, 0, OBJECT_BLOCK_ENTRIES as u32];
    let mut lookup = Box::pin(fixture.lookup(&keys));
    assert!(futures::poll!(&mut lookup).is_pending());
    assert_eq!(fixture.control().pending(), 2);
    assert_eq!(fixture.control().hits_before_fetch.get(), Some(&1));
    assert!(fixture.finish(0, lookup.as_mut()).await.is_none());
    let batch = fixture.finish(1, lookup.as_mut()).await.unwrap();
    assert!(matches!(batch.error, Some(MetadataError::Backend(_))));
    assert_eq!(
        batch.entries,
        [
            Some(record(0)),
            Some(record(1000)),
            Some(record(2000)),
            Some(record(0))
        ]
    );
    let cached = fixture.reader.cached(&wide.reference).unwrap().unwrap();
    assert!(Arc::ptr_eq(&cached, &replacement));
    assert_eq!(
        fixture.lookup(&keys).await.into_entries().unwrap(),
        keys.map(|index| Some(record(index)))
    );
    assert_eq!(fixture.reader.stats().get_requests, 2);
}

#[tokio::test]
async fn first_slot_failure_cancels_outstanding_reads() {
    let shards = [0, 1, 2, 3, 4].map(shard);
    let fixture = Fixture::new(&shards);
    let mut lookup = Box::pin(fixture.lookup(&[0, 1, 2, 3, 4]));
    assert!(futures::poll!(&mut lookup).is_pending());
    let batch = fixture.finish(0, lookup.as_mut()).await.unwrap();
    assert!(matches!(batch.error, Some(MetadataError::Backend(_))));
    assert!(batch.entries.is_empty());
    assert_eq!(fixture.reader.stats().get_requests, 4);
    fixture.control().assert_cancelled();
}

#[tokio::test(start_paused = true)]
async fn limited_store_drops_later_reads_while_the_prefix_waits_for_a_permit() {
    use object_store::{
        limit::LimitStore,
        memory::InMemory,
        throttle::{ThrottleConfig, ThrottledStore},
    };
    use std::time::Duration;

    let shards = [0, 1, 2, 3].map(shard);
    for limit in [1, 2] {
        let mut fixture = Fixture::new(&shards);
        let config = ThrottleConfig {
            wait_get_per_call: Duration::from_secs(1),
            wait_get_per_byte: Duration::from_secs(10),
            ..Default::default()
        };
        let store = LimitStore::new(ThrottledStore::new(InMemory::new(), config), limit);
        fixture.reader = ObjectShardStorage::new(Arc::new(store), "repo/state".into(), 0);
        for shard in &shards[1..] {
            fixture.store(shard).await;
        }
        fixture.map.objects[3].encoded_bytes += 1;

        // Shard 0 is missing. Drop both slow reads so shard 3 can acquire a
        // permit and report its length mismatch before reading the body.
        let batch = tokio::time::timeout(Duration::from_secs(5), fixture.lookup(&[3, 0, 1, 2]))
            .await
            .expect("irrelevant reads held the permits needed by the first input");
        assert!(batch.entries.is_empty());
        assert!(matches!(batch.error, Some(MetadataError::Corruption(_))));
        assert!(fixture.reader.cache.lock().unwrap().pending.is_empty());
    }
}

#[tokio::test]
async fn limited_store_releases_permits_and_waiters_take_over_cancelled_reads() {
    use object_store::{limit::LimitStore, memory::InMemory};

    for limit in [1, 2] {
        let shards = [0, 1, 2, 3].map(shard);
        let mut fixture = Fixture::new(&shards);
        let store = Arc::new(LimitStore::new(InMemory::new(), limit));
        fixture.reader = ObjectShardStorage::new(store.clone(), "repo/state".into(), 0);
        for shard in &shards {
            fixture.store(shard).await;
        }
        // Each open response holds a permit until its body is read or dropped.
        let path = shard_location(&fixture.reader.path(shards[0].reference.digest)).unwrap();
        let mut held = Vec::new();
        for _ in 0..limit {
            held.push(store.get(&path).await.unwrap());
        }
        let mut leader = Box::pin(fixture.lookup(&[0, 1, 2, 3]));
        let mut follower = Box::pin(fixture.lookup(&[3, 2, 1, 0]));
        assert!(futures::poll!(&mut leader).is_pending());
        assert!(futures::poll!(&mut follower).is_pending());
        assert_eq!(fixture.reader.stats().get_requests, 4);
        drop(leader);
        assert!(futures::poll!(&mut follower).is_pending());
        assert_eq!(fixture.reader.stats().get_requests, 8);
        drop(held);
        let results = tokio::time::timeout(std::time::Duration::from_secs(5), follower)
            .await
            .unwrap()
            .into_entries()
            .unwrap();
        assert_eq!(results, [3, 2, 1, 0].map(|key| Some(record(key))));
        assert!(fixture.reader.cache.lock().unwrap().pending.is_empty());
        let mut permits = Vec::new();
        for _ in 0..limit {
            let mut read = Box::pin(store.get(&path));
            let std::task::Poll::Ready(response) = futures::poll!(&mut read) else {
                panic!("leaked store permit");
            };
            permits.push(response.unwrap());
        }
    }
}

#[tokio::test]
async fn overlapping_reads_share_only_active_transfers_and_scatter_errors_in_input_order() {
    let shards = [0, 1, 2].map(shard);
    let fixture = Fixture::new(&shards);
    for shard in [&shards[0], &shards[2]] {
        fixture.store(shard).await;
    }
    let mut first = Box::pin(fixture.lookup(&[0, 1, 2]));
    let mut second = Box::pin(fixture.lookup(&[2, 0, 1]));
    assert!(futures::poll!(&mut first).is_pending());
    assert!(futures::poll!(&mut second).is_pending());
    assert_eq!(fixture.reader.stats().get_requests, 3);
    for index in [2, 1] {
        assert!(fixture.finish(index, first.as_mut()).await.is_none());
    }
    let left = fixture.finish(0, first.as_mut()).await.unwrap();
    let right = second.await;
    assert_eq!(left.entries, [Some(record(0))]);
    assert_eq!(right.entries, [Some(record(2)), Some(record(0))]);
    assert!(matches!(left.error, Some(MetadataError::Backend(_))));
    assert!(matches!(right.error, Some(MetadataError::Backend(_))));
    assert_eq!(fixture.reader.stats().coalesced_reads, 3);
    assert!(fixture.reader.cache.lock().unwrap().pending.is_empty());

    fixture.store(&shards[1]).await;
    let mut retry = Box::pin(fixture.lookup(&[1]));
    assert!(futures::poll!(&mut retry).is_pending());
    let batch = fixture.finish(1, retry.as_mut()).await.unwrap();
    assert_eq!(batch.into_entries().unwrap(), [Some(record(1))]);
    assert_eq!(fixture.reader.stats().get_requests, 4);
}

#[tokio::test]
async fn replenishment_keeps_charging_the_blocked_shard() {
    let shards = [0, 1, 2].map(shard);
    let small = shards[1].reference.encoded_bytes;
    for extra in [0, 1] {
        let mut fixture = Fixture::new(&shards);
        fixture.store(&shards[1]).await;
        // The blocked first read leaves exactly one small transfer free.
        fixture.map.objects[0].encoded_bytes = 2 * DEFAULT_OBJECT_SHARD_TARGET_BYTES - small;
        fixture.map.objects[2].encoded_bytes = small + extra;
        let mut lookup = Box::pin(fixture.lookup(&[0, 1, 2]));
        assert!(futures::poll!(&mut lookup).is_pending());
        assert_eq!(fixture.control().pending(), 2);
        assert!(fixture.finish(1, lookup.as_mut()).await.is_none());
        assert_eq!(fixture.control().pending(), if extra == 0 { 2 } else { 1 });
        drop(lookup);
        fixture.control().assert_cancelled();
    }
}

#[tokio::test]
async fn resident_shards_are_consumed_before_the_first_fetch() {
    let shards = [0, 1, 2, 3].map(shard);
    for misses in [1, 2] {
        let fixture = Fixture::new(&shards);
        let resident = &shards[misses..];
        fixture.reader.cache.lock().unwrap().capacity =
            resident.iter().map(|shard| shard.bytes.len()).sum();
        for shard in resident {
            fixture.reader.put(shard).await.unwrap();
        }
        for shard in &shards[..misses] {
            fixture.store(shard).await;
        }
        let keys = [3, 0, 2, 1];
        let mut lookup = Box::pin(fixture.lookup(&keys));
        assert!(futures::poll!(&mut lookup).is_pending());
        assert_eq!(
            fixture.control().hits_before_fetch.get().copied(),
            Some(resident.len() as u64)
        );
        assert_eq!(fixture.control().pending(), misses);
        if misses == 2 {
            assert!(fixture.finish(1, lookup.as_mut()).await.is_none());
        }
        let found = fixture.finish(0, lookup.as_mut()).await.unwrap();
        assert_eq!(
            found.into_entries().unwrap(),
            keys.map(|key| Some(record(key)))
        );
        assert_eq!(fixture.reader.stats().get_requests, misses as u64);
    }
}
