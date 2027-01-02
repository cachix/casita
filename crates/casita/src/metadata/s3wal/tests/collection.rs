mod deletion;
mod wal;

use super::*;
use crate::metadata::flush_pin_releases;
use crate::metadata::tests::{
    assert_exact_collection_recovery, assert_online_snapshot_excludes_future_garbage,
};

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

#[tokio::test]
async fn remote_exact_collection_recovery_preserves_live_pins() {
    let _lock = rustfs_test_lock().lock().await;
    let rustfs = Rustfs::start();
    let state =
        S3WalMetadataStore::open(rustfs_storage(&rustfs).await, "recovery/state", "recoverer")
            .await
            .unwrap();
    assert_exact_collection_recovery(state).await;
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
    assert_online_snapshot_excludes_future_garbage(state).await;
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
        let (collected, _) = apply_mutation(&shards, state.clone(), mutation, Some(retained), None)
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

    let (collected, result) = apply_mutation(&reader, state, mutation, Some(retained_source), None)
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

    let (collected, result) = apply_mutation(&reader, state, mutation, Some(retained_source), None)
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
    flush_pin_releases().await;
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
    flush_pin_releases().await;
    assert!(ledger.inventory().await.unwrap().pins.is_empty());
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
