use super::*;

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
    let encoded =
        encode_object_shard(&[StoredObject::unvalidated(object.record().clone()).born_at(birth)])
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
