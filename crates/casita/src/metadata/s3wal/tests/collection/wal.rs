use super::*;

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
        encode_object_shard(&[StoredObject::unvalidated(orphan_object.record().clone())]).unwrap();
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

// A GC split can leave a shallower snapshot after a full run. Rolling
// the middle pair must preserve both neighbours in log order.
#[test]
fn snapshot_rollover_preserves_retained_ranges_after_collection() {
    use s3wal::{FragmentSeqNo, LogPosition, Manifest, Setsum, SnapshotOptions, SnapshotPointer};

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
