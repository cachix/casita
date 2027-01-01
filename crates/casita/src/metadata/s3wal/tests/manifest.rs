use super::*;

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
