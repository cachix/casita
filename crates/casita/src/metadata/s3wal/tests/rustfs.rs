use super::*;
use std::net::UdpSocket;
use std::sync::OnceLock;

#[test]
fn rustfs_port_stays_reserved_during_tcp_handoff() {
    let (reservation, listener) = rustfs_server::reserve_port();
    let address = reservation.local_addr().unwrap();
    assert_eq!(listener.local_addr().unwrap(), address);

    // Release TCP just as the launcher does. Only the matching UDP
    // reservation is exclusive to this fixture during the handoff.
    drop(listener);
    assert!(matches!(
        UdpSocket::bind(address).unwrap_err().kind(),
        std::io::ErrorKind::AddrInUse | std::io::ErrorKind::PermissionDenied
    ));
    // A competing fixture must get a different port. Once we release
    // ours, the OS can immediately assign it to any other process.
    let (_, other_listener) = rustfs_server::reserve_port();
    assert_ne!(other_listener.local_addr().unwrap(), address);
}

pub(super) fn rustfs_test_lock() -> &'static tokio::sync::Mutex<()> {
    static LOCK: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| tokio::sync::Mutex::new(()))
}

pub(super) async fn rustfs_storage(rustfs: &Rustfs) -> Arc<dyn object_store::ObjectStore> {
    Arc::new(rustfs_bucket(rustfs).await.build().unwrap())
}

pub(super) async fn rustfs_bucket(rustfs: &Rustfs) -> object_store::aws::AmazonS3Builder {
    let bucket = "casita-test";
    let credentials =
        aws_sdk_s3::config::Credentials::new("minio", "minio123", None, None, "casita-rustfs-test");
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

    object_store::aws::AmazonS3Builder::new()
        .with_bucket_name(bucket)
        .with_access_key_id("minio")
        .with_secret_access_key("minio123")
        .with_region("us-east-1")
        .with_endpoint(rustfs.endpoint())
        .with_allow_http(true)
        .with_checksum_algorithm(object_store::aws::Checksum::SHA256)
}

pub(super) async fn rustfs_repository(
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
    let destination = rustfs_repository(storage.clone(), "destination", "destination-runner").await;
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
