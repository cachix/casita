pub(super) mod append;
mod coordination;
mod lookup;
mod recovery;
mod rustfs_http;
mod staging;

use super::*;
use futures::TryStreamExt;
use rustfs_server::Rustfs;
use std::io::Cursor;
use std::net::UdpSocket;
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
        let result = reconcile_contention(&a, original, first, None, kind, position, &record).await;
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

fn rustfs_test_lock() -> &'static tokio::sync::Mutex<()> {
    static LOCK: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| tokio::sync::Mutex::new(()))
}

async fn rustfs_storage(rustfs: &Rustfs) -> Arc<dyn object_store::ObjectStore> {
    Arc::new(rustfs_bucket(rustfs).await.build().unwrap())
}

async fn rustfs_bucket(rustfs: &Rustfs) -> object_store::aws::AmazonS3Builder {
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
