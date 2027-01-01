use super::*;
use crate::metadata::tests::assert_snapshot_generations;

#[tokio::test]
async fn wal_snapshot_generations_survive_replay_and_checkpoint() {
    let storage = Arc::new(object_store::memory::InMemory::new());
    let state = S3WalMetadataStore::open(storage.clone(), "births", "writer")
        .await
        .unwrap();
    assert_snapshot_generations(&state).await;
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
