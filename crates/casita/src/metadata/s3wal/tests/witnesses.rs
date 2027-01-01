use super::*;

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
