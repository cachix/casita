use super::*;
use crate::metadata::{DataPin, PinResource, PinScope, flush_pin_releases, read_snapshot};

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
    flush_pin_releases().await;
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
            BTreeSet::from([PinResource::MetadataObject(path.clone())]),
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
    flush_pin_releases().await;
    let path = log.object_shards.list_paths().await.unwrap().pop().unwrap();
    let pins = log.pin_store().await.unwrap();
    let claim = pins
        .claim_deletions(
            pins.inventory().await.unwrap().revision,
            BTreeSet::from([PinResource::MetadataObject(path.clone())]),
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
    let (snapshot, pin) = read_snapshot(&reader).await.unwrap();
    assert!(pin.is_some());
    let resources = snapshot.retention_resources();
    assert!(
        resources.len() >= 2,
        "object and root shards must both be pinned"
    );
    let inventory = store.pin_store().await.unwrap().inventory().await.unwrap();
    assert!(
        inventory
            .pins
            .values()
            .any(|pin| { pin.scope == PinScope::Metadata && pin.resources == resources })
    );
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
        let PinResource::MetadataObject(path) = resource else {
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
    flush_pin_releases().await;
    store.collect_wal(Duration::ZERO).await.unwrap();
    let remaining = store.object_shards.list_paths().await.unwrap();
    for resource in &resources {
        let PinResource::MetadataObject(path) = resource else {
            unreachable!()
        };
        assert!(!remaining.contains(path));
    }
}
