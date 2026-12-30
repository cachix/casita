use super::counting_blob_store::CountingBlobStore;
use casita::experimental::{
    BlobGc, ClosureStatus, ConditionalPublishResult, FormatLimits, FormatRegistry, MemoryBlobStore,
    MemoryMetadataStore, MetadataStore, Repository, RepositoryError, RootChange, RootExpectation,
};
use casita::{BlobId, Digest, Directory, Node, ObjectKey, PathComponent, RootName};
use std::collections::BTreeSet;
use std::sync::atomic::Ordering;

fn directory(digest: BlobId, size: u64) -> Directory {
    Directory::try_from_iter([(
        PathComponent::try_from("file").unwrap(),
        Node::File {
            digest,
            size,
            executable: false,
        },
    )])
    .unwrap()
}

fn set(name: &str, target: &ObjectKey) -> RootChange {
    RootChange::Set {
        name: name.parse().unwrap(),
        target: target.clone(),
    }
}

#[tokio::test]
async fn verified_batch_reuses_payloads_with_zero_io_and_one_commit() {
    let repo = Repository::new(
        CountingBlobStore::new(),
        MemoryMetadataStore::new().unwrap(),
    );
    let seed = repo.mutation_session().await.unwrap();
    let file = seed.stage_blob(b"content").await.unwrap();
    let blob = file.record().key().clone();
    let tree = seed
        .stage_directory(&directory(file.record().payload(), 7))
        .await
        .unwrap();
    let root = tree.record().key().clone();
    seed.publish_closures(vec![file, tree], BTreeSet::from([root.clone()]))
        .await
        .unwrap();
    drop(seed);
    repo.flush_committed().await.unwrap();

    let generation = repo
        .metadata()
        .snapshot()
        .await
        .unwrap()
        .generation()
        .unwrap();
    let io = repo.payloads();
    io.reads.store(0, Ordering::SeqCst);
    io.writes.store(0, Ordering::SeqCst);
    let consumer = repo.clone();
    let session = consumer.mutation_session().await.unwrap();
    session
        .retain_existing_batch(&[root.clone(), blob.clone(), root.clone()])
        .await
        .unwrap();
    let result = session
        .publish(vec![], vec![set("tree", &root), set("file", &blob)])
        .await
        .unwrap();
    let after = repo.metadata().snapshot().await.unwrap();
    let commits = after.generation().unwrap() - generation;
    let reads = io.reads.load(Ordering::SeqCst);
    let writes = io.writes.load(Ordering::SeqCst);
    assert_eq!((reads, writes, commits), (0, 0, 1));
    assert_eq!((result.objects_inserted, result.roots_changed), (0, 2));
}

#[tokio::test]
async fn unwitnessed_closure_is_checked_once_and_witnessed_only_on_commit() {
    let repo = Repository::new(
        CountingBlobStore::new(),
        MemoryMetadataStore::new().unwrap(),
    );
    let seed = repo.mutation_session().await.unwrap();
    let tree = seed.stage_directory(&Directory::new()).await.unwrap();
    let key = tree.record().key().clone();
    seed.publish_unrooted(vec![tree]).await.unwrap();
    drop(seed);

    let reads = &repo.payloads().reads;
    reads.store(0, Ordering::SeqCst);
    let session = repo.mutation_session().await.unwrap();
    session
        .retain_existing_batch(&[key.clone(), key.clone()])
        .await
        .unwrap();
    let before = repo.metadata().snapshot().await.unwrap();
    assert_eq!(
        before
            .validated_closures(std::slice::from_ref(&key))
            .await
            .unwrap(),
        [false]
    );
    assert_eq!(reads.load(Ordering::SeqCst), 1);
    session
        .publish(vec![], vec![set("tree", &key)])
        .await
        .unwrap();
    let after = repo.metadata().snapshot().await.unwrap();
    assert_eq!(after.validated_closures(&[key]).await.unwrap(), [true]);
    assert_eq!(reads.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn retained_closure_survives_online_gc_and_mixed_publication() {
    let repo = Repository::memory().unwrap();
    let consumer = repo.clone().into_erased();
    let seed = repo.mutation_session().await.unwrap();
    let child = seed.stage_blob(b"content").await.unwrap();
    let tree = seed
        .stage_directory(&directory(child.record().payload(), 7))
        .await
        .unwrap();
    let key = tree.record().key().clone();
    let unrelated = seed.stage_blob(b"collect me").await.unwrap();
    seed.publish_closures(vec![child, tree, unrelated], BTreeSet::from([key.clone()]))
        .await
        .unwrap();

    // Hand off while the producer still protects the unnamed output.
    let session = consumer.mutation_session().await.unwrap();
    session.retain_existing(&key).await.unwrap();
    drop(seed);
    repo.flush_committed().await.unwrap();
    assert_eq!(repo.try_collect().await.unwrap().removed.logical_objects, 1);
    assert_eq!(
        repo.verify_closure(&key).await.unwrap(),
        ClosureStatus::Complete { objects: 2 }
    );

    let fresh = session.stage_blob(b"new").await.unwrap();
    let other = fresh.record().key().clone();
    let commit = session
        .publish(vec![fresh], vec![set("output", &key), set("other", &other)])
        .await
        .unwrap();
    assert_eq!((commit.objects_inserted, commit.roots_changed), (1, 2));
    repo.flush_committed().await.unwrap();
    assert_eq!(repo.collect().await.unwrap().removed.logical_objects, 0);
    repo.remove_root_if_matches(&"output".parse().unwrap(), &key)
        .await
        .unwrap()
        .unwrap();
    repo.flush_committed().await.unwrap();
    // A successful publication consumes the temporary retention even while
    // the session remains available to stage more data.
    assert_eq!(repo.collect().await.unwrap().removed.logical_objects, 2);
    drop(session);
}

#[tokio::test]
async fn aborted_publication_and_session_drop_release_retention() {
    let repo = Repository::memory().unwrap();
    let seed = repo.mutation_session().await.unwrap();
    let a = seed.stage_blob(b"a").await.unwrap();
    let b = seed.stage_blob(b"b").await.unwrap();
    let first = a.record().key().clone();
    let second = b.record().key().clone();
    seed.publish_unrooted(vec![a, b]).await.unwrap();
    drop(seed);
    let session = repo.mutation_session().await.unwrap();
    session.retain_existing(&first).await.unwrap();
    let abandoned = repo.mutation_session().await.unwrap();
    abandoned.retain_existing(&second).await.unwrap();
    repo.flush_committed().await.unwrap();
    assert_eq!(repo.collect().await.unwrap().removed.logical_objects, 0);
    let staged = session.stage_blob(b"uncommitted").await.unwrap();
    let key = staged.record().key().clone();
    let name: RootName = "out".parse().unwrap();
    let result = session
        .publish_if_roots_match(
            vec![staged],
            vec![RootExpectation {
                name: name.clone(),
                target: Some(first.clone()),
            }],
            vec![set("out", &first), set("new", &key)],
        )
        .await
        .unwrap();
    assert!(matches!(
        result,
        ConditionalPublishResult::RootMismatch { .. }
    ));
    repo.flush_committed().await.unwrap();
    assert_eq!(repo.collect().await.unwrap().removed.logical_objects, 1);
    let snapshot = repo.metadata().snapshot().await.unwrap();
    assert!(snapshot.root(&name).await.unwrap().is_none());
    assert!(snapshot.object(&first).await.unwrap().is_none());
    assert!(snapshot.object(&key).await.unwrap().is_none());
    assert!(snapshot.object(&second).await.unwrap().is_some());
    session.retain_existing(&second).await.unwrap();
    let change = casita::MetadataChange::SetRoot {
        name,
        target: second,
    };
    assert!(
        session
            .publish_with_metadata(vec![], vec![], vec![change.clone(), change])
            .await
            .is_err()
    );
    drop(abandoned);
    repo.flush_committed().await.unwrap();
    assert_eq!(repo.collect().await.unwrap().removed.logical_objects, 1);
}

#[tokio::test]
async fn missing_and_invalid_closures_are_distinct_and_failed_batches_leave_no_pins() {
    let repo = Repository::memory().unwrap();
    let seed = repo.mutation_session().await.unwrap();
    let file = seed.stage_blob(b"content").await.unwrap();
    let good = file.record().key().clone();
    let absent = BlobId::new(Digest::hash(b"absent"));
    let missing = seed.stage_directory(&directory(absent, 6)).await.unwrap();
    let missing_key = missing.record().key().clone();
    let invalid = seed
        .stage_directory(&directory(file.record().payload(), 8))
        .await
        .unwrap();
    let invalid_key = invalid.record().key().clone();
    let damaged = seed.stage_directory(&Directory::new()).await.unwrap();
    let damaged_key = damaged.record().key().clone();
    let payload = damaged.record().payload();
    seed.publish_unrooted(vec![file, missing, invalid, damaged])
        .await
        .unwrap();
    drop(seed);
    repo.payloads().delete_blob(&payload).await.unwrap();
    let session = repo.mutation_session().await.unwrap();
    let absent = ObjectKey::blob(absent);
    for (key, parent) in [(&absent, None), (&missing_key, Some(missing_key.clone()))] {
        assert!(matches!(
            session.retain_existing_batch(&[good.clone(), key.clone()]).await,
            Err(RepositoryError::RootNotPublishable {
                root, status: ClosureStatus::Missing {from, missing}
            }) if root == *key && from == parent && missing == absent
        ));
    }
    for key in [invalid_key, damaged_key] {
        assert!(matches!(
            session.retain_existing(&key).await,
            Err(RepositoryError::RootNotPublishable {
                root, status: ClosureStatus::Invalid { object, .. }
            }) if root == key && object == key
        ));
    }
    repo.flush_committed().await.unwrap();
    assert_eq!(repo.collect().await.unwrap().removed.logical_objects, 4);
}

#[tokio::test]
async fn bounds_apply_per_call_and_across_pending_batches() {
    let repo = Repository::with_formats(
        MemoryBlobStore::new(),
        MemoryMetadataStore::new().unwrap(),
        FormatRegistry::builtin(),
        FormatLimits {
            max_batch_objects: 1,
            ..Default::default()
        },
    );
    let session = repo.mutation_session().await.unwrap();
    let mut keys = Vec::new();
    for data in [b"a", b"b"] {
        let object = session.stage_blob(data).await.unwrap();
        keys.push(object.record().key().clone());
        session.publish_unrooted(vec![object]).await.unwrap();
    }
    session.retain_existing_batch(&[]).await.unwrap();
    assert!(matches!(
        session.retain_existing_batch(&keys).await,
        Err(RepositoryError::LimitExceeded(_))
    ));
    session.retain_existing(&keys[0]).await.unwrap();
    session.retain_existing(&keys[0]).await.unwrap();
    assert!(matches!(
        session.retain_existing(&keys[1]).await,
        Err(RepositoryError::LimitExceeded(_))
    ));
    session
        .publish(vec![], vec![set("first", &keys[0])])
        .await
        .unwrap();
    session.retain_existing(&keys[1]).await.unwrap();
}

#[tokio::test]
async fn staged_parent_checks_links_to_a_retained_child_across_erasure() {
    let repo = Repository::memory().unwrap();
    let erased = repo.clone().into_erased();
    let producer = repo.mutation_session().await.unwrap();
    let file = producer.stage_blob(b"content").await.unwrap();
    let key = file.record().key().clone();
    let digest = file.record().payload();
    producer.publish_unrooted(vec![file]).await.unwrap();
    let publisher = erased.mutation_session().await.unwrap();
    publisher.retain_existing(&key).await.unwrap();
    drop(producer);
    let writer = repo.mutation_session().await.unwrap();
    let wrong = writer.stage_directory(&directory(digest, 8)).await.unwrap();
    let invalid = wrong.record().key().clone();
    let root: RootName = "parent".parse().unwrap();
    assert!(matches!(
        publisher
            .publish_rooted(vec![wrong], root.clone(), invalid.clone())
            .await,
        Err(RepositoryError::RootNotPublishable {
            status: ClosureStatus::Invalid { .. },
            ..
        })
    ));
    let snapshot = repo.metadata().snapshot().await.unwrap();
    assert!(snapshot.object(&invalid).await.unwrap().is_none());
    assert!(snapshot.root(&root).await.unwrap().is_none());

    publisher.retain_existing(&key).await.unwrap();
    let parent = writer.stage_directory(&directory(digest, 7)).await.unwrap();
    let target = parent.record().key().clone();
    publisher
        .publish_with_metadata(
            vec![parent],
            vec![],
            vec![casita::MetadataChange::SetRoot {
                name: root.clone(),
                target: target.clone(),
            }],
        )
        .await
        .unwrap();
    drop((publisher, writer));
    repo.flush_committed().await.unwrap();
    assert_eq!(repo.collect().await.unwrap().removed.logical_objects, 0);
    assert_eq!(
        repo.verify_closure(&target).await.unwrap(),
        ClosureStatus::Complete { objects: 2 }
    );
}

#[tokio::test]
async fn rotation_and_rejected_root_batches_release_pending_holds() {
    let repo = Repository::memory().unwrap();
    let mut session = repo.mutation_session().await.unwrap();
    for rotate in [true, false] {
        let producer = repo.mutation_session().await.unwrap();
        let blob = producer.stage_blob(b"temporary").await.unwrap();
        let key = blob.record().key().clone();
        producer.publish_unrooted(vec![blob]).await.unwrap();
        session.retain_existing(&key).await.unwrap();
        drop(producer);
        if rotate {
            session.rotate().await.unwrap();
        } else {
            let name: RootName = "duplicate".parse().unwrap();
            let mut batch = casita::experimental::RootBatch::new();
            batch.set(name.clone(), key).remove(name);
            assert!(matches!(
                session.publish_root_batch(vec![], batch).await,
                Err(RepositoryError::InvalidInput(_))
            ));
        }
        repo.flush_committed().await.unwrap();
        assert_eq!(repo.collect().await.unwrap().removed.logical_objects, 1);
    }
}
