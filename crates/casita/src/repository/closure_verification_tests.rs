//! Closure verification during publication: the records, witnesses and
//! statuses a publication's walks read and report.

use super::*;
use crate::{Digest, MemoryBlobStore, MemoryMetadataStore};

fn blob_id(bytes: &[u8]) -> BlobId {
    BlobId::new(Digest::hash(bytes))
}

fn component(name: &str) -> PathComponent {
    PathComponent::try_from(name).unwrap()
}

/// A directory of files named after their bodies.
fn files(bodies: &[&[u8]]) -> Directory {
    Directory::try_from_iter(bodies.iter().map(|body| {
        (
            component(&format!("f-{}", blob_id(body))),
            Node::File {
                digest: blob_id(body),
                size: body.len() as u64,
                executable: false,
            },
        )
    }))
    .unwrap()
}

fn root(name: &str) -> RootName {
    RootName::try_from(name).unwrap()
}

fn set(name: &str, target: &ObjectKey) -> RootChange {
    RootChange::Set {
        name: root(name),
        target: target.clone(),
    }
}

async fn witnessed<PS, SS: MetadataStore>(
    repository: &Repository<PS, SS>,
    keys: &[ObjectKey],
) -> Vec<bool> {
    let snapshot = repository.metadata().snapshot().await.unwrap();
    snapshot.validated_closures(keys).await.unwrap()
}

#[cfg(feature = "s3")]
#[tokio::test(flavor = "multi_thread")]
async fn damaged_cached_witness_cannot_name_an_incomplete_checkpointed_directory() {
    use super::s3wal_publication_benchmark::{checkpoint, open};

    let storage: Arc<dyn object_store::ObjectStore> =
        Arc::new(object_store::memory::InMemory::new());
    let repository = Repository::new(MemoryBlobStore::new(), open(&storage, "writer").await);
    let session = repository.mutation_session().await.unwrap();
    // The checkpoint holds only this directory; its blob was never published.
    let incomplete = session
        .stage_directory(&files(&[b"never published"]))
        .await
        .unwrap();
    let incomplete_key = incomplete.record().key().clone();
    session.publish_unrooted(vec![incomplete]).await.unwrap();
    checkpoint(&repository, 1, "damaged_witness").await;

    // The cached shard now claims the directory's closure was validated.
    repository.metadata().damage_cached_witnesses();
    let blob = session.stage_blob(b"complete").await.unwrap();
    let complete = session
        .stage_directory(&files(&[b"complete"]))
        .await
        .unwrap();
    let complete_key = complete.record().key().clone();
    let error = session
        .publish(
            vec![blob, complete],
            vec![
                set("complete", &complete_key),
                set("incomplete", &incomplete_key),
            ],
        )
        .await
        .unwrap_err();
    match error {
        RepositoryError::RootNotPublishable { root, status } => {
            assert_eq!(root, incomplete_key);
            assert_eq!(
                status,
                ClosureStatus::Missing {
                    from: Some(incomplete_key.clone()),
                    missing: ObjectKey::blob(blob_id(b"never published")),
                }
            );
        }
        other => panic!("expected an unpublishable root, got {other:?}"),
    }
    assert_eq!(witnessed(&repository, &[incomplete_key]).await, [false]);
    let snapshot = repository.metadata().snapshot().await.unwrap();
    assert_eq!(snapshot.root(&root("complete")).await.unwrap(), None);
    drop(snapshot);
    drop(session);
    drop(repository);
    crate::flush_repository_leases().await.unwrap();
}

#[tokio::test]
async fn stored_witnesses_settle_named_directories_without_their_children() {
    let repository = Repository::new(MemoryBlobStore::new(), MemoryMetadataStore::new().unwrap());
    let session = repository.mutation_session().await.unwrap();
    let blob = session.stage_blob(b"child").await.unwrap();
    let directory = session.stage_directory(&files(&[b"child"])).await.unwrap();
    let key = directory.record().key().clone();
    session
        .publish_closures(vec![blob, directory], BTreeSet::from([key.clone()]))
        .await
        .unwrap();
    assert_eq!(
        witnessed(&repository, std::slice::from_ref(&key)).await,
        [true]
    );
    session
        .publish(Vec::new(), vec![set("named", &key)])
        .await
        .unwrap();
    assert_eq!(
        repository.verify_closure_incremental(&key).await.unwrap(),
        ClosureStatus::Complete { objects: 1 },
        "a stored witness settles the walk at the directory"
    );
    assert_eq!(
        repository.verify_closure(&key).await.unwrap(),
        ClosureStatus::Complete { objects: 2 },
        "an exhaustive audit reads beneath a stored witness"
    );
}
