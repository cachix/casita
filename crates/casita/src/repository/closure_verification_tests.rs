//! Closure verification during publication: the records, witnesses and
//! statuses a publication's walks read and report.

use std::sync::Mutex;

use futures::stream::BoxStream;

use super::*;
use crate::object::RootRecord;
use crate::{Digest, MemoryBlobStore, MemoryMetadataStore, RepositoryRevision};

type MemoryRepository = Repository<MemoryBlobStore, MemoryMetadataStore>;

/// Record lookups a walk issued, by kind.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct Lookups {
    /// `object`: one record at a time.
    single: usize,
    /// `object_batch` calls.
    records: usize,
    /// `witnessed_object_batch` calls.
    witnessed: usize,
    /// `validated_closures` calls.
    witnesses: usize,
}

/// Forwards to a snapshot, counting each kind of record lookup.
struct CountingSnapshot {
    inner: Arc<dyn MetadataSnapshot>,
    lookups: Mutex<Lookups>,
}

impl CountingSnapshot {
    fn new(inner: Arc<dyn MetadataSnapshot>) -> Self {
        Self {
            inner,
            lookups: Mutex::default(),
        }
    }

    fn count(&self, kind: impl FnOnce(&mut Lookups) -> &mut usize) {
        *kind(&mut self.lookups.lock().unwrap()) += 1;
    }

    fn lookups(&self) -> Lookups {
        *self.lookups.lock().unwrap()
    }
}

#[async_trait]
impl MetadataSnapshot for CountingSnapshot {
    fn revision(&self) -> RepositoryRevision {
        self.inner.revision()
    }

    async fn object(&self, key: &ObjectKey) -> Result<Option<ObjectRecord>, MetadataError> {
        self.count(|lookups| &mut lookups.single);
        self.inner.object(key).await
    }

    async fn object_batch(
        &self,
        keys: &[ObjectKey],
    ) -> Result<Vec<Option<ObjectRecord>>, MetadataError> {
        self.count(|lookups| &mut lookups.records);
        self.inner.object_batch(keys).await
    }

    async fn validated_closures(&self, keys: &[ObjectKey]) -> Result<Vec<bool>, MetadataError> {
        self.count(|lookups| &mut lookups.witnesses);
        self.inner.validated_closures(keys).await
    }

    async fn root(&self, name: &RootName) -> Result<Option<ObjectKey>, MetadataError> {
        self.inner.root(name).await
    }

    fn objects(&self) -> BoxStream<'static, Result<ObjectRecord, MetadataError>> {
        self.inner.objects()
    }

    fn roots(&self) -> BoxStream<'static, Result<RootRecord, MetadataError>> {
        self.inner.roots()
    }

    async fn witnessed_object_batch(
        &self,
        keys: &[ObjectKey],
    ) -> Result<Vec<Option<WitnessedClosureRecord>>, MetadataError> {
        self.count(|lookups| &mut lookups.witnessed);
        self.inner.witnessed_object_batch(keys).await
    }
}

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

fn memory_repository() -> MemoryRepository {
    Repository::new(MemoryBlobStore::new(), MemoryMetadataStore::new().unwrap())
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
async fn link_views_answer_only_for_links_and_look_up_past_their_prefix() {
    let repository = memory_repository();
    let session = repository.mutation_session().await.unwrap();
    let mut committed = Vec::new();
    for body in [b"first".as_slice(), b"second", b"unlinked"] {
        committed.push(session.stage_blob(body).await.unwrap());
    }
    let records: Vec<_> = committed
        .iter()
        .map(|object| object.record().clone())
        .collect();
    session.publish_unrooted(committed).await.unwrap();
    let staged = session.stage_blob(b"staged only").await.unwrap();
    let overlay = BTreeMap::from([(staged.record().key().clone(), staged.record().clone())]);
    let absent = ObjectKey::blob(blob_id(b"absent"));
    let mut links = vec![
        records[0].key().clone(),
        records[1].key().clone(),
        staged.record().key().clone(),
        absent.clone(),
    ];
    links.sort();
    let held = overlay_records(
        repository.metadata().snapshot().await.unwrap().as_ref(),
        &overlay,
        &links[..1],
    )
    .await
    .unwrap();

    let snapshot = CountingSnapshot::new(repository.metadata().snapshot().await.unwrap());
    let view = RepositoryDirectLinkView {
        payloads: &repository.payloads,
        snapshot: &snapshot,
        overlay: &overlay,
        links: &links,
        records: TargetRecords::Leading(&held),
    };
    let expected = |key: &ObjectKey| {
        records
            .iter()
            .chain([staged.record()])
            .find(|record| record.key() == key)
            .cloned()
    };
    for key in &links {
        assert_eq!(view.record(key).await.unwrap(), expected(key), "{key}");
    }
    assert_eq!(view.record(records[2].key()).await.unwrap(), None);
    // The prefix answered one link and the overlay another; only links
    // outside both reached the snapshot.
    let looked_up = links[1..]
        .iter()
        .filter(|key| !overlay.contains_key(*key))
        .count();
    assert_eq!(
        snapshot.lookups(),
        Lookups {
            single: looked_up,
            ..Lookups::default()
        }
    );
}
#[tokio::test]
async fn stored_witnesses_settle_named_directories_without_their_children() {
    let repository = memory_repository();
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
