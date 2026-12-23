//! Closure verification during publication: the records, witnesses and
//! statuses a publication's walks read and report.

use std::sync::Mutex;

use futures::stream::BoxStream;

use super::closure::CLOSURE_TARGETS;
use super::*;
use crate::object::RootRecord;
use crate::{Digest, MemoryBlobStore, MemoryMetadataStore, RepositoryRevision};

type MemoryRepository = Repository<MemoryBlobStore, MemoryMetadataStore>;

/// Whether sibling directories link distinct files or the same one.
#[derive(Clone, Copy)]
enum Children {
    Independent,
    Shared,
}

/// Which of a wide directory's files are published with it.
#[derive(Clone, Copy)]
enum WideFiles {
    All,
    /// Every file except the one whose key sorts last among the links.
    AllButLastLink,
}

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
    unavailable: Option<ObjectKey>,
    watched: Option<ObjectKey>,
    contacts: Mutex<usize>,
    contact_limit: Option<usize>,
    unreadable_witness: Option<ObjectKey>,
    omit_record: Option<ObjectKey>,
    witnessed_rows: Option<Mutex<Vec<ObjectKey>>>,
    #[cfg(feature = "s3")]
    ownership: Option<Mutex<LinkOwnership>>,
}

impl CountingSnapshot {
    fn new(inner: Arc<dyn MetadataSnapshot>) -> Self {
        Self {
            inner,
            lookups: Mutex::default(),
            unavailable: None,
            watched: None,
            contacts: Mutex::default(),
            contact_limit: None,
            unreadable_witness: None,
            omit_record: None,
            witnessed_rows: None,
            #[cfg(feature = "s3")]
            ownership: None,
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
        if self.unavailable.as_ref() == Some(key) {
            return Err(MetadataError::Corruption("unreadable target".into()));
        }
        self.inner.object(key).await
    }

    async fn object_batch(
        &self,
        keys: &[ObjectKey],
    ) -> Result<Vec<Option<ObjectRecord>>, MetadataError> {
        self.count(|lookups| &mut lookups.records);
        if self
            .unavailable
            .as_ref()
            .is_some_and(|key| keys.contains(key))
        {
            return Err(MetadataError::Corruption("unreadable target".into()));
        }
        let mut records = self.inner.object_batch(keys).await?;
        if let Some(key) = &self.omit_record
            && let Some(index) = keys.iter().position(|k| k == key)
        {
            records.remove(index);
        }
        Ok(records)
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
        if let Some(key) = &self.watched {
            let mut contacts = self.contacts.lock().unwrap();
            *contacts += keys.iter().filter(|candidate| *candidate == key).count();
            if self.contact_limit.is_some_and(|limit| *contacts > limit) {
                return Err(MetadataError::Corruption("repeated target lookup".into()));
            }
        }

        if self
            .unreadable_witness
            .as_ref()
            .is_some_and(|key| keys.contains(key))
        {
            return Err(MetadataError::Corruption("unreadable witness".into()));
        }
        if self
            .unavailable
            .as_ref()
            .is_some_and(|key| keys.contains(key))
        {
            return Err(MetadataError::Corruption("unreadable target".into()));
        }
        let found = self.inner.witnessed_object_batch(keys).await?;
        if let Some(rows) = &self.witnessed_rows {
            rows.lock().unwrap().extend(
                found
                    .iter()
                    .flatten()
                    .filter(|entry| entry.witness().is_recorded())
                    .map(|entry| entry.record().key().clone()),
            );
        }
        #[cfg(feature = "s3")]
        if let Some(ownership) = &self.ownership {
            let mut found = found;
            ownership.lock().unwrap().observe(&mut found);
            return Ok(found);
        }
        Ok(found)
    }
}

// ObjectRecord exposes weak links to the s3wal test tracker under this feature.
#[cfg(feature = "s3")]
#[derive(Default)]
struct LinkOwnership {
    links: Vec<std::sync::Weak<[ObjectKey]>>,
    decoded_arrays: usize,
    before_read: Vec<usize>,
    links_before_read: Vec<usize>,
}

#[cfg(feature = "s3")]
impl LinkOwnership {
    fn observe(&mut self, batch: &mut [Option<WitnessedClosureRecord>]) {
        self.links.retain(|links| links.strong_count() > 0);
        self.before_read.push(self.links.len());
        self.links_before_read
            .push(self.links.iter().map(|links| links.as_ptr().len()).sum());
        for found in batch.iter_mut().flatten() {
            // The memory store owns its records. Give the walk its own
            // decoded arrays so only its references affect these counts.
            let record = ObjectRecord::decode(&found.record().encode()).unwrap();
            if !record.links().is_empty() {
                self.decoded_arrays += 1;
                self.links.push(record.weak_links());
            }
            *found = WitnessedClosureRecord::new(record, found.witness());
        }
    }
}

/// Walk a directory of more subdirectories than one frontier holds, each with
/// one file, and check which lookups the walk issued.
async fn assert_grouped_target_reads(children: Children) {
    const SUBDIRECTORIES: usize = CLOSURE_FRONTIER + 44;
    let repository = memory_repository();
    let bodies: Vec<_> = (0..SUBDIRECTORIES)
        .map(|index| match children {
            Children::Independent => format!("file {index}").into_bytes(),
            Children::Shared => b"shared".to_vec(),
        })
        .collect();
    let mut distinct = bodies.clone();
    distinct.sort();
    distinct.dedup();
    publish_blobs(&repository, &distinct).await;

    let session = repository.mutation_session().await.unwrap();
    let mut staged = Vec::new();
    let mut entries = Vec::new();
    for (index, body) in bodies.iter().enumerate() {
        let directory =
            Directory::try_from_iter([(component(&format!("f{index:03}")), file(body))]).unwrap();
        staged.push(session.stage_directory(&directory).await.unwrap());
        entries.push((
            component(&format!("d{index:03}")),
            Node::Directory {
                digest: directory.digest(),
                size: directory.size(),
            },
        ));
    }
    let root = session
        .stage_directory(&Directory::try_from_iter(entries).unwrap())
        .await
        .unwrap();
    let root_key = root.record().key().clone();
    staged.push(root);
    session.publish_unrooted(staged).await.unwrap();

    let objects = 1 + SUBDIRECTORIES + distinct.len();
    // Only the root is read as a frontier key: every other object arrives
    // with its parent's targets. Target reads, with witnesses: the root's
    // 300 links, then one per frontier holding subdirectories.
    let (status, lookups) = walk_counting(&repository, &root_key, ClosureAudit::Incremental).await;
    assert_eq!(status, ClosureStatus::Complete { objects });
    assert_eq!(
        lookups,
        Lookups {
            witnessed: 1 + 3,
            ..Lookups::default()
        }
    );
    // A tight in-memory budget holds fewer records, so the walk reads more
    // of them again and reaches the same verdict.
    let tight = repository.clone().with_spill_limits(SpillLimits {
        max_memory_objects: 16,
        ..SpillLimits::default()
    });
    let (status, held) = walk_counting(&tight, &root_key, ClosureAudit::Incremental).await;
    assert_eq!(status, ClosureStatus::Complete { objects });
    assert!(held.witnessed > lookups.witnessed, "{held:?}");
    // An exhaustive audit reads records alone and also verifies every file,
    // which has no targets to read.
    let (status, lookups) = walk_counting(&repository, &root_key, ClosureAudit::Exhaustive).await;
    assert_eq!(status, ClosureStatus::Complete { objects });
    assert_eq!(
        lookups,
        Lookups {
            records: 1 + 3,
            ..Lookups::default()
        }
    );
}

async fn assert_roots_verified_together(children: Children) {
    const ROOTS: usize = CLOSURE_FRONTIER + 44;
    let repository = memory_repository();
    let mut roots = one_file_directories(&repository, ROOTS, children).await;
    let mut expected = roots.clone();
    expected.sort();
    // A repeated target is reached once.
    roots.push(roots[7].clone());
    // Frontiers: 256 directories; the last 44, the repeated one and 211
    // file links; the remaining 89 file links. Only the directories are read
    // as frontier keys, files arrive with their parents' targets, and the
    // repeated directory is already reached. Target reads, with witnesses:
    // one per directory frontier.
    let (joint, lookups, verified) = walk_together(&repository, &roots).await;
    assert_eq!(joint, JointWalk::Complete);
    assert_eq!(verified, expected);
    assert_eq!(
        lookups,
        Lookups {
            witnessed: 2 + 2,
            ..Lookups::default()
        }
    );
    // Traversal state that spills proves the same objects.
    let spilling = repository.clone().with_spill_limits(SpillLimits {
        max_memory_objects: 16,
        ..SpillLimits::default()
    });
    let (joint, _, verified) = walk_together(&spilling, &roots).await;
    assert_eq!(joint, JointWalk::Complete);
    assert_eq!(verified, expected);
}

fn blob_id(bytes: &[u8]) -> BlobId {
    BlobId::new(Digest::hash(bytes))
}

fn component(name: &str) -> PathComponent {
    PathComponent::try_from(name).unwrap()
}

fn file(body: &[u8]) -> Node {
    Node::File {
        digest: blob_id(body),
        size: body.len() as u64,
        executable: false,
    }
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

/// A committed directory linking one directory of one file, and the key of
/// that file.
async fn nested(repository: &MemoryRepository, body: &[u8]) -> (ObjectKey, ObjectKey) {
    let session = repository.mutation_session().await.unwrap();
    let inner = Directory::try_from_iter([(component("f"), file(body))]).unwrap();
    let outer = Directory::try_from_iter([(
        component("inner"),
        Node::Directory {
            digest: inner.digest(),
            size: inner.size(),
        },
    )])
    .unwrap();
    let staged = vec![
        session.stage_directory(&inner).await.unwrap(),
        session.stage_directory(&outer).await.unwrap(),
    ];
    let keys: Vec<_> = staged
        .iter()
        .map(|object| object.record().key().clone())
        .collect();
    session.publish_unrooted(staged).await.unwrap();
    (keys[1].clone(), keys[0].clone())
}

/// Publish `count` unrooted one-file directories over published blobs and
/// return their keys, in order.
async fn one_file_directories(
    repository: &MemoryRepository,
    count: usize,
    children: Children,
) -> Vec<ObjectKey> {
    let bodies: Vec<_> = (0..count)
        .map(|index| match children {
            Children::Independent => format!("file {index}").into_bytes(),
            Children::Shared => b"shared".to_vec(),
        })
        .collect();
    let mut distinct = bodies.clone();
    distinct.sort();
    distinct.dedup();
    publish_blobs(repository, &distinct).await;
    let session = repository.mutation_session().await.unwrap();
    let mut staged = Vec::new();
    for (index, body) in bodies.iter().enumerate() {
        let directory =
            Directory::try_from_iter([(component(&format!("f{index:03}")), file(body))]).unwrap();
        staged.push(session.stage_directory(&directory).await.unwrap());
    }
    let keys = staged
        .iter()
        .map(|object| object.record().key().clone())
        .collect();
    session.publish_unrooted(staged).await.unwrap();
    keys
}

/// Publish blobs in batches the repository accepts.
async fn publish_blobs(repository: &MemoryRepository, bodies: &[Vec<u8>]) {
    let session = repository.mutation_session().await.unwrap();
    for batch in bodies.chunks(repository.limits.max_batch_objects) {
        let mut staged = Vec::new();
        for body in batch {
            staged.push(session.stage_blob(body).await.unwrap());
        }
        session.publish_unrooted(staged).await.unwrap();
    }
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

async fn siblings_missing_shared_file(repository: &MemoryRepository) -> (ObjectKey, ObjectKey) {
    let session = repository.mutation_session().await.unwrap();
    let mut entries = Vec::new();
    let mut staged = Vec::new();
    for name in ["left", "right"] {
        let parent = Directory::try_from_iter([(component(name), file(b"shared"))]).unwrap();
        entries.push((
            component(name),
            Node::Directory {
                digest: parent.digest(),
                size: parent.size(),
            },
        ));
        staged.push(session.stage_directory(&parent).await.unwrap());
    }
    let root = session
        .stage_directory(&Directory::try_from_iter(entries).unwrap())
        .await
        .unwrap();
    let key = root.record().key().clone();
    let first = root.record().links()[0].clone();
    staged.push(root);
    session.publish_unrooted(staged).await.unwrap();

    (key, first)
}

/// Walk one committed closure incrementally, counting the lookups it issues.
async fn walk_counting(
    repository: &MemoryRepository,
    root: &ObjectKey,
    audit: ClosureAudit,
) -> (ClosureStatus, Lookups) {
    let snapshot = CountingSnapshot::new(repository.metadata().snapshot().await.unwrap());
    let status = verify_closure_with(
        repository.closure_verifier(),
        &snapshot,
        &BTreeMap::new(),
        root,
        None,
        audit,
        None,
    )
    .await
    .unwrap();
    (status, snapshot.lookups())
}

/// Verify `roots` in one traversal, counting the lookups it issues and
/// returning the objects it proved, sorted.
async fn walk_together(
    repository: &MemoryRepository,
    roots: &[ObjectKey],
) -> (JointWalk, Lookups, Vec<ObjectKey>) {
    let snapshot = CountingSnapshot::new(repository.metadata().snapshot().await.unwrap());
    let mut proven = SpillSet::new(repository.spill_area(), "test-proofs");
    let mut verified = Vec::new();
    let joint = verify_closures_together(
        repository.closure_verifier().with_proofs(&mut proven),
        &snapshot,
        &BTreeMap::new(),
        roots,
        Some(&mut verified),
    )
    .await;
    verified.sort();
    (joint, snapshot.lookups(), verified)
}

/// Publish a directory with one more file than one target read holds.
async fn wide_directory(files: WideFiles) -> (MemoryRepository, ObjectKey, ObjectKey) {
    let repository = memory_repository();
    let mut bodies: Vec<_> = (0..=CLOSURE_TARGETS)
        .map(|index| format!("wide {index}").into_bytes())
        .collect();
    bodies.sort_by_key(|body| ObjectKey::blob(blob_id(body)));
    let last = ObjectKey::blob(blob_id(bodies.last().unwrap()));
    let published = match files {
        WideFiles::All => &bodies[..],
        WideFiles::AllButLastLink => &bodies[..CLOSURE_TARGETS],
    };
    publish_blobs(&repository, published).await;
    let directory = Directory::try_from_iter(
        bodies
            .iter()
            .enumerate()
            .map(|(index, body)| (component(&format!("f{index:05}")), file(body))),
    )
    .unwrap();
    let session = repository.mutation_session().await.unwrap();
    let staged = session.stage_directory(&directory).await.unwrap();
    let key = staged.record().key().clone();
    session.publish_unrooted(vec![staged]).await.unwrap();
    (repository, key, last)
}

async fn witnessed<PS, SS: MetadataStore>(
    repository: &Repository<PS, SS>,
    keys: &[ObjectKey],
) -> Vec<bool> {
    let snapshot = repository.metadata().snapshot().await.unwrap();
    snapshot.validated_closures(keys).await.unwrap()
}

#[tokio::test]
async fn a_repeated_carried_child_needs_no_lookup_at_the_spill_boundary() {
    let repository = memory_repository();
    let mut roots = one_file_directories(&repository, CLOSURE_FRONTIER, Children::Shared).await;
    let parents = roots.clone();
    let child = ObjectKey::blob(blob_id(b"shared"));
    // After the parents, the queue holds the explicit child root, an
    // already reached parent and the same child queued by its first parent.
    roots.extend([child.clone(), roots[0].clone()]);
    let repository = repository.with_spill_limits(SpillLimits {
        max_memory_objects: CLOSURE_FRONTIER + 3,
        ..SpillLimits::default()
    });
    let mut snapshot = CountingSnapshot::new(repository.metadata().snapshot().await.unwrap());
    snapshot.watched = Some(child);
    snapshot.contact_limit = Some(1);
    let mut verified = Vec::new();
    let outcome = verify_closures_together(
        repository.closure_verifier(),
        &snapshot,
        &BTreeMap::new(),
        &roots,
        Some(&mut verified),
    )
    .await;
    assert_eq!(outcome, JointWalk::Complete);
    assert_eq!(*snapshot.contacts.lock().unwrap(), 1);
    assert_eq!(verified, parents);
}

#[tokio::test]
async fn carried_targets_keep_their_stored_witnesses() {
    let repository = memory_repository();
    let session = repository.mutation_session().await.unwrap();
    let blob = session.stage_blob(b"beneath a witness").await.unwrap();
    let child = Directory::try_from_iter([(component("f"), file(b"beneath a witness"))]).unwrap();
    let parent = Directory::try_from_iter([(
        component("child"),
        Node::Directory {
            digest: child.digest(),
            size: child.size(),
        },
    )])
    .unwrap();
    let child = session.stage_directory(&child).await.unwrap();
    let child_key = child.record().key().clone();
    session
        .publish_closures(vec![blob, child], BTreeSet::from([child_key.clone()]))
        .await
        .unwrap();
    let parent = session.stage_directory(&parent).await.unwrap();
    let parent_key = parent.record().key().clone();
    session.publish_unrooted(vec![parent]).await.unwrap();

    // The child's record and witness arrive with the parent's targets, so
    // the walk settles at the child without another read.
    let (status, lookups) =
        walk_counting(&repository, &parent_key, ClosureAudit::Incremental).await;
    assert_eq!(status, ClosureStatus::Complete { objects: 2 });
    assert_eq!(
        lookups,
        Lookups {
            witnessed: 2,
            ..Lookups::default()
        }
    );
    // An audit carries records without witnesses and reads beneath.
    let (status, _) = walk_counting(&repository, &parent_key, ClosureAudit::Exhaustive).await;
    assert_eq!(status, ClosureStatus::Complete { objects: 3 });
}

#[tokio::test]
async fn custom_registries_verify_constructed_closures_together() {
    let formats = FormatRegistry::new([
        Arc::new(crate::format::BlobFormat::default()) as Arc<dyn crate::format::ObjectFormat>,
        Arc::new(crate::format::DirectoryFormat::default()),
    ])
    .unwrap();
    let repository = Repository::with_formats(
        MemoryBlobStore::new(),
        MemoryMetadataStore::new().unwrap(),
        formats,
        FormatLimits::default(),
    );
    let session = repository.mutation_session().await.unwrap();
    let mut staged = Vec::new();
    let mut entries = Vec::new();
    for index in 0..3 {
        let body = format!("constructed {index}").into_bytes();
        staged.push(session.stage_blob(&body).await.unwrap());
        let directory = Directory::try_from_iter([(component("f"), file(&body))]).unwrap();
        staged.push(session.stage_directory(&directory).await.unwrap());
        entries.push((
            component(&format!("d{index}")),
            Node::Directory {
                digest: directory.digest(),
                size: directory.size(),
            },
        ));
    }
    let top = session
        .stage_directory(&Directory::try_from_iter(entries).unwrap())
        .await
        .unwrap();
    staged.push(top);
    let keys: Vec<_> = staged
        .iter()
        .map(|object| object.record().key().clone())
        .collect();
    let top_key = keys.last().unwrap().clone();
    session
        .publish_filesystem_constructed(staged, vec![set("top", &top_key)])
        .await
        .unwrap();
    // A replacement registry audits every constructed closure, blobs
    // included, and witnesses all of it.
    assert_eq!(witnessed(&repository, &keys).await, vec![true; keys.len()]);
    assert_eq!(
        repository.verify_closure(&top_key).await.unwrap(),
        ClosureStatus::Complete { objects: 7 }
    );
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
async fn duplicate_entries_verify_against_one_link() {
    let repository = memory_repository();
    let session = repository.mutation_session().await.unwrap();
    let blob = session.stage_blob(b"twice").await.unwrap();
    let directory = Directory::try_from_iter([
        (component("a"), file(b"twice")),
        (component("b"), file(b"twice")),
    ])
    .unwrap();
    let directory = session.stage_directory(&directory).await.unwrap();
    assert_eq!(directory.record().links().len(), 1);
    let key = directory.record().key().clone();
    session
        .publish(vec![blob, directory], vec![set("twice", &key)])
        .await
        .unwrap();
    assert_eq!(
        repository.verify_closure(&key).await.unwrap(),
        ClosureStatus::Complete { objects: 2 }
    );
}

#[tokio::test]
async fn earlier_missing_link_precedes_a_later_frontier_witness_error() {
    let repository = memory_repository();
    let (root, first) = siblings_missing_shared_file(&repository).await;
    let mut snapshot = CountingSnapshot::new(repository.metadata().snapshot().await.unwrap());
    let record = snapshot.inner.object(&root).await.unwrap().unwrap();
    snapshot.unreadable_witness = Some(record.links()[1].clone());
    let status = verify_closure_with(
        repository.closure_verifier(),
        &snapshot,
        &BTreeMap::new(),
        &root,
        None,
        ClosureAudit::Incremental,
        None,
    )
    .await
    .unwrap();
    assert_eq!(
        status,
        ClosureStatus::Missing {
            from: Some(first),
            missing: ObjectKey::blob(blob_id(b"shared")),
        }
    );
}

#[tokio::test]
async fn incomplete_snapshot_batches_report_corruption() {
    let repository = memory_repository();
    let key = ObjectKey::blob(blob_id(b"omitted"));
    let mut snapshot = CountingSnapshot::new(repository.metadata().snapshot().await.unwrap());
    snapshot.omit_record = Some(key.clone());
    assert!(matches!(
        closure::checked_object_batch(&snapshot, &[key]).await,
        Err(MetadataError::Corruption(_))
    ));
}

#[tokio::test]
async fn independent_roots_are_verified_in_one_traversal() {
    assert_roots_verified_together(Children::Independent).await;
}

#[tokio::test]
async fn joint_failures_report_the_first_failing_walk() {
    let repository = memory_repository();
    let [fine] = <[ObjectKey; 1]>::try_from(
        one_file_directories(&repository, 1, Children::Independent).await,
    )
    .unwrap();
    // One walk fails two levels down, the other at its own first link, which
    // one traversal of both would reach first.
    let (deep, deep_inner) = nested(&repository, b"absent deep").await;
    let session = repository.mutation_session().await.unwrap();
    let shallow = Directory::try_from_iter([(component("f"), file(b"absent shallow"))]).unwrap();
    let shallow = session.stage_directory(&shallow).await.unwrap();
    let shallow_key = shallow.record().key().clone();
    session.publish_unrooted(vec![shallow]).await.unwrap();

    let deep_missing = ClosureStatus::Missing {
        from: Some(deep_inner),
        missing: ObjectKey::blob(blob_id(b"absent deep")),
    };
    let shallow_missing = ClosureStatus::Missing {
        from: Some(shallow_key.clone()),
        missing: ObjectKey::blob(blob_id(b"absent shallow")),
    };
    for (order, (root, status)) in [
        (["fine", "deep", "shallow"], (&deep, &deep_missing)),
        (
            ["fine", "shallow", "deep"],
            (&shallow_key, &shallow_missing),
        ),
    ] {
        let targets = BTreeMap::from([("fine", &fine), ("deep", &deep), ("shallow", &shallow_key)]);
        let changes = order.iter().map(|name| set(name, targets[name])).collect();
        match session.publish(Vec::new(), changes).await.unwrap_err() {
            RepositoryError::RootNotPublishable {
                root: failed,
                status: reported,
            } => {
                assert_eq!((&failed, &reported), (root, status), "{order:?}");
            }
            other => panic!("expected an unpublishable root, got {other:?}"),
        }
    }
    assert_eq!(witnessed(&repository, &[fine]).await, [false]);
}

#[tokio::test]
async fn joint_traversals_keep_the_per_walk_limit() {
    let limits = FormatLimits {
        max_traversal_objects: 3,
        ..FormatLimits::default()
    };
    let repository = Repository::with_formats(
        MemoryBlobStore::new(),
        MemoryMetadataStore::new().unwrap(),
        FormatRegistry::builtin(),
        limits,
    );
    // Each walk reaches a directory and its file, two objects; together
    // they reach four.
    let roots = one_file_directories(&repository, 2, Children::Independent).await;
    let (joint, _, verified) = walk_together(&repository, &roots).await;
    assert_eq!(joint, JointWalk::OverLimit);
    assert!(verified.is_empty());
    let session = repository.mutation_session().await.unwrap();
    session
        .publish(
            Vec::new(),
            vec![set("first", &roots[0]), set("second", &roots[1])],
        )
        .await
        .unwrap();
    assert_eq!(witnessed(&repository, &roots).await, [true, true]);

    // One walk past the limit still fails.
    publish_blobs(&repository, &[b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]).await;
    let wide = Directory::try_from_iter([
        (component("a"), file(b"a")),
        (component("b"), file(b"b")),
        (component("c"), file(b"c")),
    ])
    .unwrap();
    let wide = session.stage_directory(&wide).await.unwrap();
    let wide_key = wide.record().key().clone();
    let error = session
        .publish(vec![wide], vec![set("wide", &wide_key)])
        .await
        .unwrap_err();
    assert!(
        matches!(error, RepositoryError::LimitExceeded(_)),
        "{error:?}"
    );
}

#[tokio::test]
async fn joint_traversals_leave_failures_undecided_and_collect_nothing() {
    let repository = memory_repository();
    let mut roots = one_file_directories(&repository, 3, Children::Independent).await;
    let session = repository.mutation_session().await.unwrap();
    let broken = Directory::try_from_iter([(component("f"), file(b"absent"))]).unwrap();
    let broken = session.stage_directory(&broken).await.unwrap();
    roots.insert(1, broken.record().key().clone());
    session.publish_unrooted(vec![broken]).await.unwrap();
    let (joint, _, verified) = walk_together(&repository, &roots).await;
    assert_eq!(joint, JointWalk::Undecided);
    assert_eq!(verified, []);
    roots.push(ObjectKey::blob(blob_id(b"absent root")));
    roots.remove(1);
    let (joint, _, verified) = walk_together(&repository, &roots).await;
    assert_eq!(joint, JointWalk::Undecided);
    assert_eq!(verified, []);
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
async fn missing_direct_target_precedes_an_unreadable_later_target() {
    let repository = memory_repository();
    let session = repository.mutation_session().await.unwrap();
    let directory = Directory::try_from_iter([
        (component("a"), file(b"absent")),
        (component("b"), file(b"unavailable")),
    ])
    .unwrap();
    let root = session.stage_directory(&directory).await.unwrap();
    let key = root.record().key().clone();
    let links = root.record().links().to_vec();
    session.publish_unrooted(vec![root]).await.unwrap();
    let mut snapshot = CountingSnapshot::new(repository.metadata().snapshot().await.unwrap());
    for position in [1, 0] {
        snapshot.unavailable = Some(links[position].clone());
        let status = verify_closure_with(
            repository.closure_verifier(),
            &snapshot,
            &BTreeMap::new(),
            &key,
            None,
            ClosureAudit::Incremental,
            None,
        )
        .await;
        if position == 1 {
            assert_eq!(
                status.unwrap(),
                ClosureStatus::Missing {
                    from: Some(key.clone()),
                    missing: links[0].clone(),
                }
            );
        } else {
            assert!(matches!(
                status,
                Err(RepositoryError::Metadata(MetadataError::Corruption(_)))
            ));
        }
    }
}

#[tokio::test]
async fn missing_link_precedes_a_later_siblings_spill_failure() {
    let repository = memory_repository();
    let (root, first) = siblings_missing_shared_file(&repository).await;
    // Only the reached set fills: it holds the root and both parents.
    // Inserting the second parent fails before its links can be checked.
    let limited = repository.clone().with_spill_limits(SpillLimits {
        max_memory_objects: 3,
        max_spill_bytes: 1,
    });
    assert_eq!(
        limited.verify_closure_incremental(&root).await.unwrap(),
        ClosureStatus::Missing {
            from: Some(first),
            missing: ObjectKey::blob(blob_id(b"shared")),
        }
    );
    publish_blobs(&repository, &[b"shared".to_vec()]).await;
    let error = limited.verify_closure_incremental(&root).await.unwrap_err();
    assert!(
        matches!(
            error,
            RepositoryError::Payload(crate::error::Error::LimitExceeded(_))
        ),
        "{error}"
    );
}

#[tokio::test]
async fn named_and_requested_closures_keep_their_witness_scopes() {
    let repository = memory_repository();
    publish_blobs(
        &repository,
        &[b"named".to_vec(), b"first".to_vec(), b"second".to_vec()],
    )
    .await;
    let (named, named_inner) = nested(&repository, b"named").await;
    let (first, first_inner) = nested(&repository, b"first").await;
    let (second, second_inner) = nested(&repository, b"second").await;
    let session = repository.mutation_session().await.unwrap();
    let result = session
        .publish_inner_with_metadata(
            Vec::new(),
            Vec::new(),
            vec![set("named", &named)],
            None,
            super::mutation::ClosurePublication {
                requested: BTreeSet::from([first.clone(), second.clone()]),
                ..Default::default()
            },
            None,
        )
        .await
        .unwrap();
    assert!(matches!(result, ConditionalPublishResult::Committed(_)));
    // The named closure witnesses everything it verified; requested
    // closures witness only their targets.
    assert_eq!(
        witnessed(
            &repository,
            &[named, named_inner, first, second, first_inner, second_inner],
        )
        .await,
        [true, true, true, true, false, false]
    );
    let blobs: Vec<_> = [b"named".as_slice(), b"first", b"second"]
        .map(|body| ObjectKey::blob(blob_id(body)))
        .into();
    assert_eq!(witnessed(&repository, &blobs).await, [false; 3]);
}

#[cfg(feature = "s3")]
#[tokio::test]
async fn nested_targets_outlive_a_lookup_only_when_needed() {
    let repository = memory_repository().with_spill_limits(SpillLimits {
        max_memory_objects: CLOSURE_TARGETS,
        ..SpillLimits::default()
    });
    let session = repository.mutation_session().await.unwrap();
    let mut children = Vec::new();
    let mut entries = Vec::new();
    for index in 0..=CLOSURE_TARGETS {
        let name = component(&format!("child-{index}"));
        let child = Directory::try_from_iter([(name.clone(), file(b"shared"))]).unwrap();
        entries.push((
            name,
            Node::Directory {
                digest: child.digest(),
                size: child.size(),
            },
        ));
        children.push(session.stage_directory(&child).await.unwrap());
    }
    session
        .publish_unrooted(children.split_off(CLOSURE_TARGETS))
        .await
        .unwrap();
    session.publish_unrooted(children).await.unwrap();
    let mut roots = Vec::new();
    let mut staged = vec![session.stage_blob(b"shared").await.unwrap()];
    for slice in [
        &entries[..CLOSURE_TARGETS],
        &entries[CLOSURE_TARGETS..],
        &entries[..],
    ] {
        let directory = Directory::try_from_iter(slice.iter().cloned()).unwrap();
        let root = session.stage_directory(&directory).await.unwrap();
        roots.push(root.record().key().clone());
        staged.push(root);
    }
    session.publish_unrooted(staged).await.unwrap();

    // Two parents: at the next lookup only the second parent and the
    // carried children survive. Each child costs its key and one link.
    // One wide parent: its first slice stays live for format verification.
    for (parents, live) in [
        (&roots[..2], 1 + CLOSURE_TARGETS / 2),
        (&roots[2..], 1 + CLOSURE_TARGETS),
    ] {
        let mut snapshot = CountingSnapshot::new(repository.metadata().snapshot().await.unwrap());
        snapshot.ownership = Some(Mutex::default());
        let mut peaks = closure::TraversalPeaks::default();
        let mut verifier = repository.closure_verifier();
        verifier.peaks = Some(&mut peaks);
        let overlay = BTreeMap::new();
        let outcome = verify_closures_together(verifier, &snapshot, &overlay, parents, None).await;
        assert!(matches!(outcome, JointWalk::Complete));
        assert_eq!(peaks.carried_keys, CLOSURE_TARGETS);
        assert_eq!(peaks.carried_records, CLOSURE_TARGETS / 2);
        assert_eq!(peaks.queued, CLOSURE_TARGETS + 1);
        assert_eq!(peaks.target_records, CLOSURE_TARGETS);
        // Each parent fills a group on its own. Only the children need
        // an index, and all of them share the same one-link slice.
        assert!(peaks.target_indices <= 1);
        let ownership = snapshot.ownership.unwrap().into_inner().unwrap();
        assert_eq!(&ownership.before_read[..3], &[0, parents.len(), live]);
        let live_links = if parents.len() == 1 {
            // The wide parent still owns all its links as well.
            2 * CLOSURE_TARGETS + 1
        } else {
            live
        };
        assert_eq!(
            &ownership.links_before_read[..3],
            &[0, CLOSURE_TARGETS + 1, live_links]
        );
        assert!(
            ownership
                .links
                .iter()
                .all(|links| links.strong_count() == 0)
        );
    }
}

async fn overlapping_directories<SS: MetadataStore + 'static>(
    repository: &Repository<MemoryBlobStore, SS>,
) -> (Vec<ObjectKey>, Vec<ObjectKey>) {
    let session = repository.mutation_session().await.unwrap();
    let mut shared = Vec::new();
    let mut children = Vec::new();
    let mut staged = vec![session.stage_blob(b"leaf").await.unwrap()];
    let mut changes = Vec::new();
    for index in 0..15 {
        let name = format!("shared-{index}");
        let directory = Directory::try_from_iter([(component(&name), file(b"leaf"))]).unwrap();
        shared.push((
            component(&name),
            Node::Directory {
                digest: directory.digest(),
                size: directory.size(),
            },
        ));
        let child = session.stage_directory(&directory).await.unwrap();
        children.push(child.record().key().clone());
        changes.push(set(&name, child.record().key()));
        staged.push(child);
    }
    session.publish(staged, changes).await.unwrap();

    // Fill a target group with 256 different lists of 16 links each.
    let mut roots = Vec::new();
    let mut staged = Vec::new();
    for index in 0..256 {
        let body = format!("private-{index}");
        let mut entries = shared.clone();
        entries.push((component("private"), file(body.as_bytes())));
        let directory = Directory::try_from_iter(entries).unwrap();
        let parent = session.stage_directory(&directory).await.unwrap();
        roots.push(parent.record().key().clone());
        staged.push(parent);
        staged.push(session.stage_blob(body.as_bytes()).await.unwrap());
    }
    session.publish_unrooted(staged).await.unwrap();
    (roots, children)
}

async fn assert_overlapping_walk<SS: MetadataStore + 'static>(
    repository: &Repository<MemoryBlobStore, SS>,
    snapshot: &CountingSnapshot,
    roots: &[ObjectKey],
) {
    let mut peaks = closure::TraversalPeaks::default();
    let mut verifier = repository.closure_verifier();
    verifier.peaks = Some(&mut peaks);
    let mut verified = Vec::new();
    let outcome = verify_closures_together(
        verifier,
        snapshot,
        &BTreeMap::new(),
        roots,
        Some(&mut verified),
    )
    .await;
    assert_eq!(outcome, JointWalk::Complete);
    assert_eq!(verified, roots);
    assert_eq!(peaks.target_records, 256 + 15);
    assert_eq!(peaks.target_indices, CLOSURE_TARGETS);
}

#[cfg(feature = "s3")]
#[tokio::test]
async fn partially_overlapping_siblings_decode_each_shared_directory_once() {
    let repository = memory_repository();
    let (roots, _) = overlapping_directories(&repository).await;
    let mut snapshot = CountingSnapshot::new(repository.metadata().snapshot().await.unwrap());
    snapshot.ownership = Some(Mutex::default());
    assert_overlapping_walk(&repository, &snapshot, &roots).await;
    let ownership = snapshot.ownership.unwrap().into_inner().unwrap();
    assert_eq!(ownership.decoded_arrays, 256 + 15);
}

#[tokio::test]
async fn sqlite_returns_each_witnessed_directory_once_for_overlapping_siblings() {
    let directory = tempfile::tempdir().unwrap();
    let metadata = crate::TursoMetadataStore::open(directory.path().join("state.sqlite"))
        .await
        .unwrap();
    let repository = Repository::new(MemoryBlobStore::new(), metadata);
    let (roots, mut children) = overlapping_directories(&repository).await;
    let mut snapshot = CountingSnapshot::new(repository.metadata().snapshot().await.unwrap());
    snapshot.witnessed_rows = Some(Mutex::default());
    assert_overlapping_walk(&repository, &snapshot, &roots).await;

    // SQLite decodes each matching row, including duplicate input keys.
    // Only the shared directories have stored witnesses in this fixture.
    let mut rows = snapshot
        .witnessed_rows
        .take()
        .unwrap()
        .into_inner()
        .unwrap();
    assert_eq!(rows.len(), 15);
    rows.sort_unstable();
    children.sort_unstable();
    assert_eq!(rows, children);
    drop(snapshot);
    repository.flush().await.unwrap();
}

#[tokio::test]
async fn overlapping_siblings_reuse_a_queued_overlay_record() {
    let repository = memory_repository();
    // Keep the shared target in the queue behind enough independent
    // children that the next frontier cannot pop it.
    let mut roots =
        one_file_directories(&repository, CLOSURE_FRONTIER - 2, Children::Independent).await;
    let session = repository.mutation_session().await.unwrap();
    let shared = session.stage_blob(b"shared overlay").await.unwrap();
    let key = shared.record().key().clone();
    let overlay = BTreeMap::from([(key.clone(), shared.record().clone())]);
    let mut staged = vec![session.stage_blob(b"new common").await.unwrap()];
    for index in 0..4 {
        let body = format!("private {index}");
        let mut entries = vec![
            (component("common"), file(b"shared overlay")),
            (component("private"), file(body.as_bytes())),
        ];
        if index >= 2 {
            entries.push((component("new"), file(b"new common")));
        }
        let directory = Directory::try_from_iter(entries).unwrap();
        let parent = session.stage_directory(&directory).await.unwrap();
        roots.push(parent.record().key().clone());
        staged.push(parent);
        staged.push(session.stage_blob(body.as_bytes()).await.unwrap());
    }
    session.publish_unrooted(staged).await.unwrap();
    let mut snapshot = CountingSnapshot::new(repository.metadata().snapshot().await.unwrap());
    snapshot.watched = Some(key);
    let mut verified = Vec::new();
    let outcome = verify_closures_together(
        repository.closure_verifier(),
        &snapshot,
        &overlay,
        &roots,
        Some(&mut verified),
    )
    .await;
    assert_eq!(outcome, JointWalk::Complete);
    assert_eq!(verified, roots);
    // The first pair resolves the staged target once. The next pair reuses it.
    assert_eq!(*snapshot.contacts.lock().unwrap(), 1);
}

#[tokio::test]
async fn publication_reads_staged_targets_of_committed_directories() {
    let repository = memory_repository();
    let session = repository.mutation_session().await.unwrap();
    let completed = Directory::try_from_iter([(component("f"), file(b"staged later"))]).unwrap();
    let broken = Directory::try_from_iter([(component("f"), file(b"never staged"))]).unwrap();
    let mut staged = Vec::new();
    for directory in [&completed, &broken] {
        staged.push(session.stage_directory(directory).await.unwrap());
    }
    let [completed_key, broken_key] = <[ObjectKey; 2]>::try_from(
        staged
            .iter()
            .map(|object| object.record().key().clone())
            .collect::<Vec<_>>(),
    )
    .unwrap();
    session.publish_unrooted(staged).await.unwrap();

    let blob = session.stage_blob(b"staged later").await.unwrap();
    let error = session
        .publish(
            vec![blob],
            vec![set("completed", &completed_key), set("broken", &broken_key)],
        )
        .await
        .unwrap_err();
    assert!(
        matches!(
            &error,
            RepositoryError::RootNotPublishable { root, status: ClosureStatus::Missing { from: Some(from), missing } }
                if root == &broken_key && from == &broken_key
                    && missing == &ObjectKey::blob(blob_id(b"never staged"))
        ),
        "{error:?}"
    );
    let blob = session.stage_blob(b"staged later").await.unwrap();
    session
        .publish(vec![blob], vec![set("completed", &completed_key)])
        .await
        .unwrap();
    assert_eq!(witnessed(&repository, &[completed_key]).await, [true]);
}

#[tokio::test]
async fn reread_siblings_report_the_first_parent_of_a_missing_link() {
    let repository = memory_repository();
    let (key, first) = siblings_missing_shared_file(&repository).await;
    // Each parent costs two keys. Below four, at least one parent is
    // resolved again, even though both name the same target.
    for budget in [1, 3, 4, 5] {
        let limited = repository.clone().with_spill_limits(SpillLimits {
            max_memory_objects: budget,
            ..SpillLimits::default()
        });
        let snapshot = CountingSnapshot::new(repository.metadata().snapshot().await.unwrap());
        let mut peaks = closure::TraversalPeaks::default();
        let mut verifier = limited.closure_verifier();
        verifier.peaks = Some(&mut peaks);
        let status = verify_closure_with(
            verifier,
            &snapshot,
            &BTreeMap::new(),
            &key,
            None,
            ClosureAudit::Incremental,
            None,
        )
        .await
        .unwrap();
        assert_eq!(peaks.carried_records, budget / 2);
        assert_eq!(peaks.carried_keys, 2 * (budget / 2));
        assert_eq!(peaks.queued, 2);
        assert_eq!(peaks.target_records, 2);
        let lookups = snapshot.lookups();
        assert_eq!(
            status,
            ClosureStatus::Missing {
                from: Some(first.clone()),
                missing: ObjectKey::blob(blob_id(b"shared")),
            }
        );
        assert_eq!(lookups.witnessed, 3 + usize::from(budget < 4));
    }
}

#[tokio::test]
async fn roots_sharing_children_are_verified_in_one_traversal() {
    assert_roots_verified_together(Children::Shared).await;
}

#[tokio::test]
async fn sibling_directories_read_independent_targets_together() {
    assert_grouped_target_reads(Children::Independent).await;
}

#[tokio::test]
async fn sibling_directories_read_shared_targets_together() {
    assert_grouped_target_reads(Children::Shared).await;
}

#[tokio::test]
async fn speculative_witness_failure_waits_for_the_child_frontier() {
    let repository = memory_repository();
    let session = repository.mutation_session().await.unwrap();
    let mut bodies = [b"left".as_slice(), b"right"];
    bodies.sort_by_key(|body| ObjectKey::blob(blob_id(body)));
    let directory = session.stage_directory(&files(&bodies)).await.unwrap();
    let root = directory.record().key().clone();
    let first = session.stage_blob(bodies[0]).await.unwrap();
    let unreadable = first.record().key().clone();
    session
        .publish_unrooted(vec![directory, first])
        .await
        .unwrap();

    let mut snapshot = CountingSnapshot::new(repository.metadata().snapshot().await.unwrap());
    snapshot.unreadable_witness = Some(unreadable);
    let status = verify_closure_with(
        repository.closure_verifier(),
        &snapshot,
        &BTreeMap::new(),
        &root,
        None,
        ClosureAudit::Incremental,
        None,
    )
    .await
    .unwrap();
    assert_eq!(
        status,
        ClosureStatus::Missing {
            from: Some(root.clone()),
            missing: ObjectKey::blob(blob_id(bodies[1])),
        }
    );
    // Once both records exist, the broken witness must still surface.
    let second = session.stage_blob(bodies[1]).await.unwrap();
    session.publish_unrooted(vec![second]).await.unwrap();
    snapshot.inner = repository.metadata().snapshot().await.unwrap();
    let result = verify_closure_with(
        repository.closure_verifier(),
        &snapshot,
        &BTreeMap::new(),
        &root,
        None,
        ClosureAudit::Incremental,
        None,
    )
    .await;
    assert!(matches!(
        result,
        Err(RepositoryError::Metadata(MetadataError::Corruption(_)))
    ));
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

#[tokio::test]
async fn wide_directories_check_targets_in_bounded_slices() {
    let (repository, directory, _) = wide_directory(WideFiles::All).await;
    let (status, lookups) = walk_counting(&repository, &directory, ClosureAudit::Incremental).await;
    assert_eq!(
        status,
        ClosureStatus::Complete {
            objects: CLOSURE_TARGETS + 2
        }
    );
    // The directory, then two slices of targets. The directory format
    // finds the first slice's records already read and looks up the one
    // link beyond it; the walk holds those records for the file frontiers
    // and reads only that last file again.
    assert_eq!(
        lookups,
        Lookups {
            single: 1,
            witnessed: 1 + 2 + 1,
            ..Lookups::default()
        }
    );

    let (repository, directory, last) = wide_directory(WideFiles::AllButLastLink).await;
    let (status, _) = walk_counting(&repository, &directory, ClosureAudit::Incremental).await;
    assert_eq!(
        status,
        ClosureStatus::Missing {
            from: Some(directory),
            missing: last,
        }
    );
}
