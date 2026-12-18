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
        #[cfg(feature = "s3")]
        if let Some(ownership) = &self.ownership {
            let mut found = self.inner.witnessed_object_batch(keys).await?;
            ownership.lock().unwrap().observe(&mut found);
            return Ok(found);
        }
        self.inner.witnessed_object_batch(keys).await
    }
}

// ObjectRecord exposes weak links to the s3wal test tracker under this feature.
#[cfg(feature = "s3")]
#[derive(Default)]
struct LinkOwnership {
    links: Vec<std::sync::Weak<[ObjectKey]>>,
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
        assert_eq!(peaks.target_slots, 2);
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
