//! Naming existing directories: the closure verification a publication runs
//! before it records each named target's closure witness.
//!
//! Each throughput case loads a corpus of raw blobs and unrooted directories over it,
//! then times one publication that names every directory. On s3wal the corpus
//! is checkpointed first, so each lookup reads object shards. Root counts
//! straddle the 256-object traversal frontier and the 512-key s3wal lookup
//! batch. Directories link one or 64 blobs, either their own or the same
//! blobs as every other directory. Roots whose witnesses are already stored
//! settle at themselves. A reopened handle starts with a cold shard cache, and
//! a large corpus spreads the directories over several shards. Wide
//! directories link 512 or about 4,096 blobs, the latter alone or split over
//! two. Low spill limits move the traversal state to local storage, and
//! traversal limits straddle the objects all named closures hold together.
//! SQLite cases time the same publications on the local metadata backend.
//!
//! `CASITA_ROOTING_GROUPS` selects case groups by name; the default runs all.

use super::s3wal_publication_benchmark::{Handle, checkpoint, open, reopen};
use super::*;
use crate::metadata::{DecodedRecordTracker, TursoMetadataStore};
use crate::{Digest, MemoryBlobStore};
use std::time::Instant;

/// Root counts on both sides of one and two traversal frontiers and of one
/// s3wal lookup batch.
const ROOT_COUNTS: [usize; 7] = [1, 255, 256, 257, 511, 512, 513];

/// Every case group, in run order. Kept in step with `ROOTING_GROUPS` in
/// `benchmarks/suites/native_probes.py`.
const GROUPS: [&str; 12] = [
    "counts",
    "links",
    "nested",
    "fanout",
    "overlap",
    "witnessed",
    "reopened",
    "large",
    "wide",
    "spill",
    "limit",
    "sqlite",
];

/// A corpus of several blocks in one object shard.
const CORPUS: usize = 8_192;

/// A corpus whose checkpoint spans several object shards.
const LARGE_CORPUS: usize = 131_072;

/// Links of a many-link directory.
const MANY_LINKS: usize = 64;

/// Links of a directory whose direct targets fill one s3wal lookup batch of
/// 512 keys. Wide cases also name one directory of this many links or one
/// more.
const BATCH_LINKS: usize = 512;

/// Links of a wide directory. Wide cases name one directory of this many
/// links or one more, or two directories of half as many or one more each.
const WIDE_LINKS: usize = 4_096;

#[derive(Clone, Copy)]
enum Children {
    /// Each directory links blobs no other directory links.
    Independent,
    /// Every directory links the same blobs.
    Shared,
    /// Every directory links a common prefix and a private suffix.
    Partial(usize),
    /// Each successive directory advances by one blob.
    Sliding,
    /// Unique child directories, each pointing to the same blobs.
    Nested,
    /// Each child directory points to its own set of blobs.
    NestedIndependent,
}

impl Children {
    fn label(self) -> String {
        match self {
            Self::Independent => "independent".into(),
            Self::Shared => "shared".into(),
            Self::Partial(count) => format!("common{count}"),
            Self::Sliding => "sliding".into(),
            Self::Nested => "nested".into(),
            Self::NestedIndependent => "nested_independent".into(),
        }
    }
}

/// Whether a directory's closure witness is stored before it is named.
#[derive(Clone, Copy)]
enum StoredWitness {
    Absent,
    Recorded,
}

impl StoredWitness {
    fn label(self) -> &'static str {
        match self {
            Self::Absent => "unwitnessed",
            Self::Recorded => "witnessed",
        }
    }
}

enum Backend {
    S3Wal(Handle),
    Sqlite,
}

struct Case {
    backend: Backend,
    roots: usize,
    children: Children,
    links: usize,
    witness: StoredWitness,
    corpus: usize,
    /// Entries each traversal structure holds in memory before spilling.
    spill: Option<usize>,
    /// Objects one traversal may reach, in place of the default limit.
    traversal: Option<usize>,
}

impl Case {
    fn s3wal(roots: usize, children: Children, links: usize) -> Self {
        Self {
            backend: Backend::S3Wal(Handle::Warm),
            roots,
            children,
            links,
            witness: StoredWitness::Absent,
            corpus: CORPUS.max(roots * links),
            spill: None,
            traversal: None,
        }
    }

    /// The blobs each named directory reaches, as corpus indices.
    fn blobs(&self) -> Vec<Vec<usize>> {
        let linked = spread(self.corpus, self.linked_blobs());
        (0..self.roots)
            .map(|directory| match self.children {
                Children::Independent => {
                    linked[directory * self.links..(directory + 1) * self.links].to_vec()
                }
                Children::Partial(common) => {
                    let private = self.links - common;
                    let start = common + directory * private;
                    [&linked[..common], &linked[start..start + private]].concat()
                }
                Children::Sliding => linked[directory..directory + self.links].to_vec(),
                Children::Shared | Children::Nested | Children::NestedIndependent => linked.clone(),
            })
            .collect()
    }

    fn child_directories(&self) -> usize {
        match self.children {
            Children::Nested | Children::NestedIndependent => self.roots * self.links,
            _ => 0,
        }
    }

    fn linked_blobs(&self) -> usize {
        match self.children {
            Children::Independent => self.roots * self.links,
            Children::Partial(common) => common + self.roots * (self.links - common),
            Children::Sliding => self.links + self.roots - 1,
            Children::Shared => self.links,
            Children::Nested | Children::NestedIndependent => self.corpus,
        }
    }

    fn name(&self) -> String {
        let backend = match &self.backend {
            Backend::S3Wal(handle) => format!("s3wal_{}", handle.label()),
            Backend::Sqlite => "sqlite".to_owned(),
        };
        let mut name = format!(
            "rooting_{backend}_r{}_{}_l{}_{}_c{}",
            self.roots,
            self.children.label(),
            self.links,
            self.witness.label(),
            self.corpus,
        );
        if let Some(spill) = self.spill {
            name.push_str(&format!("_spill{spill}"));
        }
        if let Some(traversal) = self.traversal {
            name.push_str(&format!("_traversal{traversal}"));
        }
        name
    }

    fn objects(&self) -> usize {
        self.corpus + self.child_directories() + self.roots
    }
}

fn blob_id(index: usize) -> BlobId {
    BlobId::new(Digest::hash(&body(index)))
}

fn body(index: usize) -> [u8; 8] {
    (index as u64).to_le_bytes()
}

fn cases(group: &str) -> Vec<Case> {
    use Children::{Independent, Shared};
    match group {
        "counts" => ROOT_COUNTS
            .into_iter()
            .flat_map(|roots| [Independent, Shared].map(|children| Case::s3wal(roots, children, 1)))
            .collect(),
        "links" => [256, 512]
            .into_iter()
            .flat_map(|roots| {
                [Independent, Shared].map(|children| Case::s3wal(roots, children, MANY_LINKS))
            })
            .collect(),
        "overlap" => [
            Independent,
            Children::Partial(1),
            Children::Partial(32),
            Children::Partial(63),
            Shared,
            Children::Sliding,
        ]
        .into_iter()
        .flat_map(|children| {
            [64, 128].into_iter().flat_map(move |roots| {
                [Backend::S3Wal(Handle::Warm), Backend::Sqlite].map(|backend| Case {
                    backend,
                    corpus: roots * MANY_LINKS,
                    ..Case::s3wal(roots, children, MANY_LINKS)
                })
            })
        })
        .chain([63, 65, 127, 129].into_iter().flat_map(|roots| {
            [Independent, Children::Partial(63), Shared].map(|children| Case {
                corpus: roots * MANY_LINKS,
                ..Case::s3wal(roots, children, MANY_LINKS)
            })
        }))
        .collect(),
        // A carried child costs its key and four links. The last case
        // fills three consecutive target groups in the same frontier.
        "fanout" => [Children::Nested, Children::NestedIndependent]
            .into_iter()
            .flat_map(|children| {
                let corpus = match children {
                    Children::Nested => 128,
                    _ => 128 * 128,
                };
                [Some(1024), None].map(move |spill| Case {
                    corpus,
                    spill,
                    ..Case::s3wal(1, children, 128)
                })
            })
            .collect(),
        "nested" => {
            let nested = |roots, links| Case {
                corpus: 4,
                ..Case::s3wal(roots, Children::Nested, links)
            };
            let cost = 256 * (1 + 4);
            [255, 256, 257, 4095, 4096, 4097]
                .into_iter()
                .map(|links| nested(1, links))
                .chain([cost - 1, cost, cost + 1].map(|spill| Case {
                    spill: Some(spill),
                    ..nested(1, 256)
                }))
                .chain([nested(6, 2048)])
                .collect()
        }
        "witnessed" => [(1, 1), (512, 1), (512, MANY_LINKS)]
            .into_iter()
            .map(|(roots, links)| Case {
                witness: StoredWitness::Recorded,
                ..Case::s3wal(roots, Independent, links)
            })
            .collect(),
        "reopened" => [1, MANY_LINKS]
            .into_iter()
            .map(|links| Case {
                backend: Backend::S3Wal(Handle::Reopened),
                ..Case::s3wal(512, Independent, links)
            })
            .collect(),
        "large" => [Handle::Warm, Handle::Reopened]
            .into_iter()
            .map(|handle| Case {
                backend: Backend::S3Wal(handle),
                corpus: LARGE_CORPUS,
                ..Case::s3wal(512, Independent, 1)
            })
            .collect(),
        "wide" => [
            (1, BATCH_LINKS),
            (1, BATCH_LINKS + 1),
            (1, WIDE_LINKS),
            (1, WIDE_LINKS + 1),
            (2, WIDE_LINKS / 2),
            (2, WIDE_LINKS / 2 + 1),
        ]
        .into_iter()
        .map(|(roots, links)| Case::s3wal(roots, Independent, links))
        .collect(),
        // 512 directories and their 512 blobs: one traversal of all of them
        // spills at 1,024 entries but not at 1,025, holds the records of all
        // 512 blobs, read with their directories, at 512 entries but not at
        // 511, and every structure spills at 64.
        "spill" => [64, 511, 512, 1_024, 1_025]
            .into_iter()
            .map(|spill| Case {
                spill: Some(spill),
                ..Case::s3wal(512, Independent, 1)
            })
            // Four independent parents enqueue a full frontier. With
            // shared links and a smaller carry budget the uncached suffix
            // repeats for each parent.
            .chain([259, 260, 261].map(|spill| Case {
                spill: Some(spill),
                ..Case::s3wal(4, Independent, MANY_LINKS)
            }))
            .chain([31, 32, 33].map(|spill| Case {
                spill: Some(spill),
                ..Case::s3wal(4, Shared, MANY_LINKS)
            }))
            .collect(),
        // 512 directories and their 512 blobs: 1,024 objects together, two
        // in each closure.
        "limit" => [1_023, 1_024]
            .into_iter()
            .map(|traversal| Case {
                traversal: Some(traversal),
                ..Case::s3wal(512, Independent, 1)
            })
            .collect(),
        "sqlite" => [1, MANY_LINKS]
            .into_iter()
            .map(|links| Case {
                backend: Backend::Sqlite,
                ..Case::s3wal(512, Independent, links)
            })
            .collect(),
        _ => panic!("unknown rooting group {group}"),
    }
}

/// Directory `index`, linking `blobs` under names unique to it.
fn directory(index: usize, blobs: &[usize]) -> Directory {
    Directory::try_from_iter(blobs.iter().enumerate().map(|(entry, blob)| {
        (
            PathComponent::try_from(format!("d{index:04}-f{entry:02}").as_str()).unwrap(),
            Node::File {
                digest: blob_id(*blob),
                size: 8,
                executable: false,
            },
        )
    }))
    .unwrap()
}

/// The handle a case publishes through: the loaded repository under the
/// case's spill and traversal limits. Loading and validation keep the
/// defaults.
fn limited<SS: MetadataStore + 'static>(
    repository: &Repository<MemoryBlobStore, SS>,
    case: &Case,
) -> Repository<MemoryBlobStore, SS> {
    let mut limited = match case.spill {
        Some(max_memory_objects) => repository.clone().with_spill_limits(SpillLimits {
            max_memory_objects,
            ..SpillLimits::default()
        }),
        None => repository.clone(),
    };
    if let Some(max_traversal_objects) = case.traversal {
        limited.limits.max_traversal_objects = max_traversal_objects;
    }
    limited
}

/// Publish the corpus and the case's directories, untimed. Directories with
/// stored witnesses are proven by the publication that adds them. Returns
/// the directories' keys.
async fn load<SS: MetadataStore + 'static>(
    repository: &Repository<MemoryBlobStore, SS>,
    case: &Case,
) -> Vec<ObjectKey> {
    let limit = repository.limits().max_batch_objects;
    for start in (0..case.corpus).step_by(limit) {
        let session = repository.mutation_session().await.unwrap();
        let mut staged = Vec::with_capacity(limit);
        for index in start..case.corpus.min(start + limit) {
            staged.push(session.stage_blob(&body(index)).await.unwrap());
        }
        let count = staged.len();
        let result = session
            .publish_filesystem_constructed(staged, Vec::new())
            .await
            .unwrap();
        assert_eq!(result.objects_inserted, count);
    }
    let mut children = Vec::with_capacity(case.child_directories());
    for start in (0..case.child_directories()).step_by(limit) {
        let session = repository.mutation_session().await.unwrap();
        let mut staged = Vec::new();
        for index in start..case.child_directories().min(start + limit) {
            let blobs = match case.children {
                Children::NestedIndependent => {
                    let width = case.corpus / case.child_directories();
                    index * width..(index + 1) * width
                }
                _ => 0..case.corpus,
            };
            let child = directory(index, &blobs.collect::<Vec<_>>());
            children.push(Node::Directory {
                digest: child.digest(),
                size: child.size(),
            });
            staged.push(session.stage_directory(&child).await.unwrap());
        }
        let count = staged.len();
        assert_eq!(
            session
                .publish_unrooted(staged)
                .await
                .unwrap()
                .objects_inserted,
            count
        );
    }
    let session = repository.mutation_session().await.unwrap();
    let mut staged = Vec::with_capacity(case.roots);
    for (index, blobs) in case.blobs().iter().enumerate() {
        let parent = if children.is_empty() {
            directory(index, blobs)
        } else {
            let start = index * case.links;
            Directory::try_from_iter(children[start..start + case.links].iter().enumerate().map(
                |(i, child)| {
                    (
                        PathComponent::try_from(format!("sub{i:04}").as_str()).unwrap(),
                        child.clone(),
                    )
                },
            ))
            .unwrap()
        };
        staged.push(session.stage_directory(&parent).await.unwrap());
    }
    let keys = staged
        .iter()
        .map(|staged| staged.record().key().clone())
        .collect::<Vec<_>>();
    let result = match case.witness {
        StoredWitness::Absent => session.publish_unrooted(staged).await.unwrap(),
        StoredWitness::Recorded => session
            .publish_closures(staged, keys.iter().cloned().collect())
            .await
            .unwrap(),
    };
    assert_eq!(result.objects_inserted, case.roots);
    keys
}

/// Name every directory in one publication; returns its nanoseconds.
async fn root<SS: MetadataStore + 'static>(
    repository: &Repository<MemoryBlobStore, SS>,
    directories: &[ObjectKey],
    reset: impl FnOnce(),
) -> u128 {
    let session = repository.mutation_session().await.unwrap();
    let changes = directories
        .iter()
        .enumerate()
        .map(|(index, target)| RootChange::Set {
            name: root_name(index),
            target: target.clone(),
        })
        .collect::<Vec<_>>();
    reset();
    let started = Instant::now();
    let result = session.publish(Vec::new(), changes).await.unwrap();
    let nanos = started.elapsed().as_nanos();
    assert_eq!(result.objects_inserted, 0);
    assert_eq!(result.roots_changed, directories.len());
    nanos
}

fn root_name(index: usize) -> RootName {
    RootName::try_from(format!("probe-{index:04}")).unwrap()
}

async fn run_s3wal(case: &Case, handle: &Handle, name: &str) {
    let storage: Arc<dyn object_store::ObjectStore> =
        Arc::new(object_store::memory::InMemory::new());
    let mut repository = Repository::new(MemoryBlobStore::new(), open(&storage, "first").await);
    let directories = load(&repository, case).await;
    checkpoint(&repository, case.objects(), name).await;
    if let Handle::Reopened = handle {
        repository = reopen(repository, &storage).await;
    }
    let metadata = repository.metadata();
    let limited = limited(&repository, case);
    let publication = root(&limited, &directories, || metadata.reset_read_stats());
    if case.child_directories() != 0 {
        // Weak references affect allocation lifetimes. Discard this timing.
        let mut tracker = DecodedRecordTracker::default();
        tracker.measure(16 * 1024 * 1024, publication).await;
        assert!(tracker.peak() > 0);
        println!(
            "{name}_peak_records {} {name}_peak_links {}",
            tracker.peak(),
            tracker.peak_links()
        );
    } else {
        println!("{name}_nanos {}", publication.await);
    }
    let stats = metadata.read_stats();
    println!(
        "{name}_shard_reads {} {name}_shard_gets {} \
         {name}_shard_get_bytes {} {name}_shard_puts {}",
        stats.logical_shard_cache_hits
            + stats.logical_shard_coalesced_reads
            + stats.logical_shard_get_requests,
        stats.logical_shard_get_requests,
        stats.logical_shard_get_bytes,
        stats.logical_shard_put_requests,
    );
    assert_eq!(stats.logical_shard_put_requests, 0, "{name} wrote shards");
    assert!(
        metadata.checkpoint_object_layout().tail_deltas > 0,
        "{name} unexpectedly checkpointed"
    );
    validate(&repository, case, &directories, name).await;
    drop(repository);
    crate::flush_repository_leases().await.unwrap();
}

async fn run_sqlite(case: &Case, name: &str) {
    let directory = tempfile::tempdir().unwrap();
    let metadata = TursoMetadataStore::open(directory.path().join("state.sqlite"))
        .await
        .unwrap();
    let repository = Repository::new(MemoryBlobStore::new(), metadata);
    let directories = load(&repository, case).await;
    let nanos = root(&limited(&repository, case), &directories, || {}).await;
    println!("{name}_nanos {nanos}");
    validate(&repository, case, &directories, name).await;
    drop(repository);
    crate::flush_repository_leases().await.unwrap();
}

/// `count` corpus indices spread evenly over the corpus.
fn spread(corpus: usize, count: usize) -> Vec<usize> {
    (0..count).map(|at| at * corpus / count).collect()
}

/// Check every name, every witness and the whole repository after naming.
async fn validate<SS: MetadataStore + 'static>(
    repository: &Repository<MemoryBlobStore, SS>,
    case: &Case,
    directories: &[ObjectKey],
    name: &str,
) {
    let snapshot = repository.metadata().snapshot().await.unwrap();
    for (index, directory) in directories.iter().enumerate() {
        assert_eq!(
            snapshot.root(&root_name(index)).await.unwrap().as_ref(),
            Some(directory)
        );
    }
    assert!(
        snapshot
            .validated_closures(directories)
            .await
            .unwrap()
            .into_iter()
            .all(|stored| stored),
        "{name}: naming must record each directory's closure witness"
    );
    let union = case.blobs().into_iter().flatten().collect::<BTreeSet<_>>();
    let expected = spread(case.corpus, case.linked_blobs());
    assert!(union.iter().copied().eq(expected));
    let linked = union
        .into_iter()
        .map(|index| ObjectKey::blob(blob_id(index)))
        .collect::<Vec<_>>();
    assert!(
        snapshot
            .validated_closures(&linked)
            .await
            .unwrap()
            .into_iter()
            .all(|stored| !stored),
        "{name}: raw blobs must not acquire closure witnesses"
    );
    drop(snapshot);
    let objects = case.objects();
    let fsck = repository.fsck().await.unwrap();
    assert_eq!(fsck.objects_checked, objects);
    assert_eq!(fsck.roots_checked, case.roots);
    assert_eq!(
        fsck.issues.len(),
        case.corpus - case.linked_blobs(),
        "{name}: {fsck:?}"
    );
    assert!(
        fsck.issues.iter().all(|issue| {
            issue.kind == FsckIssueKind::UnrootedObject
                && issue.disposition == FsckDisposition::Collectible
        }),
        "{name}: only blobs no directory links may be reported: {fsck:?}"
    );
    println!("{name}_validated 1");
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "run through benchmark run rooting-verification"]
async fn benchmark_rooting_verification() {
    let selected = std::env::var("CASITA_ROOTING_GROUPS").unwrap_or_else(|_| GROUPS.join(","));
    for group in selected.split(',') {
        assert!(GROUPS.contains(&group), "unknown rooting group {group}");
        for case in cases(group) {
            let name = case.name();
            match &case.backend {
                Backend::S3Wal(handle) => run_s3wal(&case, handle, &name).await,
                Backend::Sqlite => run_sqlite(&case, &name).await,
            }
        }
    }
}

#[test]
fn case_names_are_distinct() {
    let names = GROUPS
        .iter()
        .flat_map(|group| cases(group))
        .map(|case| case.name())
        .collect::<Vec<_>>();
    assert_eq!(
        names.iter().collect::<BTreeSet<_>>().len(),
        names.len(),
        "{names:?}"
    );
}
