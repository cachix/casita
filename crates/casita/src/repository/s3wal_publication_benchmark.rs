//! Raw-blob publication to s3wal before and after an object-shard checkpoint.
//! The `b` cases checkpoint one batch, so batches of 511, 512 and 513 records
//! leave its shard on both sides of a 512-record block. The `c` cases
//! checkpoint a larger corpus, so a 512-record publication spreads over many
//! blocks and, in a large enough corpus, over several shards. After timing the
//! publication of new blobs, a `c` case times two more publications whose
//! lookups find records in the checkpoint rather than miss: republishing
//! checkpointed blobs, and rooting checkpointed directories, which proves and
//! records their closure witnesses.

use super::*;
use crate::metadata::S3WalMetadataStore;
use crate::{Digest, MemoryBlobStore};
use std::time::Instant;

type ProbeRepository = Repository<MemoryBlobStore, S3WalMetadataStore>;

/// Records published after a corpus checkpoint: one full object block. Also
/// the number of checkpointed blobs republished, and of checkpointed
/// directories rooted.
const CORPUS_BATCH: usize = 512;

fn blob_key(index: usize) -> ObjectKey {
    ObjectKey::blob(BlobId::new(Digest::hash(&body(index))))
}

fn body(index: usize) -> [u8; 8] {
    (index as u64).to_le_bytes()
}

/// Loading the corpus can itself fill the WAL tail and checkpoint it.
/// Otherwise advance the tail with empty edits until the overlay is folded in.
pub(super) async fn checkpoint(
    repository: &ProbeRepository,
    expected: usize,
    prefix: &str,
) -> usize {
    let metadata = repository.metadata();
    let mut commits = 0;
    loop {
        let layout = metadata.checkpoint_object_layout();
        if layout.tail_deltas == 0 {
            assert_eq!(layout.overlay_objects, 0);
            assert_eq!(layout.base_objects, expected as u64);
            assert!(layout.shards > 0 && layout.blocks >= layout.shards);
            println!(
                "{prefix}_checkpoint_commits {commits} {prefix}_checkpoint_shards {} \
                 {prefix}_checkpoint_blocks {}",
                layout.shards, layout.blocks,
            );
            return commits;
        }
        assert!(
            commits < S3WalMetadataStore::TAIL_DELTA_LIMIT,
            "{prefix} failed to reach a checkpoint"
        );
        let revision = metadata.snapshot().await.unwrap().revision();
        metadata
            .commit(&revision, MetadataMutation::new())
            .await
            .unwrap();
        commits += 1;
    }
}

/// A directory holding the one blob at corpus `index`.
fn directory(index: usize) -> Directory {
    Directory::try_from_iter([(
        PathComponent::try_from("blob").unwrap(),
        Node::File {
            digest: BlobId::new(Digest::hash(&body(index))),
            size: 8,
            executable: false,
        },
    )])
    .unwrap()
}

/// Publish `corpus` raw blobs untimed, in publications of the mutation limit,
/// then one unrooted directory over each of `CORPUS_BATCH` spread blobs.
/// Returns the directories' keys.
async fn load(repository: &ProbeRepository, corpus: usize) -> Vec<ObjectKey> {
    let limit = repository.limits().max_batch_objects;
    for start in (0..corpus).step_by(limit) {
        let session = repository.mutation_session().await.unwrap();
        let mut staged = Vec::with_capacity(limit);
        for index in start..corpus.min(start + limit) {
            staged.push(session.stage_blob(&body(index)).await.unwrap());
        }
        let count = staged.len();
        let result = session
            .publish_filesystem_constructed(staged, Vec::new())
            .await
            .unwrap();
        assert_eq!(result.objects_inserted, count);
    }
    let session = repository.mutation_session().await.unwrap();
    let mut staged = Vec::with_capacity(CORPUS_BATCH);
    for index in spread(corpus, CORPUS_BATCH) {
        staged.push(session.stage_directory(&directory(index)).await.unwrap());
    }
    let keys = staged
        .iter()
        .map(|staged| staged.record().key().clone())
        .collect::<Vec<_>>();
    let result = session.publish_unrooted(staged).await.unwrap();
    assert_eq!(result.objects_inserted, CORPUS_BATCH);
    keys
}

pub(super) async fn open(
    storage: &Arc<dyn object_store::ObjectStore>,
    writer: &str,
) -> S3WalMetadataStore {
    S3WalMetadataStore::open(storage.clone(), "probe/state", writer)
        .await
        .unwrap()
}

/// Publish the raw blobs at `indices`, staged outside the timed region, of
/// which `inserted` are new.
async fn publish(
    repository: &ProbeRepository,
    indices: impl IntoIterator<Item = usize>,
    inserted: usize,
    prefix: &str,
) {
    let session = repository.mutation_session().await.unwrap();
    let mut staged = Vec::new();
    for index in indices {
        staged.push(session.stage_blob(&body(index)).await.unwrap());
    }
    repository.metadata().reset_read_stats();
    let before = repository.publication_profile();
    let started = Instant::now();
    let result = session
        .publish_filesystem_constructed(staged, Vec::new())
        .await
        .unwrap();
    let nanos = started.elapsed().as_nanos();
    let after = repository.publication_profile();
    for (index, name) in super::mutation::PUBLICATION_PHASES.iter().enumerate() {
        let elapsed = after.nanos[index] - before.nanos[index];
        println!("{prefix}_phase_{name}_nanos {elapsed}");
    }
    assert_eq!(result.objects_inserted, inserted);
    report(repository, prefix, nanos)
}

/// Print the timed publication's metadata work.
fn report(repository: &ProbeRepository, prefix: &str, nanos: u128) {
    let stats = repository.metadata().read_stats();
    println!(
        "{prefix}_nanos {nanos} {prefix}_shard_reads {} {prefix}_shard_gets {} {prefix}_shard_get_bytes {} \
         {prefix}_shard_cache_hits {} {prefix}_shard_puts {} {prefix}_fragment_gets {} \
         {prefix}_fragment_puts {} {prefix}_manifest_gets {} {prefix}_tail_deltas {}",
        stats.logical_shard_cache_hits
            + stats.logical_shard_coalesced_reads
            + stats.logical_shard_get_requests,
        stats.logical_shard_get_requests,
        stats.logical_shard_get_bytes,
        stats.logical_shard_cache_hits,
        stats.logical_shard_put_requests,
        stats.fragment_get_requests,
        stats.fragment_put_requests,
        stats.manifest_load_requests,
        stats.tail_deltas,
    );
    assert_eq!(stats.logical_shard_put_requests, 0, "{prefix} wrote shards");
    assert!(
        repository.metadata().checkpoint_object_layout().tail_deltas > 0,
        "{prefix} unexpectedly checkpointed"
    );
}

/// Name each of `directories` in one publication, timed.
async fn root(repository: &ProbeRepository, directories: &[ObjectKey], prefix: &str) {
    let session = repository.mutation_session().await.unwrap();
    let changes = directories
        .iter()
        .enumerate()
        .map(|(index, target)| RootChange::Set {
            name: RootName::try_from(format!("probe-{index:04}")).unwrap(),
            target: target.clone(),
        })
        .collect::<Vec<_>>();
    repository.metadata().reset_read_stats();
    let started = Instant::now();
    let result = session.publish(Vec::new(), changes).await.unwrap();
    let nanos = started.elapsed().as_nanos();
    assert_eq!(result.objects_inserted, 0);
    assert_eq!(result.roots_changed, directories.len());
    report(repository, prefix, nanos)
}

/// `count` corpus indices spread evenly over the corpus.
fn spread(corpus: usize, count: usize) -> Vec<usize> {
    (0..count).map(|at| at * corpus / count).collect()
}

/// Look up `keys`, which must all be present raw blobs without closure
/// witnesses, then fsck all `objects`, of which `rooted` are reachable from
/// named roots and the rest must be reported unrooted.
async fn validate(
    repository: &ProbeRepository,
    keys: &[ObjectKey],
    objects: usize,
    rooted: usize,
    prefix: &str,
) {
    let snapshot = repository.metadata().snapshot().await.unwrap();
    let records = snapshot.object_batch(keys).await.unwrap();
    assert_eq!(records.len(), keys.len());
    assert!(
        records
            .iter()
            .zip(keys)
            .all(|(record, key)| record.as_ref().is_some_and(|record| record.key() == key))
    );
    drop(snapshot);
    assert!(
        witnessed(repository, keys)
            .await
            .into_iter()
            .all(|stored| !stored),
        "raw blobs must not acquire stored closure witnesses"
    );
    let fsck = repository.fsck().await.unwrap();
    assert_eq!(fsck.objects_checked, objects);
    assert_eq!(fsck.payloads_checked, objects);
    assert_eq!(fsck.issues.len(), objects - rooted, "{fsck:?}");
    assert!(
        fsck.issues.iter().all(|issue| {
            issue.kind == FsckIssueKind::UnrootedObject
                && issue.disposition == FsckDisposition::Collectible
        }),
        "only the deliberately unrooted objects may be reported: {fsck:?}"
    );
    println!("{prefix}_validated 1");
}

/// Whether each of `keys` has a stored closure witness.
async fn witnessed(repository: &ProbeRepository, keys: &[ObjectKey]) -> Vec<bool> {
    let snapshot = repository.metadata().snapshot().await.unwrap();
    snapshot.validated_closures(keys).await.unwrap()
}

pub(super) enum Handle {
    Warm,
    Reopened,
}

impl Handle {
    pub(super) fn label(&self) -> &'static str {
        match self {
            Self::Warm => "warm",
            Self::Reopened => "reopened",
        }
    }
}

/// Replace `repository` with one on a freshly opened handle to the same state.
pub(super) async fn reopen(
    repository: ProbeRepository,
    storage: &Arc<dyn object_store::ObjectStore>,
) -> ProbeRepository {
    let payloads = repository.payloads().clone();
    drop(repository);
    crate::flush_repository_leases().await.unwrap();
    Repository::new(payloads, open(storage, "reopened").await)
}

#[tokio::test(flavor = "multi_thread")]
async fn checkpoint_reuses_an_already_compacted_corpus() {
    let storage: Arc<dyn object_store::ObjectStore> =
        Arc::new(object_store::memory::InMemory::new());
    let repository = Repository::new(MemoryBlobStore::new(), open(&storage, "first").await);
    publish(&repository, 0..1, 1, "load").await;
    assert!(checkpoint(&repository, 1, "first").await > 0);
    assert_eq!(checkpoint(&repository, 1, "again").await, 0);
    drop(repository);
    crate::flush_repository_leases().await.unwrap();
}

async fn publish_after_checkpoint(batch: usize, handle: Handle) {
    let temperature = handle.label();
    let prefix = format!("s3wal_b{batch}_{temperature}");
    let storage: Arc<dyn object_store::ObjectStore> =
        Arc::new(object_store::memory::InMemory::new());
    let mut repository = Repository::new(MemoryBlobStore::new(), open(&storage, "first").await);
    publish(&repository, 0..batch, batch, &format!("{prefix}_before")).await;
    checkpoint(&repository, batch, &prefix).await;
    if let Handle::Reopened = handle {
        repository = reopen(repository, &storage).await;
    }
    publish(
        &repository,
        batch..2 * batch,
        batch,
        &format!("{prefix}_after"),
    )
    .await;
    let keys = (0..2 * batch).map(blob_key).collect::<Vec<_>>();
    validate(&repository, &keys, 2 * batch, 0, &prefix).await;
    drop(repository);
    crate::flush_repository_leases().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "run through benchmark run s3wal-publication-checkpoints"]
async fn benchmark_s3wal_publication_checkpoints() {
    for batch in [511, 512, 513] {
        for handle in [Handle::Warm, Handle::Reopened] {
            publish_after_checkpoint(batch, handle).await;
        }
    }

    let corpora = std::env::var("CASITA_S3WAL_CHECKPOINT_CORPORA")
        .unwrap_or_else(|_| "512,8080,8081,8192,131072".to_owned());
    for corpus in corpora.split(',').map(|corpus| {
        corpus
            .parse::<usize>()
            .expect("CASITA_S3WAL_CHECKPOINT_CORPORA lists object counts")
    }) {
        assert!(
            corpus >= CORPUS_BATCH,
            "a checkpoint corpus must hold a blob for each directory"
        );
        for handle in [Handle::Warm, Handle::Reopened] {
            let temperature = handle.label();
            let prefix = format!("s3wal_c{corpus}_{temperature}");
            let storage: Arc<dyn object_store::ObjectStore> =
                Arc::new(object_store::memory::InMemory::new());
            let mut repository =
                Repository::new(MemoryBlobStore::new(), open(&storage, "first").await);
            let directories = load(&repository, corpus).await;
            checkpoint(&repository, corpus + CORPUS_BATCH, &prefix).await;
            if let Handle::Reopened = handle {
                repository = reopen(repository, &storage).await;
            }
            // New blobs: every lookup misses the checkpoint. A reopened
            // handle starts with an empty shard cache.
            publish(
                &repository,
                corpus..corpus + CORPUS_BATCH,
                CORPUS_BATCH,
                &format!("{prefix}_after"),
            )
            .await;
            // Checkpointed blobs: every lookup finds its record.
            publish(
                &repository,
                spread(corpus, CORPUS_BATCH),
                0,
                &format!("{prefix}_republish"),
            )
            .await;
            // Checkpointed directories without witnesses: proving their
            // closures reads them and their blobs, and the commit records a
            // witness for each.
            assert!(
                witnessed(&repository, &directories)
                    .await
                    .into_iter()
                    .all(|stored| !stored),
                "unrooted directories must not carry closure witnesses"
            );
            root(&repository, &directories, &format!("{prefix}_rooting")).await;
            assert!(
                witnessed(&repository, &directories)
                    .await
                    .into_iter()
                    .all(|stored| stored),
                "rooting must record each directory's closure witness"
            );
            // Every new record, and a spread of checkpointed ones found
            // through the shards; fsck covers the whole corpus.
            let keys = (0..corpus)
                .step_by(61)
                .chain(corpus..corpus + CORPUS_BATCH)
                .map(blob_key)
                .collect::<Vec<_>>();
            validate(
                &repository,
                &keys,
                corpus + 2 * CORPUS_BATCH,
                2 * CORPUS_BATCH,
                &prefix,
            )
            .await;
            drop(repository);
            crate::flush_repository_leases().await.unwrap();
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "run through benchmark run s3wal-publication-isolated"]
async fn benchmark_s3wal_publication_isolated() {
    publish_after_checkpoint(512, Handle::Warm).await;
}
